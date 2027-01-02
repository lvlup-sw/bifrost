// =============================================================================
// <copyright file="CapacityEscrowTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Schema;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed class CapacityEscrowTests
{
    [Test]
    public async Task MultiCellEscrowConservesCapacityUnderRetriesFreezesAndOnlineResize(CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        }

        string dbA = $"bifrost_esca_{Guid.NewGuid():N}"[..31];
        string dbB = $"bifrost_escb_{Guid.NewGuid():N}"[..31];
        bool createdA = false;
        bool createdB = false;
        NpgsqlDataSource? dsA = null;
        NpgsqlDataSource? dsB = null;

        try
        {
            await CreateDatabaseAsync(baseConn, dbA, ct);
            createdA = true;
            await CreateDatabaseAsync(baseConn, dbB, ct);
            createdB = true;

            dsA = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(baseConn) { Database = dbA }.ConnectionString);
            dsB = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(baseConn) { Database = dbB }.ConnectionString);
            foreach (NpgsqlDataSource ds in new[] { dsA, dsB })
            {
                await using var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct);
                var conn = connScope.Connection;
                await using var tx = await conn.BeginTransactionAsync(ct);
                await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            const string pool = "escrow-pool";
            const string protectedTenant = "gold-tenant";
            var cells = new Dictionary<string, NpgsqlDataSource>(StringComparer.Ordinal)
            {
                ["cell-a"] = dsA,
                ["cell-b"] = dsB,
            };

            var activeUnits = new HashSet<string>(StringComparer.Ordinal) { "u1", "u2", "u3", "u4", "u5", "u6" };
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsA, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await WorkflowKernel.EscrowSeedPoolAsync(tx, pool, totalBudget: 6, protectedTenant, protectedFloor: 2, ["u1", "u2", "u3", "u4"], ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsB, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await WorkflowKernel.EscrowSeedPoolAsync(tx, pool, totalBudget: 6, protectedTenant, protectedFloor: 2, ["u5", "u6"], ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            byte[] key = new byte[32];
            for (int i = 0; i < key.Length; i++)
            {
                key[i] = (byte)(i + 17);
            }

            var coordinator = new CapacityEscrowCoordinator(key);
            var frames = new List<int[]>();

            async Task RecordAndAssertConservationAsync(int expectedTotal, int expectedInTransit)
            {
                EscrowConservationSnapshot snap = await CapacityEscrowCoordinator.AuditConservationAsync(cells, pool, activeUnits, ct);
                await Assert.That(snap.TotalUnits).IsEqualTo(expectedTotal);
                await Assert.That(snap.InTransit).IsEqualTo(expectedInTransit);
                await Assert.That(snap.ConservationViolations).IsEqualTo(0);
                await Assert.That(snap.BudgetViolations).IsEqualTo(0);
                await Assert.That(snap.ProtectedFloorViolations).IsEqualTo(0);
                await Assert.That(snap.OwnedFree + snap.OwnedGranted + snap.InTransit).IsEqualTo(expectedTotal);
                frames.Add([snap.TotalUnits, snap.OwnedFree, snap.OwnedGranted, snap.InTransit, snap.BudgetViolations, snap.ProtectedFloorViolations, snap.ConservationViolations]);
            }

            await RecordAndAssertConservationAsync(expectedTotal: 6, expectedInTransit: 0);

            Guid holder1 = Guid.CreateVersion7();
            Guid holder2 = Guid.CreateVersion7();
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsA, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                IReadOnlyList<string> granted = await WorkflowKernel.EscrowGrantLocalAsync(tx, pool, "bronze-tenant", holder1, 2, ct);
                await Assert.That(granted.Count).IsEqualTo(2);
                IReadOnlyList<string> denied = await WorkflowKernel.EscrowGrantLocalAsync(tx, pool, "bronze-tenant", holder2, 1, ct);
                await Assert.That(denied.Count).IsEqualTo(0);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await RecordAndAssertConservationAsync(expectedTotal: 6, expectedInTransit: 0);

            Guid tx1 = Guid.CreateVersion7();
            (EscrowDebitStatus debitStatus, EscrowTransferCertificate? cert1) =
                await coordinator.DebitAsync(dsA, pool, tx1, "cell-a", "cell-b", "u3", ct);
            await Assert.That(debitStatus).IsEqualTo(EscrowDebitStatus.Debited);
            await Assert.That(cert1).IsNotNull();

            (EscrowDebitStatus debitRetry, _) =
                await coordinator.DebitAsync(dsA, pool, tx1, "cell-a", "cell-b", "u3", ct);
            await Assert.That(debitRetry).IsEqualTo(EscrowDebitStatus.IdempotentReplay);

            await RecordAndAssertConservationAsync(expectedTotal: 6, expectedInTransit: 1);

            byte[] badMac = (byte[])TestValue.Required(cert1).AuthMac.Clone();
            badMac[0] ^= 0xFF;
            EscrowCreditStatus tampered = await coordinator.CreditAsync(dsB, cert1 with { AuthMac = badMac }, ct);
            await Assert.That(tampered).IsEqualTo(EscrowCreditStatus.Conflict);

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsB, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await WorkflowKernel.EscrowSetFreezeAsync(tx, pool, frozen: true, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            EscrowCreditStatus credit1 = await coordinator.CreditAsync(dsB, cert1, ct);
            EscrowCreditStatus creditDup = await coordinator.CreditAsync(dsB, cert1, ct);
            await Assert.That(credit1).IsEqualTo(EscrowCreditStatus.Credited);
            await Assert.That(creditDup).IsEqualTo(EscrowCreditStatus.IdempotentReplay);

            int drained = await coordinator.DrainOutboxAsync(dsA, cells, pool, ct);
            await Assert.That(drained).IsEqualTo(1);

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsB, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await WorkflowKernel.EscrowSetFreezeAsync(tx, pool, frozen: false, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await RecordAndAssertConservationAsync(expectedTotal: 6, expectedInTransit: 0);

            EscrowResizeOutcome refused = await coordinator.CoordinatedOnlineResizeAsync(
                cells,
                pool,
                newTotalBudget: 3,
                newProtectedFloor: 2,
                targetCellForDelta: "cell-b",
                unitsToAdd: Array.Empty<string>(),
                ct);
            await Assert.That(refused.Applied).IsFalse();
            await Assert.That(refused.PolicyRevision).IsEqualTo(1L);

            await RecordAndAssertConservationAsync(expectedTotal: 6, expectedInTransit: 0);

            EscrowResizeOutcome refusedShrinkWithAdd = await coordinator.CoordinatedOnlineResizeAsync(
                cells,
                pool,
                newTotalBudget: 4,
                newProtectedFloor: 2,
                targetCellForDelta: "cell-b",
                unitsToAdd: ["unexpected-unit"],
                ct);
            await Assert.That(refusedShrinkWithAdd.Applied).IsFalse();

            EscrowResizeOutcome shrunk = await coordinator.CoordinatedOnlineResizeAsync(
                cells,
                pool,
                newTotalBudget: 4,
                newProtectedFloor: 2,
                targetCellForDelta: "cell-b",
                unitsToAdd: Array.Empty<string>(),
                ct);
            await Assert.That(shrunk.Applied).IsTrue();
            await Assert.That(shrunk.PolicyRevision).IsEqualTo(2L);

            (EscrowDebitStatus replayAfterResize, EscrowTransferCertificate? certAfterResize) =
                await coordinator.DebitAsync(dsA, pool, tx1, "cell-a", "cell-b", "u3", ct);
            await Assert.That(replayAfterResize).IsEqualTo(EscrowDebitStatus.IdempotentReplay);
            await Assert.That(certAfterResize?.PolicyRevision).IsEqualTo(1L);

            activeUnits = await ReadActiveUnitSetAsync(cells, pool, ct);
            await Assert.That(activeUnits.Count).IsEqualTo(4);

            await RecordAndAssertConservationAsync(expectedTotal: 4, expectedInTransit: 0);

            EscrowResizeOutcome grown = await coordinator.CoordinatedOnlineResizeAsync(
                cells,
                pool,
                newTotalBudget: 5,
                newProtectedFloor: 2,
                targetCellForDelta: "cell-b",
                unitsToAdd: ["u7"],
                ct);
            await Assert.That(grown.Applied).IsTrue();
            await Assert.That(grown.PolicyRevision).IsEqualTo(3L);
            activeUnits.Add("u7");

            await RecordAndAssertConservationAsync(expectedTotal: 5, expectedInTransit: 0);

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsA, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                int released = await WorkflowKernel.EscrowReleaseLocalAsync(tx, pool, holder1, ct);
                await Assert.That(released).IsEqualTo(2);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await RecordAndAssertConservationAsync(expectedTotal: 5, expectedInTransit: 0);

            string? captureDir = Environment.GetEnvironmentVariable("BIFROST_MODEL_CAPTURE");
            if (string.IsNullOrWhiteSpace(captureDir))
            {
                return;
            }

            Directory.CreateDirectory(captureDir);
            string json = JsonSerializer.Serialize(new { kind = "escrow_r14", frames });
            await File.WriteAllTextAsync(Path.Combine(captureDir, "escrow_r14.json"), json, ct);
        }
        finally
        {
            if (dsA is not null)
            {
                await dsA.DisposeAsync();
            }

            if (dsB is not null)
            {
                await dsB.DisposeAsync();
            }

            if (createdA)
            {
                await DropDatabaseAsync(baseConn, dbA);
            }

            if (createdB)
            {
                await DropDatabaseAsync(baseConn, dbB);
            }
        }
    }

    [Test]
    public async Task PeerSpareUnitLendingRespectsProtectedFloorAndReplaysIdempotently(CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        }

        string dbLender = $"bifrost_elnd_{Guid.NewGuid():N}"[..31];
        string dbBorrower = $"bifrost_ebrw_{Guid.NewGuid():N}"[..31];
        bool createdLender = false;
        bool createdBorrower = false;
        NpgsqlDataSource? dsLender = null;
        NpgsqlDataSource? dsBorrower = null;

        try
        {
            await CreateDatabaseAsync(baseConn, dbLender, ct);
            createdLender = true;
            await CreateDatabaseAsync(baseConn, dbBorrower, ct);
            createdBorrower = true;

            dsLender = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(baseConn) { Database = dbLender }.ConnectionString);
            dsBorrower = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(baseConn) { Database = dbBorrower }.ConnectionString);
            const string pool = "auto-escrow-pool";
            byte[] key = System.Security.Cryptography.RandomNumberGenerator.GetBytes(32);
            var coordinator = new CapacityEscrowCoordinator(key);

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsLender, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
                await WorkflowKernel.EscrowSeedPoolAsync(tx, pool, totalBudget: 2, "vip", protectedFloor: 1, ["u1", "u2"], ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsBorrower, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
                await WorkflowKernel.EscrowSeedPoolAsync(tx, pool, totalBudget: 2, "vip", protectedFloor: 1, [], ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            Guid transfer1 = Guid.CreateVersion7();
            byte[] mac1 = coordinator.SignBorrowRequest(transfer1, pool, "cell-b");
            await Assert.That(coordinator.VerifyBorrowRequest(transfer1, pool, "cell-b", mac1)).IsTrue();

            var (firstStatus, firstCert) = await coordinator.TryDebitSpareUnitForPeerAsync(dsLender, pool, transfer1, "cell-a", "cell-b", localReserveFloor: 0, ct);
            await Assert.That(firstStatus).IsEqualTo(EscrowDebitStatus.Debited);
            await Assert.That(firstCert).IsNotNull();

            var (replayStatus, replayCert) = await coordinator.TryDebitSpareUnitForPeerAsync(dsLender, pool, transfer1, "cell-a", "cell-b", localReserveFloor: 0, ct);
            await Assert.That(replayStatus).IsEqualTo(EscrowDebitStatus.IdempotentReplay);
            await Assert.That((replayCert ?? throw new InvalidOperationException("Expected non-null value.")).UnitId).IsEqualTo(TestValue.Required(firstCert).UnitId);

            Guid transfer2 = Guid.CreateVersion7();
            var (floorProtectedStatus, floorProtectedCert) = await coordinator.TryDebitSpareUnitForPeerAsync(dsLender, pool, transfer2, "cell-a", "cell-b", localReserveFloor: 0, ct);
            await Assert.That(floorProtectedStatus).IsEqualTo(EscrowDebitStatus.Unavailable);
            await Assert.That(floorProtectedCert).IsNull();

            await AssertBorrowGroupAsync(dsLender, coordinator, ct);

            EscrowCreditStatus credit = await coordinator.CreditAsync(dsBorrower, firstCert, ct);
            await Assert.That(credit).IsEqualTo(EscrowCreditStatus.Credited);
        }
        finally
        {
            if (dsLender is not null)
            {
                await dsLender.DisposeAsync();
            }

            if (dsBorrower is not null)
            {
                await dsBorrower.DisposeAsync();
            }

            if (createdLender)
            {
                await DropDatabaseAsync(baseConn, dbLender);
            }

            if (createdBorrower)
            {
                await DropDatabaseAsync(baseConn, dbBorrower);
            }
        }
    }

    [Test]
    public async Task OnlineResizeRejectsCrossCellDuplicatesUnknownTargetAndRecoversInterruptedDecision(CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        }

        string dbA = $"bifrost_rsz_a_{Guid.NewGuid():N}"[..31];
        string dbB = $"bifrost_rsz_b_{Guid.NewGuid():N}"[..31];
        bool createdA = false;
        bool createdB = false;
        NpgsqlDataSource? dsA = null;
        NpgsqlDataSource? dsB = null;

        try
        {
            await CreateDatabaseAsync(baseConn, dbA, ct);
            createdA = true;
            await CreateDatabaseAsync(baseConn, dbB, ct);
            createdB = true;

            dsA = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(baseConn) { Database = dbA }.ConnectionString);
            dsB = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(baseConn) { Database = dbB }.ConnectionString);
            var cells = new Dictionary<string, NpgsqlDataSource>(StringComparer.Ordinal)
            {
                ["cell-a"] = dsA,
                ["cell-b"] = dsB,
            };

            const string pool = "resize-guard-pool";
            var coordinator = new CapacityEscrowCoordinator(System.Security.Cryptography.RandomNumberGenerator.GetBytes(32));

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsA, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
                await WorkflowKernel.EscrowSeedPoolAsync(tx, pool, totalBudget: 2, "vip", protectedFloor: 1, ["u1"], ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsB, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
                await WorkflowKernel.EscrowSeedPoolAsync(tx, pool, totalBudget: 2, "vip", protectedFloor: 1, ["u2"], ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            EscrowResizeOutcome dupAcrossCells = await coordinator.CoordinatedOnlineResizeAsync(
                cells,
                pool,
                newTotalBudget: 3,
                newProtectedFloor: 1,
                targetCellForDelta: "cell-a",
                unitsToAdd: ["u2"],
                ct);
            await Assert.That(dupAcrossCells.Applied).IsFalse();

            EscrowResizeOutcome unknownTarget = await coordinator.CoordinatedOnlineResizeAsync(
                cells,
                pool,
                newTotalBudget: 3,
                newProtectedFloor: 1,
                targetCellForDelta: "cell-missing",
                unitsToAdd: ["u3"],
                ct);
            await Assert.That(unknownTarget.Applied).IsFalse();

            HashSet<string> activeBefore = await ReadActiveUnitSetAsync(cells, pool, ct);
            await Assert.That(activeBefore.Count).IsEqualTo(2);

            await using (var connBScope = await WorkflowConnectionScope.OpenAsync(dsB, ct))
            await using (var txB = await connBScope.Connection.BeginTransactionAsync(ct))
            {
                _ = await WorkflowKernel.EscrowTryAcquireFreezeAsync(txB, pool, ct);
                await WorkflowKernel.EscrowUpsertResizeDecisionAsync(
                    txB,
                    pool,
                    new WorkflowKernel.EscrowResizeDecisionRow(2, 3, 1, [], ["u3"]),
                    ct);
                await FencedCommit.CommitOnceAsync(txB, ct);
            }

            await using (var connAScope = await WorkflowConnectionScope.OpenAsync(dsA, ct))
            await using (var txA = await connAScope.Connection.BeginTransactionAsync(ct))
            {
                _ = await WorkflowKernel.EscrowTryAcquireFreezeAsync(txA, pool, ct);
                await WorkflowKernel.EscrowUpsertResizeDecisionAsync(
                    txA,
                    pool,
                    new WorkflowKernel.EscrowResizeDecisionRow(2, 3, 1, [], []),
                    ct);
                await WorkflowKernel.EscrowApplyDecidedResizeCellAsync(txA, pool, "cell-a", 2, ct);
                await FencedCommit.CommitOnceAsync(txA, ct);
            }

            await using (var connBScope = await WorkflowConnectionScope.OpenAsync(dsB, ct))
            await using (var txB = await connBScope.Connection.BeginTransactionAsync(ct))
            {
                IReadOnlyList<string> frozenGrantOnB = await WorkflowKernel.EscrowGrantLocalAsync(txB, pool, "vip", Guid.CreateVersion7(), 1, ct);
                await Assert.That(frozenGrantOnB.Count).IsEqualTo(0);
                await FencedCommit.CommitOnceAsync(txB, ct);
            }

            EscrowResizeOutcome retried = await coordinator.CoordinatedOnlineResizeAsync(
                cells,
                pool,
                newTotalBudget: 3,
                newProtectedFloor: 1,
                targetCellForDelta: "cell-b",
                unitsToAdd: ["u3"],
                ct);
            await Assert.That(retried.Applied).IsTrue();
            await Assert.That(retried.PolicyRevision).IsEqualTo(2L);

            EscrowConservationSnapshot snap = await CapacityEscrowCoordinator.AuditConservationAsync(cells, pool, ["u1", "u2", "u3"], ct);
            await Assert.That(snap.ConservationViolations).IsEqualTo(0);
            await Assert.That(snap.OwnedFree).IsEqualTo(3);

            await using (var connBScope = await WorkflowConnectionScope.OpenAsync(dsB, ct))
            await using (var txB = await connBScope.Connection.BeginTransactionAsync(ct))
            {
                IReadOnlyList<string> unfrozenGrantOnB = await WorkflowKernel.EscrowGrantLocalAsync(txB, pool, "vip", Guid.CreateVersion7(), 2, ct);
                await Assert.That(unfrozenGrantOnB.Count).IsEqualTo(2);
                await FencedCommit.CommitOnceAsync(txB, ct);
            }
        }
        finally
        {
            if (dsA is not null)
            {
                await dsA.DisposeAsync();
            }

            if (dsB is not null)
            {
                await dsB.DisposeAsync();
            }

            if (createdA)
            {
                await DropDatabaseAsync(baseConn, dbA);
            }

            if (createdB)
            {
                await DropDatabaseAsync(baseConn, dbB);
            }
        }
    }

    private static async Task<HashSet<string>> ReadActiveUnitSetAsync(
        IReadOnlyDictionary<string, NpgsqlDataSource> cells,
        string pool,
        CancellationToken ct)
    {
        var set = new HashSet<string>(StringComparer.Ordinal);
        foreach (NpgsqlDataSource ds in cells.Values)
        {
            await using var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct);
            var conn = connScope.Connection;
            await using var cmd = new NpgsqlCommand("SELECT unit_id FROM bifrost_allocation.capacity_unit WHERE pool = $1 AND state IN (0, 1)", conn);
            PgParamBuilder.For(cmd.Parameters).Text(pool);
            await using var r = await cmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                set.Add(r.GetString(0));
            }
        }

        return set;
    }

    private static async Task AssertBorrowGroupAsync(NpgsqlDataSource source, CapacityEscrowCoordinator coordinator, CancellationToken ct)
    {
        const string pool = "borrow-group";
        await using (var scope = await WorkflowConnectionScope.OpenAsync(source, ct))
        await using (var tx = await scope.Connection.BeginTransactionAsync(ct))
        {
            await WorkflowKernel.EscrowSeedPoolAsync(tx, pool, 3, "vip", 1, ["a", "b", "floor"], ct);
            await FencedCommit.CommitOnceAsync(tx, ct);
        }

        int wakes = 0;
        var clock = new GroupCommitLaneTests.ManualTimeProvider();
        await using var lane = new CapacityEscrowTransferLane(
            source, "lender", coordinator, () => Interlocked.Increment(ref wakes), TimeSpan.FromMilliseconds(100), clock);
        var id = Guid.CreateVersion7();
        var pending = new[]
        {
            lane.BorrowAsync(pool, id, "peer", ct).AsTask(),
            lane.BorrowAsync(pool, id, "peer", ct).AsTask(),
            lane.BorrowAsync(pool, id, "other", ct).AsTask(),
            lane.BorrowAsync(pool, Guid.CreateVersion7(), "peer", ct).AsTask(),
            lane.BorrowAsync(pool, Guid.CreateVersion7(), "peer", ct).AsTask(),
        };
        clock.Advance(TimeSpan.FromMilliseconds(100));
        var replies = await Task.WhenAll(pending);
        await Assert.That(lane.BatchCount).IsEqualTo(1L);
        await Assert.That(wakes).IsEqualTo(1);
        await Assert.That(replies[0].Status).IsEqualTo(EscrowDebitStatus.Debited);
        await Assert.That(replies[1].Status).IsEqualTo(EscrowDebitStatus.IdempotentReplay);
        await Assert.That(replies[1].Certificate?.UnitId).IsEqualTo(replies[0].Certificate?.UnitId);
        await Assert.That(replies[2].Status).IsEqualTo(EscrowDebitStatus.Conflict);
        await Assert.That(replies[2].Certificate).IsNull();
        await Assert.That(replies[3].Status).IsEqualTo(EscrowDebitStatus.Debited);
        await Assert.That(replies[4].Status).IsEqualTo(EscrowDebitStatus.Unavailable);
        await using var read = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var command = new NpgsqlCommand(
            """
            SELECT count(*) = 2 AND count(DISTINCT unit_id) = 2 AND count(DISTINCT xmin::text) = 1
            FROM bifrost_allocation.capacity_transfer_outbox WHERE pool = $1
            """, read.Connection);
        PgParamBuilder.For(command.Parameters).Text(pool);
        await Assert.That(await command.ExecuteScalarAsync(ct) is true).IsTrue();
    }

    private static async Task CreateDatabaseAsync(string baseConn, string dbName, CancellationToken ct)
    {
        await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConn, ct);
        var admin = adminScope.Connection;
        await using var cmd = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName), admin);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task DropDatabaseAsync(string baseConn, string dbName)
    {
        await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConn);
        var admin = adminScope.Connection;
        await using var term = new NpgsqlCommand(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            admin);
        PgParamBuilder.For(term.Parameters).Text(dbName);
        await term.ExecuteNonQueryAsync();
        await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(dbName)}", admin);
        await drop.ExecuteNonQueryAsync();
    }
}
