// =============================================================================
// <copyright file="CapacityEscrowTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Durable.Workflow.Kernel;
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
        await CreateDatabaseAsync(baseConn, dbA, ct);
        await CreateDatabaseAsync(baseConn, dbB, ct);

        var dsA = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(baseConn) { Database = dbA }.ConnectionString);
        var dsB = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(baseConn) { Database = dbB }.ConnectionString);

        try
        {
            foreach (NpgsqlDataSource ds in new[] { dsA, dsB })
            {
                await using var conn = await ds.OpenConnectionAsync(ct);
                await using var tx = await conn.BeginTransactionAsync(ct);
                await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
                await tx.CommitAsync(ct);
            }

            const string pool = "escrow-pool";
            const string protectedTenant = "gold-tenant";
            var cells = new Dictionary<string, NpgsqlDataSource>(StringComparer.Ordinal)
            {
                ["cell-a"] = dsA,
                ["cell-b"] = dsB,
            };

            var activeUnits = new HashSet<string>(StringComparer.Ordinal) { "u1", "u2", "u3", "u4", "u5", "u6" };
            await using (var conn = await dsA.OpenConnectionAsync(ct))
            await using (var tx = await conn.BeginTransactionAsync(ct))
            {
                await WorkflowKernel.EscrowSeedPoolAsync(tx, pool, totalBudget: 6, protectedTenant, protectedFloor: 2, ["u1", "u2", "u3", "u4"], ct);
                await tx.CommitAsync(ct);
            }

            await using (var conn = await dsB.OpenConnectionAsync(ct))
            await using (var tx = await conn.BeginTransactionAsync(ct))
            {
                await WorkflowKernel.EscrowSeedPoolAsync(tx, pool, totalBudget: 6, protectedTenant, protectedFloor: 2, ["u5", "u6"], ct);
                await tx.CommitAsync(ct);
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
            await using (var conn = await dsA.OpenConnectionAsync(ct))
            await using (var tx = await conn.BeginTransactionAsync(ct))
            {
                IReadOnlyList<string> granted = await WorkflowKernel.EscrowGrantLocalAsync(tx, pool, "bronze-tenant", holder1, 2, ct);
                await Assert.That(granted.Count).IsEqualTo(2);
                IReadOnlyList<string> denied = await WorkflowKernel.EscrowGrantLocalAsync(tx, pool, "bronze-tenant", holder2, 1, ct);
                await Assert.That(denied.Count).IsEqualTo(0);
                await tx.CommitAsync(ct);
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

            byte[] badMac = (byte[])cert1!.AuthMac.Clone();
            badMac[0] ^= 0xFF;
            EscrowCreditStatus tampered = await coordinator.CreditAsync(dsB, cert1 with { AuthMac = badMac }, ct);
            await Assert.That(tampered).IsEqualTo(EscrowCreditStatus.Conflict);

            await using (var conn = await dsB.OpenConnectionAsync(ct))
            await using (var tx = await conn.BeginTransactionAsync(ct))
            {
                await WorkflowKernel.EscrowSetFreezeAsync(tx, pool, frozen: true, ct);
                await tx.CommitAsync(ct);
            }

            EscrowCreditStatus credit1 = await coordinator.CreditAsync(dsB, cert1, ct);
            EscrowCreditStatus creditDup = await coordinator.CreditAsync(dsB, cert1, ct);
            await Assert.That(credit1).IsEqualTo(EscrowCreditStatus.Credited);
            await Assert.That(creditDup).IsEqualTo(EscrowCreditStatus.IdempotentReplay);

            int drained = await coordinator.DrainOutboxAsync(dsA, cells, pool, ct);
            await Assert.That(drained).IsEqualTo(1);

            await using (var conn = await dsB.OpenConnectionAsync(ct))
            await using (var tx = await conn.BeginTransactionAsync(ct))
            {
                await WorkflowKernel.EscrowSetFreezeAsync(tx, pool, frozen: false, ct);
                await tx.CommitAsync(ct);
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

            await using (var conn = await dsA.OpenConnectionAsync(ct))
            await using (var tx = await conn.BeginTransactionAsync(ct))
            {
                int released = await WorkflowKernel.EscrowReleaseLocalAsync(tx, pool, holder1, ct);
                await Assert.That(released).IsEqualTo(2);
                await tx.CommitAsync(ct);
            }

            await RecordAndAssertConservationAsync(expectedTotal: 5, expectedInTransit: 0);

            string? captureDir = Environment.GetEnvironmentVariable("BIFROST_MODEL_CAPTURE");
            if (!string.IsNullOrWhiteSpace(captureDir))
            {
                Directory.CreateDirectory(captureDir);
                string json = JsonSerializer.Serialize(new { kind = "escrow_r14", frames });
                await File.WriteAllTextAsync(Path.Combine(captureDir, "escrow_r14.json"), json, ct);
            }
        }
        finally
        {
            await dsA.DisposeAsync();
            await dsB.DisposeAsync();
            await DropDatabaseAsync(baseConn, dbA);
            await DropDatabaseAsync(baseConn, dbB);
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
            await using var conn = await ds.OpenConnectionAsync(ct);
            await using var cmd = new NpgsqlCommand("SELECT unit_id FROM bifrost_allocation.capacity_unit WHERE pool = $1 AND state IN (0, 1)", conn);
            cmd.Parameters.AddWithValue(pool);
            await using var r = await cmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                set.Add(r.GetString(0));
            }
        }

        return set;
    }

    private static async Task CreateDatabaseAsync(string baseConn, string dbName, CancellationToken ct)
    {
        await using var admin = new NpgsqlConnection(baseConn);
        await admin.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand($"CREATE DATABASE \"{dbName}\"", admin);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task DropDatabaseAsync(string baseConn, string dbName)
    {
        await using var admin = new NpgsqlConnection(baseConn);
        await admin.OpenAsync();
        await using var term = new NpgsqlCommand(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            admin);
        term.Parameters.AddWithValue(dbName);
        await term.ExecuteNonQueryAsync();
        await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{dbName}\"", admin);
        await drop.ExecuteNonQueryAsync();
    }
}
