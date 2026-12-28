// =============================================================================
// <copyright file="AdaptiveLaneAndRecoveryServiceTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Schema;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Local PostgreSQL acceptance tests for Issue #652 Item 5 (adaptive lane filling + durable batch recovery)
/// and Item 4 (recovery service guarantee under sustained ordinary load + host takeover).
/// </summary>
public sealed class AdaptiveLaneAndRecoveryServiceTests
{
    private static async Task<(NpgsqlDataSource DataSource, string DatabaseName, string AdminConnectionString)> CreateIsolatedWorkflowDatabaseAsync(CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        }

        var adminBuilder = new NpgsqlConnectionStringBuilder(baseConn);
        string dbName = $"bifrost_lane_{Guid.NewGuid():N}"[..31];
        await using (var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(adminBuilder.ConnectionString, ct))
        {
            var admin = adminScope.Connection;
            await using var create = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName), admin);
            await create.ExecuteNonQueryAsync(ct);
        }

        var testBuilder = new NpgsqlConnectionStringBuilder(baseConn) { Database = dbName };
        var ds = BifrostNpgsqlDataSourceDefaults.CreatePooled(testBuilder.ConnectionString);
        try
        {
            await using var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct);
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync(ct);
            await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
            await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), tx, ct);
            await FencedCommit.CommitOnceAsync(tx, ct);
            return (ds, dbName, adminBuilder.ConnectionString);
        }
        catch
        {
            await DropDatabaseAsync(ds, dbName, adminBuilder.ConnectionString);
            throw;
        }
    }

    private static async Task DropDatabaseAsync(NpgsqlDataSource ds, string dbName, string adminConn)
    {
        await ds.DisposeAsync();
        await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(adminConn);
        var admin = adminScope.Connection;
        await using var terminate = new NpgsqlCommand(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            admin);
        PgParamBuilder.For(terminate.Parameters).Text(dbName);
        await terminate.ExecuteNonQueryAsync();
        await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(dbName)}", admin);
        await drop.ExecuteNonQueryAsync();
    }

    [Test]
    public async Task AdaptiveFillingProbesAllBoundariesAndReconcilesAmbiguousCommitsAtomically(CancellationToken ct)
    {
        var policy = new AdaptiveLanePolicy(
            HardCap: 128,
            LowTarget: 4,
            QuietMicroseconds: 50,
            HorizonMicroseconds: 1000,
            OrdinaryAgeCutoffMicroseconds: 600,
            RecoveryAgeCutoffMicroseconds: 200,
            TotalAdmissionCapacity: 256,
            RecoveryAdmissionReserve: 32,
            RecoverySelectionFloor: 8).Validated();

        int[] prevCounts = [0, 1, 2, 3, 4, 32, 64, 65, 128, 500];
        int[] expectedTargets = [4, 4, 4, 6, 8, 64, 128, 128, 128, 128];
        for (int i = 0; i < prevCounts.Length; i++)
        {
            await Assert.That(policy.ComputeTarget(prevCounts[i])).IsEqualTo(expectedTargets[i]);
        }

        const int previous = 8;
        var boundaryCases = new (AdaptiveLaneSample Sample, bool ExpectedWait)[]
        {
            (new AdaptiveLaneSample(15, 10, 10, 10, 10), true),
            (new AdaptiveLaneSample(16, 10, 10, 10, 10), false),
            (new AdaptiveLaneSample(17, 10, 10, 10, 10), false),
            (new AdaptiveLaneSample(2, 999, 0, 100, 50), true),
            (new AdaptiveLaneSample(2, 1000, 0, 100, 50), false),
            (new AdaptiveLaneSample(2, 1001, 0, 100, 50), false),
            (new AdaptiveLaneSample(2, 49, 49, 49, 49), true),
            (new AdaptiveLaneSample(2, 50, 50, 50, 50), false),
            (new AdaptiveLaneSample(2, 51, 51, 51, 51), false),
            (new AdaptiveLaneSample(2, 100, 0, 599, 10), true),
            (new AdaptiveLaneSample(2, 100, 0, 600, 10), false),
            (new AdaptiveLaneSample(2, 100, 0, 601, 10), false),
            (new AdaptiveLaneSample(2, 100, 0, 100, 199), true),
            (new AdaptiveLaneSample(2, 100, 0, 100, 200), false),
            (new AdaptiveLaneSample(2, 100, 0, 100, 201), false),
        };

        var capturedFrames = new List<int[]>();
        foreach (var (sample, expectedWait) in boundaryCases)
        {
            bool actualWait = policy.ShouldWait(previous, sample);
            await Assert.That(actualWait).IsEqualTo(expectedWait);
            capturedFrames.Add(
            [
                sample.Depth,
                (int)sample.ElapsedMicroseconds,
                (int)sample.QuietMicroseconds,
                (int)sample.OrdinaryHeadAgeMicroseconds,
                (int)sample.RecoveryHeadAgeMicroseconds,
                actualWait ? 0 : 1,
            ]);
        }

        var (ds, dbName, adminConn) = await CreateIsolatedWorkflowDatabaseAsync(ct);
        try
        {
            var committer = new DurableLaneBatchCommitter(ds);
            const string pool = "adaptive-lane-pool";
            var op1 = new DurableLaneOperation(Guid.CreateVersion7(), 1, DurableLaneOperation.ComputeInputDigest("{\"k\":1}"), LaneWorkClass.Ordinary, "tenant-a", "{\"ok\":1}");
            var op2 = new DurableLaneOperation(Guid.CreateVersion7(), 1, DurableLaneOperation.ComputeInputDigest("{\"k\":2}"), LaneWorkClass.Ordinary, "tenant-b", "{\"ok\":2}");

            bool simulatedCrashThrown = false;
            try
            {
                await CheckAdaptiveLaneCommitsAsync(pool, ct, committer, op1, op2);
            }
            catch (IOException)
            {
                simulatedCrashThrown = true;
            }

            await Assert.That(simulatedCrashThrown).IsTrue();

            var reconciled = await committer.ReconcileAndRetryAsync(pool, [op1, op2], nextOrdinaryCursor: "tenant-c", cancellationToken: ct);
            await Assert.That(reconciled.Count).IsEqualTo(2);
            await Assert.That(reconciled[0].Status).IsEqualTo(LaneReceiptStatus.Replayed);
            await Assert.That(reconciled[1].Status).IsEqualTo(LaneReceiptStatus.Replayed);
            await Assert.That(reconciled[0].LaneVersion).IsEqualTo(1L);
            await Assert.That(reconciled[1].LaneVersion).IsEqualTo(1L);
            await Assert.That(reconciled[0].OrdinaryCursor).IsEqualTo("tenant-b");

            var recOp = new DurableLaneOperation(Guid.CreateVersion7(), 1, DurableLaneOperation.ComputeInputDigest("{\"recover\":1}"), LaneWorkClass.Recovery, null, "{\"recovered\":true}");
            var recOutcomes = await committer.CommitBatchAsync(pool, expectedLaneVersion: 1, [recOp], nextOrdinaryCursor: "tenant-should-not-overwrite", cancellationToken: ct);
            await Assert.That(recOutcomes[0].Status).IsEqualTo(LaneReceiptStatus.Applied);
            await Assert.That(recOutcomes[0].LaneVersion).IsEqualTo(2L);
            await Assert.That(recOutcomes[0].OrdinaryCursor).IsEqualTo("tenant-b");

            var conflicting = op1 with { InputDigest = DurableLaneOperation.ComputeInputDigest("{\"k\":999}") };
            var conflictOutcomes = await committer.ReconcileAndRetryAsync(pool, [conflicting], nextOrdinaryCursor: "tenant-z", cancellationToken: ct);
            await Assert.That(conflictOutcomes[0].Status).IsEqualTo(LaneReceiptStatus.DigestConflict);

            var freshOp = new DurableLaneOperation(Guid.CreateVersion7(), 1, DurableLaneOperation.ComputeInputDigest("{\"k\":3}"), LaneWorkClass.Ordinary, "tenant-c", "{\"ok\":3}");
            var staleOutcomes = await committer.CommitBatchAsync(pool, expectedLaneVersion: 1, [freshOp], nextOrdinaryCursor: "tenant-c", cancellationToken: ct);
            await Assert.That(staleOutcomes[0].Status).IsEqualTo(LaneReceiptStatus.StaleLaneVersion);

            var finalState = await committer.ReadLaneStateAsync(pool, ct);
            await Assert.That(finalState.LaneVersion).IsEqualTo(2L);
            await Assert.That(finalState.OrdinaryCursor).IsEqualTo("tenant-b");

            await using var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct);
            var conn = connScope.Connection;
            await using var countCmd = new NpgsqlCommand("SELECT count(*) FROM bifrost_server.workflow_lane_receipt WHERE pool = $1", conn);
            PgParamBuilder.For(countCmd.Parameters).Text(pool);
            long receiptCount = (long)(await countCmd.ExecuteScalarAsync(ct))!;
            await Assert.That(receiptCount).IsEqualTo(3L);

            if (Environment.GetEnvironmentVariable("BIFROST_MODEL_CAPTURE") is not { Length: > 0 } captureDir)
            {
                return;
            }

            capturedFrames.Add([expectedTargets[0], expectedTargets[3], expectedTargets[4], expectedTargets[5], expectedTargets[6], (int)finalState.LaneVersion]);
            await File.WriteAllTextAsync(
                Path.Combine(captureDir, "adaptive_r14.json"),
                JsonSerializer.Serialize(capturedFrames) + "\n",
                ct);
        }
        finally
        {
            await DropDatabaseAsync(ds, dbName, adminConn);
        }

        static async ValueTask CheckAdaptiveLaneCommitsAsync(
            string pool,
            CancellationToken ct,
            DurableLaneBatchCommitter committer,
            DurableLaneOperation op1,
            DurableLaneOperation op2)
        {
            _ = await committer.CommitBatchAsync(
                pool,
                expectedLaneVersion: 0,
                [op1, op2],
                nextOrdinaryCursor: "tenant-b",
                afterCommitBeforeAck: () => throw new IOException("Simulated crash after commit before acknowledgement"),
                cancellationToken: ct);
        }
    }

    [Test]
    public async Task RecoveryFloorGuaranteesBoundedServiceUnderSustainedOrdinarySaturationAndTakeover(CancellationToken ct)
    {
        var policy = new AdaptiveLanePolicy(
            HardCap: 10,
            LowTarget: 2,
            QuietMicroseconds: 50,
            HorizonMicroseconds: 1000,
            OrdinaryAgeCutoffMicroseconds: 1000,
            RecoveryAgeCutoffMicroseconds: 200,
            TotalAdmissionCapacity: 64,
            RecoveryAdmissionReserve: 24,
            RecoverySelectionFloor: 3).Validated();

        var (ds, dbName, adminConn) = await CreateIsolatedWorkflowDatabaseAsync(ct);
        try
        {
            await TryAdmitAsync(ct, policy, ds);
        }
        finally
        {
            await DropDatabaseAsync(ds, dbName, adminConn);
        }

        static async ValueTask TryAdmitAsync(CancellationToken ct, AdaptiveLanePolicy policy, NpgsqlDataSource ds)
        {
            var committer = new DurableLaneBatchCommitter(ds);
            const string pool = "recovery-floor-pool";

            var queueHost1 = new AdaptiveLaneAdmissionQueue<(Guid OpId, string Label, string? Tenant)>(policy);
            int ordinarySeq = 0;
            for (int i = 0; i < 50; i++)
            {
                bool admitted = queueHost1.TryAdmit(LaneWorkClass.Ordinary, (Guid.CreateVersion7(), $"ord-{++ordinarySeq}", $"t-{i % 3}"), nowMicroseconds: i);
                if (i < 40)
                {
                    await Assert.That(admitted).IsTrue();
                }
                else
                {
                    await Assert.That(admitted).IsFalse();
                }
            }

            var repairIds = new List<Guid>(10);
            for (int k = 0; k < 10; k++)
            {
                Guid id = Guid.CreateVersion7();
                repairIds.Add(id);
                await Assert.That(queueHost1.TryAdmit(LaneWorkClass.Recovery, (id, $"repair-{k}", null), nowMicroseconds: 100 + k)).IsTrue();
            }

            int qualifyingDrains = 0;
            int ordinaryServed = 0;
            var repairDrainObserved = new Dictionary<Guid, int>();
            var servedRepairOrder = new List<Guid>();
            var captureRows = new List<int[]>();
            var activeQueue = queueHost1;

            while (repairDrainObserved.Count < repairIds.Count)
            {
                while (activeQueue.TryAdmit(LaneWorkClass.Ordinary, (Guid.CreateVersion7(), $"ord-{++ordinarySeq}", $"t-{ordinarySeq % 3}"), nowMicroseconds: 200 + ordinarySeq))
                {
                }

                if (qualifyingDrains == 2 && ReferenceEquals(activeQueue, queueHost1))
                {
                    var busyProbe = new DurableLaneOperation(Guid.CreateVersion7(), 1, DurableLaneOperation.ComputeInputDigest("busy"), LaneWorkClass.Recovery, null, "{}");
                    var stale = await committer.CommitBatchAsync(pool, expectedLaneVersion: 0, [busyProbe], nextOrdinaryCursor: "ignored", cancellationToken: ct);
                    await Assert.That(stale[0].Status).IsEqualTo(LaneReceiptStatus.StaleLaneVersion);

                    var queueHost2 = new AdaptiveLaneAdmissionQueue<(Guid OpId, string Label, string? Tenant)>(policy);
                    var (remOrd, remRec) = activeQueue.TakeBatch(batchCap: 100);
                    activeQueue.ConfirmDrained(remOrd.Count, remRec.Count);
                    ProcessRemOrd(queueHost2, remOrd);

                    ProcessRemRec(queueHost2, remRec);

                    activeQueue = queueHost2;
                }

                var (ordBatch, recBatch) = activeQueue.TakeBatch();
                var ops = new List<DurableLaneOperation>(ordBatch.Count + recBatch.Count);
                string? nextCursor = null;
                foreach (var o in ordBatch)
                {
                    ops.Add(new DurableLaneOperation(o.OpId, 1, DurableLaneOperation.ComputeInputDigest(o.Label), LaneWorkClass.Ordinary, o.Tenant, "{}"));
                    nextCursor = o.Tenant;
                }

                foreach (var r in recBatch)
                {
                    ops.Add(new DurableLaneOperation(r.OpId, 1, DurableLaneOperation.ComputeInputDigest(r.Label), LaneWorkClass.Recovery, null, "{}"));
                }

                var laneState = await committer.ReadLaneStateAsync(pool, ct);
                var committed = await committer.CommitBatchAsync(pool, laneState.LaneVersion, ops, nextCursor, cancellationToken: ct);
                await Assert.That(committed.All(x => x.Status == LaneReceiptStatus.Applied)).IsTrue();
                activeQueue.ConfirmDrained(ordBatch.Count, recBatch.Count);

                qualifyingDrains++;
                ordinaryServed += ordBatch.Count;
                foreach (var r in recBatch)
                {
                    servedRepairOrder.Add(r.OpId);
                    repairDrainObserved[r.OpId] = qualifyingDrains;
                }

                captureRows.Add([qualifyingDrains, ordBatch.Count, recBatch.Count, repairIds.Count - repairDrainObserved.Count]);
            }

            await Assert.That(servedRepairOrder).IsEquivalentTo(repairIds);
            for (int k = 0; k < repairIds.Count; k++)
            {
                int observedDrain = repairDrainObserved[repairIds[k]];
                int maxAllowedDrain = policy.MaxQualifyingDrainsForRecovery(k);
                await Assert.That(observedDrain).IsLessThanOrEqualTo(maxAllowedDrain);
            }

            await Assert.That(ordinaryServed).IsGreaterThanOrEqualTo(28);

            var stateBeforeRecoveryOnly = await committer.ReadLaneStateAsync(pool, ct);
            var recoveryOnlyQueue = new AdaptiveLaneAdmissionQueue<(Guid OpId, string Label)>(policy);
            for (int i = 0; i < 10; i++)
            {
                await Assert.That(recoveryOnlyQueue.TryAdmit(LaneWorkClass.Recovery, (Guid.CreateVersion7(), $"rec-only-{i}"), nowMicroseconds: 900 + i)).IsTrue();
            }

            var (ordEmpty, recFull) = recoveryOnlyQueue.TakeBatch();
            await Assert.That(ordEmpty.Count).IsEqualTo(0);
            await Assert.That(recFull.Count).IsEqualTo(10);
            var recOnlyOps = recFull.Select(r => new DurableLaneOperation(r.OpId, 1, DurableLaneOperation.ComputeInputDigest(r.Label), LaneWorkClass.Recovery, null, "{}")).ToList();
            var recOnlyRes = await committer.CommitBatchAsync(pool, stateBeforeRecoveryOnly.LaneVersion, recOnlyOps, nextOrdinaryCursor: "must-not-change", cancellationToken: ct);
            await Assert.That(recOnlyRes[0].OrdinaryCursor).IsEqualTo(stateBeforeRecoveryOnly.OrdinaryCursor);
            recoveryOnlyQueue.ConfirmDrained(0, recFull.Count);

            if (Environment.GetEnvironmentVariable("BIFROST_MODEL_CAPTURE") is { Length: > 0 } captureDir)
            {
                await File.WriteAllTextAsync(
                    Path.Combine(captureDir, "recovery_floor_r14.json"),
                    JsonSerializer.Serialize(captureRows) + "\n",
                    ct);
            }

            static void ProcessRemOrd(
                AdaptiveLaneAdmissionQueue<(Guid OpId, string Label, string? Tenant)> queueHost2,
                List<(Guid OpId, string Label, string? Tenant)> remOrd)
            {
                foreach (var o in remOrd)
                {
                    _ = queueHost2.TryAdmit(LaneWorkClass.Ordinary, o, nowMicroseconds: 500);
                }
            }

            static void ProcessRemRec(
                AdaptiveLaneAdmissionQueue<(Guid OpId, string Label, string? Tenant)> queueHost2,
                List<(Guid OpId, string Label, string? Tenant)> remRec)
            {
                foreach (var r in remRec)
                {
                    _ = queueHost2.TryAdmit(LaneWorkClass.Recovery, r, nowMicroseconds: 500);
                }
            }
        }
    }

    [Test]
    public async Task KernelInstanceHydratesAndReconcilesDurableLaneStateAndCursor(CancellationToken ct)
    {
        var (ds, dbName, adminConn) = await CreateIsolatedWorkflowDatabaseAsync(ct);
        try
        {
            const string pool = "kernel-lane-pool";
            var kernelA = new MinimalLaneKernel(ds, pool);
            var kernelB = new MinimalLaneKernel(ds, pool);

            var op1 = new DurableLaneOperation(
                Guid.CreateVersion7(),
                1,
                DurableLaneOperation.ComputeInputDigest("start-1"),
                LaneWorkClass.Ordinary,
                "tenant-alpha",
                "{\"ok\":true}");
            var first = await kernelA.CommitDurableLaneOperationsAsync([op1], nextOrdinaryCursor: "tenant-alpha", ct);
            await Assert.That(first[0].Status).IsEqualTo(LaneReceiptStatus.Applied);
            await Assert.That(kernelA.ObservedLaneVersion).IsEqualTo(1L);
            await Assert.That(kernelA.OrdinaryTenantCursor).IsEqualTo("tenant-alpha");

            var op2 = new DurableLaneOperation(
                Guid.CreateVersion7(),
                1,
                DurableLaneOperation.ComputeInputDigest("start-2"),
                LaneWorkClass.Ordinary,
                "tenant-beta",
                "{\"ok\":true}");
            var second = await kernelB.CommitDurableLaneOperationsAsync([op2], nextOrdinaryCursor: "tenant-beta", ct);
            await Assert.That(second[0].Status).IsEqualTo(LaneReceiptStatus.Applied);
            await Assert.That(kernelB.ObservedLaneVersion).IsEqualTo(2L);
            await Assert.That(kernelB.OrdinaryTenantCursor).IsEqualTo("tenant-beta");

            var recOp = new DurableLaneOperation(
                Guid.CreateVersion7(),
                1,
                DurableLaneOperation.ComputeInputDigest("rec-1"),
                LaneWorkClass.Recovery,
                null,
                "{\"recovered\":true}");
            var recovery = await kernelB.CommitDurableLaneOperationsAsync([recOp], nextOrdinaryCursor: "tenant-zeta", ct);
            await Assert.That(recovery[0].Status).IsEqualTo(LaneReceiptStatus.Applied);
            await Assert.That(kernelB.ObservedLaneVersion).IsEqualTo(3L);
            await Assert.That(kernelB.OrdinaryTenantCursor).IsEqualTo("tenant-beta");

            var kernelC = new MinimalLaneKernel(ds, pool);
            var hydrated = await kernelC.HydrateLaneStateAsync(ct);
            await Assert.That(hydrated.LaneVersion).IsEqualTo(3L);
            await Assert.That(hydrated.OrdinaryCursor).IsEqualTo("tenant-beta");
            await Assert.That(kernelC.ObservedLaneVersion).IsEqualTo(3L);
            await Assert.That(kernelC.OrdinaryTenantCursor).IsEqualTo("tenant-beta");
        }
        finally
        {
            await DropDatabaseAsync(ds, dbName, adminConn);
        }
    }

    private sealed class MinimalLaneKernel(NpgsqlDataSource dataSource, string pool) : WorkflowKernel
    {
        protected override NpgsqlDataSource DataSource => dataSource;

        protected override string DefaultPool => pool;

        protected override TimeSpan StepLeaseDuration => TimeSpan.FromSeconds(10);

        protected override string SerializeCarrierStubPayload(string workflowName, int workflowVersion) => "{}";
    }
}
