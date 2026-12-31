// =============================================================================
// <copyright file="BatchedSignalIngressAndFoldTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Schema;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Deterministic commit-ratio and atomic-fold guards for PR 3.3 (#770): verifies that concurrent
/// <c>signal-early</c> deliveries coalesce through <see cref="GroupCommitLane{TIn, TOut}"/> into
/// <c>bifrost_server.deliver_signals_batch_v1</c> at <c>&lt; 0.25</c> commits/run at <c>d=64</c>, and
/// that <see cref="WorkflowKernel.KernelSideRecord.ConsumedBufferedSignal"/> marks buffered signals
/// consumed atomically in <c>kernel_side_records_v1</c> with zero wait-park cursor or queue rows.
/// </summary>
public sealed class BatchedSignalIngressAndFoldTests
{
    private const string ConnectionVariable = "BIFROST_ALLOCATION_TEST_CONN";

    [Test]
    [NotInParallel]
    public async Task ConcurrentEarlySignalsCoalesceBelowQuarterCommitPerRunAndFoldAtomically(CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string tenant = "t-sig-" + Guid.NewGuid().ToString("N")[..10];
        string pool = "p-" + tenant;

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        await EnsureStoresAsync(source, ct);

        await using var kernel = new TestSignalKernel(source, pool);
        try
        {
            const int runCount = 64;
            var runs = await SeedRunningRunsAsync(source, tenant, runCount + 1, ct);
            var options = new WorkflowKernel.WaitInputBatchOptions
            {
                Pool = pool,
                WaitForLock = true,
            };

            var warmResult = await kernel.EnqueueSignalIngressAsync(MakeSignal(runs[0], "sig-warm", "approve", "{\"ok\":true}"), options, ct);
            await Assert.That(warmResult.Code).IsEqualTo(WorkflowKernel.WaitInputCode.Buffered);

            long commitsBefore = await ReadDatabaseCommitsAsync(source, ct);
            var tasks = new Task<WorkflowKernel.WaitInputResult>[runCount];
            for (int i = 0; i < runCount; i++)
            {
                tasks[i] = kernel.EnqueueSignalIngressAsync(
                    MakeSignal(runs[i + 1], $"sig-{i:D4}", "approve", $"{{\"n\":{i}}}"),
                    options,
                    ct).AsTask();
            }

            WorkflowKernel.WaitInputResult[] results = await Task.WhenAll(tasks);
            long commitsDelta = await ReadDatabaseCommitsAsync(source, ct) - commitsBefore;
            double commitsPerRun = (double)commitsDelta / runCount;

            for (int i = 0; i < runCount; i++)
            {
                await Assert.That(results[i].Code).IsEqualTo(WorkflowKernel.WaitInputCode.Buffered);
            }

            await Assert.That(commitsPerRun).IsLessThan(0.25).Because(
                $"64 concurrent early signals must commit at < 0.25 commits/run (observed commits={commitsDelta}, ratio={commitsPerRun:F3}, batches={kernel.SignalIngressBatchCount})");

            var duplicate = await kernel.EnqueueSignalIngressAsync(
                MakeSignal(runs[1], "sig-0000", "approve", "{\"n\":0}"),
                options,
                ct);
            await Assert.That(duplicate.Code).IsEqualTo(WorkflowKernel.WaitInputCode.Duplicate);

            WorkflowKernel.BufferedSignal? peeked = await kernel.TryReadNextBufferedSignalAsync(
                runs[1].Key, generation: 1, "approve", payloadSchema: null, ct);
            await Assert.That(peeked).IsNotNull();
            await Assert.That(peeked!.Delivery.Value).IsEqualTo("sig-0000");

            await FoldBufferedSignalViaSideRecordAsync(source, runs[1], "approve", peeked.Delivery.Value, ct);

            WorkflowKernel.BufferedSignal? afterFold = await kernel.TryReadNextBufferedSignalAsync(
                runs[1].Key, generation: 1, "approve", payloadSchema: null, ct);
            await Assert.That(afterFold).IsNull();

            long cursorCount = await CountRowsAsync(source, "SELECT count(*)::bigint FROM bifrost_server.workflow_signal_cursor WHERE tenant = $1", tenant, ct);
            long queueCount = await CountRowsAsync(source, "SELECT count(*)::bigint FROM bifrost_server.workflow_queue WHERE tenant = $1", tenant, ct);
            await Assert.That(cursorCount).IsEqualTo(0L);
            await Assert.That(queueCount).IsEqualTo(0L);
        }
        finally
        {
            await CleanupTenantAsync(source, tenant, ct);
        }
    }

    private static WorkflowKernel.WaitInput MakeSignal(SeededSignalRun run, string dedupId, string signalName, string payloadJson) =>
        WorkflowKernel.WaitInput.Signal(
            run.Key,
            WorkflowKernel.SignalDeliveryId.From(dedupId),
            signalName,
            payloadJson,
            WorkflowKernel.SignalFingerprint.From("sha-" + dedupId),
            expectedGeneration: null);

    private static async Task FoldBufferedSignalViaSideRecordAsync(
        NpgsqlDataSource source,
        SeededSignalRun run,
        string signalName,
        string dedupId,
        CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var tx = await scope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct);
        await WorkflowKernel.WriteSideRecordsInTransactionAsync(
            tx.Transaction,
            run.RunId,
            run.Key.Tenant,
            run.Key.WorkflowName,
            run.Key.WorkflowVersion,
            run.Key.Scope,
            generation: 1,
            previousRevision: 1,
            [WorkflowKernel.KernelSideRecord.ConsumedBufferedSignal(signalName, dedupId)],
            failure: null,
            ct);
        await FencedCommit.CommitAsync(tx, ct);
    }

    private static async Task EnsureStoresAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using (var tx = await connScope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct))
        {
            await new PostgresAllocator().InitializeAsync(tx.Transaction, ct);
            await FencedCommit.CommitAsync(tx, ct);
        }

        await using var wfTx = await connScope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct);
        await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), wfTx.Transaction, ct);
        await FencedCommit.CommitAsync(wfTx, ct);
    }

    private static async Task<SeededSignalRun[]> SeedRunningRunsAsync(
        NpgsqlDataSource source,
        string tenant,
        int count,
        CancellationToken ct)
    {
        var runs = new SeededSignalRun[count];
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var tx = await scope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct);
        for (int i = 0; i < count; i++)
        {
            Guid runId = Guid.CreateVersion7();
            string wfScope = $"sig-run-{i:D4}";
            await InsertGenerationAndRunAsync(scope.Connection, tx.Transaction, runId, tenant, wfScope, ct);
            runs[i] = new SeededSignalRun(runId, WorkflowKernel.RunKey.From(tenant, "sig-flow", 1, wfScope));
        }

        await FencedCommit.CommitAsync(tx, ct);
        return runs;
    }

    private static async Task InsertGenerationAndRunAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid runId,
        string tenant,
        string wfScope,
        CancellationToken ct)
    {
        await using var genCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES ($1, $2, 1)
            ON CONFLICT (tenant, scope) DO UPDATE SET generation = 1
            """,
            conn,
            tx);
        PgParamBuilder.For(genCmd.Parameters).Text(tenant).Text(wfScope);
        await genCmd.ExecuteNonQueryAsync(ct);

        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_run
                (run_id, tenant, workflow_name, workflow_version, scope, deployment_id, graph_digest,
                 generation, revision, status, current_node, current_effect_scope,
                 service_schema, started_at, updated_at)
            VALUES ($1, $2, 'sig-flow', 1, $3, 'dep-sig', 'digest-sig',
                    1, 1, 'Running', 'step-1', 'eff',
                    'sig_test', clock_timestamp(), clock_timestamp())
            """,
            conn,
            tx);
        PgParamBuilder.For(cmd.Parameters).Uuid(runId).Text(tenant).Text(wfScope);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> ReadDatabaseCommitsAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var cmd = new NpgsqlCommand(
            "SELECT xact_commit::bigint FROM pg_stat_database WHERE datname = current_database()",
            scope.Connection);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
    }

    private static async Task<long> CountRowsAsync(NpgsqlDataSource source, string sql, string tenant, CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var cmd = new NpgsqlCommand(sql, scope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(tenant);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
    }

    private static async Task CleanupTenantAsync(NpgsqlDataSource source, string tenant, CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await ExecDeleteAsync(scope.Connection, "DELETE FROM bifrost_server.workflow_signal WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, "DELETE FROM bifrost_server.workflow_run WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, "DELETE FROM bifrost_allocation.generation WHERE tenant = $1", tenant, ct);
    }

    private static async Task ExecDeleteAsync(NpgsqlConnection conn, string sql, string tenant, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        PgParamBuilder.For(cmd.Parameters).Text(tenant);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private sealed record SeededSignalRun(Guid RunId, WorkflowKernel.RunKey Key);

    private sealed class TestSignalKernel : WorkflowKernel, IAsyncDisposable
    {
        private readonly NpgsqlDataSource dataSource;
        private readonly string defaultPool;
        private readonly GroupCommitLane<SignalIngressBatchItem, WaitInputResult> signalIngressLane;

        internal TestSignalKernel(NpgsqlDataSource dataSource, string defaultPool)
        {
            this.dataSource = dataSource;
            this.defaultPool = defaultPool;
            this.signalIngressLane = this.CreateSignalIngressLane();
        }

        protected override GroupCommitLane<SignalIngressBatchItem, WaitInputResult> SignalIngressLane => this.signalIngressLane;

        protected override NpgsqlDataSource DataSource => this.dataSource;

        protected override string DefaultPool => this.defaultPool;

        protected override string ServiceSchema => "sig_test";

        protected override bool PrefixGenerationScope => false;

        protected override TimeSpan StepLeaseDuration => TimeSpan.FromMinutes(5);

        protected override string SerializeCarrierStubPayload(string workflowName, int workflowVersion) => "{}";

        public ValueTask DisposeAsync() => this.signalIngressLane.DisposeAsync();
    }
}
