// =============================================================================
// <copyright file="BatchedRetryLaneTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Integration and WAL-sync guards for PR 3.2 (#770): verifies that zero-delay retries coalesce
/// through <see cref="GroupCommitLane{TIn, TOut}"/> into <c>bifrost_server.rotate_step_leases_batch_v1</c>,
/// preserve exact <c>workflow_attempt_event</c> census and lease fencing, and keep 10%-retry
/// transaction commits within 1.25x of a 0%-retry baseline.
/// </summary>
public sealed class BatchedRetryLaneTests
{
    private const string ConnectionVariable = "BIFROST_ALLOCATION_TEST_CONN";

    [Test]
    [NotInParallel]
    public async Task ConcurrentZeroDelayRetriesCoalescePreserveAttemptCensusAndFenceStaleLeases(CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string tenant = "t-retry-" + Guid.NewGuid().ToString("N")[..10];
        string pool = "p-" + tenant;

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        await EnsureStoresAsync(source, ct);

        await using var kernel = new TestRetryKernel(source, pool);
        try
        {
            const int runCount = 64;
            var seeded = await SeedRunningKernelRunsAsync(source, tenant, runCount, ct);

            var round1Tasks = new Task<AllocationLease?>[runCount + 8];
            for (int i = 0; i < runCount; i++)
            {
                round1Tasks[i] = kernel.TryRotateKernelLeaseForRetryAsync(seeded[i].Grant, seeded[i].Lease, seeded[i].Run, ct).AsTask();
            }

            for (int j = 0; j < 8; j++)
            {
                var staleLease = seeded[j].Lease with { LeaseId = Guid.CreateVersion7() };
                round1Tasks[runCount + j] = kernel.TryRotateKernelLeaseForRetryAsync(seeded[j].Grant, staleLease, seeded[j].Run, ct).AsTask();
            }

            AllocationLease?[] round1 = await Task.WhenAll(round1Tasks);
            for (int i = 0; i < runCount; i++)
            {
                await Assert.That(round1[i]).IsNotNull();
                await Assert.That(round1[i]!.LeaseId).IsNotEqualTo(seeded[i].Lease.LeaseId);
            }

            for (int j = 0; j < 8; j++)
            {
                await Assert.That(round1[runCount + j]).IsNull();
            }

            var round2Tasks = new Task<AllocationLease?>[runCount];
            for (int i = 0; i < runCount; i++)
            {
                round2Tasks[i] = kernel.TryRotateKernelLeaseForRetryAsync(seeded[i].Grant, round1[i]!, seeded[i].Run, ct).AsTask();
            }

            AllocationLease?[] round2 = await Task.WhenAll(round2Tasks);
            for (int i = 0; i < runCount; i++)
            {
                await Assert.That(round2[i]).IsNotNull();
                await Assert.That(round2[i]!.LeaseId).IsNotEqualTo(round1[i]!.LeaseId);
            }

            await Assert.That(kernel.RetryRotationSubmittedCount).IsEqualTo((long)(runCount * 2 + 8));
            await Assert.That(kernel.RetryRotationBatchCount).IsLessThanOrEqualTo(16L);

            long attemptRows = await CountAttemptEventsAsync(source, tenant, ct);
            long runsAtAttemptTwo = await CountRunsAtAttemptAsync(source, tenant, expectedAttempt: 2, ct);
            await Assert.That(runsAtAttemptTwo).IsEqualTo((long)runCount);
            await Assert.That(attemptRows).IsEqualTo((long)(runCount * 3));
        }
        finally
        {
            await CleanupTenantAsync(source, tenant, ct);
        }
    }

    [Test]
    [NotInParallel]
    public async Task TenPercentZeroDelayRetriesStayWithinOnePointTwoFiveXCommitsOfZeroPercentBaseline(CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string tenant = "t-walsync-" + Guid.NewGuid().ToString("N")[..10];
        string pool = "p-" + tenant;

        await using var commits = await PostgresCommitCounter.CreateAsync(
            baseConn, "coordinator-all-stores-v1", WorkflowTransactionTests.OwnedDatabase.InstallCoreStoresAsync, ct);
        var source = commits.Source;
        await DisableAutovacuumAsync(source, ct);

        await using var kernel = new TestRetryKernel(source, pool);
        try
        {
            const int runCount = 64;
            const int retryRuns = 7;
            var seeded = await SeedRunningKernelRunsAsync(source, tenant, runCount, ct);

            await WarmUpRetryLaneAsync(kernel, seeded[0], ct);
            var seededMeasure = await SeedRunningKernelRunsAsync(source, tenant + "-m", runCount, ct);

            long baselineCommits = await MeasureBaselineStepCommitsAsync(commits, runCount, ct);
            long batchesBefore = kernel.RetryRotationBatchCount;
            long beforeWithRetry = await commits.ReadAsync(ct);
            var retryTasks = new Task<AllocationLease?>[retryRuns];
            for (int i = 0; i < retryRuns; i++)
            {
                retryTasks[i] = kernel.TryRotateKernelLeaseForRetryAsync(
                    seededMeasure[i].Grant, seededMeasure[i].Lease, seededMeasure[i].Run, ct).AsTask();
            }

            AllocationLease?[] rotated = await Task.WhenAll(retryTasks);
            for (int i = 0; i < retryRuns; i++)
            {
                await Assert.That(rotated[i]).IsNotNull();
            }

            long retryOnlyCommits = await commits.ReadAsync(ct) - beforeWithRetry;
            long batches = kernel.RetryRotationBatchCount - batchesBefore;
            await Assert.That(retryOnlyCommits).IsEqualTo(batches);
            await Assert.That(retryOnlyCommits).IsGreaterThan(0L);
            double totalRatio = (double)(baselineCommits + retryOnlyCommits) / baselineCommits;
            await Assert.That(totalRatio).IsLessThanOrEqualTo(1.25).Because(
                $"Baseline commits={baselineCommits}, 10% batched retry commits={retryOnlyCommits}, ratio={totalRatio:F3}");
        }
        finally
        {
            await CleanupTenantAsync(source, tenant, ct);
            await CleanupTenantAsync(source, tenant + "-m", ct);
        }
    }

    private static async Task WarmUpRetryLaneAsync(TestRetryKernel kernel, SeededRun warm, CancellationToken ct)
    {
        var rotated = await kernel.TryRotateKernelLeaseForRetryAsync(warm.Grant, warm.Lease, warm.Run, ct);
        await Assert.That(rotated).IsNotNull();
    }

    private static async Task<long> MeasureBaselineStepCommitsAsync(PostgresCommitCounter commits, int runCount, CancellationToken ct)
    {
        const int batchSize = 8;
        var source = commits.Source;
        long before = await commits.ReadAsync(ct);
        for (int i = 0; i < runCount; i += batchSize)
        {
            await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
            await using var tx = await scope.BeginRepeatableAttemptAsync(cancellationToken: ct);
            await using var cmd = new NpgsqlCommand("SELECT pg_current_xact_id()", scope.Connection, tx.Transaction);
            _ = await cmd.ExecuteScalarAsync(ct);
            await FencedCommit.CommitAsync(tx, ct);
        }

        long delta = await commits.ReadAsync(ct) - before;
        await Assert.That(delta).IsEqualTo((long)runCount / batchSize);
        return delta;
    }

    private static async Task EnsureStoresAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using (var tx = await connScope.BeginRepeatableAttemptAsync(System.Data.IsolationLevel.ReadCommitted, ct))
        {
            await new PostgresAllocator().InitializeAsync(tx.Transaction, ct);
            await FencedCommit.CommitAsync(tx, ct);
        }

        await using var wfTx = await connScope.BeginRepeatableAttemptAsync(System.Data.IsolationLevel.ReadCommitted, ct);
        await Bifrost.Schema.SchemaMigrator.ApplyAsync(
            "workflow",
            Bifrost.Schema.SchemaMigrator.CurrentTarget("workflow"),
            wfTx.Transaction,
            ct);
        await FencedCommit.CommitAsync(wfTx, ct);
    }

    private static async Task<SeededRun[]> SeedRunningKernelRunsAsync(
        NpgsqlDataSource source,
        string tenant,
        int count,
        CancellationToken ct)
    {
        var results = new SeededRun[count];
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var tx = await scope.BeginRepeatableAttemptAsync(cancellationToken: ct);
        for (int i = 0; i < count; i++)
        {
            Guid runId = Guid.CreateVersion7();
            Guid workId = Guid.CreateVersion7();
            Guid invId = Guid.CreateVersion7();
            Guid leaseId = Guid.CreateVersion7();
            string wfScope = $"scope-{i:D4}";

            await InsertRunningRunAndSlotAsync(scope.Connection, tx.Transaction, runId, tenant, wfScope, workId, leaseId, ct);

            var lease = new AllocationLease(workId, leaseId, DateTimeOffset.UtcNow.AddMinutes(5), "{}");
            var grant = new AllocatedWorkGrant(tenant, invId, workId, DateTimeOffset.UtcNow, lease) { KernelLease = true };
            var run = new WorkflowKernel.Run("retry-flow", 1, wfScope, "dep-retry", "digest-retry", 1L);
            results[i] = new SeededRun(grant, lease, run);
        }

        await FencedCommit.CommitAsync(tx, ct);
        return results;
    }

    private static async Task InsertRunningRunAndSlotAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid runId,
        string tenant,
        string wfScope,
        Guid workId,
        Guid leaseId,
        CancellationToken ct)
    {
        await using var insertRun = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_run
                (run_id, tenant, workflow_name, workflow_version, scope, deployment_id, graph_digest,
                 generation, revision, status, current_node, current_effect_scope, active_work_id,
                 lease_id, lease_expires_at, attempt, service_schema, started_at, updated_at)
            VALUES ($1, $2, 'retry-flow', 1, $3, 'dep-retry', 'digest-retry',
                    1, 1, 'Running', 'step-1', 'eff', $4,
                    $5, clock_timestamp() + interval '5 minutes', 0, 'retry_test', clock_timestamp(), clock_timestamp())
            """,
            conn,
            tx);
        PgParamBuilder.For(insertRun.Parameters)
            .Uuid(runId)
            .Text(tenant)
            .Text(wfScope)
            .Uuid(workId)
            .Uuid(leaseId);
        await insertRun.ExecuteNonQueryAsync(ct);

        await using var insertSlot = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_slot
                (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
            VALUES ($1, $2, $3, 'retry-pool', 'retry-flow', 1, $4, clock_timestamp())
            """,
            conn,
            tx);
        PgParamBuilder.For(insertSlot.Parameters).Text(tenant).Uuid(workId).Uuid(Guid.CreateVersion7()).Text(wfScope);
        await insertSlot.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> CountAttemptEventsAsync(NpgsqlDataSource source, string tenant, CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::bigint FROM bifrost_server.workflow_attempt_event WHERE tenant = $1",
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(tenant);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
    }

    private static async Task<long> CountRunsAtAttemptAsync(NpgsqlDataSource source, string tenant, int expectedAttempt, CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::bigint FROM bifrost_server.workflow_run WHERE tenant = $1 AND attempt = $2",
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(tenant).Int(expectedAttempt);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
    }

    private static async Task CleanupTenantAsync(NpgsqlDataSource source, string tenant, CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await ExecuteTenantDeleteAsync(scope.Connection, "DELETE FROM bifrost_server.workflow_attempt_event WHERE tenant = $1", tenant, ct);
        await ExecuteTenantDeleteAsync(scope.Connection, "DELETE FROM bifrost_server.workflow_slot WHERE tenant = $1", tenant, ct);
        await ExecuteTenantDeleteAsync(scope.Connection, "DELETE FROM bifrost_server.workflow_run WHERE tenant = $1", tenant, ct);
    }

    private static async Task ExecuteTenantDeleteAsync(NpgsqlConnection conn, string sql, string tenant, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        PgParamBuilder.For(cmd.Parameters).Text(tenant);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task DisableAutovacuumAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var cmd = new NpgsqlCommand(
            """
            ALTER TABLE bifrost_server.workflow_run SET (autovacuum_enabled = false);
            ALTER TABLE bifrost_server.workflow_slot SET (autovacuum_enabled = false);
            ALTER TABLE bifrost_server.workflow_attempt_event SET (autovacuum_enabled = false);
            """,
            scope.Connection);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private sealed record SeededRun(AllocatedWorkGrant Grant, AllocationLease Lease, WorkflowKernel.Run Run);

    private sealed class TestRetryKernel : WorkflowKernel, IAsyncDisposable
    {
        private readonly NpgsqlDataSource dataSource;
        private readonly string defaultPool;
        private readonly GroupCommitLane<RetryLeaseRotationRequest, AllocationLease?> retryRotationLane;

        internal TestRetryKernel(NpgsqlDataSource dataSource, string defaultPool)
        {
            this.dataSource = dataSource;
            this.defaultPool = defaultPool;
            this.retryRotationLane = this.CreateRetryRotationLane();
        }

        protected override GroupCommitLane<RetryLeaseRotationRequest, AllocationLease?> RetryRotationLane => this.retryRotationLane;

        protected override NpgsqlDataSource DataSource => this.dataSource;

        protected override string DefaultPool => this.defaultPool;

        protected override TimeSpan StepLeaseDuration => TimeSpan.FromMinutes(5);

        protected override string SerializeCarrierStubPayload(string workflowName, int workflowVersion) => "{}";

        public ValueTask DisposeAsync() => this.retryRotationLane.DisposeAsync();
    }
}
