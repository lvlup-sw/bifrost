// =============================================================================
// <copyright file="ExactHorizonTimerWakeTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using Bifrost.Concurrency;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Schema;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Deterministic tests for PR 4.1 (#770): verifies <see cref="WakeHorizonPolicy"/> zero padding,
/// <see cref="KeyedAsyncMutex{TKey}.TryAcquire"/> per-pool isolation, and single-query due-wait claim
/// plus exact horizon return via <c>bifrost_server.claim_due_waits_v2</c> with <c>&lt;= 2</c> commits
/// on a due-timer wake.
/// </summary>
public sealed class ExactHorizonTimerWakeTests
{
    private const string ConnectionVariable = "BIFROST_ALLOCATION_TEST_CONN";

    [Test]
    public async Task WakeHorizonPolicyAddsZeroPaddingAndKeyedMutexShardsPools()
    {
        DateTimeOffset now = new(2026, 12, 30, 12, 0, 0, TimeSpan.Zero);
        DateTimeOffset future = now + TimeSpan.FromMilliseconds(40);
        DateTimeOffset past = now - TimeSpan.FromMilliseconds(25);

        await Assert.That(WakeHorizonPolicy.ExactTarget(future, now)).IsEqualTo(future);
        await Assert.That(WakeHorizonPolicy.ExactTarget(past, now)).IsEqualTo(now);
        await Assert.That(WakeHorizonPolicy.RetryBackoffTarget(now, TimeSpan.FromSeconds(1))).IsEqualTo(now + TimeSpan.FromSeconds(1));

        using var gates = new KeyedAsyncMutex<string>(StringComparer.Ordinal);
        await Assert.That(gates.TryAcquire("pool-a", out var leaseA)).IsTrue();
        using (leaseA)
        {
            await Assert.That(gates.TryAcquire("pool-a", out _)).IsFalse();
            await Assert.That(gates.TryAcquire("pool-b", out var leaseB)).IsTrue();
            leaseB.Dispose();
        }

        await Assert.That(gates.ActiveKeyCount).IsEqualTo(0);
    }

    [Test]
    [NotInParallel]
    public async Task ClaimDueWaitsV2ReturnsDueRowsAndExactRemainingHorizonInOneCommit(CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string tenant = "t-wake-" + Guid.NewGuid().ToString("N")[..10];
        string pool = "p-" + tenant;

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        await EnsureStoresAsync(source, ct);

        var kernel = new TestWakeKernel(source, pool);
        try
        {
            DateTimeOffset futureDue = DateTimeOffset.UtcNow + TimeSpan.FromMinutes(15);
            await SeedWaitingRunsAsync(source, tenant, pool, dueCount: 3, futureDue, ct);

            long commitsBefore = await ReadDatabaseCommitsAsync(source, ct);
            var page = await kernel.ClaimDueWaitsWithHorizonAsync(pool, 256, [], [], ct);
            long commitsDelta = await ReadDatabaseCommitsAsync(source, ct) - commitsBefore;

            await Assert.That(page.Items.Count).IsEqualTo(3);
            await Assert.That(page.Horizon.DueAt).IsNotNull();
            TimeSpan skew = (page.Horizon.DueAt!.Value - futureDue).Duration();
            await Assert.That(skew).IsLessThan(TimeSpan.FromSeconds(2));
            await Assert.That(commitsDelta).IsLessThanOrEqualTo(2L).Because(
                $"claim_due_waits_v2 must claim due waits and return the remaining exact horizon in <= 2 commits (observed {commitsDelta})");
        }
        finally
        {
            await CleanupTenantAsync(source, tenant, ct);
        }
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

    private static async Task SeedWaitingRunsAsync(
        NpgsqlDataSource source,
        string tenant,
        string pool,
        int dueCount,
        DateTimeOffset futureDue,
        CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var tx = await scope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct);

        for (int i = 0; i < dueCount + 1; i++)
        {
            Guid runId = Guid.CreateVersion7();
            Guid cursorId = Guid.CreateVersion7();
            string runScope = $"wake-run-{i:D2}";
            bool isDue = i < dueCount;
            DateTimeOffset notBefore = isDue ? DateTimeOffset.UtcNow - TimeSpan.FromSeconds(5) : futureDue;

            await using (var cmd = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.workflow_run (
                    run_id, tenant, workflow_name, workflow_version, scope,
                    deployment_id, graph_digest, format, generation, revision,
                    status, current_node, service_schema, started_at, updated_at)
                VALUES (
                    $1, $2, 'WakeWf', 1, $3,
                    'dep-1', 'digest-1', 4, 1, 1,
                    'Waiting', 'sleep_node', '', clock_timestamp(), clock_timestamp())
                """,
                scope.Connection,
                tx.Transaction))
            {
                PgParamBuilder.For(cmd.Parameters).Uuid(runId).Text(tenant).Text(runScope);
                await cmd.ExecuteNonQueryAsync(ct);
            }

            await using (var cp = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.workflow_checkpoint (
                    run_id, generation, revision, state_envelope, loop_iterations, recorded_at)
                VALUES ($1, 1, 1, '{}'::jsonb, '{}'::jsonb, clock_timestamp())
                """,
                scope.Connection,
                tx.Transaction))
            {
                PgParamBuilder.For(cp.Parameters).Uuid(runId);
                await cp.ExecuteNonQueryAsync(ct);
            }

            await using (var q = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.workflow_queue (
                    pool, queue_kind, tenant, workflow_name, workflow_version, scope,
                    invocation_id, not_before, queued_at)
                VALUES ($1, 2, $2, 'WakeWf', 1, $3, $4, $5, clock_timestamp())
                """,
                scope.Connection,
                tx.Transaction))
            {
                PgParamBuilder.For(q.Parameters).Text(pool).Text(tenant).Text(runScope).Uuid(cursorId).TimestampTz(notBefore);
                await q.ExecuteNonQueryAsync(ct);
            }
        }

        await FencedCommit.CommitAsync(tx, ct);
    }

    private static async Task<long> ReadDatabaseCommitsAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var cmd = new NpgsqlCommand(
            "SELECT xact_commit::bigint FROM pg_stat_database WHERE datname = current_database()",
            scope.Connection);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
    }

    private static async Task CleanupTenantAsync(NpgsqlDataSource source, string tenant, CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var tx = await scope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_server.workflow_checkpoint WHERE run_id IN (SELECT run_id FROM bifrost_server.workflow_run WHERE tenant = $1)", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_server.workflow_run WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_server.workflow_queue WHERE tenant = $1", tenant, ct);
        await FencedCommit.CommitAsync(tx, ct);
    }

    private static async Task ExecDeleteAsync(NpgsqlConnection conn, NpgsqlTransaction tx, string sql, string tenant, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        PgParamBuilder.For(cmd.Parameters).Text(tenant);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private sealed class TestWakeKernel(NpgsqlDataSource dataSource, string pool) : WorkflowKernel
    {
        protected override NpgsqlDataSource DataSource => dataSource;

        protected override string DefaultPool => pool;

        protected override string ServiceSchema => string.Empty;

        protected override bool PrefixGenerationScope => true;

        protected override TimeSpan StepLeaseDuration => TimeSpan.FromSeconds(30);

        protected override string SerializeCarrierStubPayload(string workflowName, int workflowVersion) => "{}";
    }
}
