// =============================================================================
// <copyright file="ExactHorizonTimerWakeTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Text;
using System.Text.Json;
using Bifrost.Concurrency;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Postgres;
using Bifrost.Services.Compilation;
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
    public async Task PortableSleepUntilInstantValidatesOverridesDurationAndRejectsNonInstant()
    {
        const string stateShape = """{"closed":true,"properties":{"count":{"maximum":9007199254740991,"minimum":0,"type":"integer"}},"required":["count"],"type":"object"}""";
        string shapeDigest = CanonicalJsonDigest.ComputeRawUtf8Hex(Encoding.UTF8.GetBytes(stateShape));
        string validJson = BuildSleepUntilServiceJson(
            shapeDigest,
            stateShape,
            """{"kind":"literal","value":{"type":"instant","value":"2026-12-31T12:05:00.000Z"}}""");

        var valid = ServiceCompiler.CompileJson(validJson);
        await Assert.That(valid.IsSuccess).IsTrue().Because(string.Join("; ", valid.Diagnostics.Select(static d => $"{d.Code} {d.Message}")));

        var service = valid.Service!;
        var workflow = service.Graph.Workflows[0];
        var planner = new WorkflowPlanner(new WorkflowTransitionTable(workflow), new PortableFunctions(service));
        var sleepNode = workflow.Nodes.Single(static n => n.Key == "nap");
        using var stateDoc = JsonDocument.Parse("""{"count":1}""");

        DateTimeOffset beforeTarget = new(2026, 12, 31, 12, 0, 0, TimeSpan.Zero);
        DateTimeOffset afterTarget = new(2026, 12, 31, 12, 10, 0, TimeSpan.Zero);
        await Assert.That(planner.SleepDuration("nap", sleepNode, stateDoc.RootElement, beforeTarget)).IsEqualTo(TimeSpan.FromMinutes(5));
        await Assert.That(planner.SleepDuration("nap", sleepNode, stateDoc.RootElement, afterTarget)).IsEqualTo(TimeSpan.Zero);

        string invalidJson = BuildSleepUntilServiceJson(
            shapeDigest,
            stateShape,
            """{"kind":"literal","value":{"type":"boolean","value":true}}""");
        var invalid = ServiceCompiler.CompileJson(invalidJson);
        await Assert.That(invalid.IsSuccess).IsFalse();
    }

    private static string BuildSleepUntilServiceJson(string shapeDigest, string stateShape, string untilExpr) =>
        $$$$"""
        {"formatVersion":4,"serviceKey":"sleeptest",
         "schemas":[{"id":"sleep.state.v1","digest":"{{{{shapeDigest}}}}","shape":{{{{stateShape}}}}}],
         "pools":[],"jobs":[],
         "workflows":[{"key":{"name":"sleep-until","version":1},"stateSchema":"sleep.state.v1","entry":"nap","steps":[
          {"kind":"Sleep","key":"nap","until":{{{{untilExpr}}}},
           "routes":[{"kind":"Next","label":"next","target":"finish"}]},
          {"kind":"End","key":"finish"}]}],
         "schedules":[],"requiredCapabilities":[],"roleContracts":[],"imports":[]}
        """;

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

        await using var commits = await PostgresCommitCounter.CreateAsync(
            baseConn, "coordinator-all-stores-v1", WorkflowTransactionTests.OwnedDatabase.InstallCoreStoresAsync, ct);
        var source = commits.Source;

        var kernel = new TestWakeKernel(source, pool);
        try
        {
            DateTimeOffset futureDue = DateTimeOffset.UtcNow + TimeSpan.FromMinutes(15);
            await SeedWaitingRunsAsync(source, tenant, pool, dueCount: 3, futureDue, ct);

            long commitsBefore = await commits.ReadAsync(ct);
            var page = await kernel.ClaimDueWaitsWithHorizonAsync(pool, 256, [], [], ct);
            long commitsDelta = await commits.ReadAsync(ct) - commitsBefore;
            await Assert.That(commitsDelta).IsGreaterThan(0L);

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

    /// <summary>Calibrate the same private observation used by the retry, signal, memo and timer gates.</summary>
    [Test]
    [NotInParallel]
    public async Task CommitCounterIncludesOnlyCommittedWorkInTheSelectedWindow(CancellationToken ct)
    {
        string connection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        await using var commits = await PostgresCommitCounter.CreateAsync(
            connection, "coordinator-all-stores-v1", WorkflowTransactionTests.OwnedDatabase.InstallCoreStoresAsync, ct);
        await using var unrelated = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
        await using var control = unrelated.CreateCommand("SELECT 1");
        await using var single = commits.Source.CreateCommand("SELECT 1");
        for (int i = 0; i < 27; i++)
        {
            await single.ExecuteScalarAsync(ct);
        }

        long before = await commits.ReadAsync(ct);
        await control.ExecuteScalarAsync(ct);
        await using (var scope = await WorkflowConnectionScope.OpenAsync(commits.Source, ct))
        {
            await using var rollback = await scope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct);
            await using var query = new NpgsqlCommand("SELECT pg_current_xact_id()::text", scope.Connection, rollback.Transaction);
            await query.ExecuteScalarAsync(ct);
            await rollback.Transaction.RollbackAsync(ct);
        }

        await Assert.That(await commits.ReadAsync(ct)).IsEqualTo(before);
        await single.ExecuteScalarAsync(ct);
        await Assert.That(await commits.ReadAsync(ct) - before).IsEqualTo(1L);
        await single.ExecuteScalarAsync(ct);
        await single.ExecuteScalarAsync(ct);
        await Assert.That(await commits.ReadAsync(ct) - before).IsEqualTo(3L);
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
