// =============================================================================
// <copyright file="BatchedMemoWriteLaneTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Bifrost.Schema;
using Bifrost.Tests.Shared;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// Deterministic coalescing and lease-fencing guards for PR 3.3 (#770): verifies that concurrent
/// <see cref="ServerStepStore.WriteFencedMemoAsync"/> bursts coalesce via <see cref="ServerMemoWriteLane"/>
/// into <c>bifrost_server.write_attempt_step_memos_batch_v1</c> with <c>commits(64 concurrent memos) &lt;= 6</c>
/// while preserving 20-turn memo replay and stale-lease rejection parity.
/// </summary>
public sealed class BatchedMemoWriteLaneTests
{
    private const string ConnectionVariable = "BIFROST_ALLOCATION_TEST_CONN";

    /// <summary>
    /// The winner is invisible to the losing INSERT's snapshot. The losing callback still owns
    /// the live lease and must observe the original memo and schema, exactly as on later replay.
    /// </summary>
    [Test]
    [NotInParallel]
    public async Task ContendedMemoReturnsTheWinningValueWhileTheLeaseIsLive(CancellationToken ct)
    {
        string tenant = "memo-race-" + Guid.NewGuid().ToString("N");
        var codec = new ServerLeaseTokenCodec(RandomNumberGenerator.GetBytes(32));
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await EnsureStoresAsync(source, ct);
        await using var lane = new ServerMemoWriteLane(source);
        var store = new ServerStepStore(source, codec, TimeProvider.System, lane);
        try
        {
            var run = (await SeedKernelLeasedRunsAsync(source, codec, tenant, 1, ct))[0];
            await using var first = await WorkflowConnectionScope.OpenAsync(source, ct);
            await using var observer = await WorkflowConnectionScope.OpenAsync(source, ct);
            await using var tx = await first.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct);
            await using var command = new NpgsqlCommand(
                """
                INSERT INTO bifrost_effects.attempt_step_memo (tenant, effect_scope, step_key, schema_id, payload)
                VALUES ($1, $2, 'turn', 'first.v1', '{"v":1}'::jsonb)
                """,
                first.Connection, tx.Transaction);
            PgParamBuilder.For(command.Parameters).Text(tenant).Text(run.Claims.EffectScope);
            await command.ExecuteNonQueryAsync(ct);

            var loser = store.WriteFencedMemoAsync(MakeRequest(run, "turn", 2), ct).AsTask();
            await DeterministicLatch.PollUntilAsync(
                async token => (await LockWaitHarness.BlockedByAsync(
                    observer.Connection, first.Connection.ProcessID, "write_attempt_step_memos_batch_v1", token)).ProcessIds.Count == 1,
                TimeSpan.FromSeconds(20), ct);
            await FencedCommit.CommitAsync(tx, ct);

            var raced = await loser.WaitAsync(ct);
            var replay = await store.WriteFencedMemoAsync(MakeRequest(run, "turn", 3), ct);
            await Assert.That(raced.Status).IsEqualTo(LeaseFenceStatus.Applied);
            await Assert.That(replay.Status).IsEqualTo(LeaseFenceStatus.Applied);
            await Assert.That(raced.StoredSchemaId).IsEqualTo("first.v1");
            await Assert.That(replay.StoredSchemaId).IsEqualTo(raced.StoredSchemaId);
            await Assert.That(raced.StoredValue!.Value.GetProperty("v").GetInt32()).IsEqualTo(1);
            await Assert.That(replay.StoredValue!.Value.GetProperty("v").GetInt32()).IsEqualTo(1);
        }
        finally
        {
            await CleanupTenantAsync(source, tenant, ct);
        }
    }

    [Test]
    [NotInParallel]
    public async Task ConcurrentMemoWritesCoalesceIntoSixOrFewerCommitsWithTwentyTurnParityAndFencing(CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string tenant = "t-memo-" + Guid.NewGuid().ToString("N")[..10];
        var signingKey = RandomNumberGenerator.GetBytes(32);
        var codec = new ServerLeaseTokenCodec(signingKey);

        await using var commits = await PostgresCommitCounter.CreateAsync(
            baseConn, ServerTemplateDatabase.CoreStoresTemplateKey, ServerTemplateDatabase.InstallCoreStoresAsync, ct);
        var source = commits.Source;

        await using var lane = new ServerMemoWriteLane(source);
        var store = new ServerStepStore(source, codec, TimeProvider.System, lane);
        try
        {
            const int runCount = 64;
            var runs = await SeedKernelLeasedRunsAsync(source, codec, tenant, runCount, ct);

            await WarmUpLaneAsync(store, runs[0], ct);

            long commitsBefore = await commits.ReadAsync(ct);
            var burstTasks = new Task<(LeaseFenceStatus Status, JsonElement? StoredValue, string? StoredSchemaId)>[runCount + 4];
            for (int i = 0; i < runCount; i++)
            {
                burstTasks[i] = store.WriteFencedMemoAsync(MakeRequest(runs[i], "turn-0", i), ct).AsTask();
            }

            for (int j = 0; j < 4; j++)
            {
                var stale = runs[j] with { Token = codec.Mint(runs[j].Claims with { LeaseId = Guid.CreateVersion7() }) };
                burstTasks[runCount + j] = store.WriteFencedMemoAsync(MakeRequest(stale, "stale-turn", j), ct).AsTask();
            }

            var burstResults = await Task.WhenAll(burstTasks);
            long commitsDelta = await commits.ReadAsync(ct) - commitsBefore;
            await Assert.That(commitsDelta).IsGreaterThan(0L);

            for (int i = 0; i < runCount; i++)
            {
                await Assert.That(burstResults[i].Status).IsEqualTo(LeaseFenceStatus.Applied);
                await Assert.That(burstResults[i].StoredValue.HasValue).IsTrue();
                await Assert.That(burstResults[i].StoredValue!.Value.GetProperty("v").GetInt32()).IsEqualTo(i);
            }

            for (int j = 0; j < 4; j++)
            {
                await Assert.That(burstResults[runCount + j].Status).IsEqualTo(LeaseFenceStatus.StaleLease);
            }

            await Assert.That(commitsDelta).IsLessThanOrEqualTo(6L).Because(
                $"64 concurrent memo writes + 4 stale writes must coalesce to <= 6 commits (observed {commitsDelta}, batches={lane.BatchCount})");

            var twentyTurnTasks = new Task<(LeaseFenceStatus Status, JsonElement? StoredValue, string? StoredSchemaId)>[20];
            for (int turn = 0; turn < 20; turn++)
            {
                twentyTurnTasks[turn] = store.WriteFencedMemoAsync(MakeRequest(runs[1], $"seq-turn-{turn:D2}", turn + 100), ct).AsTask();
            }

            var turnResults = await Task.WhenAll(twentyTurnTasks);
            for (int turn = 0; turn < 20; turn++)
            {
                await Assert.That(turnResults[turn].Status).IsEqualTo(LeaseFenceStatus.Applied);
                await Assert.That(turnResults[turn].StoredValue!.Value.GetProperty("v").GetInt32()).IsEqualTo(turn + 100);
            }

            var replay = await store.WriteFencedMemoAsync(MakeRequest(runs[1], "seq-turn-05", 999), ct);
            await Assert.That(replay.Status).IsEqualTo(LeaseFenceStatus.Applied);
            await Assert.That(replay.StoredValue!.Value.GetProperty("v").GetInt32()).IsEqualTo(105);
        }
        finally
        {
            await CleanupTenantAsync(source, tenant, ct);
        }
    }

    private static async Task WarmUpLaneAsync(ServerStepStore store, SeededMemoRun warm, CancellationToken ct)
    {
        var result = await store.WriteFencedMemoAsync(MakeRequest(warm, "warmup", -1), ct);
        await Assert.That(result.Status).IsEqualTo(LeaseFenceStatus.Applied);
    }

    private static ServerMemoWriteRequest MakeRequest(SeededMemoRun run, string stepKey, int value) =>
        new()
        {
            Tenant = run.Claims.Tenant,
            EffectScope = run.Claims.EffectScope,
            InvocationId = run.Claims.InvocationId,
            WorkId = run.Claims.WorkId,
            StepKey = stepKey,
            SchemaId = "test.memo.v1",
            Value = JsonDocument.Parse($"{{\"v\":{value}}}").RootElement.Clone(),
            LeaseToken = run.Token,
        };

    private static async Task EnsureStoresAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using (var tx = await connScope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct))
        {
            await new PostgresAllocator().InitializeAsync(tx.Transaction, ct);
            await FencedCommit.CommitAsync(tx, ct);
        }

        await using (var fxTx = await connScope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct))
        {
            await SchemaMigrator.ApplyAsync("effects", SchemaMigrator.CurrentTarget("effects"), fxTx.Transaction, ct);
            await FencedCommit.CommitAsync(fxTx, ct);
        }

        await using var wfTx = await connScope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct);
        await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), wfTx.Transaction, ct);
        await FencedCommit.CommitAsync(wfTx, ct);
    }

    private static async Task<SeededMemoRun[]> SeedKernelLeasedRunsAsync(
        NpgsqlDataSource source,
        ServerLeaseTokenCodec codec,
        string tenant,
        int count,
        CancellationToken ct)
    {
        var runs = new SeededMemoRun[count];
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var tx = await connScope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct);
        for (int i = 0; i < count; i++)
        {
            Guid runId = Guid.CreateVersion7();
            Guid workId = Guid.CreateVersion7();
            Guid invocationId = Guid.CreateVersion7();
            Guid leaseId = Guid.CreateVersion7();
            string wfScope = $"memo-run-{i:D4}";
            string effectScope = runId.ToString("N");
            await InsertRunningRunAndSlotAsync(connScope.Connection, tx.Transaction, runId, tenant, wfScope, workId, invocationId, leaseId, effectScope, ct);

            var claims = new ScopedLeaseTokenClaims
            {
                Tenant = tenant,
                Scope = wfScope,
                EffectScope = effectScope,
                InvocationId = invocationId,
                WorkId = workId,
                LeaseId = leaseId,
                Generation = 1,
                ExpiresAtUtc = DateTimeOffset.UtcNow.AddMinutes(5),
            };
            runs[i] = new SeededMemoRun(claims, codec.Mint(claims));
        }

        await FencedCommit.CommitAsync(tx, ct);
        return runs;
    }

    private static async Task InsertRunningRunAndSlotAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid runId,
        string tenant,
        string wfScope,
        Guid workId,
        Guid invocationId,
        Guid leaseId,
        string effectScope,
        CancellationToken ct)
    {
        await using var insertRun = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_run
                (run_id, tenant, workflow_name, workflow_version, scope, deployment_id, graph_digest,
                 generation, revision, status, current_node, current_effect_scope, active_work_id,
                 lease_id, lease_expires_at, attempt, service_schema, started_at, updated_at)
            VALUES ($1, $2, 'memo-flow', 1, $3, 'dep-memo', 'digest-memo',
                    1, 1, 'Running', 'step-1', $4, $5,
                    $6, clock_timestamp() + interval '5 minutes', 0, '', clock_timestamp(), clock_timestamp())
            """,
            conn,
            tx);
        PgParamBuilder.For(insertRun.Parameters)
            .Uuid(runId)
            .Text(tenant)
            .Text(wfScope)
            .Text(effectScope)
            .Uuid(workId)
            .Uuid(leaseId);
        await insertRun.ExecuteNonQueryAsync(ct);

        await using var insertSlot = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_slot
                (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
            VALUES ($1, $2, $3, 'memo-pool', 'memo-flow', 1, $4, clock_timestamp())
            """,
            conn,
            tx);
        PgParamBuilder.For(insertSlot.Parameters).Text(tenant).Uuid(workId).Uuid(invocationId).Text(wfScope);
        await insertSlot.ExecuteNonQueryAsync(ct);
    }

    private static async Task CleanupTenantAsync(NpgsqlDataSource source, string tenant, CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await ExecDeleteAsync(scope.Connection, "DELETE FROM bifrost_effects.attempt_step_memo WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, "DELETE FROM bifrost_server.workflow_slot WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, "DELETE FROM bifrost_server.workflow_run WHERE tenant = $1", tenant, ct);
    }

    private static async Task ExecDeleteAsync(NpgsqlConnection conn, string sql, string tenant, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        PgParamBuilder.For(cmd.Parameters).Text(tenant);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private sealed record SeededMemoRun(ScopedLeaseTokenClaims Claims, string Token);
}
