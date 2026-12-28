using Bifrost.Postgres;
using Npgsql;
using Bifrost.Durable.Allocation;
using static Bifrost.Durable.Tests.GrantDepthExperiment;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    [PostgresDispatchBenchmark.DispatchBenchmarkRequested]
    [Arguments(false)]
    [Arguments(true)]
    public async Task SqlBatchMatchesFairRotationAndFences(bool indexedFront)
    {
        var ct = CancellationToken.None;
        await using var db = await this.StartAsync();
        await using var schedulingScope = await WorkflowConnectionScope.OpenAsync(db);
        var scheduling = schedulingScope.Connection;
        await using var competingScope = await WorkflowConnectionScope.OpenAsync(db);
        var competing = competingScope.Connection;
        var template = NewRequest();
        var limits = new AllocationLimits(4, 2) { FairnessKey = new(32, 1), RelaxedPriority = new(4, 4) };
        var requests = new List<AllocationRequest>();
        var expired = template with { Tenant = "tenant-0", Scope = "expired", FairnessKey = "key-0",
            InvocationId = Guid.NewGuid(), Deadline = DateTimeOffset.UtcNow.AddSeconds(-1) };
        await InTransactionAsync(scheduling, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, expired.Tenant, expired.Scope, 1);
            return await this.allocator.RecordWorkflowIntentAsync(tx, expired, new(48, 32), 10, limits, ct);
        });
        for (int i = 0; i < 24; i++)
        {
            var request = template with { Tenant = $"tenant-{i % 2}", Scope = $"scope-{i}", FairnessKey = $"key-{i % 6}",
                InvocationId = Guid.NewGuid(), OperationKey = $"operation-{i}" };
            requests.Add(request);
            await InTransactionAsync(scheduling, async tx =>
            {
                await this.allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, 1);
                return await this.allocator.RecordWorkflowIntentAsync(tx, request, new(48, 32), i % 3, limits, ct);
            });
        }

        await InstallBatchAsync(scheduling, ct);
        var byId = requests.ToDictionary(r => r.InvocationId);
        var seen = new HashSet<Guid>();
        while (seen.Count != requests.Count)
        {
            var expected = await this.PreviewExpectedGrantsAsync(scheduling, template.Pool, limits, ct);
            await Assert.That(expected.Count).IsGreaterThan(0);
            if (seen.Count == 0)
            {
                var blocked = byId[expected[0]];
                await using var hold = await competing.BeginTransactionAsync();
                await ExecuteAsync(competing, hold, "SELECT generation FROM bifrost_allocation.generation WHERE tenant=$1 AND scope=$2 FOR UPDATE",
                    blocked.Tenant, blocked.Scope);
                await Assert.That((await GrantBatchAsync(scheduling, null, 4, ct, template.Pool, 4, 2, indexedFront)).Count).IsEqualTo(0);
                await hold.RollbackAsync();
            }

            var slots = await GrantBatchAsync(scheduling, null, 4, ct, template.Pool, 4, 2, indexedFront);
            await Assert.That(slots.Select(s => s.Invocation).SequenceEqual(expected)).IsTrue();
            await Assert.That(slots.All(s => seen.Add(s.Invocation))).IsTrue();
            await Assert.That(slots.All(s => s.Payload == byId[s.Invocation].Payload && s.ExpiresAt.HasValue)).IsTrue();
            var census = slots.Select(s => byId[s.Invocation]).ToArray();
            await Assert.That(census.GroupBy(r => r.Tenant).Max(g => g.Count())).IsLessThanOrEqualTo(2);
            await Assert.That(census.Select(r => (r.Tenant, r.FairnessKey)).Distinct().Count()).IsEqualTo(slots.Count);
            if (slots.Count == 4)
                await Assert.That((await GrantBatchAsync(competing, null, 1, ct, template.Pool, 4, 2, indexedFront)).Count).IsEqualTo(0);
            foreach (var group in slots.GroupBy(s => byId[s.Invocation].Tenant))
            {
                var items = group.ToList();
                var last = items[^1];
                items[^1] = last with { Lease = Guid.NewGuid() };
                await Assert.That(await CompleteBatchAsync(competing, null, items, ct, group.Key)).IsEqualTo(items.Count - 1);
                await Assert.That(await CompleteBatchAsync(competing, null, [last], ct, "another-tenant")).IsEqualTo(0);
                await Assert.That(await CompleteBatchAsync(competing, null, [last], ct, group.Key)).IsEqualTo(1);
                await Assert.That(await CompleteBatchAsync(competing, null, [last], ct, group.Key)).IsEqualTo(0);
            }

            if (seen.Count != 4)
            {
                continue;
            }

            var cold = template with { Tenant = "tenant-cold", FairnessKey = "cold", InvocationId = Guid.NewGuid() };
            await this.RecordColdIntentAsync(competing, cold, limits, ct);
            requests.Add(cold);
            byId.Add(cold.InvocationId, cold);
        }
    }

    private async Task<List<Guid>> PreviewExpectedGrantsAsync(
        NpgsqlConnection scheduling,
        string pool,
        AllocationLimits limits,
        CancellationToken ct)
    {
        var expected = new List<Guid>();
        await using var reference = await scheduling.BeginTransactionAsync();
        for (int i = 0; i < 4; i++)
        {
            var next = await this.allocator.GrantNextWorkflowAsync(reference, pool, limits, AuthorizeNative, ct);
            if (next.Result.Receipt is not { } grant) break;
            expected.Add(grant.InvocationId);
        }

        await reference.RollbackAsync();
        return expected;
    }

    private Task RecordColdIntentAsync(
        NpgsqlConnection competing,
        AllocationRequest cold,
        AllocationLimits limits,
        CancellationToken ct) =>
        InTransactionAsync(competing, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, cold.Tenant, cold.Scope, 1);
            return await this.allocator.RecordWorkflowIntentAsync(tx, cold, new(48, 32), 0, limits, ct);
        });

    [Test]
    [PostgresDispatchBenchmark.DispatchBenchmarkRequested]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ConcurrentSqlBatchesHonorLimitsAndExpiredLeases(bool indexedFront)
    {
        var ct = CancellationToken.None;
        await using var database = await this.StartAsync();
        await using var setupScope = await WorkflowConnectionScope.OpenAsync(database);
        var setup = setupScope.Connection;
        var template = NewRequest();
        var limits = new AllocationLimits(4, 2) { FairnessKey = new(16, 1), RelaxedPriority = new(4, 4) };
        var requests = new Dictionary<Guid, AllocationRequest>();
        for (int i = 0; i < 24; i++)
        {
            var request = template with { Tenant = $"tenant-{i % 3}", Scope = $"scope-{i}", FairnessKey = $"key-{i % 4}",
                InvocationId = Guid.NewGuid(), OperationKey = $"op-{i}" };
            requests.Add(request.InvocationId, request);
            await InTransactionAsync(setup, async tx =>
            {
                await this.allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, 1);
                return await this.allocator.RecordWorkflowIntentAsync(tx, request, new(24, 16), 0, limits, ct);
            });
        }

        await InstallBatchAsync(setup, ct);
        var clients = await Task.WhenAll(Enumerable.Range(0, 4).Select(async _ =>
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
            var connection = connectionScope.Connection;
            return await GrantBatchAsync(connection, null, 4, ct, template.Pool, 4, 2, indexedFront);
        }));
        var granted = clients.SelectMany(g => g).ToArray();
        await Assert.That(granted.Length).IsEqualTo(4);
        var winners = granted.Select(g => requests[g.Invocation]).ToArray();
        await Assert.That(winners.GroupBy(r => r.Tenant).Max(g => g.Count())).IsLessThanOrEqualTo(2);
        await Assert.That(winners.Select(r => (r.Tenant, r.FairnessKey)).Distinct().Count()).IsEqualTo(4);
        var expired = granted[0];
        var tenant = winners[0].Tenant;
        await ExecuteAsync(setup, null, "UPDATE bifrost_allocation.intent SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE work_id=$1", expired.Work);
        await Assert.That(await CompleteBatchAsync(setup, null, [expired], ct, tenant)).IsEqualTo(0);
        var fresh = (await InTransactionAsync(setup, tx => this.allocator.ClaimAsync(tx, tenant, expired.Work, TimeSpan.FromMinutes(5), ct)))!;
        await Assert.That(await CompleteBatchAsync(setup, null, [expired, expired with { Lease = fresh.LeaseId }], ct, tenant)).IsEqualTo(1);
        var replaced = granted[1];
        var owner = winners[1];
        await InTransactionAsync(setup, tx => this.allocator.SetGenerationAsync(tx, owner.Tenant, owner.Scope, 2));
        await Assert.That(await CompleteBatchAsync(setup, null, [replaced], ct, owner.Tenant)).IsEqualTo(0);
    }

    [Test]
    [PostgresDispatchBenchmark.DispatchBenchmarkRequested]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ConcurrentHandoffsReplaceOnlyAcceptedCompletions(bool indexedFront)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var ct = timeout.Token;
        await using var database = await this.StartAsync();
        await using var setupScope = await WorkflowConnectionScope.OpenAsync(database, ct);
        var setup = setupScope.Connection;
        var template = NewRequest();
        var limits = new AllocationLimits(4, 4) { FairnessKey = new(12, 1), RelaxedPriority = new(4, 4) };
        await InTransactionAsync(setup, async tx =>
        {
            for (int i = 0; i < 12; i++)
            {
                var request = template with { Scope = $"scope-{i}", FairnessKey = $"key-{i % 4}",
                    OperationKey = $"operation-{i}", InvocationId = Guid.NewGuid() };
                await this.allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, 1, ct);
                await Assert.That(await this.allocator.RecordWorkflowIntentAsync(tx, request, new(12, 12), 0, limits, ct))
                    .IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });
        await InstallBatchAsync(setup, ct);
        var first = await GrantBatchAsync(setup, null, 4, ct, template.Pool, indexedFront: indexedFront);
        await Assert.That(first.Count).IsEqualTo(4);
        var results = await Task.WhenAll(Enumerable.Range(0, first.Count).Select(async i =>
        {
            await using var clientScope = await WorkflowConnectionScope.OpenAsync(database, ct);
            var client = clientScope.Connection;
            var pair = new List<Slot> { first[i], first[(i + 1) % first.Count] };
            return await HandoffAsync(client, null, pair, template.Tenant, template.Pool, ct, indexedFront);
        }));
        var released = results.SelectMany(r => r.Released).ToArray();
        await Assert.That(released.Length).IsEqualTo(4);
        await Assert.That(released.ToHashSet().SetEquals(first.Select(s => s.Work))).IsTrue();
        await Assert.That(results.All(r => r.Successors.Count == r.Released.Count)).IsTrue();
        var replacements = results.SelectMany(r => r.Successors).ToList();
        await Assert.That(replacements.Select(s => s.Invocation).Distinct().Count()).IsEqualTo(4);
        await Assert.That((await GrantBatchAsync(setup, null, 1, ct, template.Pool, indexedFront: indexedFront)).Count).IsEqualTo(0);
        var replay = await HandoffAsync(setup, null, first, template.Tenant, template.Pool, ct, indexedFront);
        await Assert.That(replay.Released.Count + replay.Successors.Count).IsEqualTo(0);
        await Assert.That(await CompleteBatchAsync(setup, null, replacements, ct, template.Tenant)).IsEqualTo(4);
        var last = await GrantBatchAsync(setup, null, 4, ct, template.Pool, indexedFront: indexedFront);
        await Assert.That(await CompleteBatchAsync(setup, null, last, ct, template.Tenant)).IsEqualTo(4);
        await Assert.That(await ExecuteAsync(setup, null, "SELECT count(*) FROM bifrost_allocation.outcome")).IsEqualTo(12L);
    }

    [Test]
    [RequiresCrashDriver]
    public Task SqlBatchSurvivesDatabaseCrash() => this.VerifySqlBatchCrashAsync(false);

    [Test]
    [RequiresCrashDriver]
    public Task SqlIndexedFrontSurvivesDatabaseCrash() => this.VerifySqlBatchCrashAsync(true);

    private async Task VerifySqlBatchCrashAsync(bool indexedFront)
    {
        string signals = Environment.GetEnvironmentVariable("BIFROST_GRANT_CRASH_SIGNALS")!;
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = timeout.Token;
        await using var database = await this.StartAsync();
        await using var beforeScope = await WorkflowConnectionScope.OpenAsync(database, ct);
        var before = beforeScope.Connection;
        var template = NewRequest();
        var limits = new AllocationLimits(4, 4) { FairnessKey = new(12, 1), RelaxedPriority = new(4, 4) };
        await InTransactionAsync(before, async tx =>
        {
            await using var schema = new NpgsqlCommand(await File.ReadAllTextAsync(Environment.GetEnvironmentVariable("BENCH_SCHEMA")!, ct), before, tx);
            await schema.ExecuteNonQueryAsync(ct);
            await this.allocator.SetGenerationAsync(tx, template.Tenant, template.Scope, 1);
            for (int i = 0; i < 12; i++)
            {
                var request = template with { FairnessKey = $"key-{i % 4}", OperationKey = $"op-{i}", InvocationId = Guid.NewGuid() };
                await Assert.That(await this.allocator.RecordWorkflowIntentAsync(tx, request, new(12, 12), 0, limits, ct)).IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });
        await InstallBatchAsync(before, ct);
        var first = await GrantBatchAsync(before, null, 4, ct, template.Pool, indexedFront: indexedFront);
        await Assert.That(await CompleteBatchAsync(before, null, first, ct, template.Tenant)).IsEqualTo(4);
        var held = await GrantBatchAsync(before, null, 4, ct, template.Pool, indexedFront: indexedFront);
        await using var uncommitted = await before.BeginTransactionAsync(ct);
        var (released, staged) = await HandoffAsync(before, uncommitted, held, template.Tenant, template.Pool, ct, indexedFront);
        await Assert.That(released.SetEquals(held.Select(s => s.Work))).IsTrue();
        await Assert.That(staged.Count).IsEqualTo(4);
        await File.WriteAllTextAsync(Path.Combine(signals, "ready"), "uncommitted outcome and replacement batches", ct);
        while (!File.Exists(Path.Combine(signals, "restarted"))) await Task.Delay(50, ct);

        await using var afterScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(Environment.GetEnvironmentVariable(DatabaseVariable), ct);
        var after = afterScope.Connection;
        await Assert.That((await GrantBatchAsync(after, null, 4, ct, template.Pool, indexedFront: indexedFront)).Count).IsEqualTo(0);
        var replay = await HandoffAsync(after, null, first, template.Tenant, template.Pool, ct, indexedFront);
        await Assert.That(replay.Released.Count + replay.Successors.Count).IsEqualTo(0);
        await Assert.That(await CompleteBatchAsync(after, null, held, ct, template.Tenant)).IsEqualTo(4);
        var recovered = await GrantBatchAsync(after, null, 4, ct, template.Pool, indexedFront: indexedFront);
        await Assert.That(recovered.Select(s => s.Invocation).SequenceEqual(staged.Select(s => s.Invocation))).IsTrue();
        await Assert.That(recovered.Select(s => s.Work).Intersect(staged.Select(s => s.Work)).Any()).IsFalse();
        await Assert.That(await CompleteBatchAsync(after, null, staged, ct, template.Tenant)).IsEqualTo(0);
        await Assert.That(await CompleteBatchAsync(after, null, recovered, ct, template.Tenant)).IsEqualTo(4);
        await Assert.That(await ExecuteAsync(after, null, "SELECT count(*) FROM bifrost_allocation.outcome")).IsEqualTo(12L);
        await Assert.That(await ExecuteAsync(after, null, "SELECT count(*) FROM bifrost_allocation.attempt_event")).IsEqualTo(24L);
        await Assert.That(await ExecuteAsync(after, null, "SELECT count(*) FROM bifrost_allocation.workflow_pending")).IsEqualTo(0L);
        await Assert.That(await ExecuteAsync(after, null, "SELECT count(*) FROM bifrost_allocation.bench_turn")).IsEqualTo(0L);
    }
}
