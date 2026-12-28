using Bifrost.Postgres;
using Npgsql;
using Bifrost.Durable.Allocation;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    [PostgresDispatchBenchmark.DispatchBenchmarkRequested]
    public async Task IndexedTurnSkipsExpiredKeyAndStripeHeads()
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var limits = new AllocationLimits(4, 4) { FairnessKey = new(4, 1), RelaxedPriority = new(4, 1) };
        var template = NewRequest();
        var stale = template with { FairnessKey = "a", Deadline = DateTimeOffset.UtcNow.AddMinutes(-1) };
        var cold = template with { FairnessKey = "b", InvocationId = Guid.NewGuid(), OperationKey = "cold" };
        var fresh = template with { FairnessKey = "a", InvocationId = Guid.NewGuid(), OperationKey = "fresh" };
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, template.Tenant, template.Scope, 1);
            foreach (var req in new[] { stale, cold, fresh })
                await Assert.That(await this.allocator.RecordWorkflowIntentAsync(tx, req, new(4, 4), 0, limits, default)).IsEqualTo(IntentStatus.Recorded);
            foreach (var req in new[] { cold, fresh })
            {
                var next = await this.allocator.GrantNextWorkflowAsync(tx, template.Pool, limits, AuthorizeNative, default);
                await Assert.That(next.Result.Receipt!.InvocationId).IsEqualTo(req.InvocationId);
            }

            return true;
        });
    }

    [Test]
    [PostgresDispatchBenchmark.DispatchBenchmarkRequested]
    public async Task ColdKeyJoinsAfterAnOpenGrantBatch()
    {
        await using var database = await this.StartAsync();
        await using var schedulingScope = await WorkflowConnectionScope.OpenAsync(database);
        var scheduling = schedulingScope.Connection;
        await using var submissionScope = await WorkflowConnectionScope.OpenAsync(database);
        var submission = submissionScope.Connection;
        var limits = new AllocationLimits(4, 4) { FairnessKey = new(16, 4), RelaxedPriority = new(4, 4) };
        var template = NewRequest();
        var cold = template with { Scope = "cold", InvocationId = Guid.NewGuid(), OperationKey = "cold", FairnessKey = "cold" };
        await InTransactionAsync(scheduling, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, template.Tenant, template.Scope, 1);
            await this.allocator.SetGenerationAsync(tx, cold.Tenant, cold.Scope, 1);
            for (int i = 0; i < 12; i++)
            {
                var hot = template with { InvocationId = Guid.NewGuid(), OperationKey = $"hot-{i}", FairnessKey = "hot" };
                await Assert.That(await this.allocator.RecordWorkflowIntentAsync(tx, hot, new(16, 16), 0, limits, default)).IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });

        var occupied = new Queue<AllocationReceipt>();
        await using var batch = await scheduling.BeginTransactionAsync();
        occupied.Enqueue(await GrantAsync(batch));
        var enqueue = InTransactionAsync(submission, tx => this.allocator.RecordWorkflowIntentAsync(tx, cold, new(16, 16), 0, limits, default));
        for (int i = 1; i < 4; i++) occupied.Enqueue(await GrantAsync(batch));
        await FencedCommit.CommitOnceAsync(batch);
        await Assert.That(await enqueue).IsEqualTo(IntentStatus.Recorded);
        for (int turn = 0; turn < 2; turn++)
        {
            var next = await InTransactionAsync(scheduling, async tx =>
            {
                var full = await this.allocator.GrantNextWorkflowAsync(tx, template.Pool, limits, AuthorizeNative, default);
                await Assert.That(full.Result.Status).IsEqualTo(AdmissionStatus.Full);
                var released = occupied.Dequeue();
                var lease = (await this.allocator.ClaimAsync(tx, template.Tenant, released.WorkId, TimeSpan.FromMinutes(1)))!;
                await Assert.That((await this.allocator.CompleteAsync(tx, template.Tenant, released.WorkId, lease.LeaseId, Success)).Status)
                    .IsEqualTo(OutcomeStatus.Applied);
                return await GrantAsync(tx);
            });
            if (next.InvocationId == cold.InvocationId) return;
            occupied.Enqueue(next);
        }

        throw new InvalidOperationException("The cold key missed a full rotation after its reservation committed.");

        async Task<AllocationReceipt> GrantAsync(NpgsqlTransaction tx)
        {
            var grant = await this.allocator.GrantNextWorkflowAsync(tx, template.Pool, limits, AuthorizeNative, default);
            await Assert.That(grant.Result.Status).IsEqualTo(AdmissionStatus.Accepted);
            return grant.Result.Receipt!;
        }
    }

    [Test]
    [RequiresCrashDriver]
    public Task IndexedGrantAndCompletionBatchesRecoverTogether() => this.VerifyInterruptedGrantsAsync(false);

    [Test]
    [RequiresCrashDriver]
    public Task NativeFusedGrantAndLeaseRecoverTogether() => this.VerifyInterruptedGrantsAsync(true);

    private async Task VerifyInterruptedGrantsAsync(bool fuseLease)
    {
        var issuedLeases = new Dictionary<Guid, AllocationLease>();
        string signals = Environment.GetEnvironmentVariable("BIFROST_GRANT_CRASH_SIGNALS")!;
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = timeout.Token;
        PostgresAllocator.IndexedTurns = true;
        await using var database = await this.StartAsync();
        await using var beforeScope = await WorkflowConnectionScope.OpenAsync(database, ct);
        var before = beforeScope.Connection;
        var limits = new AllocationLimits(4, 4) { FairnessKey = new(12, 1), RelaxedPriority = new(4, 4) };
        var template = NewRequest();
        await InTransactionAsync(before, async tx =>
        {
            await using var schema = new NpgsqlCommand(await File.ReadAllTextAsync(Environment.GetEnvironmentVariable("BENCH_SCHEMA")!, ct), before, tx);
            await schema.ExecuteNonQueryAsync(ct);
            await this.allocator.SetGenerationAsync(tx, template.Tenant, template.Scope, 1, ct);
            for (int i = 0; i < 12; i++)
            {
                var request = template with { InvocationId = Guid.NewGuid(), OperationKey = $"op-{i}", FairnessKey = $"key-{i % 4}" };
                await Assert.That(await this.allocator.RecordWorkflowIntentAsync(tx, request, new(12, 12), 0, limits, ct)).IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });

        var first = await InTransactionAsync(before, GrantFourAsync);
        var firstLeases = await InTransactionAsync(before, tx => LeaseAsync(tx, first));
        await InTransactionAsync(before, tx => FinishAsync(tx, firstLeases));
        var active = await InTransactionAsync(before, GrantFourAsync);
        var leases = await InTransactionAsync(before, tx => LeaseAsync(tx, active));
        await using var interrupted = await before.BeginTransactionAsync(ct);
        await FinishAsync(interrupted, leases);
        var staged = await GrantFourAsync(interrupted);
        await File.WriteAllTextAsync(Path.Combine(signals, "ready"), "staged four completions and four grants", ct);
        while (!File.Exists(Path.Combine(signals, "restarted"))) await Task.Delay(50, ct);

        await using var afterScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(Environment.GetEnvironmentVariable(DatabaseVariable), ct);
        var after = afterScope.Connection;
        await InTransactionAsync(after, async tx =>
        {
            foreach (var done in first)
            {
                await Assert.That(await this.allocator.FindOutcomeAsync(tx, template.Tenant, done.WorkId, 1, ct)).IsNotNull();
            }

            foreach (var held in active)
            {
                await Assert.That(await this.allocator.FindOutcomeAsync(tx, template.Tenant, held.WorkId, 1, ct)).IsNull();
            }

            var blocked = await this.allocator.GrantNextWorkflowAsync(tx, template.Pool, limits, AuthorizeNative, ct);
            await Assert.That(blocked.Result.Status).IsEqualTo(AdmissionStatus.Full);
            return true;
        });
        await InTransactionAsync(after, tx => FinishAsync(tx, leases));
        var recovered = await InTransactionAsync(after, GrantFourAsync);
        for (int i = 0; i < staged.Count; i++)
        {
            await Assert.That(recovered[i].InvocationId).IsEqualTo(staged[i].InvocationId);
        }

        await Assert.That(recovered.Select(x => x.WorkId).Intersect(staged.Select(x => x.WorkId)).Any()).IsFalse();
        var finalLeases = await InTransactionAsync(after, tx => LeaseAsync(tx, recovered));
        await InTransactionAsync(after, tx => FinishAsync(tx, finalLeases));
        await using var census = new NpgsqlCommand("""
            SELECT (SELECT count(*) FROM bifrost_allocation.outcome),
                  (SELECT count(*) FROM bifrost_allocation.bench_turn),
                  (SELECT count(*) FROM bifrost_allocation.workflow_pending)
            """, after);
        await using var row = await census.ExecuteReaderAsync(ct);
        await row.ReadAsync(ct);
        await Assert.That((row.GetInt64(0), row.GetInt64(1), row.GetInt64(2))).IsEqualTo((12L, 0L, 0L));

        async Task<List<AllocationReceipt>> GrantFourAsync(NpgsqlTransaction tx)
        {
            var result = new List<AllocationReceipt>();
            for (int i = 0; i < 4; i++)
            {
                var next = await this.allocator.GrantNextWorkflowAsync(tx, template.Pool, limits, AuthorizeNative, ct);
                await Assert.That(next.Result.Status).IsEqualTo(AdmissionStatus.Accepted);
                var receipt = next.Result.Receipt!;
                if (fuseLease)
                    issuedLeases.Add(receipt.WorkId, (await this.allocator.ClaimAsync(tx, template.Tenant, receipt.WorkId, TimeSpan.FromMinutes(5), ct))!);
                result.Add(receipt);
            }

            return result;
        }

        async Task<List<AllocationLease>> LeaseAsync(NpgsqlTransaction tx, List<AllocationReceipt> grants)
        {
            var result = new List<AllocationLease>();
            foreach (var grant in grants)
            {
                result.Add(fuseLease ? issuedLeases[grant.WorkId] :
                    (await this.allocator.ClaimAsync(tx, template.Tenant, grant.WorkId, TimeSpan.FromMinutes(5), ct))!);
            }

            return result;
        }

        async Task<bool> FinishAsync(NpgsqlTransaction tx, List<AllocationLease> group)
        {
            foreach (var lease in group)
            {
                var result = await this.allocator.CompleteAsync(tx, template.Tenant, lease.WorkId, lease.LeaseId, Success, ct);
                await Assert.That(result.Status).IsEqualTo(OutcomeStatus.Applied);
            }

            return true;
        }
    }
}
