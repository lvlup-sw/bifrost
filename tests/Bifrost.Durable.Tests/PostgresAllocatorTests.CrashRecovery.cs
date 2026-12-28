using Bifrost.Postgres;
using Npgsql;
using Bifrost.Durable.Allocation;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    // After restarting the server, use a fresh data source to exclude sockets from the failed connection
    // pool.
    [Test]
    [RequiresCrashDriver]
    public async Task KeyedGrantRecoversAfterServerCrashWithOneTransactionOpen()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = timeout.Token;
        string signals = Environment.GetEnvironmentVariable("BIFROST_GRANT_CRASH_SIGNALS")!;
        await using var database = await this.StartAsync();
        await using var beforeScope = await WorkflowConnectionScope.OpenAsync(database, ct);
        var before = beforeScope.Connection;
        var limits = new AllocationLimits { Pool = 2, PerTenant = 2, FairnessKey = new() { Pending = 4, Concurrency = 2 }, RelaxedPriority = new(4, 4) };
        bool grantNext = Environment.GetEnvironmentVariable("BIFROST_PG_GRANT_MODE") == "next";
        var template = NewRequest();
        var requests = new[] { "hot", "hot", "cold", "cold" }.Select((key, index) => template with
        {
            InvocationId = Guid.NewGuid(), OperationKey = $"op-{index}", FairnessKey = key,
        }).ToArray();
        var committed = await InTransactionAsync(before, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, template.Tenant, template.Scope, 1, ct);
            foreach (var request in requests)
            {
                var recorded = await this.allocator.RecordWorkflowIntentAsync(tx, request, new() { Pool = 4, PerTenant = 4 }, 0, limits, ct);
                await Assert.That(recorded).IsEqualTo(IntentStatus.Recorded);
            }

            return await Grant(tx, "hot");
        });

        var staged = await before.BeginTransactionAsync(ct);
        var interrupted = await Grant(staged, "cold");
        await File.WriteAllTextAsync(Path.Combine(signals, "ready"), "committed hot, staged cold", ct);
        while (!File.Exists(Path.Combine(signals, "restarted")))
        {
            await Task.Delay(50, ct);
        }

        await using var afterScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(Environment.GetEnvironmentVariable(DatabaseVariable), ct);
        var after = afterScope.Connection;
        await InTransactionAsync(after, async tx =>
        {
            var replay = await this.allocator.AdmitWorkflowAsync(tx, committed.Request, limits, ct);
            await Assert.That(replay.Status).IsEqualTo(AdmissionStatus.Duplicate);
            await Assert.That(replay.Receipt).IsEqualTo(committed.Receipt);
            var lost = await this.allocator.FindReceiptAsync(tx, template.Tenant, template.Scope, template.Pool, interrupted.Request.OperationKey, ct);
            await Assert.That(lost).IsNull();

            var hotSibling = requests.Single(r => r.FairnessKey == "hot" && r != committed.Request);
            var outOfTurn = await this.allocator.AdmitWorkflowAsync(tx, hotSibling, limits, ct);
            await Assert.That(outOfTurn.Status).IsEqualTo(AdmissionStatus.Full);
            var recovered = await Grant(tx, "cold");
            await Assert.That(recovered.Request).IsEqualTo(interrupted.Request);
            await Assert.That(recovered.Receipt.WorkId).IsNotEqualTo(interrupted.Receipt.WorkId);
            var atCapacity = await this.allocator.AdmitWorkflowAsync(tx, hotSibling, limits, ct);
            await Assert.That(atCapacity.Status).IsEqualTo(AdmissionStatus.Full);
            if (grantNext)
            {
                var next = await this.allocator.GrantNextWorkflowAsync(tx, template.Pool, limits, AuthorizeNative, ct);
                await Assert.That(next.Result.Status).IsEqualTo(AdmissionStatus.Full);
                var work = committed.Receipt.WorkId;
                var lease = await this.allocator.ClaimAsync(tx, template.Tenant, work, TimeSpan.FromMinutes(1), ct);
                var finished = await this.allocator.CompleteAsync(tx, template.Tenant, work, lease!.LeaseId, Success, ct);
                await Assert.That(finished.Status).IsEqualTo(OutcomeStatus.Applied);
                var following = await Grant(tx, "hot");
                await Assert.That(following.Request.InvocationId).IsEqualTo(hotSibling.InvocationId);
            }

            return true;
        });

        async Task<(AllocationRequest Request, AllocationReceipt Receipt)> Grant(NpgsqlTransaction tx, string key)
        {
            if (grantNext)
            {
                var (address, result) = await this.allocator.GrantNextWorkflowAsync(tx, template.Pool, limits, AuthorizeNative, ct);
                await Assert.That(address!.Tenant).IsEqualTo(template.Tenant);
                await Assert.That(result.Status).IsEqualTo(AdmissionStatus.Accepted);
                var granted = requests.Single(r => r.InvocationId == result.Receipt!.InvocationId);
                await Assert.That(granted.FairnessKey).IsEqualTo(key);
                return (granted, result.Receipt!);
            }

            foreach (var request in requests.Where(r => r.FairnessKey == key))
            {
                var result = await this.allocator.AdmitWorkflowAsync(tx, request, limits, ct);
                if (result.Status == AdmissionStatus.Accepted) return (request, result.Receipt!);
                await Assert.That(result.Status).IsEqualTo(AdmissionStatus.Full);
            }

            throw new InvalidOperationException($"No eligible {key} request.");
        }
    }

    internal sealed class RequiresCrashDriverAttribute() : SkipAttribute("Requires the dedicated PostgreSQL crash driver.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("BIFROST_GRANT_CRASH_SIGNALS")));
    }
}
