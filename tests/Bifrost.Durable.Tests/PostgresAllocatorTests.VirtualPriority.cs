using Strategos.Durable.Allocation;
using Strategos.Execution;
using TUnit.Core;

namespace Strategos.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task VirtualClockOffsetsPreserveTheSelectedTenantPolicyAndPoolIdentity(bool poolWide)
    {
        await using var database = await this.StartAsync();
        await using var connection = await database.OpenConnectionAsync();
        var policy = new DurableVirtualPriority(TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1), poolWide);
        var limits = new AllocationLimits(10, 10) { VirtualPriority = policy };
        var batch = NewRequest() with { Tenant = "a", Scope = Guid.NewGuid().ToString(), WorkClass = PoolWorkClass.Batch };
        var neutral = NewRequest() with { Tenant = batch.Tenant, Pool = batch.Pool, Scope = Guid.NewGuid().ToString() };
        var interactive = NewRequest() with { Tenant = "z", Pool = batch.Pool, Scope = Guid.NewGuid().ToString(), WorkClass = PoolWorkClass.Interactive };
        foreach (var request in new[] { batch, neutral, interactive })
        {
            var status = await InTransactionAsync(connection, async tx =>
            {
                await this.allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, request.Generation);
                return await this.allocator.RecordWorkflowIntentAsync(tx, request, new(32, 16), 0, limits, default);
            });
            await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
        }

        await Assert.That(async () => await InTransactionAsync(connection, tx =>
            this.allocator.AdmitWorkflowAsync(tx, batch, limits with { VirtualPriority = policy with { BatchPenalty = TimeSpan.Zero } }, default)))
            .Throws<InvalidOperationException>();
        await Assert.That((await InTransactionAsync(connection, tx =>
            this.allocator.AdmitWorkflowAsync(tx, batch, limits, default))).Status).IsEqualTo(AdmissionStatus.Full);

        var order = poolWide ? new[] { interactive, neutral, batch } : new[] { neutral, interactive, batch };
        foreach (var request in order)
        {
            var result = await InTransactionAsync(connection, tx => this.allocator.AdmitWorkflowAsync(tx, request, limits, default));
            await Assert.That(result.Status).IsEqualTo(AdmissionStatus.Accepted);
        }
    }
}
