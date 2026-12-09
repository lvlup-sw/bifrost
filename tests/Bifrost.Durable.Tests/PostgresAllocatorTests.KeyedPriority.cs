using Bifrost.Durable.Allocation;
using Bifrost.Execution;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    public async Task RelaxedStripeUsesBestRankWhenHigherPriorityArrivesLater()
    {
        await using var database = await this.StartAsync();
        await using var connection = await database.OpenConnectionAsync();
        var batch = NewRequest() with { FairnessKey = "shared", WorkClass = PoolWorkClass.Batch };
        var interactive = batch with { InvocationId = Guid.NewGuid(), OperationKey = "interactive", WorkClass = PoolWorkClass.Interactive };
        var limits = new AllocationLimits
        {
            Pool = 1,
            PerTenant = 1,
            FairnessKey = new() { Pending = 2, Concurrency = 1 },
            RelaxedPriority = new(1, 1),
            VirtualPriority = new(TimeSpan.FromMinutes(1), TimeSpan.Zero),
        };
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, batch.Tenant, batch.Scope, batch.Generation);
            foreach (var request in new[] { batch, interactive })
            {
                var reserved = await this.allocator.RecordWorkflowIntentAsync(tx, request, new() { Pool = 2, PerTenant = 2 }, 0, limits, default);
                await Assert.That(reserved).IsEqualTo(IntentStatus.Recorded);
            }

            await Assert.That((await this.allocator.AdmitWorkflowAsync(tx, batch, limits, default)).Status).IsEqualTo(AdmissionStatus.Full);
            await Assert.That((await this.allocator.AdmitWorkflowAsync(tx, interactive, limits, default)).Status).IsEqualTo(AdmissionStatus.Accepted);
            return true;
        });
    }

    // Both probes select stripe one from a fresh pool's zero seed. The exact winner is on stripe zero
    // and the competing key has an even higher priority.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task KeyTurnPrecedesExactOrSampledPriority(bool relaxed)
    {
        await using var database = await this.StartAsync();
        await using var connection = await database.OpenConnectionAsync();
        var pool = Guid.NewGuid().ToString("N");
        var limits = new AllocationLimits
        {
            Pool = 64,
            PerTenant = 64,
            FairnessKey = new() { Pending = 64, Concurrency = 64 },
            RelaxedPriority = relaxed ? new(1, 2) : null,
        };
        var topology = new RelaxedDispatchTopology(1, 2);

        var firstInStripe = new Dictionary<int, AllocationRequest>();
        await InTransactionAsync(connection, async tx =>
        {
            while (firstInStripe.Count < 2)
            {
                var item = await Reserve("first", 0);
                int stripe = topology.GetStripe(item.Position);
                if (firstInStripe.TryAdd(stripe, item.Request) && stripe == 0)
                {
                    await ExecuteAsync(connection, tx, """
                        UPDATE bifrost_allocation.workflow_pending SET priority = 10
                        WHERE tenant = $1 AND invocation_id = $2
                        """, item.Request.Tenant, item.Request.InvocationId);
                }
            }

            var other = (await Reserve("other", 100)).Request;
            var expected = firstInStripe[relaxed ? 1 : 0];
            var remaining = firstInStripe[relaxed ? 0 : 1];
            await Assert.That(await Admit(other)).IsEqualTo(AdmissionStatus.Full);
            await Assert.That(await Admit(remaining)).IsEqualTo(AdmissionStatus.Full);
            await Assert.That(await Admit(expected)).IsEqualTo(AdmissionStatus.Accepted);
            await Assert.That(await Admit(expected)).IsEqualTo(AdmissionStatus.Duplicate);
            await Assert.That(await Admit(remaining)).IsEqualTo(AdmissionStatus.Full);
            await Assert.That(await Admit(other)).IsEqualTo(AdmissionStatus.Accepted);
            return true;

            async Task<(AllocationRequest Request, long Position)> Reserve(string key, int priority)
            {
                var request = NewRequest() with { Tenant = pool, Pool = pool, Scope = Guid.NewGuid().ToString("N"), FairnessKey = key };
                await this.allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, request.Generation);
                var status = await this.allocator.RecordWorkflowIntentAsync(tx, request, new() { Pool = 64, PerTenant = 64 }, priority, limits, default);
                await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
                long position = (long)(await ExecuteAsync(connection, tx, """
                    SELECT position FROM bifrost_allocation.workflow_pending WHERE tenant = $1 AND invocation_id = $2
                    """, pool, request.InvocationId))!;
                return (request, position);
            }

            async Task<AdmissionStatus> Admit(AllocationRequest request) =>
                (await this.allocator.AdmitWorkflowAsync(tx, request, limits, default)).Status;
        });
    }
}
