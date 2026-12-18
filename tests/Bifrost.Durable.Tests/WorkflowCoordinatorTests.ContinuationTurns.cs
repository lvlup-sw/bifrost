using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task ContinuationsPreferProgressWithoutStarvation()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        const string tenant = "tenant-test";
        var limits = new AllocationLimits
        {
            Pool = 32,
            PerTenant = 32,
            Capacity = new TenantCapacityPolicy(1, CapacityMode.Elastic, 32, [new(tenant, 1, 32)]),
            ContinuationBurst = 3,
        };
        await using var fixture = await Fixture.StartAsync(allocationLimits: limits, pending: new() { Pool = 64, PerTenant = 64 });
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(10));
        var completed = new List<OutcomeNotification>();
        for (int i = 0; i < 12; i++)
        {
            var head = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(i), inputs, ct))!;
            completed.Add(await CompleteDispatchAsync(fixture, head, true, i + 1));
        }

        var starts = new List<Guid>();
        for (int i = 0; i < 12; i++)
        {
            var start = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(i), inputs, ct))!;
            starts.Add(start.InvocationId);
        }

        var continuations = new List<Guid>();
        foreach (var notice in completed)
        {
            var advanced = await fixture.Coordinator.ResumeAsync(notice, cancellationToken: ct);
            continuations.Add(advanced.Mutation!.NextIntent!.InvocationId);
        }

        var allocator = new PostgresAllocator();
        await using var left = await fixture.Database.OpenConnectionAsync(ct);
        await using var right = await fixture.Database.OpenConnectionAsync(ct);
        var actual = new List<Guid>();
        foreach (var (connection, count) in new[] { (left, 2), (right, 5), (left, 1), (right, 8) })
        {
            var grants = await allocator.GrantBatchAsync(connection, fixture.PhysicalPool, count, limits, TimeSpan.FromMinutes(1), ct);
            actual.AddRange(grants.Select(g => g.InvocationId));
        }

        var expected = Enumerable.Range(0, 4).SelectMany(i => continuations.Skip(i * 3).Take(3).Append(starts[i]));
        await Assert.That(actual.SequenceEqual(expected)).IsTrue();
        var rest = await allocator.GrantBatchAsync(left, fixture.PhysicalPool, 12, limits, TimeSpan.FromMinutes(1), ct);
        await Assert.That(rest.Select(x => x.InvocationId).SequenceEqual(starts.Skip(4))).IsTrue();
    }
}
