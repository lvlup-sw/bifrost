using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(CapacityMode.Protected, 8)]
    [Arguments(CapacityMode.Elastic, 10)]
    public async Task CapacityDemandCountsRunnableBorrowersAndReturningOwners(CapacityMode mode, int hot)
    {
        var runner = new SupervisorRunner();
        var limits = new AllocationLimits
        {
            Pool = 10, PerTenant = 10, Capacity = new(1, mode, 2, [new("A", 2, 10), new("B", 2, 10)]),
        };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            allocationLimits: limits);
        var demand = fixture.Services.GetRequiredService<IWorkerDemandSource>();
        var deadline = Inputs(DateTimeOffset.UtcNow.AddHours(1));
        for (int i = 0; i < 12; i++)
            await fixture.Coordinator.StartAsync(fixture.NewRun("A"), Json(i), deadline);
        var before = await demand.GetDemandAsync(fixture.PhysicalPool, 10);
        await Assert.That(before).IsEqualTo(new WorkerDemand(0, hot, 12 - hot));
        for (int i = 0; i < 2; i++)
            await fixture.Coordinator.StartAsync(fixture.NewRun("B"), Json(i), deadline);
        var after = await demand.GetDemandAsync(fixture.PhysicalPool, 10);
        await Assert.That(after).IsEqualTo(new WorkerDemand(0, 10, 4));
    }

    [Test]
    public async Task CapacityDemandAccountsForNestedDeficitsAndSharedProviders()
    {
        var limits = new AllocationLimits
        {
            Pool = 8, PerTenant = 6, FairnessKey = new() { Concurrency = 4, Pending = 6 },
            Capacity = new(1, CapacityMode.Protected, 2, [new("A", 4, 6), new("A", 2, 4, "x"), new("B", 2, 6)]),
        };
        List<CapacityLane> lanes = [new("A", "y", null, 0, 0, 10), new("B", "x", "supplier", 1, 0, 10)];
        var quiet = new DependencyDemand().Measure(limits, 6, lanes, default);
        await Assert.That(quiet).IsEqualTo(new WorkerDemand(0, 3, 17));
        lanes.Add(new("A", "x", "supplier", 1, 0, 5));
        lanes.Add(new("B", "x", null, 0, 0, 1));
        var shared = new DependencyDemand().Measure(limits, 6, lanes, default);
        await Assert.That(shared).IsEqualTo(new WorkerDemand(0, 4, 22));
    }
}
