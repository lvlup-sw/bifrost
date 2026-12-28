using Bifrost.Execution;

namespace Bifrost.Services.Tests;

public sealed partial class LocalFairnessTests
{
    [Test]
    public async Task CapacityRejectsInfeasibleAndRepeatedGuarantees()
    {
        var policy = new TenantCapacityPolicy(1, CapacityMode.Protected, 2, [new("A", 2, 5), new("B", 2, 5)]);
        foreach (var invalid in new[]
        {
            policy with { Revision = 0 },
            policy with { BestEffortCeiling = 0 },
            policy with { Shares = [new("A", 2, 1)] },
            policy with { Shares = [new("A", -1, 1)] },
            policy with { Shares = [new("A", 1, 6)] },
            policy with { Shares = [new("A", 1, 3), new("A", 1, 2)] },
            policy with { Shares = [new("A", 4, 4), new("B", 3, 4)] },
            policy with { Shares = [new("A", 1, 3), new("A", 2, 2, "X"), new("A", 2, 2, "Y")] },
            policy with { Shares = [new("A", 1, 3, "X")] },
        })
            await Assert.That(() => new CapacityPlan(invalid, 6, 5, 2)).Throws<ArgumentException>();
    }

    [Test]
    [Arguments(CapacityMode.Protected)]
    [Arguments(CapacityMode.Elastic)]
    public async Task CapacityDecisionsMatchIndependentPostGrantAccounting(CapacityMode mode)
    {
        var policy = new TenantCapacityPolicy(1, mode, 2,
            [new("A", 3, 6), new("A", 2, 4, "X"), new("A", 1, 3, "Y"), new("B", 2, 6)]);
        var plan = new CapacityPlan(policy, 8, 6, 4);
        var random = new Random(4345);
        var live = new List<(string Tenant, string Key)>();
        (string Tenant, string Key)[] lanes = [("A", "X"), ("A", "Y"), ("A", "Z"), ("B", "X"), ("B", "Y"), ("C", "Z")];
        int Count(string tenant, string? key = null) => live.Count(item => item.Tenant == tenant && (key is null || item.Key == key));
        int Unmet(string tenant) => tenant == "A"
            ? Math.Max(0, 2 - Count("A", "X")) + Math.Max(0, 1 - Count("A", "Y")) : Math.Max(0, 2 - Count("B"));
        int Missing() => Unmet("A") + Unmet("B");

        for (int step = 0; step < 5000; step++)
        {
            if (live.Count > 0 && random.Next(3) == 0) live.RemoveAt(random.Next(live.Count));
            var snapshot = plan.Measure(8, live.Count, Count);
            var eligible = new List<(string Tenant, string Key)>();
            foreach (var lane in lanes)
            {
                ProcessLane(mode, live, step, snapshot, eligible, lane);
            }

            if (eligible.Count > 0) live.Add(eligible[random.Next(eligible.Count)]);
        }

        await Assert.That(live.Count).IsLessThanOrEqualTo(8);

        void ProcessLane(
            CapacityMode mode,
            List<(string Tenant, string Key)> live,
            int step,
            CapacityPlan.Snapshot snapshot,
            List<(string Tenant, string Key)> eligible,
            (string Tenant, string Key) lane)
        {
            int before = Missing();
            int actual = snapshot.Rank(lane.Tenant, lane.Key);
            live.Add(lane);
            bool legal = live.Count <= 8 && Count("A") <= 6 && Count("B") <= 6 && Count("C") <= 2 &&
                Count("A", "X") <= 4 && Count("A", "Y") <= 3 && Count("A", "Z") <= 2 && Count(lane.Tenant, lane.Key) <= 4;
            if (mode == CapacityMode.Protected)
                legal &= live.Count + Missing() <= 8 && Count("A") + Unmet("A") <= 6;
            int expected = !legal ? -1 : Missing() < before ? 1 : 0;
            live.RemoveAt(live.Count - 1);
            if (actual != expected) throw new InvalidOperationException($"Capacity mismatch at seed 4345 step {step} for {lane}.");
            if (!legal)
            {
                return;
            }

            eligible.Add(lane);
        }
    }
}
