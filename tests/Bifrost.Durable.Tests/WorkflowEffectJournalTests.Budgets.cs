using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Postgres;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static ProviderBudget Budget(string key, int burst, decimal rate = 0.00001m, int reserved = 0) =>
        new(key, new DurableDependencyQuota { Burst = burst, MaximumConcurrent = burst, StartsPerSecond = rate }, reserved);

    private static async Task<SharedCommandReceipt> TryProviderAsync(WorkflowEffectJournal journal, SharedCommand command,
        string tenant = "red")
    {
        var actor = CommandPrincipal(tenant);
        var submitted = await journal.SubmitSharedAsync(actor, command, "send"u8.ToArray());
        return await journal.ClaimSharedAsync(actor, command.Queue, submitted.CommandId, TimeSpan.FromMinutes(2));
    }

    [Test]
    [Property("Consumer", "266")]
    public async Task InteractiveCapacitySurvivesBackgroundLoad()
    {
        var job = RoomCommand();
        var budget = Budget(job.Queue, 5, reserved: 2);
        Guid authority;
        await using (var east = await Fixture.StartAsync(effects: true, connectionString: CommandConnection))
        await using (var west = await Fixture.StartAsync(effects: true, connectionString: CommandConnection))
        {
            authority = await east.Effects.GetProviderAuthorityAsync();
            job = job with { Provider = new(authority, [budget]) };
            var flood = await Task.WhenAll(Enumerable.Range(0, 32).Select(i =>
                TryProviderAsync(i % 2 == 0 ? east.Effects : west.Effects, job with
                {
                    BusinessKey = $"request-{i}", Queue = job.Queue + (i % 2 == 0 ? "-import" : "-index"),
                    Deployment = i % 2 == 0 ? "east" : "west",
                })));
            await Assert.That(flood.Count(r => r.Owner.HasValue)).IsEqualTo(3);
            await Assert.That(flood.Count(r => r.WaitReason == "rate" && r.Attempts == 0)).IsEqualTo(29);
            await Assert.ThrowsAsync<InvalidOperationException>(() => TryProviderAsync(west.Effects,
                job with { Provider = new(Guid.NewGuid(), [budget]) }));
            await Assert.ThrowsAsync<InvalidOperationException>(() => TryProviderAsync(east.Effects,
                job with { Provider = new(authority, [Budget(job.Queue, 6)]) }));
        }

        await using var restart = await Fixture.StartAsync(effects: true, connectionString: CommandConnection);
        var foreground = await Task.WhenAll(Enumerable.Range(0, 12).Select(i =>
            TryProviderAsync(restart.Effects, job with { BusinessKey = $"chat-{i}", Provider = new(authority, [budget], true) }, "blue")));
        await Assert.That(foreground.Count(r => r.Owner.HasValue)).IsEqualTo(2);
        await Assert.That(foreground.Sum(r => r.Attempts)).IsEqualTo(2);

        var slots = Budget(job.Queue + "-slots", 3, rate: 10000, reserved: 1);
        var fast = job with { Provider = new(authority, [slots]) };
        var first = await TryProviderAsync(restart.Effects, fast);
        var second = await TryProviderAsync(restart.Effects, fast with { BusinessKey = "two" });
        await Assert.That(first.Owner.HasValue && second.Owner.HasValue).IsTrue();
        var blocked = await TryProviderAsync(restart.Effects, fast with { BusinessKey = "three" });
        await Assert.That(blocked.WaitReason).IsEqualTo("capacity");
        await Assert.That((await TryProviderAsync(restart.Effects, fast with
            { BusinessKey = "live", Provider = new(authority, [slots], true) })).Owner.HasValue).IsTrue();
    }

    [Test]
    [Property("Consumer", "267")]
    public async Task UserAndProjectDebitTogether()
    {
        await using var a = await Fixture.StartAsync(effects: true, connectionString: CommandConnection);
        await using var b = await Fixture.StartAsync(effects: true, connectionString: CommandConnection);
        var authority = await a.Effects.GetProviderAuthorityAsync();
        var job = RoomCommand();
        var project = Budget(job.Queue, 2);
        var alice = Budget(job.Queue + "-alice", 1);
        var bob = Budget(job.Queue + "-bob", 2);
        var aliceJob = job with { Provider = new(authority, [alice, project]) };
        var bobJob = job with { Provider = new(authority, [project, bob]), BusinessKey = "bob" };
        var winner = await TryProviderAsync(a.Effects, aliceJob);
        await Assert.That(winner.Owner.HasValue).IsTrue();
        var retries = await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => TryProviderAsync(b.Effects, aliceJob)));
        await Assert.That(retries.All(r => r.Owner is null && r.Attempts == 1 && r.GrantedAt == winner.GrantedAt)).IsTrue();
        var blocked = await TryProviderAsync(b.Effects, aliceJob with { BusinessKey = "again" });
        await Assert.That(blocked.Attempts).IsEqualTo(0);
        await Assert.That(blocked.WaitReason).IsEqualTo("rate");
        var race = await Task.WhenAll(Enumerable.Range(0, 20).Select(i => TryProviderAsync(i % 2 == 0 ? a.Effects : b.Effects,
            (i % 2 == 0 ? aliceJob : bobJob) with { BusinessKey = $"race-{i}" })));
        await Assert.That(race.Sum(r => r.Attempts)).IsEqualTo(1);
        await Assert.That(Array.FindIndex(race, r => r.Owner.HasValue) % 2).IsEqualTo(1);
        await using var read = a.Database.CreateCommand("""
            SELECT floor(tokens)::int FROM bifrost_effects.provider_budget WHERE resource=ANY($1) ORDER BY resource
            """);
        PgParamBuilder.For(read.Parameters).TextArray(new[] { project.Resource, alice.Resource, bob.Resource });
        await using var rows = await read.ExecuteReaderAsync();
        var balances = new List<int>();
        while (await rows.ReadAsync()) balances.Add(rows.GetInt32(0));
        await Assert.That(balances.SequenceEqual([0, 0, 1])).IsTrue();
        await Assert.ThrowsAsync<InvalidOperationException>(() => TryProviderAsync(b.Effects, aliceJob with { Provider = null }));
    }
}
