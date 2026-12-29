using System.Data;

using Bifrost.Abstractions;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Selection;
using Bifrost.Postgres;
using Bifrost.Schema;
using Bifrost.Selection;

using Microsoft.Extensions.DependencyInjection;

using Npgsql;

using TUnit.Core;

namespace Bifrost.Durable.Tests;

/// <summary>
/// #372: beliefs live in PostgreSQL, so concurrent updates from several nodes are never lost and
/// beliefs survive cache expiry, eviction and restarts. Each "node" here is its own data source
/// (its own connection pool) and its own store instance.
/// </summary>
[PostgresBeliefStoreTests.SkipIfNoBeliefDatabase]
public sealed class PostgresBeliefStoreTests
{
    private const string DatabaseVariable = "BIFROST_ALLOCATION_TEST_CONN";

    [Test]
    public async Task ConcurrentUpdatesFromSeveralNodesAreNeverLost()
    {
        await using var first = await StartNodeAsync();
        await using var second = await StartNodeAsync();
        var stores = new[] { new PostgresBeliefStore(first), new PostgresBeliefStore(second) };
        var agent = NewId("agent");
        const int Workers = 8;
        const int UpdatesPerWorker = 40;

        var workers = Enumerable.Range(0, Workers).Select(worker => Task.Run(async () =>
        {
            await ProcessStoreAsync(stores, agent, worker);
        }));
        await Task.WhenAll(workers);

        var successes = Workers * UpdatesPerWorker * 3 / 4;
        var failures = Workers * UpdatesPerWorker / 4;
        var belief = (await stores[0].GetBeliefAsync(agent, "reasoning")).Value;
        await Assert.That(belief.Alpha).IsEqualTo(AgentBelief.DefaultPriorAlpha + successes);
        await Assert.That(belief.Beta).IsEqualTo(AgentBelief.DefaultPriorBeta + failures);
        await Assert.That(belief.ObservationCount).IsEqualTo(Workers * UpdatesPerWorker);

        static async ValueTask ProcessStoreAsync(PostgresBeliefStore[] stores, string agent, int worker)
        {
            var store = stores[worker % stores.Length];
            for (var i = 0; i < UpdatesPerWorker; i++)
            {
                var result = await store.UpdateBeliefAsync(agent, "reasoning", success: i % 4 != 0);
                await Assert.That(result.IsSuccess).IsTrue();
            }
        }
    }

    /// <remarks>The credits 0.25 and 0.75 are exact in binary, so the sums compare exactly.</remarks>
    [Test]
    public async Task ConcurrentPartialCreditOutcomesFromSeveralNodesAreNeverLost()
    {
        await using var first = await StartNodeAsync();
        await using var second = await StartNodeAsync();
        IBeliefStore[] stores = [new PostgresBeliefStore(first), new PostgresBeliefStore(second)];
        var agent = NewId("agent");
        const int Workers = 8;
        const int OutcomesPerWorker = 25;
        const int Outcomes = Workers * OutcomesPerWorker;

        await Task.WhenAll(Enumerable.Range(0, Workers).Select(worker => Task.Run(async () =>
        {
            await ProcessStoreAsync(stores, agent, worker);
        })));

        var belief = (await stores[0].GetBeliefAsync(agent, "review")).Value;
        await Assert.That(belief.Alpha).IsEqualTo(AgentBelief.DefaultPriorAlpha + (Outcomes / 2));
        await Assert.That(belief.Beta).IsEqualTo(AgentBelief.DefaultPriorBeta + (Outcomes / 2));
        await Assert.That(belief.ObservationCount).IsEqualTo(Outcomes);
        await Assert.That(async () => await stores[0].ApplyOutcomeAsync(agent, "review", new AgentOutcome { Success = true, Confidence = 1.5 }))
            .Throws<ArgumentOutOfRangeException>();

        static async ValueTask ProcessStoreAsync(IBeliefStore[] stores, string agent, int worker)
        {
            var store = stores[worker % 2];
            for (var i = 0; i < OutcomesPerWorker; i++)
            {
                var credit = (worker + i) % 2 == 0 ? 0.25 : 0.75;
                await store.ApplyOutcomeAsync(agent, "review", new AgentOutcome { Success = true, Confidence = credit });
            }
        }
    }

    [Test]
    public async Task ConcurrentFirstInsertsAreAllListedByAgentAndByCategory()
    {
        await using var first = await StartNodeAsync();
        await using var second = await StartNodeAsync();
        var stores = new[] { new PostgresBeliefStore(first), new PostgresBeliefStore(second) };
        var agent = NewId("agent");
        var category = NewId("category");
        var categories = Enumerable.Range(0, 24).Select(i => $"{category}-{i:D2}").ToArray();
        var agents = Enumerable.Range(0, 24).Select(i => $"{agent}-{i:D2}").ToArray();

        await Task.WhenAll(categories.Select((c, i) => stores[i % 2].UpdateBeliefAsync(agent, c, success: true).AsTask())
            .Concat(agents.Select((a, i) => stores[i % 2].UpdateBeliefAsync(a, category, success: false).AsTask())));

        var byAgent = (await stores[1].GetBeliefsForAgentAsync(agent)).Value;
        var byCategory = (await stores[0].GetBeliefsForCategoryAsync(category)).Value;
        await Assert.That(byAgent.Select(static b => b.TaskCategory).ToArray()).IsEquivalentTo(categories);
        await Assert.That(byCategory.Select(static b => b.AgentId).ToArray()).IsEquivalentTo(agents);
        await Assert.That(byAgent.All(static b => b.Alpha == AgentBelief.DefaultPriorAlpha + 1 && b.ObservationCount == 1)).IsTrue();
    }

    [Test]
    public async Task BeliefsSurviveARestartAndUnknownPairsReadAsThePrior()
    {
        var agent = NewId("agent");
        await using (var before = await StartNodeAsync())
        {
            var store = new PostgresBeliefStore(before);
            await store.UpdateBeliefAsync(agent, "coding", success: true);
            await store.UpdateBeliefAsync(agent, "coding", success: false);
        }

        await using var after = await StartNodeAsync();
        var restarted = new PostgresBeliefStore(after);
        var belief = (await restarted.GetBeliefAsync(agent, "coding")).Value;
        var unknown = (await restarted.GetBeliefAsync(agent, "never-seen")).Value;

        await Assert.That(belief.Alpha).IsEqualTo(AgentBelief.DefaultPriorAlpha + 1);
        await Assert.That(belief.Beta).IsEqualTo(AgentBelief.DefaultPriorBeta + 1);
        await Assert.That(belief.ObservationCount).IsEqualTo(2);
        await Assert.That(unknown).IsEqualTo(AgentBelief.CreatePrior(agent, "never-seen") with { UpdatedAt = unknown.UpdatedAt });
        await Assert.That((await restarted.GetBeliefsForAgentAsync(NewId("nobody"))).Value).IsEmpty();
    }

    [Test]
    public async Task SaveBeliefReplacesTheStoredBeliefAndRejectsInvalidShapes()
    {
        await using var node = await StartNodeAsync();
        var store = new PostgresBeliefStore(node);
        var agent = NewId("agent");
        await store.UpdateBeliefAsync(agent, "analysis", success: true);

        await store.SaveBeliefAsync(new AgentBelief { AgentId = agent, TaskCategory = "analysis", Alpha = 7.5, Beta = 3.25, ObservationCount = 9 });
        var saved = (await store.GetBeliefAsync(agent, "analysis")).Value;

        await Assert.That(saved.Alpha).IsEqualTo(7.5);
        await Assert.That(saved.Beta).IsEqualTo(3.25);
        await Assert.That(saved.ObservationCount).IsEqualTo(9);
        await Assert.That(async () => await store.SaveBeliefAsync(new AgentBelief { AgentId = agent, TaskCategory = "analysis", Alpha = 0 }))
            .Throws<ArgumentOutOfRangeException>();
        await Assert.That(async () => await store.SaveBeliefAsync(new AgentBelief { AgentId = agent, TaskCategory = "analysis", Beta = double.NaN }))
            .Throws<ArgumentOutOfRangeException>();
    }

    [Test]
    public async Task TheTableBelongsToTheVersionedEffectsStore()
    {
        await using var node = await StartNodeAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(node);
        var connection = connectionScope.Connection;
        await using (var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var plan = await SchemaMigrator.PlanAsync("effects", transaction);
            await Assert.That(plan.State).IsEqualTo("current");
        }

        await using var placement = new NpgsqlCommand(
            "SELECT pg_catalog.to_regclass('bifrost_effects.agent_belief') IS NOT NULL", connection);
        await Assert.That(await placement.ExecuteScalarAsync() is true).IsTrue();
    }

    [Test]
    public async Task RegistrationReplacesAnEarlierBeliefStore()
    {
        await using var node = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(DatabaseVariable)!);
        var services = new ServiceCollection();
        services.AddSingleton<IBeliefStore>(_ => throw new InvalidOperationException("The earlier store must be replaced."));
        services.AddPostgresBeliefStore(node);

        await using var provider = services.BuildServiceProvider();

        await Assert.That(provider.GetRequiredService<IBeliefStore>()).IsTypeOf<PostgresBeliefStore>();
        await Assert.That(provider.GetServices<IBeliefStore>().Count()).IsEqualTo(1);
    }

    private static string NewId(string prefix) => $"{prefix}-{Guid.NewGuid():N}";

    private static async Task<NpgsqlDataSource> StartNodeAsync()
    {
        var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(DatabaseVariable)!);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
        await new PostgresAllocator().InitializeAsync(transaction);
        await new PostgresBeliefStore(dataSource).InitializeAsync(transaction);
        await FencedCommit.CommitOnceAsync(transaction);
        return dataSource;
    }

    internal sealed class SkipIfNoBeliefDatabaseAttribute()
        : SkipAttribute($"Set {DatabaseVariable} to a disposable PostgreSQL database")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(DatabaseVariable)));
    }
}
