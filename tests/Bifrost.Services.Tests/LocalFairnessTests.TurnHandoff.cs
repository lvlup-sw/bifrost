using System.Collections.Concurrent;
using System.Threading.Channels;

using Bifrost.Execution;
using Bifrost.Services;

namespace Bifrost.Services.Tests;

public sealed partial class LocalFairnessTests
{
    [Test]
    [Arguments(PoolOrdering.TenantRotation)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority)]
    public async Task CompletingWorkerRotatesThroughBothTenantsAndAllEightKeys(PoolOrdering ordering)
    {
        const int rounds = 5;
        const int count = 2 * 8 * rounds;
        var (compiled, job, fairness) = Compile(ordering, count, 1);
        var starts = new ConcurrentQueue<(string Tenant, string Key)>();
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", (context, turn, _) =>
        {
            starts.Enqueue((context.Tenant, turn.Key));
            return ValueTask.FromResult(turn.Number);
        }).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["documents"] = new()
            {
                Pending = count,
                PendingPerTenant = count,
                Concurrency = 1,
                FairnessKey = new() { Pending = rounds, Concurrency = 1 }, RelaxedStripeCount = ordering == PoolOrdering.TenantRotationRelaxedPriority ? 16 : null,
            },
        };
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits, null, null, null, [fairness]);
        dispatcher.SetPoolConcurrencyTarget("documents", 0);
        var tasks = new List<Task<int>>();
        foreach (var tenant in new[] { "one", "two" })
        {
            ProcessRounds(job, dispatcher, tasks, tenant);
        }

        dispatcher.SetPoolConcurrencyTarget("documents", 1);
        var results = await Task.WhenAll(tasks).WaitAsync(Timeout);
        await Assert.That(results.SequenceEqual(Enumerable.Range(0, count))).IsTrue();
        var expected = Enumerable.Range(0, count).Select(i => (i % 2 == 0 ? "one" : "two", $"k{i / 2 % 8}"));
        await Assert.That(starts.SequenceEqual(expected)).IsTrue();

        static void ProcessRounds(TypedJob<Turn, int> job, LocalDispatcher dispatcher, List<Task<int>> tasks, string tenant)
        {
            for (int round = 0; round < rounds; ++round)
            {
                for (int key = 0; key < 8; ++key)
                {
                    int id = tasks.Count;
                    var admitted = dispatcher.TryDispatch(job, new(tenant, Guid.NewGuid(), new($"op-{id}"),
                        DateTimeOffset.UtcNow.AddMinutes(1), new Turn($"k{key}", id, false)));
                    tasks.Add((admitted.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion);
                }
            }
        }
    }

    [Test]
    [Arguments(PoolOrdering.TenantRotation)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority)]
    public async Task CompletingWorkersHonorAContractedTargetAndAJoiningTenant(PoolOrdering ordering)
    {
        const int count = 32;
        var (compiled, job, fairness) = Compile(ordering, count, 2);
        var starts = Channel.CreateUnbounded<(string Tenant, Turn Turn)>();
        var holds = Enumerable.Range(0, count + 1)
            .Select(_ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).ToArray();
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", async (context, turn, token) =>
        {
            starts.Writer.TryWrite((context.Tenant, turn));
            await holds[turn.Number].Task.WaitAsync(token);
            return turn.Number;
        }).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["documents"] = new()
            {
                Pending = count,
                PendingPerTenant = count,
                Concurrency = 4,
                FairnessKey = new() { Pending = 2, Concurrency = 1 }, RelaxedStripeCount = ordering == PoolOrdering.TenantRotationRelaxedPriority ? 16 : null,
            },
        };
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits, null, null, null, [fairness]);
        dispatcher.SetPoolConcurrencyTarget("documents", 0);
        var tasks = Enumerable.Range(0, count).Select(i => Submit(i < 16 ? "one" : "two", $"k{i % 8}", i)).ToList();
        dispatcher.SetPoolConcurrencyTarget("documents", 4);
        try
        {
            var running = new List<(string Tenant, Turn Turn)>();
            for (int i = 0; i < 4; ++i) running.Add(await starts.Reader.ReadAsync().AsTask().WaitAsync(Timeout));
            await Assert.That(running.GroupBy(item => item.Tenant).All(group => group.Count() == 2)).IsTrue();
            await Assert.That(running.DistinctBy(item => (item.Tenant, item.Turn.Key)).Count()).IsEqualTo(4);
            dispatcher.SetPoolConcurrencyTarget("documents", 1);
            tasks.Add(Submit("new", "k0", count));
            for (int i = 0; i < 3; ++i)
            {
                holds[running[i].Turn.Number].SetResult();
                int target = 3 - i;
                await AssertActiveCountAsync(dispatcher, target);
                await Assert.That(starts.Reader.TryPeek(out _)).IsFalse();
            }

            holds[running[3].Turn.Number].SetResult();
            var next = await starts.Reader.ReadAsync().AsTask().WaitAsync(Timeout);
            await Assert.That(next.Tenant).IsEqualTo("new");
            await Assert.That(dispatcher.ReadPoolConcurrency("documents").Active).IsEqualTo(1);
        }
        finally
        {
            foreach (var hold in holds) hold.TrySetResult();
        }

        var results = await Task.WhenAll(tasks).WaitAsync(Timeout);
        await Assert.That(results.SequenceEqual(Enumerable.Range(0, count + 1))).IsTrue();

        Task<int> Submit(string tenant, string key, int id) => (dispatcher.TryDispatch(job, new(tenant, Guid.NewGuid(),
            new($"op-{id}"), DateTimeOffset.UtcNow.AddMinutes(1), new Turn(key, id, false))).Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion;

        static async ValueTask AssertActiveCountAsync(LocalDispatcher dispatcher, int target)
        {
            await Assert.That(SpinWait.SpinUntil(() => dispatcher.ReadPoolConcurrency("documents").Active == target, Timeout)).IsTrue();
        }
    }
}
