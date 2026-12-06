using Strategos.Execution;
using Strategos.Services;

namespace Strategos.Services.Tests;

public sealed partial class LocalFairnessTests
{
    [Test]
    public async Task EachScopeEnforcesItsOwnActiveAndPendingLimit()
    {
        using var timer = new CancellationTokenSource(Timeout);
        var ct = timer.Token;
        var (compiled, job, fairness) = Compile(PoolOrdering.TenantRotationRelaxedPriority, 6, 2);
        var saturated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var active = new HashSet<(string Tenant, string Key)>();
        var gate = new Lock();
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", async (ctx, turn, _) =>
        {
            lock (gate)
            {
                if (!active.Add((ctx.Tenant, turn.Key))) throw new InvalidOperationException("Concurrent key cap exceeded.");
                if (active.Count(entry => entry.Tenant == ctx.Tenant) > 2) throw new InvalidOperationException("Tenant cap exceeded.");
                if (active.Count > 3) throw new InvalidOperationException("Pool cap exceeded.");
                if (active.Count == 3) saturated.TrySetResult();
            }

            try
            {
                await release.Task.WaitAsync(ct);
                return turn.Number;
            }
            finally
            {
                lock (gate) active.Remove((ctx.Tenant, turn.Key));
            }
        }).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["documents"] = new(6, 4, 3, TimeSpan.Zero)
            {
                FairnessKey = new(2, 1), RelaxedStripeCount = 1, UseConcurrentKeyedDequeue = true,
            },
        };
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits, null, null, null, [fairness]);
        dispatcher.SetPoolConcurrencyTarget("documents", 0);
        int id = 0;
        var first = Submit("A", "x");
        var second = Submit("A", "x");
        await Assert.That(Submit("A", "x").Outcome).IsEqualTo(LocalAdmissionOutcome.FairnessKeyFull);
        var third = Submit("A", "y");
        var fourth = Submit("A", "z");
        await Assert.That(Submit("A", "another").Outcome).IsEqualTo(LocalAdmissionOutcome.TenantFull);
        var fifth = Submit("B", "u");
        var sixth = Submit("B", "u");
        await Assert.That(Submit("C", "other").Outcome).IsEqualTo(LocalAdmissionOutcome.PoolFull);
        var accepted = new[] { first, second, third, fourth, fifth, sixth };
        try
        {
            dispatcher.SetPoolConcurrencyTarget("documents", 3);
            await saturated.Task.WaitAsync(ct);
            await Assert.That(dispatcher.ReadTenantPending("documents", "A")).IsEqualTo(2);
            await Assert.That(dispatcher.ReadTenantPending("documents", "B")).IsEqualTo(1);
            await Assert.That(dispatcher.ReadPoolConcurrency("documents").Active).IsEqualTo(3);
        }
        finally
        {
            release.TrySetResult();
        }

        await Task.WhenAll(accepted.Select(a => a.Ticket!.Completion.WaitAsync(ct))).WaitAsync(ct);
        await Assert.That(dispatcher.ReadTenantPending("documents", "A")).IsEqualTo(0);
        await Assert.That(dispatcher.ReadTenantPending("documents", "B")).IsEqualTo(0);

        LocalAdmission<int> Submit(string tenant, string key) => dispatcher.TryDispatch(job, new(tenant, Guid.NewGuid(),
            new($"job-{++id}"), DateTimeOffset.UtcNow.AddMinutes(1), new Turn(key, id, false)));
    }

    // The first hot handler holds a slot throughout cold admission. Only one worker
    // can possibly receive the next reservation, making first service observable.
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task StalledWorkerCannotSpendOldGrantsAfterACompetitorJoins(bool newTenant)
    {
        const int backlog = 12;
        using var timer = new CancellationTokenSource(Timeout);
        var ct = timer.Token;
        TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
        var stalled = Signal();
        var running = Signal();
        var reused = Signal();
        var startReuse = Signal();
        var finishReused = Signal();
        var finishStalled = Signal();
        var coldStarted = Signal();
        var finishCold = Signal();
        var (compiled, job, fairness) = Compile(PoolOrdering.TenantRotationRelaxedPriority, backlog + 1, 2);
        var starts = new int[backlog + 1];
        int distinctHot = 0;
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", async (_, turn, _) =>
        {
            Interlocked.Increment(ref starts[turn.Number]);
            if (turn.Number == backlog)
            {
                coldStarted.TrySetResult();
                await finishCold.Task.WaitAsync(ct);
            }
            else
            {
                switch (Interlocked.Increment(ref distinctHot))
                {
                    case 1:
                        stalled.TrySetResult();
                        await finishStalled.Task.WaitAsync(ct);
                        break;
                    case 2:
                        running.TrySetResult();
                        await startReuse.Task.WaitAsync(ct);
                        break;
                    case 3:
                        reused.TrySetResult();
                        await finishReused.Task.WaitAsync(ct);
                        break;
                }
            }

            return turn.Number;
        }).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["documents"] = new(backlog + 1, backlog, 2, TimeSpan.Zero)
            {
                FairnessKey = new(backlog, 2), RelaxedStripeCount = 1, UseConcurrentKeyedDequeue = true,
            },
        };
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits, null, null, null, [fairness]);
        dispatcher.SetPoolConcurrencyTarget("documents", 0);
        var work = Enumerable.Range(0, backlog).Select(i => Submit("A", "hot", i)).ToList();

        try
        {
            dispatcher.SetPoolConcurrencyTarget("documents", 2);
            await Task.WhenAll(stalled.Task, running.Task).WaitAsync(ct);
            startReuse.SetResult();
            await reused.Task.WaitAsync(ct);
            work.Add(Submit(newTenant ? "B" : "A", newTenant ? "hot" : "cold", backlog));
            finishReused.SetResult();
            await coldStarted.Task.WaitAsync(ct);
            await Assert.That(Volatile.Read(ref distinctHot)).IsEqualTo(3);
            dispatcher.SetPoolConcurrencyTarget("documents", 1);
            finishStalled.SetResult();
            while (dispatcher.ReadPoolConcurrency("documents").Active > 1) await Task.Delay(1, ct);
            await Assert.That(dispatcher.ReadTenantPending("documents", "A")).IsEqualTo(backlog - 3);
            await Assert.That(Volatile.Read(ref distinctHot)).IsEqualTo(3);
            finishCold.SetResult();
            await Task.WhenAll(work).WaitAsync(ct);
            await Assert.That(starts.All(count => count == 1)).IsTrue();
        }
        finally
        {
            startReuse.TrySetResult();
            finishReused.TrySetResult();
            finishStalled.TrySetResult();
            finishCold.TrySetResult();
        }

        Task<int> Submit(string tenant, string key, int id) => dispatcher.TryDispatch(job, new(tenant, Guid.NewGuid(),
            new($"job-{id}"), DateTimeOffset.UtcNow.AddMinutes(1), new Turn(key, id, false))).Ticket!.Completion;
    }
}
