using Bifrost.Execution;
using Bifrost.Services;

namespace Bifrost.Services.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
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
            ["documents"] = new()
            {
                Pending = 6,
                PendingPerTenant = 4,
                Concurrency = 3,
                FairnessKey = new() { Pending = 2, Concurrency = 1 }, RelaxedStripeCount = 1,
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

        await Task.WhenAll(accepted.Select(a => (a.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.WaitAsync(ct))).WaitAsync(ct);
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
            ["documents"] = new()
            {
                Pending = backlog + 1,
                PendingPerTenant = backlog,
                Concurrency = 2,
                FairnessKey = new() { Pending = backlog, Concurrency = 2 }, RelaxedStripeCount = 1,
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

    // Two hot concurrent keys rotate through a multi-key window until a shallow cold key or a second
    // tenant arrives. The arrival revokes the window. A new tenant claims the next turn. A cold key joins
    // the tail of the key rotation, so it waits behind at most one turn of each eligible hot key.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ColdKeyOrTenantRevokesMultiKeyWindowAndPreservesActiveAccounting(bool newTenant)
    {
        const int stripes = 4;
        const int hotKeys = 2;
        const int perHotKey = 12;
        const int totalHot = perHotKey * hotKeys;
        using var timer = new CancellationTokenSource(Timeout);
        var ct = timer.Token;
        TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstEntered = Signal();
        var secondEntered = Signal();
        var thirdEntered = Signal();
        var coldEntered = Signal();
        var releaseFirst = Signal();
        var releaseSecond = Signal();
        var releaseThird = Signal();
        var releaseCold = Signal();
        var (compiled, job, fairness) = Compile(PoolOrdering.TenantRotationRelaxedPriority, totalHot + 2, 2);
        var starts = new int[totalHot + 1];
        int hotTurns = 0;
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", async (_, turn, _) =>
        {
            Interlocked.Increment(ref starts[turn.Number]);
            if (turn.Number == totalHot)
            {
                coldEntered.TrySetResult();
                await releaseCold.Task.WaitAsync(ct);
                return turn.Number;
            }

            switch (Interlocked.Increment(ref hotTurns))
            {
                case 1:
                    firstEntered.TrySetResult();
                    await releaseFirst.Task.WaitAsync(ct);
                    break;
                case 2:
                    secondEntered.TrySetResult();
                    await releaseSecond.Task.WaitAsync(ct);
                    break;
                case 3:
                    thirdEntered.TrySetResult();
                    await releaseThird.Task.WaitAsync(ct);
                    break;
            }

            return turn.Number;
        }).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["documents"] = new()
            {
                Pending = totalHot + 2,
                PendingPerTenant = totalHot + 1,
                Concurrency = 2,
                FairnessKey = new() { Pending = perHotKey, Concurrency = 2 }, RelaxedStripeCount = stripes,
            },
        };
        var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits, null, null, null, [fairness]);
        dispatcher.SetPoolConcurrencyTarget("documents", 0);
        var work = new List<Task<int>>(totalHot + 1);
        for (int i = 0; i < totalHot; i++)
        {
            work.Add(Submit("A", i % 2 == 0 ? "hot-0" : "hot-1", i));
        }

        try
        {
            dispatcher.SetPoolConcurrencyTarget("documents", 2);
            await Task.WhenAll(firstEntered.Task, secondEntered.Task).WaitAsync(ct);
            releaseSecond.SetResult();
            await thirdEntered.Task.WaitAsync(ct);
            work.Add(Submit(newTenant ? "B" : "A", newTenant ? "hot-0" : "cold", totalHot));
            releaseThird.SetResult();
            await coldEntered.Task.WaitAsync(ct);
            int hotAtCold = Volatile.Read(ref hotTurns);
            await Assert.That(hotAtCold).IsGreaterThanOrEqualTo(3);
            await Assert.That(hotAtCold).IsLessThanOrEqualTo(newTenant ? 3 : 3 + hotKeys);
            dispatcher.SetPoolConcurrencyTarget("documents", 1);
            releaseFirst.SetResult();
            while (dispatcher.ReadPoolConcurrency("documents").Active > 1) await Task.Delay(1, ct);
            await Assert.That(dispatcher.ReadTenantPending("documents", "A")).IsEqualTo(totalHot - hotAtCold);
            await Assert.That(Volatile.Read(ref hotTurns)).IsEqualTo(hotAtCold);
            releaseCold.SetResult();
            await Task.WhenAll(work).WaitAsync(ct);
            await Assert.That(starts.All(count => count == 1)).IsTrue();
            await Assert.That(dispatcher.ReadTenantPending("documents", "A")).IsEqualTo(0);
            await dispatcher.DisposeAsync().AsTask().WaitAsync(Timeout);
            await Assert.That(dispatcher.ReadPoolConcurrency("documents").Active).IsEqualTo(0);
        }
        finally
        {
            releaseFirst.TrySetResult();
            releaseSecond.TrySetResult();
            releaseThird.TrySetResult();
            releaseCold.TrySetResult();
            await dispatcher.DisposeAsync().AsTask().WaitAsync(Timeout);
        }

        Task<int> Submit(string tenant, string key, int id) => dispatcher.TryDispatch(job, new(tenant, Guid.NewGuid(),
            new($"job-{id}"), DateTimeOffset.UtcNow.AddMinutes(1), new Turn(key, id, false))).Ticket!.Completion;
    }

    // Exercise both mid-promotion branches: below half-mirrored (drops growing queue on drain) and at or
    // above half-mirrored (completes promotion into the concurrent queue on dispatch).
    [Test]
    [Arguments(17)]
    [Arguments(28)]
    public async Task MidPromotionDrainWithSharedCallerCancellationSettlesEveryTicketOnce(int hotDepth)
    {
        const int stripes = 16;
        int total = hotDepth + 4;
        var (compiled, job, fairness) = Compile(PoolOrdering.TenantRotationRelaxedPriority, total, 4);
        var starts = new int[total];
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", (_, turn, _) =>
        {
            Interlocked.Increment(ref starts[turn.Number]);
            return ValueTask.FromResult(turn.Number);
        }).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["documents"] = new()
            {
                Pending = total,
                PendingPerTenant = total,
                Concurrency = 4,
                FairnessKey = new() { Pending = total, Concurrency = 4 }, RelaxedStripeCount = stripes,
            },
        };
        var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits, null, null, null, [fairness]);
        try
        {
            dispatcher.SetPoolConcurrencyTarget("documents", 0);
            using var cancelledCaller = new CancellationTokenSource();
            using var survivingCaller = new CancellationTokenSource();
            var cancelled = new List<Task<int>>();
            var survivors = new List<(int Id, Task<int> Completion)>();
            for (int i = 0; i < hotDepth; i++)
            {
                ProcessHotDepth(job, dispatcher, cancelledCaller, survivingCaller, cancelled, survivors, i);
            }

            for (int i = hotDepth; i < total; i++)
            {
                var task = dispatcher.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"cold-{i}"),
                    DateTimeOffset.UtcNow.AddMinutes(1), new Turn("cold", i, false)), survivingCaller.Token).Ticket!.Completion;
                survivors.Add((i, task));
            }

            await cancelledCaller.CancelAsync();
            await Assert.That(cancelled.All(task => task.IsCanceled)).IsTrue();
            dispatcher.SetPoolConcurrencyTarget("documents", 4);
            foreach (var (id, completion) in survivors)
            {
                await Assert.That(await completion.WaitAsync(Timeout)).IsEqualTo(id);
                await Assert.That(starts[id]).IsEqualTo(1);
            }

            await Assert.That(dispatcher.ReadTenantPending("documents", "tenant")).IsEqualTo(0);
            await dispatcher.DisposeAsync().AsTask().WaitAsync(Timeout);
            await Assert.That(dispatcher.ReadPoolConcurrency("documents").Active).IsEqualTo(0);
        }
        finally
        {
            await dispatcher.DisposeAsync().AsTask().WaitAsync(Timeout);
        }

        static void ProcessHotDepth(
            TypedJob<Turn, int> job,
            LocalDispatcher dispatcher,
            CancellationTokenSource cancelledCaller,
            CancellationTokenSource survivingCaller,
            List<Task<int>> cancelled,
            List<(int Id, Task<int> Completion)> survivors,
            int i)
        {
            bool cancel = i % stripes == 0;
            var task = dispatcher.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"hot-{i}"),
                DateTimeOffset.UtcNow.AddMinutes(1), new Turn("hot", i, false)),
                cancel ? cancelledCaller.Token : survivingCaller.Token).Ticket!.Completion;
            if (cancel) cancelled.Add(task);
            else survivors.Add((i, task));
        }
    }

    [Test]
    [Arguments(1, 1)]
    [Arguments(1, 4)]
    [Arguments(3, 3)]
    public async Task LiveWorkerWindowTopUpAdmissionsSettleEveryTicketAcrossHotMultiKeyAndMultiTenantScopes(
        int tenantCount,
        int keysPerTenant)
    {
        const int stripes = 16;
        const int preloadPerScope = stripes * 2;
        const int producers = 6;
        const int livePerProducer = 120;
        int scopeCount = tenantCount * keysPerTenant;
        int preloadTotal = scopeCount * preloadPerScope;
        int liveTotal = producers * livePerProducer;
        int totalCapacity = preloadTotal + liveTotal + 64;

        using var timer = new CancellationTokenSource(Timeout);
        var ct = timer.Token;
        var (compiled, job, fairness) = Compile(PoolOrdering.TenantRotationRelaxedPriority, totalCapacity, 4);
        int probeId = preloadTotal + liveTotal;
        var executions = new int[probeId + 1];
        int started = 0;
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", async (_, turn, token) =>
        {
            token.ThrowIfCancellationRequested();
            if (Interlocked.Increment(ref started) == 4)
            {
                ready.TrySetResult();
            }

            await release.Task.WaitAsync(ct);
            if ((turn.Number & 31) == 0)
            {
                await Task.Yield();
            }

            Interlocked.Increment(ref executions[turn.Number]);
            return turn.Number + 1000;
        }).Build();

        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["documents"] = new()
            {
                Pending = totalCapacity,
                PendingPerTenant = totalCapacity,
                Concurrency = 4,
                FairnessKey = new() { Pending = totalCapacity, Concurrency = 4 },
                RelaxedStripeCount = stripes,
            },
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits, null, null, null, [fairness]);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(2);
        dispatcher.SetPoolConcurrencyTarget("documents", 0);

        var preloadTasks = new Task<int>[preloadTotal];
        int preloadIdx = 0;
        for (int t = 0; t < tenantCount; t++)
        {
            string tenantName = $"tenant-{t}";
            for (int k = 0; k < keysPerTenant; k++)
            {
                string keyName = $"key-{k}";
                for (int i = 0; i < preloadPerScope; i++)
                {
                    int id = preloadIdx++;
                    var adm = dispatcher.TryDispatch(job, new(tenantName, Guid.NewGuid(), new($"pre-{id}"), deadline, new Turn(keyName, id, false)));
                    await Assert.That(adm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
                    preloadTasks[id] = (adm.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion;
                }
            }
        }

        using var sharedSurvivingCts = new CancellationTokenSource();
        using var midCancelCts = new CancellationTokenSource();
        dispatcher.SetPoolConcurrencyTarget("documents", 4);

        LocalValueAdmission<int> probe;
        try
        {
            await ready.Task.WaitAsync(ct);
            probe = dispatcher.TryDispatchValue(job, new("tenant-0", Guid.NewGuid(), new("probe"), deadline, new Turn("key-0", probeId, false)));
            await Assert.That(probe.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            await Assert.That(dispatcher.ReadLiveGrants("documents")).IsGreaterThan(0);
        }
        finally
        {
            release.TrySetResult();
        }

        var producerTasks = Enumerable.Range(0, producers).Select(p => Task.Run(async () =>
        {
            for (int i = 0; i < livePerProducer; i++)
            {
                int id = preloadTotal + (p * livePerProducer) + i;
                string tenantName = $"tenant-{(id / keysPerTenant) % tenantCount}";
                string keyName = $"key-{id % keysPerTenant}";
                var req = new LocalDispatchRequest<Turn>(tenantName, Guid.NewGuid(), new($"live-{id}"), deadline, new Turn(keyName, id, false));
                if ((i % 19) == 0)
                {
                    var cancelledAdm = dispatcher.TryDispatchValue(job, req, midCancelCts.Token);
                    if (p == 0 && i == 38)
                    {
                        await midCancelCts.CancelAsync();
                    }

                    if (cancelledAdm.Outcome == LocalAdmissionOutcome.Cancelled)
                    {
                        await Assert.That(midCancelCts.IsCancellationRequested).IsTrue();
                    }
                    else
                    {
                        await Assert.That(cancelledAdm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
                        try
                        {
                            int res = await cancelledAdm.Ticket.Completion;
                            await Assert.That(res).IsEqualTo(id + 1000);
                        }
                        catch (OperationCanceledException)
                        {
                        }
                    }
                }
                else if ((i & 1) == 0)
                {
                    var valAdm = dispatcher.TryDispatchValue(job, req, sharedSurvivingCts.Token);
                    await Assert.That(valAdm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
                    await Assert.That(await valAdm.Ticket.Completion).IsEqualTo(id + 1000);
                    await Assert.That(Volatile.Read(ref executions[id])).IsEqualTo(1);
                }
                else
                {
                    var taskAdm = dispatcher.TryDispatch(job, req, sharedSurvivingCts.Token);
                    await Assert.That(taskAdm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
                    await Assert.That(await taskAdm.Ticket!.Completion.WaitAsync(ct)).IsEqualTo(id + 1000);
                    await Assert.That(Volatile.Read(ref executions[id])).IsEqualTo(1);
                }
            }
        }, ct)).ToArray();

        await Task.WhenAll(producerTasks).WaitAsync(ct);
        await Assert.That(await probe.Ticket.Completion.AsTask().WaitAsync(ct)).IsEqualTo(probeId + 1000);
        for (int i = 0; i < preloadTotal; i++)
        {
            await Assert.That(await preloadTasks[i].WaitAsync(ct)).IsEqualTo(i + 1000);
            await Assert.That(executions[i]).IsEqualTo(1);
        }

        await dispatcher.WaitForIdleAsync(ct);
        for (int t = 0; t < tenantCount; t++)
        {
            await Assert.That(dispatcher.ReadTenantPending("documents", $"tenant-{t}")).IsEqualTo(0);
        }

        await Assert.That(dispatcher.ReadPoolConcurrency("documents").Active).IsEqualTo(0);
    }
}
