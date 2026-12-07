using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

using Microsoft.Extensions.Time.Testing;

using Strategos.Builders;
using Strategos.Execution;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Services.Tests;

public sealed partial class LocalExecutionTests
{
    [Test]
    [NotInParallel]
    [Arguments(PoolOrdering.FirstInFirstOut, 4, 4, false)]
    [Arguments(PoolOrdering.FirstInFirstOut, 4, 4, true)]
    [Arguments(PoolOrdering.FirstInFirstOut, 4, 1, false)]
    [Arguments(PoolOrdering.FirstInFirstOut, 4, 1, true)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority, 4, 4, false)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority, 4, 4, true)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority, 4, 1, false)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority, 4, 1, true)]
    public async Task MultiCoreLockStripedStressConservesEveryAdmittedTicketExactlyOnce(
        PoolOrdering ordering, int poolConcurrency, int perTenantConcurrency, bool useValueApi)
    {
        const int producers = 8;
        const int perProducer = 512;
        const int totalOps = producers * perProducer;
        const int tenantCount = 8;
        using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("fast-conservation");
        var intSchema = new Schema<int>("stress.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(ordering)
            .PendingCapacity(totalOps, 1, totalOps)
            .PerTenantConcurrency(perTenantConcurrency);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("stress.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service!;

        int currentActive = 0;
        var activeByTenant = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var executedCounts = new int[totalOps];
        var workIds = new ConcurrentBag<Guid>();

        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "stress.compute", async (ctx, id, _) =>
        {
            if (ctx.WorkId == Guid.Empty || ctx.AttemptId == Guid.Empty)
            {
                throw new InvalidOperationException("Expected non-empty ephemeral WorkId and AttemptId.");
            }

            int globalRunning = Interlocked.Increment(ref currentActive);
            int tenantRunning = activeByTenant.AddOrUpdate(ctx.Tenant, 1, static (_, c) => c + 1);
            try
            {
                if (globalRunning > poolConcurrency)
                {
                    throw new InvalidOperationException($"Pool concurrency exceeded: {globalRunning} > {poolConcurrency}");
                }

                if (tenantRunning > perTenantConcurrency)
                {
                    throw new InvalidOperationException($"Tenant concurrency exceeded: {tenantRunning} > {perTenantConcurrency}");
                }

                Interlocked.Increment(ref executedCounts[id]);
                workIds.Add(ctx.WorkId);
                if ((id & 15) == 0)
                {
                    await Task.Yield();
                }

                return id * 3 + 7;
            }
            finally
            {
                activeByTenant.AddOrUpdate(ctx.Tenant, 0, static (_, c) => c - 1);
                Interlocked.Decrement(ref currentActive);
            }
        }).Build();

        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = new(totalOps, totalOps, poolConcurrency, ordering == PoolOrdering.FirstInFirstOut ? TimeSpan.Zero : TimeSpan.FromSeconds(5)),
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        using var startGate = new ManualResetEventSlim();

        var tasks = Enumerable.Range(0, producers).Select(p => Task.Run(async () =>
        {
            startGate.Wait(ct);
            int baseId = p * perProducer;
            for (int offset = 0; offset < perProducer; offset++)
            {
                int id = baseId + offset;
                string tenant = $"t-{id % tenantCount}";
                var kind = (id % 5) switch
                {
                    0 => PoolWorkClass.Interactive,
                    1 => PoolWorkClass.Default,
                    _ => PoolWorkClass.Batch,
                };
                var req = new LocalDispatchRequest<int>(tenant, Guid.NewGuid(), new($"op-{id}"), deadline, id, kind);
                if (useValueApi)
                {
                    var admission = dispatcher.TryDispatchValue(job, req);
                    await Assert.That(admission.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
                    await Assert.That(admission.Accepted).IsTrue();
                    await Assert.That(admission.Ticket.WorkId).IsNotEqualTo(Guid.Empty);
                    int value = await admission.Ticket.Completion;
                    await Assert.That(value).IsEqualTo(id * 3 + 7);
                }
                else
                {
                    var admission = dispatcher.TryDispatch(job, req);
                    await Assert.That(admission.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
                    await Assert.That(admission.Ticket!.WorkId).IsNotEqualTo(Guid.Empty);
                    int value = await admission.Ticket.Completion.WaitAsync(ct);
                    await Assert.That(value).IsEqualTo(id * 3 + 7);
                }
            }
        }, ct)).ToArray();

        startGate.Set();
        await Task.WhenAll(tasks).WaitAsync(ct);
        await dispatcher.WaitForIdleAsync(ct);

        await Assert.That(executedCounts.All(c => c == 1)).IsTrue();
        await Assert.That(workIds.Distinct().Count()).IsEqualTo(totalOps);
        var health = dispatcher.FindPoolHealth("work")!.Value;
        await Assert.That(health.Pending).IsEqualTo(0);
        await Assert.That(health.Concurrency.Active).IsEqualTo(0);
        for (int t = 0; t < tenantCount; t++)
        {
            await Assert.That(dispatcher.ReadTenantPending("work", $"t-{t}")).IsEqualTo(0);
        }
    }

    [Test]
    [NotInParallel]
    [Arguments(PoolOrdering.FirstInFirstOut)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority)]
    public async Task FastStripedRacesAgainstTargetZeroWaitForIdleAndGracefulStopNeverStrandItems(PoolOrdering ordering)
    {
        const int rounds = 12;
        const int perRound = 192;
        using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("fast-drain-race");
        var intSchema = new Schema<int>("race.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(ordering)
            .PendingCapacity(perRound * 2, 1, perRound * 2)
            .PerTenantConcurrency(4);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("race.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service!;

        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        for (int round = 0; round < rounds; round++)
        {
            int executed = 0;
            var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "race.compute", async (_, id, _) =>
            {
                if ((id & 7) == 0)
                {
                    await Task.Yield();
                }

                Interlocked.Increment(ref executed);
                return id + 1;
            }).Build();

            var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
            {
                ["work"] = new(perRound * 2, perRound * 2, 4, TimeSpan.Zero),
            };

            var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
            var completions = new ConcurrentBag<Task<int>>();

            var toggler = Task.Run(async () =>
            {
                dispatcher.SetPoolConcurrencyTarget("work", 0);
                await Task.Yield();
                dispatcher.SetPoolConcurrencyTarget("work", 4);
                await Task.Yield();
                dispatcher.SetPoolConcurrencyTarget("work", 1);
                if ((round & 1) == 0)
                {
                    dispatcher.SetPoolConcurrencyTarget("work", 0);
                }
            }, ct);

            var producers = Enumerable.Range(0, 4).Select(p => Task.Run(() =>
            {
                int start = p * (perRound / 4);
                for (int i = 0; i < perRound / 4; i++)
                {
                    int id = start + i;
                    var req = new LocalDispatchRequest<int>($"t-{id & 3}", Guid.NewGuid(), new($"op-{id}"), deadline, id);
                    var adm = dispatcher.TryDispatch(job, req);
                    if (adm.Outcome == LocalAdmissionOutcome.Accepted)
                    {
                        completions.Add(adm.Ticket!.Completion);
                    }
                }
            }, ct)).ToArray();

            await Task.WhenAll(producers).WaitAsync(ct);
            await toggler.WaitAsync(ct);
            if ((round & 1) == 1)
            {
                dispatcher.SetPoolConcurrencyTarget("work", 2);
                await dispatcher.WaitForIdleAsync(ct);
                var midHealth = dispatcher.FindPoolHealth("work")!.Value;
                await Assert.That(midHealth.Pending).IsEqualTo(0);
                await Assert.That(midHealth.Concurrency.Active).IsEqualTo(0);
            }

            await dispatcher.DisposeAsync().AsTask().WaitAsync(ct);
            var results = await Task.WhenAll(completions).WaitAsync(ct);
            await Assert.That(results.Length).IsEqualTo(perRound);
            await Assert.That(Volatile.Read(ref executed)).IsEqualTo(perRound);
            var finalHealth = dispatcher.FindPoolHealth("work")!.Value;
            await Assert.That(finalHealth.Accepting).IsFalse();
            await Assert.That(finalHealth.Pending).IsEqualTo(0);
            await Assert.That(finalHealth.Concurrency.Active).IsEqualTo(0);
        }
    }

    [Test]
    [NotInParallel]
    [Arguments(PoolOrdering.FirstInFirstOut)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority)]
    public async Task FastStripedConcurrentCancellationAndAbortSettleEveryTicketExactlyOnce(PoolOrdering ordering)
    {
        const int rounds = 8;
        const int totalOps = 512;
        using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("fast-abort-race");
        var intSchema = new Schema<int>("abort.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(ordering)
            .PendingCapacity(totalOps, 1, totalOps)
            .PerTenantConcurrency(4);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("abort.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service!;
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        for (int round = 0; round < rounds; round++)
        {
            var entered = new int[totalOps];
            var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "abort.compute", async (_, id, token) =>
            {
                Interlocked.Increment(ref entered[id]);
                await Task.Yield();
                token.ThrowIfCancellationRequested();
                return id;
            }).Build();

            var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
            {
                ["work"] = new(totalOps, totalOps, 4, TimeSpan.Zero),
            };

            var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
            using var sharedCaller = new CancellationTokenSource();
            var perTicketSources = Enumerable.Range(0, totalOps / 4).Select(_ => new CancellationTokenSource()).ToArray();
            var admitted = new ConcurrentBag<(int Id, Task<int> Completion)>();

            try
            {
                var producerTask = Parallel.ForEachAsync(Enumerable.Range(0, 8), ct, (p, _) =>
                {
                    int chunk = totalOps / 8;
                    int start = p * chunk;
                    for (int i = 0; i < chunk; i++)
                    {
                        int id = start + i;
                        var callerToken = (id & 3) switch
                        {
                            0 => sharedCaller.Token,
                            1 => perTicketSources[id >> 2].Token,
                            _ => CancellationToken.None,
                        };
                        var req = new LocalDispatchRequest<int>($"t-{id & 3}", Guid.NewGuid(), new($"op-{id}"), deadline, id);
                        var adm = dispatcher.TryDispatch(job, req, callerToken);
                        if (adm.Outcome == LocalAdmissionOutcome.Accepted)
                        {
                            admitted.Add((id, adm.Ticket!.Completion));
                        }
                    }

                    return ValueTask.CompletedTask;
                });

                var cancelSharedTask = Task.Run(async () =>
                {
                    await Task.Yield();
                    await sharedCaller.CancelAsync();
                }, ct);

                var cancelIndividualTask = Task.Run(() =>
                {
                    Parallel.ForEach(perTicketSources, s => s.Cancel());
                }, ct);

                await Task.WhenAll(producerTask, cancelSharedTask, cancelIndividualTask).WaitAsync(ct);
                await dispatcher.AbortAsync(ct);

                foreach (var (id, completion) in admitted)
                {
                    await Assert.That(entered[id]).IsLessThanOrEqualTo(1);
                    await Assert.That(completion.IsCompleted).IsTrue();
                    if (completion.IsCompletedSuccessfully)
                    {
                        await Assert.That(await completion).IsEqualTo(id);
                        await Assert.That(entered[id]).IsEqualTo(1);
                    }
                    else
                    {
                        await Assert.That(completion.IsCanceled).IsTrue();
                    }
                }

                var health = dispatcher.FindPoolHealth("work")!.Value;
                await Assert.That(health.Pending).IsEqualTo(0);
                await Assert.That(health.Concurrency.Active).IsEqualTo(0);
                await dispatcher.DisposeAsync().AsTask().WaitAsync(ct);
            }
            finally
            {
                foreach (var s in perTicketSources)
                {
                    s.Dispose();
                }
            }
        }
    }

    [Test]
    [NotInParallel]
    public async Task PooledValueAttemptSlabsAchieveZeroProducerAllocationAndRejectStaleTokenReuseSafely()
    {
        using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = watchdog.Token;
        var clock = new FakeTimeProvider(Start);

        var serviceBuilder = Service.Create("value-slab");
        var intSchema = new Schema<int>("slab.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(PoolOrdering.FirstInFirstOut)
            .PendingCapacity(64, 1, 64)
            .PerTenantConcurrency(2);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("slab.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service!;

        TaskCompletionSource? gateHold = null;
        TaskCompletionSource? gateEntered = null;

        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "slab.compute", async (_, id, token) =>
        {
            if (id == -999)
            {
                throw new InvalidOperationException("boom-value");
            }

            if (Volatile.Read(ref gateHold) is { } hold)
            {
                Volatile.Read(ref gateEntered)?.TrySetResult();
                await hold.Task.WaitAsync(token);
            }

            return id + 100;
        }).Build();

        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = new(4, 4, 1, TimeSpan.Zero),
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits, clock);
        var deadline = Start.AddMinutes(5);
        var prebuilt = Enumerable.Range(0, 64)
            .Select(i => new LocalDispatchRequest<int>("tenant", Guid.NewGuid(), new($"op-{i}"), deadline, i))
            .ToArray();

        for (int w = 0; w < 16; w++)
        {
            var warm = dispatcher.TryDispatchValue(job, prebuilt[w]);
            await Assert.That(await warm.Ticket.Completion).IsEqualTo(w + 100);
        }

        for (int pass = 0; pass < 4; pass++)
        {
            dispatcher.SetPoolConcurrencyTarget("work", 0);
            var w0 = dispatcher.TryDispatchValue(job, prebuilt[0]);
            var w1 = dispatcher.TryDispatchValue(job, prebuilt[1]);
            var w2 = dispatcher.TryDispatchValue(job, prebuilt[2]);
            var w3 = dispatcher.TryDispatchValue(job, prebuilt[3]);
            _ = dispatcher.TryDispatchValue(job, prebuilt[4]);
            dispatcher.SetPoolConcurrencyTarget("work", 1);
            await Assert.That(await w0.Ticket.Completion).IsEqualTo(100);
            await Assert.That(await w1.Ticket.Completion).IsEqualTo(101);
            await Assert.That(await w2.Ticket.Completion).IsEqualTo(102);
            await Assert.That(await w3.Ticket.Completion).IsEqualTo(103);
            await dispatcher.WaitForIdleAsync(ct);
        }

        dispatcher.SetPoolConcurrencyTarget("work", 0);
        long beforeThreadBytes = GC.GetAllocatedBytesForCurrentThread();
        var t0 = dispatcher.TryDispatchValue(job, prebuilt[0]);
        var t1 = dispatcher.TryDispatchValue(job, prebuilt[1]);
        var t2 = dispatcher.TryDispatchValue(job, prebuilt[2]);
        var t3 = dispatcher.TryDispatchValue(job, prebuilt[3]);
        var tFull = dispatcher.TryDispatchValue(job, prebuilt[4]);
        long producerBytes = GC.GetAllocatedBytesForCurrentThread() - beforeThreadBytes;

        await Assert.That(t0.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        await Assert.That(tFull.Outcome).IsEqualTo(LocalAdmissionOutcome.PoolFull);
        await Assert.That(tFull.Accepted).IsFalse();
        await Assert.That(producerBytes).IsEqualTo(0L);

        var waitingValue = dispatcher.DispatchValueAsync(job, prebuilt[5]).AsTask();
        await Assert.That(waitingValue.IsCompleted).IsFalse();

        dispatcher.SetPoolConcurrencyTarget("work", 1);
        await Assert.That(await t0.Ticket.Completion).IsEqualTo(100);
        await Assert.That(await t1.Ticket.Completion).IsEqualTo(101);
        await Assert.That(await t2.Ticket.Completion).IsEqualTo(102);
        await Assert.That(await t3.Ticket.Completion).IsEqualTo(103);
        var resumedValue = await waitingValue.WaitAsync(ct);
        await Assert.That(resumedValue.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        await Assert.That(await resumedValue.Ticket.Completion).IsEqualTo(105);

        var staleCopy = resumedValue.Ticket.Completion;
        var holdSource = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var enteredSource = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Volatile.Write(ref gateEntered, enteredSource);
        Volatile.Write(ref gateHold, holdSource);

        try
        {
            var activeReused = dispatcher.TryDispatchValue(job, prebuilt[10]);
            await enteredSource.Task.WaitAsync(ct);

            await Assert.ThrowsAsync<InvalidOperationException>(async () => await staleCopy);

            holdSource.TrySetResult();
            await Assert.That(await activeReused.Ticket.Completion).IsEqualTo(110);
        }
        finally
        {
            Volatile.Write(ref gateHold, null);
            holdSource.TrySetResult();
        }

        var faultReq = new LocalDispatchRequest<int>("tenant", Guid.NewGuid(), new("op-fault"), deadline, -999);
        var faulted = dispatcher.TryDispatchValue(job, faultReq);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await faulted.Ticket.Completion);

        using var cancelCts = new CancellationTokenSource();
        await cancelCts.CancelAsync();
        var cancelledFallback = dispatcher.TryDispatchValue(job, prebuilt[20], cancelCts.Token);
        await Assert.That(cancelledFallback.Outcome).IsEqualTo(LocalAdmissionOutcome.Cancelled);
    }

    [Test]
    [NotInParallel]
    public async Task PooledValueAttemptRejectsPrematurePendingGetResultAndConcurrentDoubleConsumptionWithoutCorruption()
    {
        using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("value-premature-race");
        var intSchema = new Schema<int>("slab.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(PoolOrdering.FirstInFirstOut)
            .PendingCapacity(16, 1, 16)
            .PerTenantConcurrency(2);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("slab.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service!;

        TaskCompletionSource? runHold = null;
        TaskCompletionSource? runEntered = null;
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "slab.compute", async (_, id, token) =>
        {
            if (Volatile.Read(ref runHold) is { } hold)
            {
                Volatile.Read(ref runEntered)?.TrySetResult();
                await hold.Task.WaitAsync(token);
            }

            return id * 10 + 3;
        }).Build();

        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = new(16, 16, 1, TimeSpan.Zero),
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        dispatcher.SetPoolConcurrencyTarget("work", 0);
        var queuedTicket = dispatcher.TryDispatchValue(job, new("tenant", Guid.NewGuid(), new("op-q"), deadline, 7)).Ticket;
        await Assert.That(() => queuedTicket.Completion.GetAwaiter().GetResult()).Throws<InvalidOperationException>();
        var secondQueued = dispatcher.TryDispatchValue(job, new("tenant", Guid.NewGuid(), new("op-q2"), deadline, 8)).Ticket;
        dispatcher.SetPoolConcurrencyTarget("work", 1);
        await Assert.That(await queuedTicket.Completion).IsEqualTo(73);
        await Assert.That(await secondQueued.Completion).IsEqualTo(83);
        await dispatcher.WaitForIdleAsync(ct);

        var holdTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var enteredTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Volatile.Write(ref runEntered, enteredTcs);
        Volatile.Write(ref runHold, holdTcs);
        try
        {
            var runningTicket = dispatcher.TryDispatchValue(job, new("tenant", Guid.NewGuid(), new("op-run"), deadline, 9)).Ticket;
            await enteredTcs.Task.WaitAsync(ct);
            await Assert.That(() => runningTicket.Completion.GetAwaiter().GetResult()).Throws<InvalidOperationException>();
            var waitingBehind = dispatcher.TryDispatchValue(job, new("tenant", Guid.NewGuid(), new("op-behind"), deadline, 11)).Ticket;
            holdTcs.TrySetResult();
            await Assert.That(await runningTicket.Completion).IsEqualTo(93);
            await Assert.That(await waitingBehind.Completion).IsEqualTo(113);
        }
        finally
        {
            Volatile.Write(ref runHold, null);
            holdTcs.TrySetResult();
        }

        for (int round = 0; round < 32; round++)
        {
            var sharedTicket = dispatcher.TryDispatchValue(job, new("tenant", Guid.NewGuid(), new($"op-race-{round}"), deadline, round)).Ticket;
            while (!sharedTicket.Completion.IsCompleted)
            {
                await Task.Yield();
            }

            int winners = 0;
            int losers = 0;
            int observedValue = -1;
            using var gate = new ManualResetEventSlim();
            var readers = Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
            {
                gate.Wait(ct);
                try
                {
                    int val = sharedTicket.Completion.GetAwaiter().GetResult();
                    Interlocked.Exchange(ref observedValue, val);
                    Interlocked.Increment(ref winners);
                }
                catch (InvalidOperationException)
                {
                    Interlocked.Increment(ref losers);
                }
            }, ct)).ToArray();

            gate.Set();
            await Task.WhenAll(readers).WaitAsync(ct);
            await Assert.That(winners).IsEqualTo(1);
            await Assert.That(losers).IsEqualTo(7);
            await Assert.That(observedValue).IsEqualTo(round * 10 + 3);
        }

        for (int verify = 0; verify < 16; verify++)
        {
            var next = dispatcher.TryDispatchValue(job, new("tenant", Guid.NewGuid(), new($"op-post-{verify}"), deadline, verify));
            await Assert.That(await next.Ticket.Completion).IsEqualTo(verify * 10 + 3);
        }
    }

    [Test]
    [NotInParallel]
    [Arguments(PoolOrdering.FirstInFirstOut)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority)]
    public async Task SingleSlotDirectStartRollbackNeverStrandsConcurrentQueuedTicket(PoolOrdering ordering)
    {
        using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("direct-rollback-race");
        var intSchema = new Schema<int>("rb.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(ordering)
            .PendingCapacity(1, 1, 1)
            .PerTenantConcurrency(1);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("rb.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service!;

        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, "rb.compute", static (_, id, _) => ValueTask.FromResult(id + 5))
            .Build();
        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = new(1, 1, 1, TimeSpan.Zero),
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        for (int round = 0; round < 64; round++)
        {
            var acceptedTasks = new ConcurrentBag<(int Id, Task<int> Task)>();
            using var start = new ManualResetEventSlim();
            var contenders = Enumerable.Range(0, 12).Select(t => Task.Run(async () =>
            {
                start.Wait(ct);
                for (int step = 0; step < 8; step++)
                {
                    int id = (round * 100) + (t * 8) + step;
                    string tenant = (step & 1) == 0 ? "t-a" : "t-b";
                    var req = new LocalDispatchRequest<int>(tenant, Guid.NewGuid(), new($"op-{id}"), deadline, id);
                    if ((step & 2) == 0)
                    {
                        var adm = dispatcher.TryDispatch(job, req);
                        if (adm.Outcome == LocalAdmissionOutcome.Accepted)
                        {
                            acceptedTasks.Add((id, adm.Ticket!.Completion));
                        }
                    }
                    else
                    {
                        var valAdm = dispatcher.TryDispatchValue(job, req);
                        if (valAdm.Accepted)
                        {
                            int res = await valAdm.Ticket.Completion;
                            if (res != id + 5)
                            {
                                throw new InvalidOperationException("Unexpected value ticket result.");
                            }
                        }
                    }
                }
            }, ct)).ToArray();

            start.Set();
            await Task.WhenAll(contenders).WaitAsync(ct);
            foreach (var (id, task) in acceptedTasks)
            {
                await Assert.That(await task.WaitAsync(ct)).IsEqualTo(id + 5);
            }

            await dispatcher.WaitForIdleAsync(ct);
        }
    }

    [Test]
    [NotInParallel]
    [Arguments(1, 8)]
    [Arguments(4, 1)]
    [Arguments(4, 4)]
    public async Task UnkeyedFirstInFirstOutPreservesExactAdmissionOrderAcrossSingleAndMultipleTenants(int tenantCount, int perTenantConcurrency)
    {
        const int count = 256;
        using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("fifo-exact-order");
        var intSchema = new Schema<int>("fifo.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(PoolOrdering.FirstInFirstOut)
            .PendingCapacity(count, 1, count)
            .PerTenantConcurrency(perTenantConcurrency);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("fifo.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service!;

        var executionOrder = new List<int>(count);
        var orderGate = new Lock();
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "fifo.compute", (_, id, _) =>
        {
            using (orderGate.EnterScope())
            {
                executionOrder.Add(id);
            }

            return ValueTask.FromResult(id);
        }).Build();

        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = new(count, count, 1, TimeSpan.Zero),
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        dispatcher.SetPoolConcurrencyTarget("work", 0);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        var completions = new Task<int>[count];

        for (int i = 0; i < count; i++)
        {
            string tenant = $"t-{i % tenantCount}";
            var kind = (i % 3) switch
            {
                0 => PoolWorkClass.Batch,
                1 => PoolWorkClass.Default,
                _ => PoolWorkClass.Interactive,
            };
            var adm = dispatcher.TryDispatch(job, new(tenant, Guid.NewGuid(), new($"op-{i}"), deadline, i, kind));
            await Assert.That(adm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            completions[i] = adm.Ticket!.Completion;
        }

        dispatcher.SetPoolConcurrencyTarget("work", 1);
        await Task.WhenAll(completions).WaitAsync(ct);
        await dispatcher.WaitForIdleAsync(ct);

        await Assert.That(executionOrder.Count).IsEqualTo(count);
        for (int i = 0; i < count; i++)
        {
            await Assert.That(executionOrder[i]).IsEqualTo(i);
        }
    }

    [Test]
    [NotInParallel]
    public async Task ConcurrentSharedCallerRelayCreationNeverMissesSynchronousCancel()
    {
        using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("relay-publish-race");
        var intSchema = new Schema<int>("relay.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(PoolOrdering.TenantRotationRelaxedPriority)
            .PendingCapacity(256, 1, 256)
            .PerTenantConcurrency(4);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("relay.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service!;

        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, "relay.compute", static (_, id, token) =>
            {
                token.ThrowIfCancellationRequested();
                return ValueTask.FromResult(id);
            }).Build();

        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = new(256, 256, 4, TimeSpan.Zero),
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        for (int round = 0; round < 48; round++)
        {
            dispatcher.SetPoolConcurrencyTarget("work", 0);
            using var sharedCts = new CancellationTokenSource();
            var sharedToken = sharedCts.Token;
            var accepted = new ConcurrentBag<Task<int>>();
            using var start = new ManualResetEventSlim();

            var producers = Enumerable.Range(0, 8).Select(p => Task.Run(() =>
            {
                start.Wait(ct);
                for (int i = 0; i < 16; i++)
                {
                    int id = (p * 16) + i;
                    var adm = dispatcher.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"op-{round}-{id}"), deadline, id), sharedToken);
                    if (adm.Outcome == LocalAdmissionOutcome.Accepted)
                    {
                        accepted.Add(adm.Ticket!.Completion);
                    }
                }
            }, ct)).ToArray();

            var canceller = Task.Run(() =>
            {
                start.Wait(ct);
                sharedCts.Cancel();
            }, ct);

            start.Set();
            await Task.WhenAll([.. producers, canceller]).WaitAsync(ct);

            foreach (var completion in accepted)
            {
                await Assert.That(completion.IsCanceled).IsTrue();
            }

            await Assert.That(dispatcher.FindPoolHealth("work")!.Value.Pending).IsEqualTo(0);
            dispatcher.SetPoolConcurrencyTarget("work", 4);
            await dispatcher.WaitForIdleAsync(ct);
        }
    }

    [Test]
    [NotInParallel]
    public async Task NoisyTenantAndBatchWatermarkBurstsNeverCausePhantomPoolFullForIsolatedCallers()
    {
        using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("isolation-guard");
        var intSchema = new Schema<int>("iso.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(PoolOrdering.TenantRotationRelaxedPriority)
            .PendingCapacity(16, 1, 16)
            .PerTenantConcurrency(4);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("iso.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service!;

        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, "iso.compute", static (_, id, _) => ValueTask.FromResult(id)).Build();
        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = new(16, 2, 4, TimeSpan.Zero)
            {
                PriorityAdmission = new(Batch: 0.25, Default: 0.75, Interactive: 1.0),
            },
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        dispatcher.SetPoolConcurrencyTarget("work", 0);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        await Assert.That(dispatcher.TryDispatch(job, new("noisy", Guid.NewGuid(), new("n-0"), deadline, 0, PoolWorkClass.Default)).Outcome)
            .IsEqualTo(LocalAdmissionOutcome.Accepted);
        await Assert.That(dispatcher.TryDispatch(job, new("noisy", Guid.NewGuid(), new("n-1"), deadline, 1, PoolWorkClass.Default)).Outcome)
            .IsEqualTo(LocalAdmissionOutcome.Accepted);

        using var stopHammer = new CancellationTokenSource();
        var noisyHammer = Enumerable.Range(0, 8).Select(t => Task.Run(() =>
        {
            int iter = 0;
            while (!stopHammer.IsCancellationRequested)
            {
                var outcome = dispatcher.TryDispatch(job, new("noisy", Guid.NewGuid(), new($"nh-{t}-{iter++}"), deadline, iter, PoolWorkClass.Default)).Outcome;
                if (outcome != LocalAdmissionOutcome.TenantFull)
                {
                    throw new InvalidOperationException($"Expected TenantFull for noisy tenant, got {outcome}.");
                }
            }
        }, ct)).ToArray();

        for (int cleanIdx = 0; cleanIdx < 5; cleanIdx++)
        {
            var cleanAdm = dispatcher.TryDispatch(job, new($"clean-{cleanIdx}", Guid.NewGuid(), new($"c-{cleanIdx}"), deadline, cleanIdx, PoolWorkClass.Interactive));
            await Assert.That(cleanAdm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        }

        var batchSpammer = Enumerable.Range(0, 8).Select(t => Task.Run(() =>
        {
            int iter = 0;
            while (!stopHammer.IsCancellationRequested)
            {
                var outcome = dispatcher.TryDispatch(job, new($"batch-t-{t}", Guid.NewGuid(), new($"b-{t}-{iter++}"), deadline, iter, PoolWorkClass.Batch)).Outcome;
                if (outcome != LocalAdmissionOutcome.WatermarkExceeded)
                {
                    throw new InvalidOperationException($"Expected WatermarkExceeded for batch above 0.25 ceiling, got {outcome}.");
                }
            }
        }, ct)).ToArray();

        for (int interactiveIdx = 0; interactiveIdx < 5; interactiveIdx++)
        {
            var interactiveAdm = dispatcher.TryDispatch(job, new($"prio-{interactiveIdx}", Guid.NewGuid(), new($"p-{interactiveIdx}"), deadline, interactiveIdx, PoolWorkClass.Interactive));
            await Assert.That(interactiveAdm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        }

        await stopHammer.CancelAsync();
        await Task.WhenAll([.. noisyHammer, .. batchSpammer]).WaitAsync(ct);
        dispatcher.SetPoolConcurrencyTarget("work", 4);
        await dispatcher.WaitForIdleAsync(ct);
    }

    [Test]
    [NotInParallel]
    [Arguments(PoolOrdering.FirstInFirstOut)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority)]
    public async Task FastEngineMaintainsExactBlockedTelemetryAndEvictsIdleTenantsUnderHighCardinalityChurn(PoolOrdering ordering)
    {
        using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("fast-telemetry-evict");
        var strSchema = new Schema<string>("tel.str");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(ordering)
            .PendingCapacity(16, 1, 16)
            .PerTenantConcurrency(1);
        var jobDecl = serviceBuilder.Job("compute", 1, strSchema, strSchema).In(pool).Handler("tel.compute");
        var job = TypedJob<string, string>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service!;

        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "tel.compute", async (_, input, token) =>
        {
            if (input == "hold")
            {
                started.TrySetResult();
                await release.Task.WaitAsync(ct).WaitAsync(token);
            }

            return input;
        }).Build();

        var observed = new ConcurrentQueue<(string Name, double Value)>();
        using var listener = new MeterListener
        {
            InstrumentPublished = static (instrument, owner) =>
            {
                if (instrument.Meter.Name == "Bifrost.Execution")
                {
                    owner.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, _, _) => observed.Enqueue((instrument.Name, value)));
        listener.SetMeasurementEventCallback<double>((instrument, value, _, _) => observed.Enqueue((instrument.Name, value)));
        listener.Start();

        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = new(16, 2, 1, TimeSpan.Zero),
        };

        var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        using var cancelBlocked = new CancellationTokenSource();

        var running = dispatcher.TryDispatch(job, new("t-held", Guid.NewGuid(), new("op-1"), deadline, "hold"));
        await started.Task.WaitAsync(ct);

        var blocked = dispatcher.TryDispatch(job, new("t-held", Guid.NewGuid(), new("op-2"), deadline, "blocked"), cancelBlocked.Token);
        var ready = dispatcher.TryDispatch(job, new("t-ready", Guid.NewGuid(), new("op-3"), deadline, "ready"));

        listener.RecordObservableInstruments();
        await Assert.That(Last("orchestrator.queue.pending")).IsEqualTo(2d);
        await Assert.That(Last("bifrost.orchestrator.queue.blocked")).IsEqualTo(1d);
        await Assert.That(Last("bifrost.orchestrator.queue.ready")).IsEqualTo(1d);
        await Assert.That(Last("orchestrator.workers.active")).IsEqualTo(1d);

        await cancelBlocked.CancelAsync();
        listener.RecordObservableInstruments();
        await Assert.That(Last("orchestrator.queue.pending")).IsEqualTo(1d);
        await Assert.That(Last("bifrost.orchestrator.queue.blocked")).IsEqualTo(0d);
        await Assert.That(Last("bifrost.orchestrator.queue.ready")).IsEqualTo(1d);

        release.TrySetResult();
        await Assert.That(await running.Ticket!.Completion.WaitAsync(ct)).IsEqualTo("hold");
        await Assert.That(await ready.Ticket!.Completion.WaitAsync(ct)).IsEqualTo("ready");
        await Assert.That(blocked.Ticket!.Completion.IsCanceled).IsTrue();
        await dispatcher.WaitForIdleAsync(ct);

        listener.RecordObservableInstruments();
        await Assert.That(Last("orchestrator.queue.pending")).IsEqualTo(0d);
        await Assert.That(Last("bifrost.orchestrator.queue.blocked")).IsEqualTo(0d);
        await Assert.That(Last("orchestrator.workers.active")).IsEqualTo(0d);

        for (int i = 0; i < 512; i++)
        {
            var valAdm = dispatcher.TryDispatchValue(job, new($"ephemeral-{i}", Guid.NewGuid(), new($"op-e-{i}"), deadline, "ephemeral"));
            await Assert.That(await valAdm.Ticket.Completion).IsEqualTo("ephemeral");
            await Assert.That(dispatcher.ReadRetainedTenantCount("work")).IsLessThanOrEqualTo(64);
        }

        await dispatcher.WaitForIdleAsync(ct);
        await Assert.That(dispatcher.ReadRetainedTenantCount("work")).IsLessThanOrEqualTo(32);

        await dispatcher.DisposeAsync();
        await Assert.That(dispatcher.ReadRetainedTenantCount("work")).IsEqualTo(0);

        double Last(string name) => observed.Last(record => record.Name == name).Value;
    }
}
