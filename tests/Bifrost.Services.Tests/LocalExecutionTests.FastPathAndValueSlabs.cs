using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

using Microsoft.Extensions.Time.Testing;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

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
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(20)));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("fast-conservation");
        var intSchema = new Schema<int>("stress.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(ordering)
            .PendingCapacity(totalOps, 1, totalOps)
            .PerTenantConcurrency(perTenantConcurrency);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("stress.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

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
            ["work"] = new() { Pending = totalOps, PendingPerTenant = totalOps, Concurrency = poolConcurrency, InteractiveBoost = ordering == PoolOrdering.FirstInFirstOut ? TimeSpan.Zero : TimeSpan.FromSeconds(5) },
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        using var startGate = new ManualResetEventSlim();

        var tasks = Enumerable.Range(0, producers).Select(p => Task.Run(async () =>
        {
            await HandleWaitAsync(useValueApi, ct, job, dispatcher, deadline, startGate, p);
        }, ct)).ToArray();

        startGate.Set();
        await Task.WhenAll(tasks).WaitAsync(ct);
        await dispatcher.WaitForIdleAsync(ct);

        await Assert.That(executedCounts.All(c => c == 1)).IsTrue();
        await Assert.That(workIds.Distinct().Count()).IsEqualTo(totalOps);
        var health = dispatcher.FindPoolHealth("work") ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(health.Pending).IsEqualTo(0);
        await Assert.That(health.Concurrency.Active).IsEqualTo(0);
        for (int t = 0; t < tenantCount; t++)
        {
            await Assert.That(dispatcher.ReadTenantPending("work", $"t-{t}")).IsEqualTo(0);
        }

        static async ValueTask HandleWaitAsync(
            bool useValueApi,
            CancellationToken ct,
            TypedJob<int, int> job,
            LocalDispatcher dispatcher,
            DateTimeOffset deadline,
            ManualResetEventSlim startGate,
            int p)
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
                    await Assert.That((admission.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).WorkId).IsNotEqualTo(Guid.Empty);
                    int value = await admission.Ticket.Completion.WaitAsync(ct);
                    await Assert.That(value).IsEqualTo(id * 3 + 7);
                }
            }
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
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(20)));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("fast-drain-race");
        var intSchema = new Schema<int>("race.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(ordering)
            .PendingCapacity(perRound * 2, 1, perRound * 2)
            .PerTenantConcurrency(4);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("race.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        for (int round = 0; round < rounds; round++)
        {
            await RunDrainRaceAsync(round);
        }

        async ValueTask RunDrainRaceAsync(int round)
        {
            int executed = 0;
            var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "race.compute", async (_, id, _) =>
            {
                await YieldEveryEighthAsync(id);

                Interlocked.Increment(ref executed);
                return id + 1;
            }).Build();

            var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
            {
                ["work"] = new() { Pending = perRound * 2, PendingPerTenant = perRound * 2, Concurrency = 4 },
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
                if ((round & 1) != 0)
                {
                    return;
                }

                dispatcher.SetPoolConcurrencyTarget("work", 0);
            }, ct);

            void Produce(int p)
            {
                int start = p * (perRound / 4);
                for (int i = 0; i < perRound / 4; i++)
                {
                    int id = start + i;
                    var req = new LocalDispatchRequest<int>($"t-{id & 3}", Guid.NewGuid(), new($"op-{id}"), deadline, id);
                    var adm = dispatcher.TryDispatch(job, req);
                    if (adm.Outcome == LocalAdmissionOutcome.Accepted)
                    {
                        completions.Add((adm.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion);
                    }
                }
            }

            var producers = DispatchRace.Start(4, Produce, ct);

            await Task.WhenAll(producers).WaitAsync(ct);
            await toggler.WaitAsync(ct);
            if ((round & 1) == 1)
            {
                dispatcher.SetPoolConcurrencyTarget("work", 2);
                await dispatcher.WaitForIdleAsync(ct);
                var midHealth = dispatcher.FindPoolHealth("work") ?? throw new InvalidOperationException("Expected non-null value.");
                await Assert.That(midHealth.Pending).IsEqualTo(0);
                await Assert.That(midHealth.Concurrency.Active).IsEqualTo(0);
            }

            await dispatcher.DisposeAsync().AsTask().WaitAsync(ct);
            var results = await Task.WhenAll(completions).WaitAsync(ct);
            await Assert.That(results.Length).IsEqualTo(perRound);
            await Assert.That(Volatile.Read(ref executed)).IsEqualTo(perRound);
            var finalHealth = TestValue.Required(dispatcher.FindPoolHealth("work"));
            await Assert.That(finalHealth.Accepting).IsFalse();
            await Assert.That(finalHealth.Pending).IsEqualTo(0);
            await Assert.That(finalHealth.Concurrency.Active).IsEqualTo(0);
        }

        static async ValueTask YieldEveryEighthAsync(int id)
        {
            if ((id & 7) == 0)
            {
                await Task.Yield();
            }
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
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(20)));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("fast-abort-race");
        var intSchema = new Schema<int>("abort.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(ordering)
            .PendingCapacity(totalOps, 1, totalOps)
            .PerTenantConcurrency(4);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("abort.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        for (int round = 0; round < rounds; round++)
        {
            await ProcessRoundsAsync(ct, job, compiled, deadline);
        }

        static async ValueTask ProcessRoundsAsync(
            CancellationToken ct,
            TypedJob<int, int> job,
            CompiledService compiled,
            DateTimeOffset deadline)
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
                ["work"] = new() { Pending = totalOps, PendingPerTenant = totalOps, Concurrency = 4 },
            };

            var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
            using var sharedCaller = new CancellationTokenSource();
            var perTicketSources = Enumerable.Range(0, totalOps / 4).Select(_ => new CancellationTokenSource()).ToArray();
            var admitted = new ConcurrentBag<(int Id, Task<int> Completion)>();

            try
            {
                var producerTask = Parallel.ForEachAsync(Enumerable.Range(0, 8), ct, (p, _) =>
                    DispatchChunkAsync(job, deadline, dispatcher, sharedCaller, perTicketSources, admitted, p));

                var cancelSharedTask = Task.Run(async () =>
                {
                    await Task.Yield();
                    await sharedCaller.CancelAsync();
                }, ct);

                var cancelIndividualTask = Task.Run(() =>
                {
                    CancelIndividualTickets(perTicketSources);
                }, ct);

                await Task.WhenAll(producerTask, cancelSharedTask, cancelIndividualTask).WaitAsync(ct);
                await dispatcher.AbortAsync(ct);

                await AssertAdmittedTicketsAsync(admitted, entered);

                var health = dispatcher.FindPoolHealth("work") ?? throw new InvalidOperationException("Expected non-null value.");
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

            static ValueTask DispatchChunkAsync(
                TypedJob<int, int> job,
                DateTimeOffset deadline,
                LocalDispatcher dispatcher,
                CancellationTokenSource sharedCaller,
                CancellationTokenSource[] perTicketSources,
                ConcurrentBag<(int Id, Task<int> Completion)> admitted,
                int p)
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
                        admitted.Add((id, (adm.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion));
                    }
                }

                return ValueTask.CompletedTask;
            }

            static void CancelIndividualTickets(CancellationTokenSource[] perTicketSources)
            {
                Parallel.ForEach(perTicketSources, s => s.Cancel());
            }

            static async ValueTask AssertAdmittedTicketsAsync(
                ConcurrentBag<(int Id, Task<int> Completion)> admitted, int[] entered)
            {
                foreach (var (id, completion) in admitted)
                {
                    await Assert.That(entered[id]).IsLessThanOrEqualTo(1);
                    await Assert.That(completion.IsCompleted).IsTrue();
                    if (!completion.IsCompletedSuccessfully)
                    {
                        await Assert.That(completion.IsCanceled).IsTrue();
                        continue;
                    }

                    await Assert.That(await completion).IsEqualTo(id);
                    await Assert.That(entered[id]).IsEqualTo(1);
                }
            }
        }
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(true, true)]
    public async Task FailedClockReadDoesNotHoldTheFastAdmissionSection(bool useValueApi, bool failTimestamp)
    {
        var clock = new ThrowingAdmissionClock();
        var service = Service.Create("throwing-clock");
        var schema = new Schema<int>("clock.int");
        var pool = service.Pool("work").OrderBy(failTimestamp ? PoolOrdering.TenantRotationRelaxedPriority : PoolOrdering.FirstInFirstOut);
        var job = TypedJob<int, int>.From(service.Job("compute", 1, schema, schema).In(pool).Handler("clock.compute"));
        var compiled = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, "clock.compute", (_, value, _) => ValueTask.FromResult(value))
            .Build();
        var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest,
            new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal) { ["work"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 1 } }, clock);
        try
        {
            var request = new LocalDispatchRequest<int>("tenant", Guid.NewGuid(), new("job"), Start.AddMinutes(1), 1);
            dispatcher.SetPoolConcurrencyTarget("work", 0);
            clock.ThrowOnRead = !failTimestamp;
            clock.ThrowOnTimestamp = failTimestamp;
            await Assert.That(() =>
            {
                HandleTryDispatchValue(useValueApi, job, dispatcher, request);
            }).Throws<InvalidOperationException>();
            clock.ThrowOnRead = false;
            clock.ThrowOnTimestamp = false;
            await Assert.That(dispatcher.ReadTenantPending("work", "tenant")).IsEqualTo(0);
            await Task.Run(() => dispatcher.SetPoolConcurrencyTarget("work", 0)).WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(5)));
        }
        finally
        {
            await Task.Run(async () => await dispatcher.DisposeAsync()).WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(5)));
        }

        static void HandleTryDispatchValue(
            bool useValueApi,
            TypedJob<int, int> job,
            LocalDispatcher dispatcher,
            LocalDispatchRequest<int> request)
        {
            if (useValueApi) _ = dispatcher.TryDispatchValue(job, request);
            else _ = dispatcher.TryDispatch(job, request);
        }
    }

    private sealed class ThrowingAdmissionClock : TimeProvider
    {
        public bool ThrowOnRead { get; set; }

        public bool ThrowOnTimestamp { get; set; }

        public override long GetTimestamp() =>
            this.ThrowOnTimestamp ? throw new InvalidOperationException("Timestamp read failed.") : base.GetTimestamp();

        public override DateTimeOffset GetUtcNow() =>
            this.ThrowOnRead ? throw new InvalidOperationException("Clock read failed.") : Start;
    }

    [Test]
    [NotInParallel]
    public async Task PooledValueAttemptSlabsAchieveZeroProducerAllocationAndRejectStaleTokenReuseSafely()
    {
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(15)));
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
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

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
            ["work"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 1 },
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
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(15)));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("value-premature-race");
        var intSchema = new Schema<int>("slab.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(PoolOrdering.FirstInFirstOut)
            .PendingCapacity(16, 1, 16)
            .PerTenantConcurrency(2);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("slab.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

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
            ["work"] = new() { Pending = 16, PendingPerTenant = 16, Concurrency = 1 },
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        dispatcher.SetPoolConcurrencyTarget("work", 0);
        var queuedTicket = dispatcher.TryDispatchValue(job, new("tenant", Guid.NewGuid(), new("op-q"), deadline, 7)).Ticket;
        await Assert.That(() => InvokePrematureGetResult(queuedTicket.Completion)).Throws<InvalidOperationException>();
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
            await Assert.That(() => InvokePrematureGetResult(runningTicket.Completion)).Throws<InvalidOperationException>();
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
            await RaceTicketReadersAsync(round);
        }

        async ValueTask RaceTicketReadersAsync(int round)
        {
            var sharedTicket = dispatcher.TryDispatchValue(job, new("tenant", Guid.NewGuid(), new($"op-race-{round}"), deadline, round)).Ticket;
            while (!sharedTicket.Completion.IsCompleted)
            {
                ct.ThrowIfCancellationRequested();
                await Task.Yield();
            }

            int winners = 0;
            int losers = 0;
            int observedValue = -1;
            using var gate = new ManualResetEventSlim();

            void ReadTicket(int _)
            {
                gate.Wait(ct);
                try
                {
                    var completion = sharedTicket.Completion;
                    if (!completion.IsCompleted)
                    {
                        throw new InvalidOperationException("Expected completed ticket.");
                    }

                    int val = completion.GetAwaiter().GetResult();
                    Interlocked.Exchange(ref observedValue, val);
                    Interlocked.Increment(ref winners);
                }
                catch (InvalidOperationException)
                {
                    Interlocked.Increment(ref losers);
                }
            }

            var readers = DispatchRace.Start(8, ReadTicket, ct);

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

    private static int InvokePrematureGetResult(ValueTask<int> completion)
    {
        var property = typeof(ValueTask<int>).GetProperty(nameof(ValueTask<int>.Result))
            ?? throw new MissingMemberException(typeof(ValueTask<int>).FullName, nameof(ValueTask<int>.Result));
        var getter = property.GetMethod
            ?? throw new MissingMemberException(typeof(ValueTask<int>).FullName, "get_" + nameof(ValueTask<int>.Result));
        try
        {
            return getter.Invoke(completion, null) is int value
                ? value
                : throw new MissingMemberException(typeof(ValueTask<int>).FullName, nameof(ValueTask<int>.Result));
        }
        catch (System.Reflection.TargetInvocationException ex) when (ex.InnerException is not null)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex.InnerException).Throw();
            throw;
        }
    }

    [Test]
    [NotInParallel]
    [Arguments(PoolOrdering.FirstInFirstOut)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority)]
    public async Task SingleSlotDirectStartRollbackNeverStrandsConcurrentQueuedTicket(PoolOrdering ordering)
    {
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(20)));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("direct-rollback-race");
        var intSchema = new Schema<int>("rb.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(ordering)
            .PendingCapacity(1, 1, 1)
            .PerTenantConcurrency(1);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("rb.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, "rb.compute", static (_, id, _) => ValueTask.FromResult(id + 5))
            .Build();
        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = new() { Pending = 1, PendingPerTenant = 1, Concurrency = 1 },
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        for (int round = 0; round < 64; round++)
        {
            await RaceAdmissionsAsync(round);
        }

        async ValueTask RaceAdmissionsAsync(int round)
        {
            var acceptedTasks = new ConcurrentBag<(int Id, Task<int> Task)>();
            using var start = new ManualResetEventSlim();

            async Task ContendAsync(int t)
            {
                start.Wait(ct);
                for (int step = 0; step < 8; step++)
                {
                    int id = (round * 100) + (t * 8) + step;
                    string tenant = (step & 1) == 0 ? "t-a" : "t-b";
                    var req = new LocalDispatchRequest<int>(tenant, Guid.NewGuid(), new($"op-{id}"), deadline, id);
                    if ((step & 2) == 0)
                    {
                        DispatchTask(id, req);
                        continue;
                    }

                    await DispatchValueAsync(id, req);
                }
            }

            void DispatchTask(int id, LocalDispatchRequest<int> req)
            {
                var adm = dispatcher.TryDispatch(job, req);
                if (adm.Outcome == LocalAdmissionOutcome.Accepted)
                {
                    acceptedTasks.Add((id, (adm.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion));
                }
            }

            async ValueTask DispatchValueAsync(int id, LocalDispatchRequest<int> req)
            {
                var valAdm = dispatcher.TryDispatchValue(job, req);
                if (!valAdm.Accepted)
                {
                    return;
                }

                int res = await valAdm.Ticket.Completion;
                if (res != id + 5)
                {
                    throw new InvalidOperationException("Unexpected value ticket result.");
                }
            }

            var contenders = DispatchRace.Start(12, ContendAsync, ct);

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
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(15)));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("fifo-exact-order");
        var intSchema = new Schema<int>("fifo.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(PoolOrdering.FirstInFirstOut)
            .PendingCapacity(count, 1, count)
            .PerTenantConcurrency(perTenantConcurrency);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("fifo.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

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
            ["work"] = new() { Pending = count, PendingPerTenant = count, Concurrency = 1 },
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
            completions[i] = (adm.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion;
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
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(15)));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("relay-publish-race");
        var intSchema = new Schema<int>("relay.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(PoolOrdering.TenantRotationRelaxedPriority)
            .PendingCapacity(256, 1, 256)
            .PerTenantConcurrency(4);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("relay.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, "relay.compute", static (_, id, token) =>
            {
                token.ThrowIfCancellationRequested();
                return ValueTask.FromResult(id);
            }).Build();

        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = new() { Pending = 256, PendingPerTenant = 256, Concurrency = 4 },
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        for (int round = 0; round < 48; round++)
        {
            await RaceSharedCancellationAsync(round);
        }

        async ValueTask RaceSharedCancellationAsync(int round)
        {
            dispatcher.SetPoolConcurrencyTarget("work", 0);
            using var sharedCts = new CancellationTokenSource();
            var sharedToken = sharedCts.Token;
            var accepted = new ConcurrentBag<Task<int>>();
            using var start = new ManualResetEventSlim();

            void Produce(int p)
            {
                start.Wait(ct);
                for (int i = 0; i < 16; i++)
                {
                    int id = (p * 16) + i;
                    var adm = dispatcher.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"op-{round}-{id}"), deadline, id), sharedToken);
                    if (adm.Outcome == LocalAdmissionOutcome.Accepted)
                    {
                        accepted.Add((adm.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion);
                    }
                }
            }

            var producers = DispatchRace.Start(8, Produce, ct);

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

            await Assert.That((dispatcher.FindPoolHealth("work") ?? throw new InvalidOperationException("Expected non-null value.")).Pending).IsEqualTo(0);
            dispatcher.SetPoolConcurrencyTarget("work", 4);
            await dispatcher.WaitForIdleAsync(ct);
        }
    }

    [Test]
    [NotInParallel]
    public async Task NoisyTenantAndBatchWatermarkBurstsNeverCausePhantomPoolFullForIsolatedCallers()
    {
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(15)));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("isolation-guard");
        var intSchema = new Schema<int>("iso.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(PoolOrdering.TenantRotationRelaxedPriority)
            .PendingCapacity(32, 1, 32)
            .PerTenantConcurrency(4);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("iso.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, "iso.compute", static (_, id, _) => ValueTask.FromResult(id)).Build();
        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = new()
            {
                Pending = 32,
                PendingPerTenant = 2,
                Concurrency = 4,
                PriorityAdmission = new() { Batch = 0.125, Default = 0.75, Interactive = 1.0 },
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
            HandleTryDispatch(job, dispatcher, deadline, stopHammer, t);
        }, ct)).ToArray();

        for (int cleanIdx = 0; cleanIdx < 5; cleanIdx++)
        {
            var cleanAdm = dispatcher.TryDispatch(job, new($"clean-{cleanIdx}", Guid.NewGuid(), new($"c-{cleanIdx}"), deadline, cleanIdx, PoolWorkClass.Default));
            await Assert.That(cleanAdm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        }

        var batchSpammer = Enumerable.Range(0, 8).Select(t => Task.Run(() =>
        {
            HandleTryDispatch2(job, dispatcher, deadline, stopHammer, t);
        }, ct)).ToArray();

        for (int defaultIdx = 0; defaultIdx < 5; defaultIdx++)
        {
            var defaultAdm = dispatcher.TryDispatch(job, new($"def-{defaultIdx}", Guid.NewGuid(), new($"d-{defaultIdx}"), deadline, defaultIdx, PoolWorkClass.Default));
            await Assert.That(defaultAdm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        }

        for (int interactiveIdx = 0; interactiveIdx < 5; interactiveIdx++)
        {
            var interactiveAdm = dispatcher.TryDispatch(job, new($"prio-{interactiveIdx}", Guid.NewGuid(), new($"p-{interactiveIdx}"), deadline, interactiveIdx, PoolWorkClass.Interactive));
            await Assert.That(interactiveAdm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        }

        await stopHammer.CancelAsync();
        await Task.WhenAll([.. noisyHammer, .. batchSpammer]).WaitAsync(ct);
        dispatcher.SetPoolConcurrencyTarget("work", 4);
        await dispatcher.WaitForIdleAsync(ct);

        static void HandleTryDispatch(
            TypedJob<int, int> job,
            LocalDispatcher dispatcher,
            DateTimeOffset deadline,
            CancellationTokenSource stopHammer,
            int t)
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
        }

        static void HandleTryDispatch2(
            TypedJob<int, int> job,
            LocalDispatcher dispatcher,
            DateTimeOffset deadline,
            CancellationTokenSource stopHammer,
            int t)
        {
            int iter = 0;
            while (!stopHammer.IsCancellationRequested)
            {
                var outcome = dispatcher.TryDispatch(job, new($"batch-t-{t}", Guid.NewGuid(), new($"b-{t}-{iter++}"), deadline, iter, PoolWorkClass.Batch)).Outcome;
                if (outcome != LocalAdmissionOutcome.WatermarkExceeded)
                {
                    throw new InvalidOperationException($"Expected WatermarkExceeded for batch above 0.125 ceiling, got {outcome}.");
                }
            }
        }
    }

    [Test]
    [NotInParallel]
    [Arguments(PoolOrdering.FirstInFirstOut)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority)]
    public async Task FastEngineMaintainsExactBlockedTelemetryAndEvictsIdleTenantsUnderHighCardinalityChurn(PoolOrdering ordering)
    {
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(20)));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("fast-telemetry-evict");
        var strSchema = new Schema<string>("tel.str");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(ordering)
            .PendingCapacity(16, 1, 16)
            .PerTenantConcurrency(1);
        var jobDecl = serviceBuilder.Job("compute", 1, strSchema, strSchema).In(pool).Handler("tel.compute");
        var job = TypedJob<string, string>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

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
            ["work"] = new() { Pending = 16, PendingPerTenant = 2, Concurrency = 1 },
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
        await Assert.That(await (running.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.WaitAsync(ct)).IsEqualTo("hold");
        await Assert.That(await ready.Ticket!.Completion.WaitAsync(ct)).IsEqualTo("ready");
        await Assert.That(TestValue.Required(blocked.Ticket).Completion.IsCanceled).IsTrue();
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

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task WorkerReuseWindowClaimsDoNotCauseFalseFastRejectForPoolFullOrWatermarks(bool multiTenantWindow, bool usePriorityAdmission)
    {
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(15)));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("worker-reuse-fast-reject");
        var intSchema = new Schema<int>("wr.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(PoolOrdering.TenantRotationRelaxedPriority)
            .PendingCapacity(4, 1, 4);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("wr.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

        var j0Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseJ0 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var j4Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseJ4 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int completedQueuedCount = 0;
        var threeQueuedDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "wr.compute", async (_, id, token) =>
        {
            if (id == 0)
            {
                j0Started.TrySetResult();
                await releaseJ0.Task.WaitAsync(ct).WaitAsync(token);
                return 0;
            }

            if (id is >= 1 and <= 4)
            {
                int order = Interlocked.Increment(ref completedQueuedCount);
                if (order == 4)
                {
                    j4Started.TrySetResult();
                    await releaseJ4.Task.WaitAsync(ct).WaitAsync(token);
                    return id;
                }

                if (order == 3)
                {
                    threeQueuedDone.TrySetResult();
                }
            }

            return id;
        }).Build();

        var poolLimits = new LocalPoolLimits
        {
            Pending = 4,
            PendingPerTenant = 4,
            Concurrency = 1,
            RelaxedStripeCount = 1,
            PriorityAdmission = usePriorityAdmission ? new LocalPriorityAdmissionPolicy { Batch = 0.5, Default = 0.75, Interactive = 1.0 } : null,
        };
        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = poolLimits,
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        LocalDispatchRequest<int> Req(int id, PoolWorkClass workClass = PoolWorkClass.Interactive)
        {
            string tenant = multiTenantWindow && (id & 1) == 1 ? "tenant-b" : "tenant-a";
            return new(tenant, Guid.NewGuid(), new($"op-{id}"), deadline, id, workClass);
        }

        var a0 = dispatcher.TryDispatch(job, Req(0));
        await Assert.That(a0.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        await j0Started.Task.WaitAsync(ct);

        var a1 = dispatcher.TryDispatch(job, Req(1));
        var a2 = dispatcher.TryDispatch(job, Req(2));
        var a3 = dispatcher.TryDispatch(job, Req(3));
        var a4 = dispatcher.TryDispatch(job, Req(4));
        await Assert.That(a1.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        await Assert.That(a2.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        await Assert.That(a3.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        await Assert.That(a4.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);

        releaseJ0.TrySetResult();
        await (a0.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.WaitAsync(ct);
        await threeQueuedDone.Task.WaitAsync(ct);
        await j4Started.Task.WaitAsync(ct);

        var a5 = dispatcher.TryDispatch(job, Req(5, PoolWorkClass.Batch));
        await Assert.That(a5.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);

        var a6 = dispatcher.TryDispatchValue(job, Req(6, PoolWorkClass.Batch));
        await Assert.That(a6.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);

        var a7 = await dispatcher.DispatchAsync(job, Req(7, PoolWorkClass.Default), ct);
        await Assert.That(a7.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);

        var a8 = await dispatcher.DispatchValueAsync(job, Req(8, PoolWorkClass.Interactive));
        await Assert.That(a8.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);

        releaseJ4.TrySetResult();
        await Task.WhenAll((a1.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion, (a2.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion, (a3.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion, (a4.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion).WaitAsync(ct);
        await Assert.That(await (a5.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.WaitAsync(ct)).IsEqualTo(5);
        await Assert.That(await a6.Ticket.Completion).IsEqualTo(6);
        await Assert.That(await a7.Ticket!.Completion.WaitAsync(ct)).IsEqualTo(7);
        await Assert.That(await a8.Ticket.Completion).IsEqualTo(8);
    }

    [Test]
    [NotInParallel]
    [Arguments(PoolOrdering.FirstInFirstOut)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority)]
    public async Task ConcurrentHotTenantPublishAndDrainPreservesExactBlockedGaugeEvictionAndSiblingWakeups(PoolOrdering ordering)
    {
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(25)));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("hot-tenant-publish-race");
        var intSchema = new Schema<int>("hot.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(ordering)
            .PendingCapacity(256, 1, 256)
            .PerTenantConcurrency(4);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("hot.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

        int heldStarted = 0;
        var allHeldRunning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "hot.compute", async (_, id, token) =>
        {
            if (id < 0)
            {
                if (Interlocked.Increment(ref heldStarted) == 4)
                {
                    allHeldRunning.TrySetResult();
                }

                await releaseHeld.Task.WaitAsync(ct).WaitAsync(token);
                return id;
            }

            if ((id & 7) == 0)
            {
                Thread.SpinWait(16);
            }

            return id + 1;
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
            ["work"] = new() { Pending = 256, PendingPerTenant = 256, Concurrency = 8 },
        };

        var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        const int threads = 16;
        const int opsPerThread = 1_024;
        var workers = Enumerable.Range(0, threads).Select(t => Task.Factory.StartNew(async () =>
        {
            await TryDispatchValueAsync(ct, job, dispatcher, deadline, t);
        }, ct, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap()).ToArray();

        await Task.WhenAll(workers).WaitAsync(ct);
        await dispatcher.WaitForIdleAsync(ct);

        listener.RecordObservableInstruments();
        await Assert.That(Last("orchestrator.queue.pending")).IsEqualTo(0d);
        await Assert.That(Last("bifrost.orchestrator.queue.blocked")).IsEqualTo(0d);
        await Assert.That(Last("bifrost.orchestrator.queue.ready")).IsEqualTo(0d);
        await Assert.That(Last("orchestrator.workers.active")).IsEqualTo(0d);

        var heldTasks = new Task<int>[4];
        for (int h = 0; h < 4; h++)
        {
            var adm = dispatcher.TryDispatch(job, new("hot-tenant", Guid.NewGuid(), new($"hold-{h}"), deadline, -(h + 1)));
            await Assert.That(adm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            heldTasks[h] = (adm.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion;
        }

        await allHeldRunning.Task.WaitAsync(ct);

        var queuedHot = dispatcher.TryDispatch(job, new("hot-tenant", Guid.NewGuid(), new("hot-queued"), deadline, 100));
        await Assert.That(queuedHot.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);

        var siblingReady = dispatcher.TryDispatch(job, new("sibling-tenant", Guid.NewGuid(), new("sib-ready"), deadline, 200));
        await Assert.That(siblingReady.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        await Assert.That(await siblingReady.Ticket!.Completion.WaitAsync(ct)).IsEqualTo(201);

        releaseHeld.TrySetResult();
        await Task.WhenAll(heldTasks).WaitAsync(ct);
        await Assert.That(await queuedHot.Ticket!.Completion.WaitAsync(ct)).IsEqualTo(101);
        await dispatcher.WaitForIdleAsync(ct);

        listener.RecordObservableInstruments();
        await Assert.That(Last("orchestrator.queue.pending")).IsEqualTo(0d);
        await Assert.That(Last("bifrost.orchestrator.queue.blocked")).IsEqualTo(0d);
        await Assert.That(Last("orchestrator.workers.active")).IsEqualTo(0d);

        await dispatcher.DisposeAsync();
        await Assert.That(dispatcher.ReadRetainedTenantCount("work")).IsEqualTo(0);

        double Last(string name) => observed.Last(record => record.Name == name).Value;

        static async ValueTask TryDispatchValueAsync(
            CancellationToken ct,
            TypedJob<int, int> job,
            LocalDispatcher dispatcher,
            DateTimeOffset deadline,
            int t)
        {
            string tenant = (t & 3) == 0 ? "sibling-tenant" : "hot-tenant";
            for (int i = 0; i < opsPerThread; i++)
            {
                await ProcessOpsPerThreadAsync(ct, job, dispatcher, deadline, t, tenant, i);
            }

            static async ValueTask ProcessOpsPerThreadAsync(
                CancellationToken ct,
                TypedJob<int, int> job,
                LocalDispatcher dispatcher,
                DateTimeOffset deadline,
                int t,
                string tenant,
                int i)
            {
                int payload = (t * opsPerThread) + i;
                while (true)
                {
                    if (await TryDispatchValueAsync(ct, job, dispatcher, deadline, t, tenant, i, payload))
                    {
                        break;
                    }
                }

                static async ValueTask<bool> TryDispatchValueAsync(
                    CancellationToken ct,
                    TypedJob<int, int> job,
                    LocalDispatcher dispatcher,
                    DateTimeOffset deadline,
                    int t,
                    string tenant,
                    int i,
                    int payload)
                {
                    ct.ThrowIfCancellationRequested();
                    if ((i & 1) == 0)
                    {
                        var adm = dispatcher.TryDispatchValue(job, new(tenant, Guid.NewGuid(), new($"v-{t}-{i}"), deadline, payload));
                        if (adm.Outcome == LocalAdmissionOutcome.Accepted)
                        {
                            int res = await adm.Ticket.Completion;
                            if (res != payload + 1)
                            {
                                throw new InvalidOperationException("Unexpected value result.");
                            }

                            return true;
                        }
                    }
                    else
                    {
                        var adm = dispatcher.TryDispatch(job, new(tenant, Guid.NewGuid(), new($"t-{t}-{i}"), deadline, payload));
                        if (adm.Outcome == LocalAdmissionOutcome.Accepted)
                        {
                            int res = await (adm.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.WaitAsync(ct);
                            if (res != payload + 1)
                            {
                                throw new InvalidOperationException("Unexpected task result.");
                            }

                            return true;
                        }
                    }

                    Thread.Yield();

                    return false;
                }
            }
        }
    }

    [Test]
    [Arguments(null)]
    [Arguments(2)]
    public async Task ConcurrentMultiThreadMultiStripeAndDynamicTenantFifoPreservesRealTimeLinearizability(int? perTenantConcurrency)
    {
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(25)));
        var ct = watchdog.Token;

        const int totalItems = 2_048;
        const int producerThreads = 8;

        var serviceBuilder = Service.Create("fifo-realtime-linearizable");
        var intSchema = new Schema<int>("fifo.rt.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(PoolOrdering.FirstInFirstOut)
            .PendingCapacity(totalItems, 1, totalItems);
        if (perTenantConcurrency is { } ptc)
        {
            pool = pool.PerTenantConcurrency(ptc);
        }

        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("fifo.rt.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

        var observedOrder = new int[totalItems];
        int observedCount = 0;

        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "fifo.rt.compute", (_, seqId, _) =>
        {
            int pos = Interlocked.Increment(ref observedCount) - 1;
            observedOrder[pos] = seqId;
            if ((seqId & 3) == 0)
            {
                Thread.SpinWait(48);
            }

            return ValueTask.FromResult(seqId);
        }).Build();

        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = new() { Pending = totalItems, PendingPerTenant = totalItems, Concurrency = 1 },
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        var taskTickets = new Task<int>?[totalItems];
        var valueTickets = new LocalValueTicket<int>[totalItems];

        int currentTurn = 0;
        using var ready = new CountdownEvent(producerThreads);
        using var go = new ManualResetEventSlim();

        void ProduceInTurn(int tid)
        {
            ready.Signal();
            go.Wait(ct);
            SpinWait spinner = default;
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                int next = Volatile.Read(ref currentTurn);
                if (next >= totalItems)
                {
                    return;
                }

                if (next % producerThreads != tid)
                {
                    spinner.SpinOnce(sleep1Threshold: -1);
                    continue;
                }

                spinner.Reset();
                DispatchNext(next);
                Volatile.Write(ref currentTurn, next + 1);
            }
        }

        void DispatchNext(int next)
        {
            string tenant = $"dyn-t-{next % 32}";
            if ((next & 1) == 0)
            {
                var adm = dispatcher.TryDispatchValue(job, new(tenant, Guid.NewGuid(), new($"v-{next}"), deadline, next));
                if (adm.Outcome != LocalAdmissionOutcome.Accepted)
                {
                    throw new InvalidOperationException($"Expected Accepted for {next}, got {adm.Outcome}.");
                }

                valueTickets[next] = adm.Ticket;
            }
            else
            {
                var adm = dispatcher.TryDispatch(job, new(tenant, Guid.NewGuid(), new($"t-{next}"), deadline, next));
                if (adm.Outcome != LocalAdmissionOutcome.Accepted)
                {
                    throw new InvalidOperationException($"Expected Accepted for {next}, got {adm.Outcome}.");
                }

                taskTickets[next] = (adm.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion;
            }
        }

        var producers = DispatchRace.StartDedicated(producerThreads, ProduceInTurn, ct);

        ready.Wait(ct);
        go.Set();
        await Task.WhenAll(producers).WaitAsync(ct);

        for (int i = 0; i < totalItems; i++)
        {
            int res = (i & 1) == 0
                ? await valueTickets[i].Completion
                : await (taskTickets[i] ?? throw new InvalidOperationException("Expected non-null value.")).WaitAsync(ct);
            await Assert.That(res).IsEqualTo(i);
        }

        await dispatcher.WaitForIdleAsync(ct);
        await Assert.That(observedCount).IsEqualTo(totalItems);
        for (int i = 0; i < totalItems; i++)
        {
            if (observedOrder[i] != i)
            {
                throw new InvalidOperationException($"Real-time FIFO inversion at index {i}: expected {i}, observed {observedOrder[i]}.");
            }
        }
    }

    [Test]
    [NotInParallel]
    [Arguments(PoolOrdering.FirstInFirstOut, 8)]
    [Arguments(PoolOrdering.FirstInFirstOut, 1)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority, 4)]
    public async Task ConcurrentQueuedCancellationSettlesEveryTicketBeforeWaitForIdleOrGracefulStopCompletes(
        PoolOrdering ordering, int perTenantConcurrency)
    {
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(25)));
        var ct = watchdog.Token;
        const int rounds = 24;
        const int batchSize = 64;

        var serviceBuilder = Service.Create("cancel-drain-settle-order");
        var intSchema = new Schema<int>("cdso.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(ordering)
            .PendingCapacity(batchSize * 2, 1, batchSize * 2)
            .PerTenantConcurrency(perTenantConcurrency);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("cdso.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        for (int round = 0; round < rounds; round++)
        {
            await ProcessRoundsAsync(ct, job, compiled, deadline, round);
        }

        static async ValueTask<int> ReadAsync(
            CancellationToken ct,
            TaskCompletionSource? holdActive,
            TaskCompletionSource? activeEntered,
            int id,
            CancellationToken token)
        {
            if (id < 0 && Volatile.Read(ref holdActive) is { } hold)
            {
                Volatile.Read(ref activeEntered)?.TrySetResult();
                await hold.Task.WaitAsync(ct).WaitAsync(token);
            }

            return id;
        }

        static async ValueTask ProcessRoundsAsync(
            CancellationToken ct,
            TypedJob<int, int> job,
            CompiledService compiled,
            DateTimeOffset deadline,
            int round)
        {
            TaskCompletionSource? holdActive = null;
            TaskCompletionSource? activeEntered = null;
            var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "cdso.compute", async (_, id, token) =>
            {
                return await ReadAsync(ct, holdActive, activeEntered, id, token);
            }).Build();

            var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
            {
                ["work"] = new() { Pending = batchSize * 2, PendingPerTenant = batchSize * 2, Concurrency = 2 },
            };

            var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
            dispatcher.SetPoolConcurrencyTarget("work", 0);

            var idleSources = Enumerable.Range(0, batchSize).Select(_ => new CancellationTokenSource()).ToArray();
            var idleTickets = new Task<int>[batchSize];
            try
            {
                for (int i = 0; i < batchSize; i++)
                {
                    var adm = dispatcher.TryDispatch(job, new($"t-{i & 3}", Guid.NewGuid(), new($"idle-{round}-{i}"), deadline, i), idleSources[i].Token);
                    await Assert.That(adm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
                    idleTickets[i] = (adm.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion;
                }

                var preArmedIdle = dispatcher.WaitForIdleAsync(ct);
                using var goIdle = new ManualResetEventSlim();
                var canceller = Task.Run(() =>
                {
                    goIdle.Wait(ct);
                    CancelIdleRequests(idleSources);
                }, ct);
                var concurrentIdleProber = Task.Run(async () =>
                {
                    goIdle.Wait(ct);
                    await dispatcher.WaitForIdleAsync(ct);
                    ProcessBatchSize(idleTickets);
                }, ct);

                goIdle.Set();
                await preArmedIdle.WaitAsync(ct);
                for (int i = 0; i < batchSize; i++)
                {
                    await Assert.That(idleTickets[i].IsCanceled).IsTrue();
                }

                await Task.WhenAll(canceller, concurrentIdleProber).WaitAsync(ct);
            }
            finally
            {
                foreach (var src in idleSources)
                {
                    src.Dispose();
                }
            }

            var enteredTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var holdTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Volatile.Write(ref activeEntered, enteredTcs);
            Volatile.Write(ref holdActive, holdTcs);
            dispatcher.SetPoolConcurrencyTarget("work", 1);

            var stopSources = Enumerable.Range(0, batchSize).Select(_ => new CancellationTokenSource()).ToArray();
            var stopTickets = new Task<int>[batchSize];
            try
            {
                var blocker = dispatcher.TryDispatch(job, new("t-0", Guid.NewGuid(), new($"blk-{round}"), deadline, -1));
                await Assert.That(blocker.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
                await enteredTcs.Task.WaitAsync(ct);

                for (int i = 0; i < batchSize; i++)
                {
                    var adm = dispatcher.TryDispatch(job, new($"t-{i & 3}", Guid.NewGuid(), new($"stop-{round}-{i}"), deadline, i), stopSources[i].Token);
                    await Assert.That(adm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
                    stopTickets[i] = TestValue.Required(adm.Ticket).Completion;
                }

                dispatcher.SetPoolConcurrencyTarget("work", 0);
                using var goStop = new ManualResetEventSlim();
                var stopCanceller = Task.Run(() =>
                {
                    goStop.Wait(ct);
                    CancelStopRequests(stopSources);
                }, ct);
                var stopProber = Task.Run(async () =>
                {
                    goStop.Wait(ct);
                    await dispatcher.DisposeAsync().AsTask().WaitAsync(ct);
                    if (!TestValue.Required(blocker.Ticket).Completion.IsCompleted)
                    {
                        throw new InvalidOperationException("Stop completed before running blocker settled.");
                    }

                    HandleProcessBatchSize(stopTickets);
                }, ct);

                goStop.Set();
                holdTcs.TrySetResult();
                await Task.WhenAll(stopCanceller, stopProber).WaitAsync(ct);
                for (int i = 0; i < batchSize; i++)
                {
                    await Assert.That(stopTickets[i].IsCompleted).IsTrue();
                }
            }
            finally
            {
                holdTcs.TrySetResult();
                foreach (var src in stopSources)
                {
                    src.Dispose();
                }
            }

            static void CancelIdleRequests(CancellationTokenSource[] idleSources)
            {
                Parallel.For(0, batchSize, idx => idleSources[idx].Cancel());
            }

            static void ProcessBatchSize(Task<int>[] idleTickets)
            {
                for (int i = 0; i < batchSize; i++)
                {
                    if (!idleTickets[i].IsCanceled)
                    {
                        throw new InvalidOperationException($"WaitForIdleAsync completed while ticket {i} had status {idleTickets[i].Status}.");
                    }
                }
            }

            static void CancelStopRequests(CancellationTokenSource[] stopSources)
            {
                Parallel.For(0, batchSize, idx => stopSources[idx].Cancel());
            }

            static void HandleProcessBatchSize(Task<int>[] stopTickets)
            {
                for (int i = 0; i < batchSize; i++)
                {
                    if (!stopTickets[i].IsCompleted)
                    {
                        throw new InvalidOperationException($"Stop completed while ticket {i} remained unsettled ({stopTickets[i].Status}).");
                    }
                }
            }
        }
    }

    [Test]
    [NotInParallel]
    public async Task RapidMultiThreadedValueTaskGetResultSlabReuseConservesDependenciesAndNeverCorruptsState()
    {
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(25)));
        var ct = watchdog.Token;
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        var depServiceBuilder = Service.Create("slab-dep-reuse");
        var intSchema = new Schema<int>("slab.dep.int");
        var depPool = depServiceBuilder.Pool("work")
            .OrderBy(PoolOrdering.FirstInFirstOut)
            .PendingCapacity(256, 1, 256)
            .PerTenantConcurrency(8);
        var depJobDecl = depServiceBuilder.Job("compute", 1, intSchema, intSchema)
            .In(depPool)
            .Handler("slab.dep.compute")
            .RequiresDependency("ext-dep");
        var depJob = TypedJob<int, int>.From(depJobDecl);
        var depCompiled = ServiceCompiler.Compile(depServiceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

        int activeDep = 0;
        var depWorker = new WorkerBindings(depCompiled.Worker, depCompiled.Digest).Bind(depJob, "slab.dep.compute", async (_, id, _) =>
        {
            int cur = Interlocked.Increment(ref activeDep);
            try
            {
                if (cur > 2)
                {
                    throw new InvalidOperationException($"Dependency concurrency limit 2 exceeded: {cur}");
                }

                if ((id & 7) == 0)
                {
                    await Task.Yield();
                }

                return (id * 13) + 9;
            }
            finally
            {
                Interlocked.Decrement(ref activeDep);
            }
        }).Build();

        var depLimits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = new()
            {
                Pending = 256,
                PendingPerTenant = 256,
                Concurrency = 8,
                DependencyLimits = new Dictionary<string, int>(StringComparer.Ordinal) { ["ext-dep"] = 2 },
            },
        };

        await VerifyDependencyReuseAsync();

        async ValueTask VerifyDependencyReuseAsync()
        {
            await using var depDispatcher = new LocalDispatcher(depCompiled.Dispatcher, depWorker, depCompiled.Digest, depLimits);
            const int depThreads = 8;
            const int opsPerThread = 384;

            async Task DispatchBatchAsync(int t)
            {
                for (int i = 0; i < opsPerThread; i++)
                {
                    await DispatchDependencyAsync(t, i);
                }
            }

            async ValueTask DispatchDependencyAsync(int t, int i)
            {
                int payload = (t * opsPerThread) + i;
                int expected = (payload * 13) + 9;
                while (true)
                {
                    ct.ThrowIfCancellationRequested();
                    var adm = depDispatcher.TryDispatchValue(depJob, new($"t-{payload & 3}", Guid.NewGuid(), new($"dep-{t}-{i}"), deadline, payload));
                    if (adm.Outcome != LocalAdmissionOutcome.Accepted)
                    {
                        await Task.Yield();
                        continue;
                    }

                    int actual = await ReadCompletionAsync(adm.Ticket.Completion, spin: (i & 1) == 0);
                    if (actual != expected)
                    {
                        throw new InvalidOperationException($"Expected {expected}, got {actual}.");
                    }

                    return;
                }
            }

            static async ValueTask<int> ReadCompletionAsync(ValueTask<int> completion, bool spin)
            {
                if (!spin)
                {
                    return await completion;
                }

                SpinWait spinner = default;
                while (!completion.IsCompleted && spinner.Count < 64)
                {
                    spinner.SpinOnce(sleep1Threshold: -1);
                }

                return completion.IsCompleted ? completion.GetAwaiter().GetResult() : await completion;
            }

            var depTasks = DispatchRace.StartDedicated(depThreads, DispatchBatchAsync, ct);

            await Task.WhenAll(depTasks).WaitAsync(ct);
            await depDispatcher.WaitForIdleAsync(ct);
            await Assert.That(Volatile.Read(ref activeDep)).IsEqualTo(0);
            var depHealth = depDispatcher.FindPoolHealth("work") ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(depHealth.Pending).IsEqualTo(0);
            await Assert.That(depHealth.Concurrency.Active).IsEqualTo(0);
        }

        foreach (int? relaxedStripes in new int?[] { null, 1 })
        {
            var fastServiceBuilder = Service.Create("slab-cross-thread-reuse");
            var fastPool = fastServiceBuilder.Pool("work")
                .OrderBy(PoolOrdering.TenantRotationRelaxedPriority)
                .PendingCapacity(512, 1, 512)
                .PerTenantConcurrency(8);
            var fastJobDecl = fastServiceBuilder.Job("compute", 1, intSchema, intSchema).In(fastPool).Handler("slab.fast.compute");
            var fastJob = TypedJob<int, int>.From(fastJobDecl);
            var fastCompiled = TestValue.Required(ServiceCompiler.Compile(fastServiceBuilder.Build()).Service);
            var fastWorker = new WorkerBindings(fastCompiled.Worker, fastCompiled.Digest)
                .Bind(fastJob, "slab.fast.compute", static (_, id, _) => ValueTask.FromResult((id * 7) + 3))
                .Build();
            var fastLimits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
            {
                ["work"] = new()
                {
                    Pending = 512,
                    PendingPerTenant = 512,
                    Concurrency = 8,
                    RelaxedStripeCount = relaxedStripes,
                },
            };

            await using var fastDispatcher = new LocalDispatcher(fastCompiled.Dispatcher, fastWorker, fastCompiled.Digest, fastLimits);
            const int pairs = 4;
            var handoffQueues = Enumerable.Range(0, pairs).Select(_ => new ConcurrentQueue<(int Expected, LocalValueTicket<int> Ticket)>()).ToArray();
            var pairTasks = new List<Task>(pairs * 2);

            for (int p = 0; p < pairs; p++)
            {
                StartTicketHandoffPair(ct, deadline, fastJob, fastDispatcher, handoffQueues, pairTasks, p);
            }

            await Task.WhenAll(pairTasks).WaitAsync(ct);
            await fastDispatcher.WaitForIdleAsync(ct);
            var fastHealth = fastDispatcher.FindPoolHealth("work") ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(fastHealth.Pending).IsEqualTo(0);
            await Assert.That(fastHealth.Concurrency.Active).IsEqualTo(0);
        }

        static void StartTicketHandoffPair(
            CancellationToken ct,
            DateTimeOffset deadline,
            TypedJob<int, int> fastJob,
            LocalDispatcher fastDispatcher,
            ConcurrentQueue<(int Expected, LocalValueTicket<int> Ticket)>[] handoffQueues,
            List<Task> pairTasks,
            int p)
        {
            const int perPair = 1_024;
            int pairIdx = p;
            pairTasks.Add(Task.Factory.StartNew(() =>
            {
                var q = handoffQueues[pairIdx];
                for (int i = 0; i < perPair; i++)
                {
                    DispatchAndEnqueueTicket(ct, deadline, fastJob, fastDispatcher, pairIdx, q, i);
                }
            }, ct, TaskCreationOptions.LongRunning, TaskScheduler.Default));

            pairTasks.Add(Task.Factory.StartNew(async () =>
            {
                var q = handoffQueues[pairIdx];
                int consumed = 0;
                SpinWait spin = default;
                while (consumed < perPair)
                {
                    ct.ThrowIfCancellationRequested();
                    if (!q.TryDequeue(out var entry))
                    {
                        spin.SpinOnce();
                        continue;
                    }

                    spin.Reset();
                    var vt = entry.Ticket.Completion;
                    SpinWait itemSpin = default;
                    while (!vt.IsCompleted && itemSpin.Count < 128)
                    {
                        ct.ThrowIfCancellationRequested();
                        itemSpin.SpinOnce(sleep1Threshold: -1);
                    }

                    int actual = vt.IsCompleted ? vt.GetAwaiter().GetResult() : await vt;
                    if (actual != entry.Expected)
                    {
                        throw new InvalidOperationException($"Cross-thread slab mismatch: expected {entry.Expected}, got {actual}.");
                    }

                    ++consumed;
                }
            }, ct, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap());

            static void DispatchAndEnqueueTicket(
                CancellationToken ct,
                DateTimeOffset deadline,
                TypedJob<int, int> fastJob,
                LocalDispatcher fastDispatcher,
                int pairIdx,
                ConcurrentQueue<(int Expected, LocalValueTicket<int> Ticket)> q,
                int i)
            {
                int id = (pairIdx * perPair) + i;
                SpinWait spin = default;
                while (true)
                {
                    ct.ThrowIfCancellationRequested();
                    var adm = fastDispatcher.TryDispatchValue(fastJob, new($"t-{id & 3}", Guid.NewGuid(), new($"ct-{pairIdx}-{i}"), deadline, id));
                    if (adm.Outcome == LocalAdmissionOutcome.Accepted)
                    {
                        q.Enqueue(((id * 7) + 3, adm.Ticket));
                        break;
                    }

                    spin.SpinOnce();
                }
            }
        }
    }

    [Test]
    [Arguments(PoolOrdering.FirstInFirstOut)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority)]
    public async Task PooledValueAttemptSupportsCancellableTokensAcrossQueuedRunningAndSharedRelayStatesWithoutSlabCorruption(
        PoolOrdering ordering)
    {
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(20)));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("value-cancellable-slab");
        var intSchema = new Schema<int>("slab.cancellable.int");
        var pool = serviceBuilder.Pool("work")
            .OrderBy(ordering)
            .PendingCapacity(256, 1, 256)
            .PerTenantConcurrency(4);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(pool).Handler("slab.cancellable");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

        TaskCompletionSource? midRunEntered = null;
        TaskCompletionSource? midRunHold = null;
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "slab.cancellable", async (_, id, token) =>
        {
            if (id == -77 && Volatile.Read(ref midRunHold) is { } hold)
            {
                Volatile.Read(ref midRunEntered)?.TrySetResult();
                await hold.Task.WaitAsync(token);
            }

            token.ThrowIfCancellationRequested();
            return (id * 3) + 11;
        }).Build();

        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = new()
            {
                Pending = 256,
                PendingPerTenant = 256,
                Concurrency = 4,
                RelaxedStripeCount = ordering == PoolOrdering.TenantRotationRelaxedPriority ? 16 : null,
            },
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        using (var preCancelled = new CancellationTokenSource())
        {
            await preCancelled.CancelAsync();
            var rejected = dispatcher.TryDispatchValue(job, new("tenant", Guid.NewGuid(), new("pre-cancel"), deadline, 1), preCancelled.Token);
            await Assert.That(rejected.Outcome).IsEqualTo(LocalAdmissionOutcome.Cancelled);
        }

        dispatcher.SetPoolConcurrencyTarget("work", 0);
        using (var sharedCancel = new CancellationTokenSource())
        using (var sharedSurvive = new CancellationTokenSource())
        using (var uniqueCancel = new CancellationTokenSource())
        {
            await ProcessGuidAsync(ct, job, dispatcher, deadline, sharedCancel, sharedSurvive, uniqueCancel);
        }

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Volatile.Write(ref midRunEntered, entered);
        Volatile.Write(ref midRunHold, hold);
        try
        {
            using var runningCts = new CancellationTokenSource();
            var runningAdm = dispatcher.TryDispatchValue(job, new("tenant", Guid.NewGuid(), new("mid-run"), deadline, -77), runningCts.Token);
            await Assert.That(runningAdm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            await entered.Task.WaitAsync(ct);
            await runningCts.CancelAsync();
            var running = runningAdm.Ticket.Completion.AsTask();
            var cancellation = await Assert.ThrowsAsync<OperationCanceledException>(() => running.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(5))));
            await Assert.That(cancellation?.CancellationToken).IsEqualTo(runningCts.Token);
        }
        finally
        {
            Volatile.Write(ref midRunHold, null);
            hold.TrySetResult();
        }

        await dispatcher.WaitForIdleAsync(ct);

        dispatcher.SetPoolConcurrencyTarget("work", 0);
        var queued = new List<LocalValueTicket<int>>();
        try
        {
            for (int i = 0; i < 256; i++)
            {
                var fill = dispatcher.TryDispatchValue(job, new("tenant", Guid.NewGuid(), new($"fill-{i}"), deadline, i));
                await Assert.That(fill.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
                queued.Add(fill.Ticket);
            }

            using var waiting = new CancellationTokenSource();
            var pending = dispatcher.DispatchValueAsync(job, new("tenant", Guid.NewGuid(), new("wait"), deadline, 0), waiting.Token).AsTask();
            await Assert.That(pending.IsCompleted).IsFalse();
            await waiting.CancelAsync();
            var result = await pending.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(5)));
            await Assert.That(result.Outcome).IsEqualTo(LocalAdmissionOutcome.Cancelled);
        }
        finally
        {
            dispatcher.SetPoolConcurrencyTarget("work", 4);
        }

        foreach (var ticket in queued)
        {
            await ticket.Completion.AsTask().WaitAsync(ct);
        }

        const int stressThreads = 6;
        const int perThread = 160;
        var stressTasks = Enumerable.Range(0, stressThreads).Select(t => Task.Run(async () =>
        {
            await HandleProcessGuidAsync(job, dispatcher, deadline, t);
        }, ct)).ToArray();

        await Task.WhenAll(stressTasks).WaitAsync(ct);
        await dispatcher.WaitForIdleAsync(ct);
        var health = dispatcher.FindPoolHealth("work") ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(health.Pending).IsEqualTo(0);
        await Assert.That(health.Concurrency.Active).IsEqualTo(0);

        static async ValueTask ProcessGuidAsync(
            CancellationToken ct,
            TypedJob<int, int> job,
            LocalDispatcher dispatcher,
            DateTimeOffset deadline,
            CancellationTokenSource sharedCancel,
            CancellationTokenSource sharedSurvive,
            CancellationTokenSource uniqueCancel)
        {
            var cancelledTickets = new List<LocalValueTicket<int>>();
            var survivingTickets = new List<(int Expected, LocalValueTicket<int> Ticket)>();
            for (int i = 0; i < 24; i++)
            {
                var req = new LocalDispatchRequest<int>("tenant", Guid.NewGuid(), new($"q-{i}"), deadline, i);
                if (i == 5)
                {
                    var adm = dispatcher.TryDispatchValue(job, req, uniqueCancel.Token);
                    await Assert.That(adm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
                    cancelledTickets.Add(adm.Ticket);
                }
                else if ((i & 1) == 0)
                {
                    var adm = dispatcher.TryDispatchValue(job, req, sharedCancel.Token);
                    await Assert.That(adm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
                    cancelledTickets.Add(adm.Ticket);
                }
                else
                {
                    var adm = dispatcher.TryDispatchValue(job, req, sharedSurvive.Token);
                    await Assert.That(adm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
                    survivingTickets.Add(((i * 3) + 11, adm.Ticket));
                }
            }

            await uniqueCancel.CancelAsync();
            await sharedCancel.CancelAsync();
            foreach (var cancelledTicket in cancelledTickets)
            {
                var cancelled = cancelledTicket.Completion.AsTask();
                await Assert.ThrowsAsync<OperationCanceledException>(() => cancelled.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(5))));
            }

            dispatcher.SetPoolConcurrencyTarget("work", 4);
            foreach (var (expected, survivor) in survivingTickets)
            {
                await Assert.That(await survivor.Completion).IsEqualTo(expected);
            }

            await dispatcher.WaitForIdleAsync(ct);
        }

        static async ValueTask HandleProcessGuidAsync(
            TypedJob<int, int> job,
            LocalDispatcher dispatcher,
            DateTimeOffset deadline,
            int t)
        {
            using var sharedThreadCts = new CancellationTokenSource();
            for (int i = 0; i < perThread; i++)
            {
                int id = (t * perThread) + i;
                var req = new LocalDispatchRequest<int>($"t-{id & 1}", Guid.NewGuid(), new($"s-{t}-{i}"), deadline, id);
                if ((i % 7) == 0)
                {
                    await ProcessDispatcherAsync(job, dispatcher, i, id, req);
                }
                else
                {
                    var adm = await dispatcher.DispatchValueAsync(job, req, sharedThreadCts.Token);
                    await Assert.That(adm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
                    await Assert.That(await adm.Ticket.Completion).IsEqualTo((id * 3) + 11);
                }
            }

            static async ValueTask ProcessDispatcherAsync(
                TypedJob<int, int> job,
                LocalDispatcher dispatcher,
                int i,
                int id,
                LocalDispatchRequest<int> req)
            {
                using var perOpCts = new CancellationTokenSource();
                var adm = await dispatcher.DispatchValueAsync(job, req, perOpCts.Token);
                await Assert.That(adm.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
                if ((i % 14) == 0)
                {
                    await perOpCts.CancelAsync();
                    try
                    {
                        int val = await adm.Ticket.Completion;
                        await Assert.That(val).IsEqualTo((id * 3) + 11);
                    }
                    catch (OperationCanceledException)
                    {
                    }
                }
                else
                {
                    await Assert.That(await adm.Ticket.Completion).IsEqualTo((id * 3) + 11);
                }
            }
        }
    }
}
