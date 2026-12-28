using System.Collections.Concurrent;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

public sealed partial class LocalFairnessTests
{
    /// <summary>Verifies that LocalPool recycles arena-backed null-dependency lanes under fairness-key churn, bounds retained lanes, and clears them on stop.</summary>
    [Test]
    public async Task NullLaneRecyclerCachesAndBoundsLanesUnderKeyChurnAndClearsOnStop()
    {
        const int stripes = 4;
        const int itemsPerKey = stripes + 2;
        const int keysPerWave = 12;
        var (compiled, job, fairness) = Compile(PoolOrdering.TenantRotationRelaxedPriority, 512, 4);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", (_, turn, _) =>
            ValueTask.FromResult(turn.Number)).Build();
        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["documents"] = new()
            {
                Pending = 512,
                PendingPerTenant = 512,
                Concurrency = 4,
                FairnessKey = new() { Pending = 64, Concurrency = 4 },
                RelaxedStripeCount = stripes,
            },
        };

        var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits, null, null, null, [fairness]);
        var pool = dispatcher.GetPoolForTest("documents");
        try
        {
            for (int wave = 0; wave < 6; wave++)
            {
                dispatcher.SetPoolConcurrencyTarget("documents", 0);
                var waveTasks = new List<Task<int>>(keysPerWave * itemsPerKey);
                var expected = new List<int>(keysPerWave * itemsPerKey);
                ProcessKeysPerWave(job, dispatcher, wave, waveTasks, expected);

                dispatcher.SetPoolConcurrencyTarget("documents", 4);
                var results = await Task.WhenAll(waveTasks).WaitAsync(Timeout);
                await Assert.That(results.SequenceEqual(expected)).IsTrue();

                await dispatcher.WaitForIdleAsync(CancellationToken.None).WaitAsync(Timeout);
                await Assert.That(pool.RecycledNullLaneCountForTest).IsLessThanOrEqualTo(pool.MaxPooledArenaLanesForTest);
            }

            await Assert.That(pool.RecycledNullLaneCountForTest).IsGreaterThan(0);
            await Assert.That(pool.RecycledNullLaneCountForTest).IsLessThanOrEqualTo(pool.MaxPooledArenaLanesForTest);
        }
        finally
        {
            await dispatcher.DisposeAsync();
        }

        await Assert.That(pool.RecycledNullLaneCountForTest).IsEqualTo(0);

        static void ProcessKeysPerWave(
            TypedJob<Turn, int> job,
            LocalDispatcher dispatcher,
            int wave,
            List<Task<int>> waveTasks,
            List<int> expected)
        {
            for (int k = 0; k < keysPerWave; k++)
            {
                string keyName = $"key-{wave}-{k}";
                string tenantName = $"tenant-{k & 3}";
                for (int j = 0; j < itemsPerKey; j++)
                {
                    int id = ((wave * keysPerWave + k) * itemsPerKey) + j;
                    var ticket = dispatcher.TryDispatch(
                        job,
                        new(tenantName, Guid.NewGuid(), new($"op-{id}"), DateTimeOffset.UtcNow.AddMinutes(1), new Turn(keyName, id, false))).Ticket!;
                    waveTasks.Add(ticket.Completion);
                    expected.Add(id);
                }
            }
        }
    }

    /// <summary>Verifies that FastPoolEngine priority tenants activate CPQ's flat top arena and conserve every ticket under concurrent cancellation races.</summary>
    [Test]
    [NotInParallel]
    public async Task FastPoolEnginePriorityTenantActivatesTopArenaAndConservesTicketsUnderConcurrentCancellation()
    {
        const int producers = 8;
        const int perProducer = 128;
        const int totalOps = producers * perProducer;
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(20)));
        var ct = watchdog.Token;

        var serviceBuilder = Service.Create("fast-cpq-cancel-race");
        var intSchema = new Schema<int>("fast.int");
        var poolDecl = serviceBuilder.Pool("work")
            .OrderBy(PoolOrdering.TenantRotationRelaxedPriority)
            .PendingCapacity(totalOps + 16, 1, totalOps + 16)
            .PerTenantConcurrency(4);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(poolDecl).Handler("fast.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service!;

        var started = new int[totalOps];
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "fast.compute", async (_, id, _) =>
        {
            if ((id & 7) == 0)
            {
                await Task.Yield();
            }

            if (id >= 0)
            {
                Interlocked.Increment(ref started[id]);
            }

            return id + 100;
        }).Build();

        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = new()
            {
                Pending = totalOps + 16,
                PendingPerTenant = totalOps + 16,
                Concurrency = 4,
                InteractiveBoost = TimeSpan.FromSeconds(5),
                RelaxedStripeCount = 16,
            },
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        var pool = dispatcher.GetPoolForTest("work");
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        dispatcher.SetPoolConcurrencyTarget("work", 0);
        var probe = dispatcher.TryDispatch(
            job,
            new("tenant-probe", Guid.NewGuid(), new("probe-op"), deadline, -1, PoolWorkClass.Interactive)).Ticket!;
        await Assert.That(pool.HasFastPriorityTopArenaForTest("tenant-probe")).IsTrue();
        dispatcher.SetPoolConcurrencyTarget("work", 4);
        await Assert.That(await probe.Completion.WaitAsync(ct)).IsEqualTo(99);

        var completions = new Task<int>[totalOps];
        var cancellable = new bool[totalOps];
        var cancelQueue = new ConcurrentQueue<CancellationTokenSource>();
        var ownedCts = new ConcurrentBag<CancellationTokenSource>();
        using var startGate = new ManualResetEventSlim();

        try
        {
            var producerTasks = Enumerable.Range(0, producers).Select(p => Task.Run(() =>
            {
                startGate.Wait(ct);
                int baseId = p * perProducer;
                for (int offset = 0; offset < perProducer; offset++)
                {
                    int id = baseId + offset;
                    bool willCancel = (id & 1) == 0;
                    cancellable[id] = willCancel;
                    CancellationToken token = CancellationToken.None;
                    CancellationTokenSource? itemCts = null;
                    if (willCancel)
                    {
                        itemCts = new CancellationTokenSource();
                        ownedCts.Add(itemCts);
                        token = itemCts.Token;
                    }

                    var kind = (id % 3) switch
                    {
                        0 => PoolWorkClass.Interactive,
                        1 => PoolWorkClass.Default,
                        _ => PoolWorkClass.Batch,
                    };
                    var admission = dispatcher.TryDispatch(
                        job,
                        new($"t-{id & 3}", Guid.NewGuid(), new($"op-{id}"), deadline, id, kind),
                        token);
                    if (admission.Outcome != LocalAdmissionOutcome.Accepted)
                    {
                        throw new InvalidOperationException($"Unexpected admission outcome: {admission.Outcome}");
                    }

                    completions[id] = admission.Ticket!.Completion;
                    if (itemCts is null)
                    {
                        continue;
                    }

                    if ((id & 3) == 0)
                    {
                        itemCts.Cancel();
                    }
                    else
                    {
                        cancelQueue.Enqueue(itemCts);
                    }
                }
            }, ct)).ToArray();

            var cancellerTask = Task.Run(async () =>
            {
                await HandleWaitAsync(ct, cancelQueue, startGate, producerTasks);
            }, ct);

            startGate.Set();
            await Task.WhenAll(producerTasks.Append(cancellerTask)).WaitAsync(ct);
            await dispatcher.WaitForIdleAsync(ct);
        }
        finally
        {
            foreach (var itemCts in ownedCts)
            {
                itemCts.Dispose();
            }
        }

        for (int i = 0; i < totalOps; i++)
        {
            await Assert.That(started[i]).IsLessThanOrEqualTo(1);
            if (completions[i].IsCompletedSuccessfully)
            {
                await Assert.That(await completions[i]).IsEqualTo(i + 100);
                await Assert.That(started[i]).IsEqualTo(1);
            }
            else
            {
                await Assert.That(completions[i].Status).IsEqualTo(TaskStatus.Canceled);
                await Assert.That(cancellable[i]).IsTrue();
            }
        }

        var health = dispatcher.FindPoolHealth("work")!.Value;
        await Assert.That(health.Pending).IsEqualTo(0);
        await Assert.That(health.Concurrency.Active).IsEqualTo(0);
        for (int t = 0; t < 4; t++)
        {
            await Assert.That(dispatcher.ReadTenantPending("work", $"t-{t}")).IsEqualTo(0);
        }

        static async ValueTask HandleWaitAsync(
            CancellationToken ct,
            ConcurrentQueue<CancellationTokenSource> cancelQueue,
            ManualResetEventSlim startGate,
            Task[] producerTasks)
        {
            startGate.Wait(ct);
            while (!producerTasks.All(t => t.IsCompleted))
            {
                while (cancelQueue.TryDequeue(out var itemCts))
                {
                    itemCts.Cancel();
                }

                await Task.Yield();
            }

            while (cancelQueue.TryDequeue(out var itemCts))
            {
                itemCts.Cancel();
            }
        }
    }

    /// <summary>Verifies that heavy paused cancellations trigger FastTenantQueue CPQ tombstone compaction without losing survivors.</summary>
    [Test]
    public async Task FastPoolEnginePriorityCompactsTombstonesAcrossHeavyPausedCancellationWaves()
    {
        const int cancelledCount = 200;
        const int survivorBeforeCount = 56;
        const int survivorAfterCount = 64;
        const int totalCapacity = 512;

        var serviceBuilder = Service.Create("fast-cpq-compaction");
        var intSchema = new Schema<int>("compact.int");
        var poolDecl = serviceBuilder.Pool("work")
            .OrderBy(PoolOrdering.TenantRotationRelaxedPriority)
            .PendingCapacity(totalCapacity, 1, totalCapacity)
            .PerTenantConcurrency(2);
        var jobDecl = serviceBuilder.Job("compute", 1, intSchema, intSchema).In(poolDecl).Handler("compact.compute");
        var job = TypedJob<int, int>.From(jobDecl);
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service!;

        var executed = new ConcurrentBag<int>();
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "compact.compute", (_, id, _) =>
        {
            executed.Add(id);
            return ValueTask.FromResult(id);
        }).Build();

        var limits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
        {
            ["work"] = new()
            {
                Pending = totalCapacity,
                PendingPerTenant = totalCapacity,
                Concurrency = 2,
                InteractiveBoost = TimeSpan.FromSeconds(5),
                RelaxedStripeCount = 16,
            },
        };

        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        dispatcher.SetPoolConcurrencyTarget("work", 0);

        using var cancelAll = new CancellationTokenSource();
        var cancelledTasks = new Task<int>[cancelledCount];
        var survivorTasks = new List<Task<int>>(survivorBeforeCount + survivorAfterCount);

        for (int i = 0; i < cancelledCount; i++)
        {
            cancelledTasks[i] = dispatcher.TryDispatch(
                job,
                new("tenant-a", Guid.NewGuid(), new($"c-{i}"), deadline, i, PoolWorkClass.Batch),
                cancelAll.Token).Ticket!.Completion;
        }

        for (int i = 0; i < survivorBeforeCount; i++)
        {
            survivorTasks.Add(dispatcher.TryDispatch(
                job,
                new("tenant-a", Guid.NewGuid(), new($"s1-{i}"), deadline, 1000 + i, PoolWorkClass.Interactive)).Ticket!.Completion);
        }

        await cancelAll.CancelAsync();
        await Assert.That(cancelledTasks.All(t => t.IsCanceled)).IsTrue();
        await Assert.That(dispatcher.ReadTenantPending("work", "tenant-a")).IsEqualTo(survivorBeforeCount);

        for (int i = 0; i < survivorAfterCount; i++)
        {
            survivorTasks.Add(dispatcher.TryDispatch(
                job,
                new("tenant-a", Guid.NewGuid(), new($"s2-{i}"), deadline, 2000 + i, PoolWorkClass.Default)).Ticket!.Completion);
        }

        dispatcher.SetPoolConcurrencyTarget("work", 2);
        var results = await Task.WhenAll(survivorTasks).WaitAsync(Timeout);
        await dispatcher.WaitForIdleAsync(CancellationToken.None).WaitAsync(Timeout);

        var expectedIds = Enumerable.Range(1000, survivorBeforeCount)
            .Concat(Enumerable.Range(2000, survivorAfterCount))
            .Order()
            .ToArray();
        await Assert.That(results.Order().SequenceEqual(expectedIds)).IsTrue();
        await Assert.That(executed.Order().SequenceEqual(expectedIds)).IsTrue();
        await Assert.That(dispatcher.ReadTenantPending("work", "tenant-a")).IsEqualTo(0);
        await Assert.That(dispatcher.ReadPoolConcurrency("work").Active).IsEqualTo(0);
    }
}
