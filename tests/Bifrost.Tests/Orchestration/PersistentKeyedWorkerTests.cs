using System.Collections.Concurrent;

using Bifrost.Execution;

namespace Bifrost.Tests.Orchestration;

public class PersistentKeyedWorkerTests
{
    // In both tests a dedicated thread holds the gate. A ThreadPool thread would queue the resumed handlers on
    // its own local queue and then block, so on a small machine they would wait for a steal.
    [Test]
    [Arguments(1)]
    [Arguments(4)]
    [Arguments(16)]
    public async Task WarmWorkersCanFinishTheBacklogWhileAnotherThreadOwnsThePoolGate(int workers)
    {
        const int jobs = 512;
        var gate = new Lock();
        var limits = new LocalPoolLimits
        {
            Pending = jobs,
            PendingPerTenant = jobs,
            Concurrency = workers,
            FairnessKey = new() { Pending = jobs, Concurrency = workers },
        };
        var pool = new LocalPool(workers, limits, TimeProvider.System, new(workers),
            PoolOrdering.TenantRotationRelaxedPriority, gate, new Dictionary<VersionedKey, LocalDependency>());
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var finished = new ManualResetEventSlim();
        int entries = 0;
        int exits = 0;
        var tasks = new Task<int>[jobs];
        pool.SetConcurrencyTarget(0);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(1);
        for (int i = 0; i < jobs; i++)
        {
            var request = new LocalDispatchRequest<int>("tenant", Guid.NewGuid(), new($"job-{i}"), deadline, i);
            tasks[i] = pool.Admit<int, int>(new("work", 1), request, "hot", Run, default, null, null, default).Ticket!.Completion;
        }

        pool.SetConcurrencyTarget(workers);
        try
        {
            await started.Task.WaitAsync(TimeSpan.FromSeconds(10));

            bool drainedWhileLocked = false;
            var owner = new Thread(() =>
            {
                lock (gate)
                {
                    resume.SetResult();
                    drainedWhileLocked = finished.Wait(TimeSpan.FromSeconds(10));
                }
            });
            owner.Start();
            await Task.Run(owner.Join);

            await Assert.That(drainedWhileLocked).IsTrue();
            await Assert.That(await Task.WhenAll(tasks)).IsEquivalentTo(Enumerable.Range(0, jobs).ToArray());
        }
        finally
        {
            resume.TrySetResult();
            await pool.Stop().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        }

        async ValueTask<int> Run(JobAttemptContext context, int item, CancellationToken token)
        {
            if (Interlocked.Increment(ref entries) == workers) started.TrySetResult();
            await resume.Task.WaitAsync(token);
            if (Interlocked.Increment(ref exits) == jobs) finished.Set();
            return item;
        }
    }

    [Test]
    [Arguments(1)]
    [Arguments(4)]
    [Arguments(16)]
    public async Task WarmWorkersDrainEightCompetingKeysInRotationWhileAnotherThreadOwnsThePoolGate(int workers)
    {
        const int keys = 8;
        const int perKey = 128;
        const int jobs = keys * perKey;
        var gate = new Lock();
        var limits = new LocalPoolLimits
        {
            Pending = jobs,
            PendingPerTenant = jobs,
            Concurrency = workers,
            FairnessKey = new() { Pending = jobs, Concurrency = workers },
            RelaxedStripeCount = 16,
        };
        var pool = new LocalPool(workers, limits, TimeProvider.System, new(workers, 16),
            PoolOrdering.TenantRotationRelaxedPriority, gate, new Dictionary<VersionedKey, LocalDependency>());
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var finished = new ManualResetEventSlim();
        var observedKeys = new ConcurrentQueue<int>();
        int entries = 0;
        int exits = 0;
        var tasks = new Task<int>[jobs];
        pool.SetConcurrencyTarget(0);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(1);
        for (int i = 0; i < jobs; i++)
        {
            int keyIndex = i % keys;
            var request = new LocalDispatchRequest<int>("tenant", Guid.NewGuid(), new($"job-{i}"), deadline, i);
            tasks[i] = (pool.Admit<int, int>(new("work", 1), request, $"key-{keyIndex}", Run, default, null, null, default).Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion;
        }

        pool.SetConcurrencyTarget(workers);
        try
        {
            await started.Task.WaitAsync(TimeSpan.FromSeconds(10));
            bool drainedWhileLocked = false;
            var owner = new Thread(() =>
            {
                lock (gate)
                {
                    resume.SetResult();
                    drainedWhileLocked = finished.Wait(TimeSpan.FromSeconds(10));
                }
            });
            owner.Start();
            await Task.Run(owner.Join);

            await Assert.That(drainedWhileLocked).IsTrue();
            await Assert.That(await Task.WhenAll(tasks)).IsEquivalentTo(Enumerable.Range(0, jobs).ToArray());
            if (workers == 1)
            {
                var expectedRotation = ProcessSelect();
                await Assert.That(observedKeys.ToArray().SequenceEqual(expectedRotation)).IsTrue();
            }
        }
        finally
        {
            resume.TrySetResult();
            await pool.Stop();
        }

        async ValueTask<int> Run(JobAttemptContext context, int item, CancellationToken token)
        {
            observedKeys.Enqueue(item % keys);
            if (Interlocked.Increment(ref entries) == workers) started.TrySetResult();
            await resume.Task.WaitAsync(token);
            if (Interlocked.Increment(ref exits) == jobs) finished.Set();
            return item;
        }

        static int[]? ProcessSelect()
        {
            var expectedRotation = Enumerable.Range(0, jobs).Select(i => i % keys).ToArray();

            return expectedRotation;
        }
    }
}
