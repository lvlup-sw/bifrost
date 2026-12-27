using System.Collections.Concurrent;

using Bifrost.Execution;
using Bifrost.Services;

namespace Bifrost.Services.Tests;

public sealed partial class LocalFairnessTests
{
    [Test]
    public async Task RemovingOriginalAndMirroredTicketsDuringPromotionPreservesOneOutcome()
    {
        const int stripes = 16;
        var (compiled, job, fairness) = Compile(PoolOrdering.TenantRotationRelaxedPriority, 64, 1);
        var starts = new ConcurrentQueue<int>();
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", (_, turn, _) =>
        {
            starts.Enqueue(turn.Number);
            return ValueTask.FromResult(turn.Number);
        }).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["documents"] = new() { Pending = 64, PendingPerTenant = 64, Concurrency = 1, FairnessKey = new() { Pending = 40, Concurrency = 1 }, RelaxedStripeCount = stripes },
        };
        await using var local = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits, null, null, null, [fairness]);
        local.SetPoolConcurrencyTarget("documents", 0);
        using var stop = new CancellationTokenSource();
        var cancelled = Enumerable.Range(0, stripes + 1).Select(i => Submit("hot", i, stop.Token)).ToArray();
        var cold = Submit("cold", 100);
        var survivor = Submit("hot", 101);
        await stop.CancelAsync();
        await Assert.That(cancelled.All(t => t.IsCanceled)).IsTrue();
        var survivors = Enumerable.Range(0, 2 * stripes + 4).Select(i => Submit("hot", i + 200)).ToArray();
        local.SetPoolConcurrencyTarget("documents", 1);
        await Task.WhenAll(survivors.Append(cold).Append(survivor)).WaitAsync(Timeout);
        await Assert.That(starts.ElementAt(1)).IsEqualTo(100);
        await Assert.That(starts.Order().SequenceEqual(Enumerable.Range(200, survivors.Length).Prepend(101).Prepend(100))).IsTrue();

        Task<int> Submit(string key, int id, CancellationToken token = default) => (local.TryDispatch(job,
            new("tenant", Guid.NewGuid(), new($"op-{id}"), DateTimeOffset.UtcNow.AddMinutes(1), new Turn(key, id, false)), token).Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion;
    }

    [Test]
    [Arguments(4)]
    [Arguments(16)]
    [Arguments(256)]
    public async Task GrowingKeyKeepsExistingTicketsCancellationAndItsPlaceInRotation(int stripes)
    {
        var (compiled, job, fairness) = Compile(PoolOrdering.TenantRotationRelaxedPriority, stripes + 4, 1);
        var starts = new ConcurrentQueue<int>();
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", (_, turn, _) =>
        {
            starts.Enqueue(turn.Number);
            return ValueTask.FromResult(turn.Number);
        }).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["documents"] = new() { Pending = stripes + 4, PendingPerTenant = stripes + 4, Concurrency = 1, FairnessKey = new() { Pending = stripes + 2, Concurrency = 1 }, RelaxedStripeCount = stripes },
        };
        await using var local = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits, null, null, null, [fairness]);
        local.SetPoolConcurrencyTarget("documents", 0);
        using var before = new CancellationTokenSource();
        using var after = new CancellationTokenSource();
        var removed = Submit("hot", 0, before.Token);
        var migrated = Submit("hot", 1, after.Token);
        var expected = Enumerable.Range(2, stripes - 1).Append(stripes + 2).Append(stripes + 3).ToArray();
        var survivors = expected.Take(stripes - 2).Select(id => Submit("hot", id)).ToList();
        survivors.Add(Submit("cold", expected[stripes - 2]));
        await before.CancelAsync();
        survivors.Add(Submit("hot", expected[^2]));
        survivors.Add(Submit("hot", expected[^1]));
        await after.CancelAsync();
        await Assert.That(local.ReadTenantPending("documents", "tenant")).IsEqualTo(survivors.Count);

        local.SetPoolConcurrencyTarget("documents", 1);
        var results = await Task.WhenAll(survivors).WaitAsync(Timeout);
        await Assert.That(results.SequenceEqual(expected)).IsTrue();
        await Assert.That(removed.IsCanceled && migrated.IsCanceled).IsTrue();
        await Assert.That(starts.ElementAt(1)).IsEqualTo(expected[stripes - 2]);
        await Assert.That(starts.Order().SequenceEqual(expected)).IsTrue();

        Task<int> Submit(string key, int id, CancellationToken token = default) =>
            (local.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"job-{id}"), DateTimeOffset.UtcNow.AddMinutes(1),
                new Turn(key, id, false)), token).Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion;
    }

    [Test]
    public async Task ConcurrentReservationsRotateTenantsAndKeysBeforeSelectingWork()
    {
        var order = new ConcurrentQueue<int>();
        var (compiled, job, fairness) = Compile(PoolOrdering.TenantRotationRelaxedPriority);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", (_, turn, _) =>
        {
            order.Enqueue(turn.Number);
            return ValueTask.FromResult(turn.Number);
        }).Build();
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, Limits(1), null, null, null, [fairness]);
        dispatcher.SetPoolConcurrencyTarget("documents", 0);
        var tasks = new[] { Submit("a", "x", 1), Submit("a", "x", 2), Submit("a", "y", 3), Submit("b", "x", 4) };
        dispatcher.SetPoolConcurrencyTarget("documents", 1);
        await Task.WhenAll(tasks).WaitAsync(Timeout);
        await Assert.That(order.ToArray().SequenceEqual([1, 4, 3, 2])).IsTrue();

        Task<int> Submit(string tenant, string key, int id) => (dispatcher.TryDispatch(job,
            new(tenant, Guid.NewGuid(), new($"op-{id}"), DateTimeOffset.UtcNow.AddMinutes(1), new Turn(key, id, false))).Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion;
    }

    [Test]
    public async Task JoiningColdKeyAndPauseRevokeTheHotWorkersGrant()
    {
        var (compiled, job, fairness) = Compile(PoolOrdering.TenantRotationRelaxedPriority);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var order = new ConcurrentQueue<string>();
        int starts = 0;
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", async (_, turn, _) =>
        {
            order.Enqueue(turn.Key);
            if (Interlocked.Increment(ref starts) == 2)
            {
                entered.SetResult();
                await release.Task.WaitAsync(Timeout);
            }

            return turn.Number;
        }).Build();
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest,
            Limits(1), null, null, null, [fairness]);
        dispatcher.SetPoolConcurrencyTarget("documents", 0);
        var tasks = new List<Task<int>> { Submit("hot", 1), Submit("hot", 2), Submit("hot", 3) };
        dispatcher.SetPoolConcurrencyTarget("documents", 1);
        try
        {
            await entered.Task.WaitAsync(Timeout);
            await Assert.That(dispatcher.ReadTenantPending("documents", "tenant")).IsEqualTo(1);
            tasks.Add(Submit("cold", 4));
            dispatcher.SetPoolConcurrencyTarget("documents", 0);
            release.SetResult();
            await Task.WhenAll(tasks.Take(2)).WaitAsync(Timeout);
            await Assert.That(dispatcher.ReadTenantPending("documents", "tenant")).IsEqualTo(2);
            dispatcher.SetPoolConcurrencyTarget("documents", 1);
            await Task.WhenAll(tasks).WaitAsync(Timeout);
            await Assert.That(order.ToArray().SequenceEqual(["hot", "hot", "cold", "hot"])).IsTrue();
        }
        finally
        {
            release.TrySetResult();
        }

        Task<int> Submit(string key, int id) => (dispatcher.TryDispatch(job, new("tenant", Guid.NewGuid(),
            new($"op-{id}"), DateTimeOffset.UtcNow.AddMinutes(1), new Turn(key, id, false))).Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion;
    }

    [Test]
    public async Task PendingClaimWakesOneWaitingProducerWhileTheWorkerKeepsItsSlot()
    {
        var (compiled, job, fairness) = Compile(PoolOrdering.TenantRotationRelaxedPriority);
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", async (_, turn, token) =>
        {
            entered.TrySetResult();
            await hold.Task.WaitAsync(Timeout, token);
            return turn.Number;
        }).Build();
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest,
            Limits(1), null, null, null, [fairness]);
        dispatcher.SetPoolConcurrencyTarget("documents", 0);
        var tickets = Enumerable.Range(0, 3).Select(i => (dispatcher.TryDispatch(job, Request(i)).Ticket ?? throw new InvalidOperationException("Expected non-null value."))).ToList();
        var waiting = dispatcher.DispatchAsync(job, Request(3)).AsTask();
        try
        {
            await Assert.That(waiting.IsCompleted).IsFalse();
            dispatcher.SetPoolConcurrencyTarget("documents", 1);
            await entered.Task.WaitAsync(Timeout);
            tickets.Add((await waiting.WaitAsync(Timeout)).Ticket ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(dispatcher.ReadTenantPending("documents", "tenant")).IsEqualTo(3);
            await Assert.That(dispatcher.TryDispatch(job, Request(4)).Outcome).IsEqualTo(LocalAdmissionOutcome.FairnessKeyFull);
        }
        finally
        {
            hold.TrySetResult();
        }

        await Task.WhenAll(tickets.Select(ticket => ticket.Completion)).WaitAsync(Timeout);

        static LocalDispatchRequest<Turn> Request(int id) => new("tenant", Guid.NewGuid(), new($"op-{id}"),
            DateTimeOffset.UtcNow.AddMinutes(1), new Turn("hot", id, false));
    }

    // Keep the lane alive while its slot cursor wraps before heap compaction.
    [Test]
    public async Task ACancelledHeapEntryCannotClaimTheNextOccupantOfItsSlot()
    {
        var (compiled, job, fairness) = Compile(PoolOrdering.TenantRotationRelaxedPriority, 16, 1);
        List<int> starts = [];
        var bindings = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", (_, item, _) =>
        {
            starts.Add(item.Number);
            return ValueTask.FromResult(item.Number);
        }).Build();
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, bindings, compiled.Digest,
            Limits(1), null, null, null, [fairness]);
        dispatcher.SetPoolConcurrencyTarget("documents", 0);
        using var cancelled = new CancellationTokenSource();
        var survivor = Submit(0, PoolWorkClass.Default);
        var stale = Submit(1, PoolWorkClass.Interactive, cancelled.Token);
        await cancelled.CancelAsync();
        await Assert.That(stale.IsCanceled).IsTrue();

        for (int i = 2; i <= 6; i++)
        {
            using var churn = new CancellationTokenSource();
            var ticket = Submit(i, PoolWorkClass.Batch, churn.Token);
            await churn.CancelAsync();
            await Assert.That(ticket.IsCanceled).IsTrue();
        }

        var later = Submit(8, PoolWorkClass.Default);
        var replacement = Submit(9, PoolWorkClass.Batch);
        dispatcher.SetPoolConcurrencyTarget("documents", 1);
        await Task.WhenAll(survivor, later, replacement).WaitAsync(Timeout);
        await Assert.That(starts.ToArray().SequenceEqual([0, 8, 9])).IsTrue();
        await Assert.That(dispatcher.ReadTenantPending("documents", "tenant")).IsEqualTo(0);

        Task<int> Submit(int id, PoolWorkClass kind, CancellationToken token = default) =>
            dispatcher.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"op-{id}"),
                DateTimeOffset.UtcNow.AddMinutes(1), new Turn("key", id, false), kind), token).Ticket!.Completion;
    }

    // Cancelling half the paused backlog together forces a queue generation replacement.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ConcurrentCancellationAndShutdownSettleEveryTicketOnce(bool abort)
    {
        const int count = 256;
        var (compiled, job, fairness) = Compile(PoolOrdering.TenantRotationRelaxedPriority, count, 16);
        var started = new int[count];
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", (_, turn, _) =>
        {
            Interlocked.Increment(ref started[turn.Number]);
            return ValueTask.FromResult(turn.Number);
        }).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["documents"] = new()
            {
                Pending = count,
                PendingPerTenant = count,
                Concurrency = 16,
                FairnessKey = new() { Pending = count, Concurrency = 16 }, RelaxedStripeCount = 16,
            },
        };
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits, null, null, null, [fairness]);
        dispatcher.SetPoolConcurrencyTarget("documents", 0);
        using var before = new CancellationTokenSource();
        using var during = new CancellationTokenSource();
        var tasks = new Task<int>[count];
        for (int i = 0; i < count; ++i)
        {
            var token = i % 2 == 0 ? before.Token : i % 4 == 1 ? during.Token : CancellationToken.None;
            tasks[i] = dispatcher.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"op-{i}"),
                DateTimeOffset.UtcNow.AddMinutes(1), new Turn("hot", i, false)), token).Ticket!.Completion;
        }

        await before.CancelAsync();
        await Assert.That(dispatcher.ReadTenantPending("documents", "tenant")).IsEqualTo(count / 2);
        dispatcher.SetPoolConcurrencyTarget("documents", 16);
        var cancel = during.CancelAsync();
        var shutdown = abort ? dispatcher.AbortAsync() : dispatcher.DisposeAsync().AsTask();
        await Task.WhenAll(cancel, shutdown).WaitAsync(Timeout);
        for (int i = 0; i < count; ++i)
        {
            await Assert.That(started[i] <= 1).IsTrue();
            if (i % 2 == 0)
            {
                await Assert.That(tasks[i].IsCanceled && started[i] == 0).IsTrue();
            }
            else if (tasks[i].IsCompletedSuccessfully)
            {
                await Assert.That(await tasks[i]).IsEqualTo(i);
                await Assert.That(started[i]).IsEqualTo(1);
            }
            else
            {
                await Assert.That(tasks[i].IsCanceled && (abort || i % 4 == 1)).IsTrue();
            }
        }

        await Assert.That(dispatcher.ReadTenantPending("documents", "tenant")).IsEqualTo(0);
        await Assert.That(dispatcher.ReadPoolConcurrency("documents").Active).IsEqualTo(0);
    }
}
