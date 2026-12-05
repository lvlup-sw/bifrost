using System.Collections.Concurrent;

using Strategos.Execution;
using Strategos.Services;

namespace Strategos.Services.Tests;

public sealed partial class LocalFairnessTests
{
    [Test]
    public async Task ExactPoolRejectsConcurrentRelaxedDequeue()
    {
        var (compiled, job, fairness) = Compile();
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker",
            (_, turn, _) => ValueTask.FromResult(turn.Number)).Build();
        var error = Assert.Throws<ArgumentException>(() => new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest,
            Limits(concurrent: true), null, null, null, [fairness]));
        await Assert.That(error!.Message).Contains("keyed relaxed priority");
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
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, Limits(1, true), null, null, null, [fairness]);
        dispatcher.SetPoolConcurrencyTarget("documents", 0);
        var tasks = new[] { Submit("a", "x", 1), Submit("a", "x", 2), Submit("a", "y", 3), Submit("b", "x", 4) };
        dispatcher.SetPoolConcurrencyTarget("documents", 1);
        await Task.WhenAll(tasks).WaitAsync(Timeout);
        await Assert.That(order.ToArray().SequenceEqual([1, 4, 3, 2])).IsTrue();

        Task<int> Submit(string tenant, string key, int id) => dispatcher.TryDispatch(job,
            new(tenant, Guid.NewGuid(), new($"op-{id}"), DateTimeOffset.UtcNow.AddMinutes(1), new Turn(key, id, false))).Ticket!.Completion;
    }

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
            ["documents"] = new(count, count, 16, TimeSpan.Zero)
            {
                FairnessKey = new(count, 16), RelaxedStripeCount = 16, UseConcurrentKeyedDequeue = true,
            },
        };
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest, limits, null, null, null, [fairness]);
        dispatcher.SetPoolConcurrencyTarget("documents", 0);
        using var before = new CancellationTokenSource();
        using var during = new CancellationTokenSource();
        var tasks = new Task<int>[count];
        for (int i = 0; i < count; ++i)
        {
            // Half the paused backlog cancels together, forcing a queue generation replacement.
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
