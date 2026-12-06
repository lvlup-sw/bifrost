using Strategos.Execution;
using Strategos.Services;

namespace Strategos.Services.Tests;

public sealed partial class LocalFairnessTests
{
    [Test]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(true, true)]
    public async Task CallerAndShutdownSettleEveryTicketDuringConcurrentClaims(bool cancelCaller, bool abortPool)
    {
        const int count = 512, workers = 4;
        using var caller = new CancellationTokenSource();
        var starts = new int[count];
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var laterClaims = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int startCount = 0;
        // The combined race also exercises persistent workers after they have
        // successfully claimed, executed and settled several earlier turns.
        int successesBeforeRace = cancelCaller && abortPool ? 64 : 0;
        var (compiled, job, fairness) = Compile(PoolOrdering.TenantRotationRelaxedPriority, count, workers);
        var bindings = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", async (_, item, token) =>
        {
            Interlocked.Increment(ref starts[item.Number]);
            int turn = Interlocked.Increment(ref startCount);
            if (turn <= successesBeforeRace) return item.Number;
            if (turn == successesBeforeRace + workers) entered.TrySetResult();
            if (turn > successesBeforeRace + workers)
            {
                // Keep later claims cancellable even if both racing tasks start late.
                await laterClaims.Task.WaitAsync(token);
            }

            await resume.Task.WaitAsync(token);
            return item.Number;
        }).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["documents"] = new(count, count, workers, TimeSpan.Zero)
            {
                FairnessKey = new(count, workers), RelaxedStripeCount = 16, UseConcurrentKeyedDequeue = true,
            },
        };
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, bindings, compiled.Digest, limits, null, null, null, [fairness]);
        dispatcher.SetPoolConcurrencyTarget("documents", 0);
        var tickets = new Task<int>[count];
        for (int i = 0; i < count; ++i)
        {
            tickets[i] = dispatcher.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"job-{i}"),
                DateTimeOffset.UtcNow.AddMinutes(1), new Turn("A", i, false)), caller.Token).Ticket!.Completion;
        }

        dispatcher.SetPoolConcurrencyTarget("documents", workers);
        try
        {
            await entered.Task.WaitAsync(Timeout);
            var cancelling = cancelCaller ? Task.Run(caller.Cancel) : Task.CompletedTask;
            var aborting = abortPool ? Task.Run(() => dispatcher.AbortAsync()) : Task.CompletedTask;
            // Race additional claims in the dual-cancellation case. In the isolated
            // cases, the first four handlers can exit only through their supplied token.
            if (cancelCaller && abortPool) resume.TrySetResult();
            await Task.WhenAll(cancelling, aborting).WaitAsync(Timeout);
            await dispatcher.DisposeAsync().AsTask().WaitAsync(Timeout);
        }
        finally
        {
            resume.TrySetResult();
            laterClaims.TrySetResult();
        }

        int cancelled = 0;
        for (int i = 0; i < tickets.Length; ++i)
        {
            await Assert.That(starts[i]).IsLessThanOrEqualTo(1);
            if (tickets[i].IsCanceled)
            {
                var error = await Assert.ThrowsAsync<TaskCanceledException>(async () => await tickets[i]);
                await Assert.That(error!.CancellationToken).IsEqualTo(caller.Token);
                ++cancelled;
            }
            else
            {
                await Assert.That(await tickets[i].WaitAsync(Timeout)).IsEqualTo(i);
                await Assert.That(starts[i]).IsEqualTo(1);
            }
        }

        if (cancelCaller != abortPool)
        {
            await Assert.That(cancelled).IsEqualTo(count);
        }
        else
        {
            await Assert.That(cancelled).IsGreaterThan(0);
            await Assert.That(count - cancelled).IsGreaterThanOrEqualTo(successesBeforeRace);
        }

        await Assert.That(dispatcher.ReadTenantPending("documents", "tenant")).IsEqualTo(0);
        await Assert.That(dispatcher.ReadPoolConcurrency("documents").Active).IsEqualTo(0);
    }

    [Test]
    public async Task ReplacingTheSharedCallerPreservesBothTokenLifetimes()
    {
        const int count = 128;
        using var first = new CancellationTokenSource();
        using var second = new CancellationTokenSource();
        var received = new CancellationToken[count];
        var (compiled, job, fairness) = Compile(PoolOrdering.TenantRotationRelaxedPriority, count, 4);
        var bindings = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", (_, item, token) =>
        {
            received[item.Number] = token;
            return ValueTask.FromResult(item.Number);
        }).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["documents"] = new(count, count, 4, TimeSpan.Zero)
            {
                FairnessKey = new(count, 4), RelaxedStripeCount = 16, UseConcurrentKeyedDequeue = true,
            },
        };
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, bindings, compiled.Digest, limits, null, null, null, [fairness]);
        dispatcher.SetPoolConcurrencyTarget("documents", 0);
        var tickets = new Task<int>[count];
        for (int i = 0; i < count; ++i)
        {
            var caller = i < count / 2 ? first.Token : second.Token;
            tickets[i] = dispatcher.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"job-{i}"),
                DateTimeOffset.UtcNow.AddMinutes(1), new Turn("A", i, false)), caller).Ticket!.Completion;
        }

        await first.CancelAsync();
        await Assert.That(dispatcher.ReadTenantPending("documents", "tenant")).IsEqualTo(count / 2);
        dispatcher.SetPoolConcurrencyTarget("documents", 4);
        await Task.WhenAll(tickets.Skip(count / 2)).WaitAsync(Timeout);
        await dispatcher.DisposeAsync().AsTask().WaitAsync(Timeout);
        await second.CancelAsync();
        for (int i = 0; i < count / 2; ++i)
        {
            await Assert.That(tickets[i].IsCanceled).IsTrue();
            await Assert.That(received[i].CanBeCanceled).IsFalse();
        }

        for (int i = count / 2; i < count; ++i)
        {
            await Assert.That(await tickets[i]).IsEqualTo(i);
            await Assert.That(received[i].CanBeCanceled).IsTrue();
            await Assert.That(received[i].IsCancellationRequested).IsFalse();
        }
    }
}
