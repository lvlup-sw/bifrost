using Bifrost.Execution;
using Bifrost.Services;

namespace Bifrost.Services.Tests;

public sealed partial class LocalFairnessTests
{
    // Cover both frequently changing callers and a repeated mixed caller group.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CancellingOneCallerLeavesOtherTicketsRunnableAcrossEightKeys(bool repeatCallerGroup)
    {
        const int jobs = 96;
        const int workers = 4;
        using var deadline = new CancellationTokenSource(Timeout);
        using var cancelledCaller = new CancellationTokenSource();
        using var otherCaller = new CancellationTokenSource();
        var saturated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var starts = new int[jobs];
        int entered = 0;
        var (compiled, job, fairness) = Compile(PoolOrdering.TenantRotationRelaxedPriority, jobs, workers);
        var binding = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "keyed.worker", async (_, turn, signal) =>
        {
            Interlocked.Increment(ref starts[turn.Number]);
            if (Interlocked.Increment(ref entered) == workers) saturated.TrySetResult();
            await release.Task.WaitAsync(signal);
            return turn.Number;
        }).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["documents"] = new()
            {
                Pending = jobs,
                PendingPerTenant = jobs,
                Concurrency = workers,
                FairnessKey = new() { Pending = jobs, Concurrency = 1 }, RelaxedStripeCount = 16,
            },
        };
        var dispatcher = new LocalDispatcher(compiled.Dispatcher, binding, compiled.Digest, limits, null, null, null, [fairness]);
        dispatcher.SetPoolConcurrencyTarget("documents", 0);
        var tickets = new Task<int>[jobs];
        for (int i = 0; i < jobs; ++i)
        {
            var caller = CallerKind(i) switch { 0 => cancelledCaller.Token, 1 => otherCaller.Token, _ => default };
            tickets[i] = dispatcher.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"job-{i}"),
                DateTimeOffset.UtcNow.AddMinutes(1), new Turn($"key-{i % 8}", i, false)), caller).Ticket!.Completion;
        }

        try
        {
            await ProcessDispatcherAsync(repeatCallerGroup, deadline, cancelledCaller, saturated, release, starts, dispatcher, tickets);
        }
        finally
        {
            release.TrySetResult();
            dispatcher.SetPoolConcurrencyTarget("documents", workers);
            await dispatcher.DisposeAsync().AsTask().WaitAsync(Timeout);
        }

        int CallerKind(int index) => (repeatCallerGroup ? index % 16 : index) % 3;

        async ValueTask ProcessDispatcherAsync(
            bool repeatCallerGroup,
            CancellationTokenSource deadline,
            CancellationTokenSource cancelledCaller,
            TaskCompletionSource saturated,
            TaskCompletionSource release,
            int[] starts,
            LocalDispatcher dispatcher,
            Task<int>[] tickets)
        {
            dispatcher.SetPoolConcurrencyTarget("documents", workers);
            await saturated.Task.WaitAsync(deadline.Token);
            dispatcher.SetPoolConcurrencyTarget("documents", 0);
            var atCancellation = (int[])starts.Clone();
            await cancelledCaller.CancelAsync().WaitAsync(deadline.Token);
            release.SetResult();
            dispatcher.SetPoolConcurrencyTarget("documents", workers);
            for (int i = 0; i < jobs; ++i)
            {
                if (CallerKind(i) == 0)
                {
                    await VerifyProcessDispatcherAsync(deadline, cancelledCaller, starts, tickets, atCancellation, i);
                }
                else
                {
                    await Assert.That(await tickets[i].WaitAsync(deadline.Token)).IsEqualTo(i);
                    await Assert.That(starts[i]).IsEqualTo(1);
                }
            }

            await Assert.That(dispatcher.ReadTenantPending("documents", "tenant")).IsEqualTo(0);

            static async ValueTask VerifyProcessDispatcherAsync(
                CancellationTokenSource deadline,
                CancellationTokenSource cancelledCaller,
                int[] starts,
                Task<int>[] tickets,
                int[] atCancellation,
                int i)
            {
                var error = await Assert.ThrowsAsync<OperationCanceledException>(() => tickets[i].WaitAsync(deadline.Token));
                await Assert.That(error!.CancellationToken).IsEqualTo(cancelledCaller.Token);
                await Assert.That(starts[i]).IsEqualTo(atCancellation[i]);
            }
        }
    }
}
