using Bifrost.Concurrency;
using Bifrost.Execution;
using Bifrost.Services;

namespace Bifrost.Services.Tests;

public sealed partial class LocalFairnessTests
{
    // The combined race releases later claims to workers that have already settled earlier turns. The
    // isolated cases keep the first four handlers waiting on their supplied token.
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
        var laterClaimEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var laterClaims = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int startCount = 0;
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
                laterClaimEntered.TrySetResult();
                await laterClaims.Task.WaitAsync(token);
            }

            await resume.Task.WaitAsync(token);
            return item.Number;
        }).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["documents"] = new()
            {
                Pending = count,
                PendingPerTenant = count,
                Concurrency = workers,
                FairnessKey = new() { Pending = count, Concurrency = workers }, RelaxedStripeCount = 16,
            },
        };
        var dispatcher = new LocalDispatcher(compiled.Dispatcher, bindings, compiled.Digest, limits, null, null, null, [fairness]);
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
            if (cancelCaller && abortPool)
            {
                resume.TrySetResult();
                await laterClaimEntered.Task.WaitAsync(Timeout);
            }

            var cancelling = cancelCaller ? Task.Run(caller.Cancel) : Task.CompletedTask;
            var aborting = abortPool ? Task.Run(() => dispatcher.AbortAsync()) : Task.CompletedTask;
            await Task.WhenAll(cancelling, aborting).WaitAsync(Timeout);
        }
        finally
        {
            resume.TrySetResult();
            laterClaims.TrySetResult();
            await dispatcher.DisposeAsync().AsTask().WaitAsync(Timeout);
        }

        int cancelled = 0;
        for (int i = 0; i < tickets.Length; ++i)
        {
            await Assert.That(starts[i]).IsLessThanOrEqualTo(1);
            if (!tickets[i].IsCanceled)
            {
                await Assert.That(await tickets[i].WaitAsync(Timeout)).IsEqualTo(i);
                await Assert.That(starts[i]).IsEqualTo(1);
                continue;
            }

            var error = await Assert.ThrowsAsync<TaskCanceledException>(async () => await tickets[i]);
            await Assert.That(error!.CancellationToken).IsEqualTo(caller.Token);
            ++cancelled;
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

    // The first two admissions share a caller registration. End the parent, then start
    // another on the same thread while the child pool still holds the previous tickets.
    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task ANewParentCancelsOnlyItsOwnTicketsWhileThePoolStaysBusy(bool relaxed, bool timed)
    {
        var ordering = relaxed ? PoolOrdering.TenantRotationRelaxedPriority : PoolOrdering.TenantRotation;
        var (compiled, job, fairness) = Compile(ordering);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, "keyed.worker", static (_, turn, _) => ValueTask.FromResult(turn.Number)).Build();
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest,
            Limits(relaxed ? 16 : null), null, null, null, [fairness]);
        using var first = new CancellationTokenSource();
        using var second = new CancellationTokenSource();
        using var stopping = new CancellationTokenSource();
        dispatcher.SetPoolConcurrencyTarget("documents", 0);
        Task<int> one;
        Task<int> two;
        Task<int> three;
        try
        {
            using (var parent = OpenParent(first.Token))
            {
                one = Admit(1, parent.Token);
                two = Admit(2, parent.Token);
            }

            using var current = OpenParent(second.Token);
            three = Admit(3, current.Token);
            second.Cancel();
        }
        finally
        {
            dispatcher.SetPoolConcurrencyTarget("documents", 2);
        }

        await Assert.That(await one.WaitAsync(Timeout)).IsEqualTo(1);
        await Assert.That(await two.WaitAsync(Timeout)).IsEqualTo(2);
        await Assert.That(async () => await three.WaitAsync(Timeout)).Throws<OperationCanceledException>();

        DeadlineScope OpenParent(CancellationToken token) => timed
            ? DeadlineScope.Start(token, TimeSpan.FromMinutes(2))
            : DeadlineScope.Link(token, stopping.Token);

        Task<int> Admit(int number, CancellationToken token) =>
            dispatcher.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"job-{number}"),
                DateTimeOffset.UtcNow.AddMinutes(1), new Turn("A", number, false)), token).Ticket?.Completion
            ?? throw new InvalidOperationException("Expected a local admission ticket.");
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
            ["documents"] = new()
            {
                Pending = count,
                PendingPerTenant = count,
                Concurrency = 4,
                FairnessKey = new() { Pending = count, Concurrency = 4 }, RelaxedStripeCount = 16,
            },
        };
        var dispatcher = new LocalDispatcher(compiled.Dispatcher, bindings, compiled.Digest, limits, null, null, null, [fairness]);
        try
        {
            dispatcher.SetPoolConcurrencyTarget("documents", 0);
            var tickets = new Task<int>[count];
            for (int i = 0; i < count; ++i)
            {
                var caller = i < count / 2 ? first.Token : second.Token;
                tickets[i] = (dispatcher.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"job-{i}"),
                    DateTimeOffset.UtcNow.AddMinutes(1), new Turn("A", i, false)), caller).Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion;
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
        finally
        {
            await dispatcher.DisposeAsync().AsTask().WaitAsync(Timeout);
        }
    }
}
