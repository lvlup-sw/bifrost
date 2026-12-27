using System.Collections.Concurrent;

using Microsoft.Extensions.Time.Testing;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

public sealed partial class LocalExecutionTests
{
    [Test]
    public async Task FifoSelectsTheOldestEligibleAdmissionAcrossTenantsKeysAndClasses()
    {
        var clock = new FakeTimeProvider(Start);
        var service = Service.Create("fifo");
        static string Key(string input) => input[..1];
        var pool = service.Pool("shared").OrderBy(PoolOrdering.FirstInFirstOut).PerTenantConcurrency(2)
            .FairnessKey("fifo.key", ValueSchema, Key);
        var declaration = service.Job("first", 1, ValueSchema, ValueSchema).In(pool).Handler("fifo.first");
        var job = TypedJob<string, string>.From(declaration);
        var graph = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var order = new ConcurrentQueue<string>();
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new WorkerBindings(graph.Worker, graph.Digest).Bind(job, "fifo.first", async (_, input, ct) =>
        {
            order.Enqueue(input);
            if (input == "A0")
            {
                held.TrySetResult();
                await release.Task.WaitAsync(Timeout, ct);
            }

            return input;
        }).Build();
        var limits = Limits(16, 12, 2, TimeSpan.FromDays(1));
        limits["shared"] = limits["shared"] with { FairnessKey = new() { Pending = 6, Concurrency = 1 } };
        await using var local = new LocalDispatcher(graph.Dispatcher, worker, graph.Digest, limits, clock, null, null,
            [LocalFairnessBinding.Create("shared", "fifo.key", ValueSchema, Key)]);
        local.SetPoolConcurrencyTarget("shared", 1);
        var running = local.TryDispatch(job, Request("t", "A0", clock));
        try
        {
            await held.Task.WaitAsync(Timeout);
            var blocked = local.TryDispatch(job, Request("t", "A1", clock));
            var eligible = new[]
            {
                local.TryDispatch(job, Request("t", "B1", clock)),
                local.TryDispatch(job, Request("t", "B2", clock)),
                local.TryDispatch(job, Request("u", "A2", clock)),
                local.TryDispatch(job, Request("t", "C1", clock)),
                local.TryDispatch(job, Request("t", "B3", clock) with { Class = PoolWorkClass.Interactive }),
            };
            local.SetPoolConcurrencyTarget("shared", 2);
            await Task.WhenAll(eligible.Select(Completion));
            await Assert.That((blocked.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.IsCompleted).IsFalse();
            release.SetResult();
            await Completion(blocked);
            await Completion(running);
            await Assert.That(order.SequenceEqual(["A0", "B1", "B2", "A2", "C1", "B3", "A1"])).IsTrue();

            local.SetPoolConcurrencyTarget("shared", 0);
            var backlog = Enumerable.Range(0, 6).Select(i => local.TryDispatch(job, Request("t", $"D{i}", clock))).ToArray();
            await Assert.That(local.TryDispatch(job, Request("t", "D6", clock)).Outcome).IsEqualTo(LocalAdmissionOutcome.FairnessKeyFull);
            var keyWait = local.DispatchAsync(job, Request("t", "D7", clock)).AsTask();
            await Assert.That(keyWait.IsCompleted).IsFalse();
            var otherKey = local.TryDispatch(job, Request("t", "E1", clock));
            local.SetPoolConcurrencyTarget("shared", 1);
            await Completion(await keyWait.WaitAsync(Timeout));
            await Task.WhenAll(backlog.Append(otherKey).Select(Completion));
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Test]
    public async Task FifoReleasesExactlyOneWaitingProducerForEachFreedPendingSlot()
    {
        var clock = new FakeTimeProvider(Start);
        var fixture = Compile(PoolOrdering.FirstInFirstOut);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var nextEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseNext = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var executed = new ConcurrentQueue<string>();
        var worker = Bind(fixture, async (_, input, ct) =>
        {
            executed.Enqueue(input);
            if (input == "running")
            {
                entered.TrySetResult();
                await release.Task.WaitAsync(Timeout, ct);
            }
            else if (input == "queued1")
            {
                nextEntered.TrySetResult();
                await releaseNext.Task.WaitAsync(Timeout, ct);
            }

            return input;
        });
        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, worker, fixture.Service.Digest,
            Limits(2, 2, 1), clock);
        try
        {
            var running = local.TryDispatch(fixture.First, Request("t", "running", clock));
            await entered.Task.WaitAsync(Timeout);
            var first = local.TryDispatch(fixture.First, Request("t", "queued1", clock));
            var second = local.TryDispatch(fixture.First, Request("t", "queued2", clock));
            var writers = new[] { "w1", "w2" }.Select(input =>
                local.DispatchAsync(fixture.First, Request("t", input, clock)).AsTask()).ToArray();
            await Assert.That(writers.Any(task => task.IsCompleted)).IsFalse();
            release.SetResult();
            await nextEntered.Task.WaitAsync(Timeout);
            var admitted = await Task.WhenAny(writers).WaitAsync(Timeout);
            await Assert.That((await admitted).Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            await Assert.That(writers.Count(task => task.IsCompleted)).IsEqualTo(1);
            releaseNext.SetResult();
            await Task.WhenAll((await Task.WhenAll(writers).WaitAsync(Timeout)).Append(first).Append(second).Append(running).Select(Completion));
            await Assert.That(executed.Count).IsEqualTo(5);
            await Assert.That(executed.Distinct().Count()).IsEqualTo(5);
        }
        finally
        {
            release.TrySetResult();
            releaseNext.TrySetResult();
        }
    }

    [Test]
    public async Task BoundedAdmissionWaitsForCapacityAndResolvesCancellationDeadlineAndDrain()
    {
        var clock = new FakeTimeProvider(Start);
        var fixture = Compile(PoolOrdering.FirstInFirstOut);
        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, Bind(fixture, Echo), fixture.Service.Digest,
            Limits(2, 1, 1), clock);
        local.SetPoolConcurrencyTarget("shared", 0);
        using var queuedToken = new CancellationTokenSource();
        var queued = local.TryDispatch(fixture.First, Request("a", "head", clock), queuedToken.Token);
        using var waitToken = new CancellationTokenSource();
        var waiting = Wait("a", waitToken.Token);
        var expiring = local.DispatchAsync(fixture.First, Request("a", "late", clock) with { Deadline = Start.AddSeconds(1) }).AsTask();
        await Assert.That(waiting.IsCompleted || expiring.IsCompleted).IsFalse();
        await Assert.That((await Wait("a")).Outcome).IsEqualTo(LocalAdmissionOutcome.TenantFull);
        await waitToken.CancelAsync();
        await Assert.That((await waiting.WaitAsync(Timeout)).Outcome).IsEqualTo(LocalAdmissionOutcome.Cancelled);
        clock.Advance(TimeSpan.FromSeconds(1));
        await Assert.That((await expiring.WaitAsync(Timeout)).Outcome).IsEqualTo(LocalAdmissionOutcome.DeadlineElapsed);

        var resumed = Wait("a");
        await queuedToken.CancelAsync();
        await AssertCancelledAsync(queued);
        var accepted = await resumed.WaitAsync(Timeout);
        var second = await Wait("b");
        var poolBlocked = Wait("c");
        await Assert.That(poolBlocked.IsCompleted).IsFalse();
        var drain = local.DisposeAsync().AsTask();
        await Assert.That((await poolBlocked.WaitAsync(Timeout)).Outcome).IsEqualTo(LocalAdmissionOutcome.Stopped);
        await Completion(accepted);
        await Completion(second);
        await drain.WaitAsync(Timeout);

        Task<LocalAdmission<string>> Wait(string tenant, CancellationToken ct = default) =>
            local.DispatchAsync(fixture.First, Request(tenant, "wait", clock), ct).AsTask();
    }

    [Test]
    public async Task CascadedCapacityWakeupForwardsTokenAcrossConcurrentEpochs()
    {
        var clock = new FakeTimeProvider(Start);
        var fixture = Compile(PoolOrdering.FirstInFirstOut);
        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, Bind(fixture, Echo), fixture.Service.Digest,
            Limits(10, 1, 2), clock);
        local.SetPoolConcurrencyTarget("shared", 0);

        for (int round = 0; round < 32; round++)
        {
            using var aHold = new CancellationTokenSource();
            using var bHold = new CancellationTokenSource();
            using var cHold = new CancellationTokenSource();
            using var w1Cancel = new CancellationTokenSource();
            var aQueued = local.TryDispatch(fixture.First, Request("a", $"a-{round}", clock), aHold.Token);
            var bQueued = local.TryDispatch(fixture.First, Request("b", $"b-{round}", clock), bHold.Token);
            var cQueued = local.TryDispatch(fixture.First, Request("c", $"c-{round}", clock), cHold.Token);
            await Assert.That(aQueued.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            await Assert.That(bQueued.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            await Assert.That(cQueued.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);

            var w1 = local.DispatchAsync(
                fixture.First,
                Request("a", $"wa-{round}", clock),
                round % 2 == 1 ? w1Cancel.Token : CancellationToken.None).AsTask();
            var w2 = local.DispatchAsync(fixture.First, Request("b", $"wb-{round}", clock)).AsTask();
            await Assert.That(w1.IsCompleted || w2.IsCompleted).IsFalse();

            bHold.Cancel();
            if (round % 2 == 1)
            {
                w1Cancel.Cancel();
            }

            var w3 = local.DispatchAsync(fixture.First, Request("c", $"wc-{round}", clock)).AsTask();
            cHold.Cancel();

            await AssertCancelledAsync(bQueued);
            await AssertCancelledAsync(cQueued);

            var w2Admission = await w2.WaitAsync(Timeout);
            var w3Admission = await w3.WaitAsync(Timeout);
            await Assert.That(w2Admission.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            await Assert.That(w3Admission.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);

            if (round % 2 == 1)
            {
                await Assert.That((await w1.WaitAsync(Timeout)).Outcome).IsEqualTo(LocalAdmissionOutcome.Cancelled);
                aHold.Cancel();
                await AssertCancelledAsync(aQueued);
            }
            else
            {
                await Assert.That(w1.IsCompleted).IsFalse();
                aHold.Cancel();
                await AssertCancelledAsync(aQueued);
                var w1Admission = await w1.WaitAsync(Timeout);
                await Assert.That(w1Admission.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
                local.SetPoolConcurrencyTarget("shared", 2);
                await Completion(w1Admission);
                local.SetPoolConcurrencyTarget("shared", 0);
            }

            local.SetPoolConcurrencyTarget("shared", 2);
            await Completion(w2Admission);
            await Completion(w3Admission);
            local.SetPoolConcurrencyTarget("shared", 0);
        }
    }
}
