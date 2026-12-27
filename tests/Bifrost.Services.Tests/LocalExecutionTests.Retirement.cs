using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;

using Bifrost.Execution;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

public sealed partial class LocalExecutionTests
{
    [Test]
    public async Task HostedLocalPoolRetiresActiveSlotsAndDrainsAtZeroOnStop()
    {
        const string pool = "shared";
        var fixture = Compile();
        var clock = new FakeTimeProvider(Start);
        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = Bind(fixture, async (_, input, token) =>
        {
            if (input is "first" or "second")
            {
                (input == "first" ? firstEntered : secondEntered).TrySetResult();
                await release.Task.WaitAsync(token);
            }

            return input;
        });
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<TimeProvider>(clock);
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        var limits = Limits(1, 1, 2);
        limits[pool] = limits[pool] with { Observation = new() { SubscriberLimit = 1, BufferPerSubscriber = 1, DeadLetterCapacity = 2 } };
        builder.Services.AddBifrostLocalExecution(fixture.Service, worker, limits);
        var host = builder.Build();
        await using var owner = (IAsyncDisposable)host;
        using var deadline = new CancellationTokenSource(Timeout);
        var ct = deadline.Token;
        await host.StartAsync(ct);
        var local = host.Services.GetRequiredService<LocalDispatcher>();

        try
        {
            await Assert.That(local.ReadPoolConcurrency(pool)).IsEqualTo(new LocalPoolConcurrency(2, 0, 2));
            Assert.Throws<ArgumentException>(() => local.SetPoolConcurrencyTarget("uncompiled", 1));
            Assert.Throws<ArgumentOutOfRangeException>(() => local.SetPoolConcurrencyTarget(pool, -1));
            Assert.Throws<ArgumentOutOfRangeException>(() => local.SetPoolConcurrencyTarget(pool, 3));

            local.SetPoolConcurrencyTarget(pool, 0);
            var first = local.TryDispatch(fixture.First, Request("a", "first", clock), ct);
            await Assert.That(first.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            await Assert.That(local.ReadPoolConcurrency(pool)).IsEqualTo(new LocalPoolConcurrency(0, 0, 2));
            await Assert.That(local.TryDispatch(fixture.First, Request("b", "second", clock), ct).Outcome)
                .IsEqualTo(LocalAdmissionOutcome.PoolFull);

            local.SetPoolConcurrencyTarget(pool, 1);
            await firstEntered.Task.WaitAsync(ct);
            var second = local.TryDispatch(fixture.First, Request("b", "second", clock), ct);
            await Assert.That(second.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            await Assert.That(local.ReadPoolConcurrency(pool)).IsEqualTo(new LocalPoolConcurrency(1, 1, 2));

            local.SetPoolConcurrencyTarget(pool, 2);
            await secondEntered.Task.WaitAsync(ct);
            local.SetPoolConcurrencyTarget(pool, 0);
            var pending = local.TryDispatch(fixture.First, Request("c", "pending", clock), ct);
            await Assert.That(pending.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            await Assert.That(local.ReadPoolConcurrency(pool)).IsEqualTo(new LocalPoolConcurrency(0, 2, 2));
            var snapshot = local.ReadPoolWorkers(pool) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(snapshot.Idle).IsEqualTo(0);
            await Assert.That(snapshot.Draining).IsEqualTo(2);
            await Assert.That(snapshot.Active.Select(work => work.WorkId).ToHashSet()
                .SetEquals([(first.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).WorkId, (second.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).WorkId])).IsTrue();
            release.TrySetResult();
            await Assert.That(await Completion(first)).IsEqualTo("first");
            await Assert.That(await Completion(second)).IsEqualTo("second");
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                _ => Task.FromResult(local.ReadPoolConcurrency(pool).Active == 0),
                Timeout,
                ct);

            await Assert.That(TestValue.Required(pending.Ticket).Completion.IsCompleted).IsFalse();
            await host.StopAsync(ct);
            await Assert.That(await Completion(pending)).IsEqualTo("pending");
            await Assert.That(local.ReadPoolConcurrency(pool)).IsEqualTo(new LocalPoolConcurrency(0, 0, 2));
            await Assert.That((local.ReadPoolWorkers(pool) ?? throw new InvalidOperationException("Expected non-null value.")).Active.Count).IsEqualTo(0);
            await Assert.That(local.TryDispatch(fixture.First, Request("d", "after-stop", clock), ct).Outcome)
                .IsEqualTo(LocalAdmissionOutcome.Stopped);
            Assert.Throws<InvalidOperationException>(() => local.SetPoolConcurrencyTarget(pool, 1));
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Test]
    [NotInParallel]
    public async Task ExplicitAbortAbandonsQueuedTicketsAndWaitsForActiveHandlersToExit()
    {
        var fixture = Compile();
        var clock = new Microsoft.Extensions.Time.Testing.FakeTimeProvider(Start);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var noticed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int handled = 0;
        long abandoned = 0;
        using var meter = new System.Diagnostics.Metrics.MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == "Bifrost.Execution" && instrument.Name == "bifrost.orchestrator.outcomes")
                    listener.EnableMeasurementEvents(instrument);
            },
        };
        meter.SetMeasurementEventCallback<long>((_, value, tags, _) =>
        {
            if (tags.Length == 1 && tags[0].Key == "outcome" && Equals(tags[0].Value, "Abandoned"))
                abandoned = value;
        });
        meter.Start();
        var worker = Bind(fixture, async (_, input, ct) =>
        {
            Interlocked.Increment(ref handled);
            using var registered = ct.Register(() => noticed.TrySetResult());
            started.TrySetResult();
            await release.Task.WaitAsync(Timeout);
            return input;
        });
        var limits = Limits(8, 8, 1);
        limits["shared"] = limits["shared"] with { TerminalHistoryCapacity = 16, Observation = new() { SubscriberLimit = 2, BufferPerSubscriber = 8, DeadLetterCapacity = 4 } };
        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, worker, fixture.Service.Digest, limits, clock);
        var observer = local.GetPoolObserver("shared") ?? throw new InvalidOperationException("Expected non-null value.");
        using var subscription = observer.SubscribeWork("other");
        try
        {
            var busy = local.TryDispatch(fixture.First, Request("owner", "busy", clock));
            await started.Task.WaitAsync(Timeout);
            var queued = local.TryDispatch(fixture.First, Request("other", "queued", clock));
            meter.RecordObservableInstruments();
            long initial = abandoned;
            var finishing = local.AbortAsync();
            await noticed.Task.WaitAsync(Timeout);
            await AssertCancelledAsync(queued);
            await Assert.That(finishing.IsCompleted).IsFalse();
            var record = local.FindWork("shared", "other", (queued.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).WorkId) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(record.Current.State).IsEqualTo(LocalWorkState.Abandoned);
            await Assert.That(local.ReadWorkCounts("shared", "other").Abandoned).IsEqualTo(1L);
            await Assert.That(local.TryDispatch(fixture.First, Request("owner", "late", clock)).Outcome).IsEqualTo(LocalAdmissionOutcome.Stopped);
            using var cancelledWait = new CancellationTokenSource();
            await cancelledWait.CancelAsync();
            await Assert.ThrowsAsync<OperationCanceledException>(() => local.AbortAsync(cancelledWait.Token));
            release.TrySetResult();
            await finishing.WaitAsync(Timeout);
            await local.AbortAsync();
            await AssertCancelledAsync(busy);
            await Assert.That(handled).IsEqualTo(1);
            meter.RecordObservableInstruments();
            await Assert.That(abandoned).IsEqualTo(initial + 1);
            await Assert.That((local.FindWork("shared", "owner", (busy.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).WorkId) ?? throw new InvalidOperationException("Expected non-null value.")).Current.State).IsEqualTo(LocalWorkState.Cancelled);
            var events = new List<LocalPoolNotification>();
            await foreach (var item in subscription.ReadAllAsync()) events.Add(item);
            await Assert.That(events.OfType<LocalWorkNotification>().Any(n => n.State == LocalWorkState.Abandoned &&
                n.Stage == LocalTerminalStage.Shutdown && n.AttemptCount == 0 && n.Duration is null)).IsTrue();
        }
        finally
        {
            release.TrySetResult();
        }
    }
}
