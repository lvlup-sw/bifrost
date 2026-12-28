using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Text.Json;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

public sealed partial class LocalExecutionTests
{
    private static readonly DateTimeOffset Start = new(2037, 3, 3, 1, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(8);
    private static readonly Schema<string> ValueSchema = new("local.value");
    private static readonly string Digest = new('a', 64);

    [Test]
    public async Task RetainedLocalRerunIssuesOneChildThroughCapacityAndPreservesEffect()
    {
        var fixture = Compile();
        var clock = new FakeTimeProvider(Start);
        var limits = Limits(4, 1, 1);
        limits["shared"] = limits["shared"] with { TerminalHistoryCapacity = 5 };
        var executed = new TaskCompletionSource<JobAttemptContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = Bind(fixture, (context, input, _) =>
        {
            executed.TrySetResult(context);
            return ValueTask.FromResult(input);
        });
        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, worker, fixture.Service.Digest, limits, clock);
        local.SetPoolConcurrencyTarget("shared", 0);
        var request = Request("a", "original input", clock);
        var parent = local.TryDispatchRetained(fixture.First, request, LocalCommandJson.Default.String).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        var stop = new LocalWorkDecision(Guid.NewGuid(), 1, "operator", "withdraw");
        var stopped = local.StopQueuedWork("shared", "a", parent.WorkId, stop) ?? throw new InvalidOperationException("Expected non-null value.");
        var decision = new LocalWorkDecision(Guid.NewGuid(), stopped.Current.Revision, "operator", "reviewed before launch");
        var other = local.TryDispatch(fixture.First, Request("a", "occupy", clock)).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(local.TryRerunStoppedWork("shared", "a", parent.WorkId, decision).Status).IsEqualTo(LocalWorkRerunStatus.Full);
        await Assert.That(local.RerunStoppedWork("shared", "a", parent.WorkId, decision)).IsNull();
        local.StopQueuedWork("shared", "a", other.WorkId, stop with { ActionId = Guid.NewGuid() });
        var child = TestValue.Required(local.RerunStoppedWork("shared", "a", parent.WorkId, decision));
        await Assert.That(local.RerunStoppedWork("shared", "a", parent.WorkId, decision)).IsEqualTo(child);
        await Assert.That(local.RerunStoppedWork("shared", "b", parent.WorkId, decision)).IsNull();
        await Assert.That((local.FindWork("shared", "a", child.Child) ?? throw new InvalidOperationException("Expected non-null value.")).Lineage).IsEqualTo(new LocalWorkLineage(parent.WorkId, parent.WorkId));
        var lateRequest = Request("late", "expired", clock);
        var late = TestValue.Required(local.TryDispatchRetained(fixture.First, lateRequest, LocalCommandJson.Default.String).Ticket);
        var lateStop = local.StopQueuedWork("shared", "late", late.WorkId, stop with { ActionId = Guid.NewGuid() }) ?? throw new InvalidOperationException("Expected non-null value.");
        clock.SetUtcNow(lateRequest.Deadline);
        var expired = local.TryRerunStoppedWork("shared", "late", late.WorkId, decision with { ExpectedRevision = lateStop.Current.Revision });
        await Assert.That(expired.Status).IsEqualTo(LocalWorkRerunStatus.DeadlineElapsed);
        await Assert.That(local.TryRerunStoppedWork("shared", "a", parent.WorkId, decision).Replacement).IsEqualTo(child);
        local.SetPoolConcurrencyTarget("shared", 1);
        var invocation = await executed.Task.WaitAsync(Timeout);
        await Assert.That(invocation.WorkId).IsEqualTo(child.Child);
        await Assert.That(invocation.EffectId).IsEqualTo(request.InvocationId);
        await Assert.That(invocation.InvocationId).IsNotEqualTo(request.InvocationId);
    }

    [Test]
    [Arguments(PoolOrdering.TenantRotation)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority)]
    public async Task LocalHistoryRetainsScopedTransitionsAndAuditedQueueCancellation(PoolOrdering ordering)
    {
        var fixture = Compile(ordering);
        var clock = new FakeTimeProvider(Start);
        var limits = Limits(8, 4, 1);
        limits["shared"] = limits["shared"] with { TerminalHistoryCapacity = 2 };
        var worker = Bind(fixture, (_, input, _) => ValueTask.FromResult(input));
        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, worker, fixture.Service.Digest, limits, clock);
        local.SetPoolConcurrencyTarget("shared", 0);
        var first = local.TryDispatch(fixture.First, Request("a", "first", clock)).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        var second = local.TryDispatch(fixture.First, Request("a", "second", clock)).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        var other = local.TryDispatch(fixture.First, Request("b", "other", clock)).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        var query = new LocalWorkQuery(State: LocalWorkState.Pending);
        var page = local.SearchWork("shared", "a", query, 1);
        await Assert.That(page.Items.Single().WorkId).IsEqualTo(second.WorkId);
        await Assert.That(local.SearchWork("shared", "a", query, 1, page.Next).Items.Single().WorkId).IsEqualTo(first.WorkId);
        await Assert.That(local.FindWork("shared", "a", other.WorkId)).IsNull();
        var action = new LocalWorkDecision(Guid.NewGuid(), 1, "operator", "Withdraw queued work");
        await Assert.That(local.StopQueuedWork("shared", "b", first.WorkId, action)).IsNull();
        var stopped = local.StopQueuedWork("shared", "a", first.WorkId, action) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(stopped.Current.State).IsEqualTo(LocalWorkState.Cancelled);
        await Assert.That(stopped.Decision).IsEqualTo(action);
        await Assert.That(local.StopQueuedWork("shared", "a", first.WorkId, action)).IsEqualTo(stopped);
        await Assert.That(local.StopQueuedWork("shared", "a", first.WorkId, action with { Reason = "changed" })).IsNull();
        local.SetPoolConcurrencyTarget("shared", 1);
        await second.Completion.WaitAsync(Timeout);
        await other.Completion.WaitAsync(Timeout);
        await Assert.That(local.FindWork("shared", "a", first.WorkId)).IsNull();
        var history = (local.FindWork("shared", "a", second.WorkId) ?? throw new InvalidOperationException("Expected non-null value.")).History;
        await Assert.That(history.Select(e => e.State)).IsEquivalentTo([LocalWorkState.Pending, LocalWorkState.Running, LocalWorkState.Succeeded]);
        await Assert.That(history[^1].Revision).IsEqualTo(3L);
    }

    [Test]
    public async Task NormalHostDispatchesTwoNamedJobsWithTheSameClrInput()
    {
        var fixture = Compile();
        var seen = new ConcurrentQueue<JobAttemptContext>();
        var worker = Bind(fixture, (context, input, _) =>
        {
            seen.Enqueue(context);
            return ValueTask.FromResult($"first:{input}");
        });
        var clock = new FakeTimeProvider(Start);
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<TimeProvider>(clock);
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddBifrostLocalExecution(fixture.Service, worker, Limits(4, 3, 1));
        var host = builder.Build();
        await using var owner = (IAsyncDisposable)host;
        await host.StartAsync();

        var local = host.Services.GetRequiredService<LocalDispatcher>();
        var first = Request("tenant-1", "shared input", clock);
        var alpha = local.TryDispatch(fixture.First, first);
        var beta = local.TryDispatch(fixture.Second, Request("tenant-2", "shared input", clock));
        await Assert.That(await Completion(alpha)).IsEqualTo("first:shared input");
        await Assert.That(await Completion(beta)).IsEqualTo("second:shared input");
        var seenFirst = seen.Single();
        await Assert.That(seenFirst.Tenant).IsEqualTo(first.Tenant);
        await Assert.That(seenFirst.InvocationId).IsEqualTo(first.InvocationId);
        await Assert.That(seenFirst.EffectId).IsEqualTo(first.InvocationId);
        await Assert.That(seenFirst.AttemptId).IsNotEqualTo(first.InvocationId);
        await Assert.That(seenFirst.Operation).IsEqualTo(first.Operation);
        await Assert.That(seenFirst.WorkId).IsEqualTo((alpha.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).WorkId);
        await host.StopAsync();
        await Assert.That(local.TryDispatch(fixture.First, first).Outcome).IsEqualTo(LocalAdmissionOutcome.Stopped);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TenantRotationAndPriorityMatchTheReferenceVector(bool relaxed)
    {
        var fixture = Compile(relaxed ? PoolOrdering.TenantRotationRelaxedPriority : PoolOrdering.TenantRotation);
        var clock = new FakeTimeProvider(Start);
        var observed = new ConcurrentQueue<string>();
        var occupied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = Bind(fixture, async (_, input, cancellation) =>
        {
            if (input == "blocker")
            {
                occupied.TrySetResult();
                await release.Task.WaitAsync(Timeout, cancellation);
            }
            else
            {
                observed.Enqueue(input);
            }

            return input;
        });
        var limits = Limits(8, 5, 1, TimeSpan.FromSeconds(10));
        if (relaxed)
        {
            limits["shared"] = limits["shared"] with { RelaxedStripeCount = 1 };
        }

        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, worker, fixture.Service.Digest, limits, clock);

        var blocker = local.TryDispatch(fixture.First, Request("blocker", "blocker", clock));
        await occupied.Task.WaitAsync(Timeout);
        var progress = new List<Task<string>>();
        foreach (var entry in DispatchSelectionVectors.Admissions)
        {
            clock.SetUtcNow(Start.AddSeconds(entry.Seconds));
            var request = Request(entry.Tenant, entry.Input, clock) with { Class = entry.Class };
            progress.Add(Completion(local.TryDispatch(fixture.First, request)));
        }

        release.TrySetResult();
        await Completion(blocker);
        await Task.WhenAll(progress).WaitAsync(Timeout);
        await Assert.That(string.Join(',', observed)).IsEqualTo(DispatchSelectionVectors.Expected);
    }

    [Test]
    public async Task BatchAdmissionsObserveTotalTenantBacklogAndLeaveInteractiveHeadroom()
    {
        var fixture = Compile();
        var clock = new FakeTimeProvider(Start);
        var limits = Limits(8, 3, 1);
        limits["shared"] = limits["shared"] with { BatchPendingPerTenant = 2 };
        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, Bind(fixture, Echo), fixture.Service.Digest, limits, clock);
        local.SetPoolConcurrencyTarget("shared", 0);
        var interactive = Request("a", "interactive", clock) with { Class = PoolWorkClass.Interactive };
        await Assert.That(local.TryDispatch(fixture.First, interactive).Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        var attempts = await Task.WhenAll(Enumerable.Range(0, 4).Select(i =>
            Task.Run(() => local.TryDispatch(fixture.First, Request("a", i.ToString(), clock)))));
        await Assert.That(attempts.Count(a => a.Outcome == LocalAdmissionOutcome.Accepted)).IsEqualTo(1);
        await Assert.That(local.ReadTenantPending("shared", "a")).IsEqualTo(2);
        await Assert.That(local.TryDispatch(fixture.First, interactive with { InvocationId = Guid.NewGuid() }).Outcome)
            .IsEqualTo(LocalAdmissionOutcome.Accepted);
        await Assert.That(local.ReadTenantPending("shared", "a")).IsEqualTo(3);
        await Assert.That(local.ReadTenantPending("shared", "b")).IsEqualTo(0);
    }

    [Test]
    public async Task CancellingPendingWorkReleasesCapacityAndAnotherTenantRunsDuringSaturation()
    {
        var fixture = Compile();
        var clock = new FakeTimeProvider(Start);
        var aStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var bStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var aRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var observed = new ConcurrentQueue<string>();
        var worker = Bind(fixture, async (_, input, token) =>
        {
            observed.Enqueue(input);
            if (input == "a-running")
            {
                aStarted.TrySetResult();
                await aRelease.Task.WaitAsync(Timeout, token);
            }

            if (input == "b-running")
            {
                bStarted.TrySetResult();
                await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
            }

            return input;
        });
        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, worker, fixture.Service.Digest,
            Limits(2, 1, 2), clock);
        using var pendingCancellation = new CancellationTokenSource();
        using var runningCancellation = new CancellationTokenSource();

        var activeA = local.TryDispatch(fixture.First, Request("a", "a-running", clock));
        await aStarted.Task.WaitAsync(Timeout);
        var waitingA = local.TryDispatch(fixture.First, Request("a", "a-waiting", clock), pendingCancellation.Token);
        var deniedTenant = local.TryDispatch(fixture.First, Request("a", "a-denied", clock));
        await Assert.That(deniedTenant.Outcome).IsEqualTo(LocalAdmissionOutcome.TenantFull);

        var activeB = local.TryDispatch(fixture.First, Request("b", "b-running", clock), runningCancellation.Token);
        await bStarted.Task.WaitAsync(Timeout);
        var waitingC = local.TryDispatch(fixture.First, Request("c", "c-waiting", clock));
        var deniedPool = local.TryDispatch(fixture.First, Request("d", "d-denied", clock));
        await Assert.That(deniedPool.Outcome).IsEqualTo(LocalAdmissionOutcome.PoolFull);

        await pendingCancellation.CancelAsync();
        await AssertCancelledAsync(waitingA);
        var waitingD = local.TryDispatch(fixture.First, Request("d", "d-waiting", clock));
        await Assert.That(waitingD.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);

        await runningCancellation.CancelAsync();
        await AssertCancelledAsync(activeB);
        await Assert.That(await Completion(waitingC)).IsEqualTo("c-waiting");
        await Assert.That(await Completion(waitingD)).IsEqualTo("d-waiting");
        await Assert.That((activeA.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.IsCompleted).IsFalse();
        aRelease.TrySetResult();
        await Assert.That(await Completion(activeA)).IsEqualTo("a-running");
        await Assert.That(observed.Contains("a-waiting")).IsFalse();
    }

    [Test]
    [NotInParallel]
    public async Task NormalLocalQueueAndHandlerTelemetryUsesOnlyBoundedLabels()
    {
        var fixture = Compile();
        var clock = new FakeTimeProvider(Start);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = Bind(fixture, async (_, input, token) =>
        {
            if (input == "held-work")
            {
                started.TrySetResult();
                await release.Task.WaitAsync(Timeout, token);
                return input;
            }

            throw new InvalidOperationException(input);
        });
        var observed = new ConcurrentQueue<(string Name, double Value, KeyValuePair<string, object?>[] Tags)>();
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
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
            observed.Enqueue((instrument.Name, value, tags.ToArray())));
        listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) =>
            observed.Enqueue((instrument.Name, value, tags.ToArray())));
        listener.Start();

        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, worker, fixture.Service.Digest, Limits(4, 1, 1), clock);
        using var cancellation = new CancellationTokenSource();
        var running = local.TryDispatch(fixture.First, Request("tenant-private-marker", "held-work", clock));
        await started.Task.WaitAsync(Timeout);
        var waiting = local.TryDispatch(fixture.First, Request("tenant-private-marker", "never-runs", clock), cancellation.Token);
        var rejected = local.TryDispatch(fixture.First, Request("tenant-private-marker", "never-queued", clock));
        var failure = local.TryDispatch(fixture.First, Request("tenant-different-marker", "private-failure-text", clock) with { Class = PoolWorkClass.Interactive });
        await Assert.That(rejected.Outcome).IsEqualTo(LocalAdmissionOutcome.TenantFull);

        listener.RecordObservableInstruments();
        await Assert.That(Last("orchestrator.queue.pending")).IsEqualTo(2d);
        await Assert.That(Last("bifrost.orchestrator.queue.ready")).IsEqualTo(1d);
        await Assert.That(Last("bifrost.orchestrator.queue.blocked")).IsEqualTo(1d);
        await Assert.That(Last("orchestrator.workers.active")).IsEqualTo(1d);
        var cancelledBefore = LastOutcome("Canceled");
        var failedBefore = LastOutcome("Failed");
        var succeededBefore = LastOutcome("Succeeded");
        var attemptsBefore = Last("bifrost.orchestrator.handler.attempts");

        clock.Advance(TimeSpan.FromMilliseconds(7));
        await cancellation.CancelAsync();
        release.TrySetResult();
        await AssertCancelledAsync(waiting);
        await Assert.That(await Completion(running)).IsEqualTo("held-work");
        await Assert.ThrowsAsync<InvalidOperationException>(() => Completion(failure));
        await local.DisposeAsync();

        listener.RecordObservableInstruments();
        await Assert.That(Last("orchestrator.queue.pending")).IsEqualTo(0d);
        await Assert.That(Last("bifrost.orchestrator.queue.blocked")).IsEqualTo(0d);
        await Assert.That(Last("orchestrator.workers.active")).IsEqualTo(0d);
        await Assert.That(Last("bifrost.orchestrator.handler.attempts")).IsEqualTo(attemptsBefore + 1);
        await Assert.That(LastOutcome("Canceled")).IsEqualTo(cancelledBefore + 1);
        await Assert.That(LastOutcome("Failed")).IsEqualTo(failedBefore + 1);
        await Assert.That(LastOutcome("Succeeded")).IsEqualTo(succeededBefore + 1);
        await Assert.That(observed.Where(record => record.Name == "orchestrator.items.enqueued").Sum(record => record.Value)).IsEqualTo(3d);
        await Assert.That(observed.Count(record => record.Name == "orchestrator.processing.duration")).IsEqualTo(2);
        var waits = observed.Where(record => record.Name == "bifrost.orchestrator.queue_wait").ToArray();
        await Assert.That(waits.Length).IsEqualTo(2);
        await Assert.That(waits.Count(record => record.Tags is [{ Key: "work.class", Value: nameof(PoolWorkClass.Batch) }])).IsEqualTo(1);
        await Assert.That(waits.Count(record => record.Tags is [{ Key: "work.class", Value: nameof(PoolWorkClass.Interactive) }])).IsEqualTo(1);
        var durations = observed.Where(record => record.Name == "orchestrator.processing.duration").ToArray();
        await Assert.That(durations.Count(record => record.Tags is [{ Key: "outcome", Value: "Succeeded" }])).IsEqualTo(1);
        await Assert.That(durations.Count(record => record.Tags is [{ Key: "outcome", Value: "Failed" }])).IsEqualTo(1);
        await Assert.That(Last("bifrost.orchestrator.queue_wait")).IsEqualTo(7d);
        await Assert.That(observed.Single(record => record.Name == "bifrost.orchestrator.rejected").Tags
            .Any(tag => tag.Key == "rejection.reason" && Equals(tag.Value, nameof(LocalAdmissionOutcome.TenantFull)))).IsTrue();
        await Assert.That(observed.SelectMany(record => record.Tags).All(tag => tag.Key is "work.class" or "outcome" or "rejection.reason")).IsTrue();
        await Assert.That(observed.SelectMany(record => record.Tags).All(tag =>
            tag.Value is string label && !label.Contains("private", StringComparison.Ordinal))).IsTrue();

        double Last(string name) => observed.Last(record => record.Name == name).Value;

        double LastOutcome(string outcome) => observed.Last(record => record.Name == "bifrost.orchestrator.outcomes" &&
            record.Tags.Any(tag => tag.Key == "outcome" && Equals(tag.Value, outcome))).Value;
    }

    [Test]
    public async Task LocalStartupRejectsUnsupportedPolicyAndProductionProfileBeforeIngress()
    {
        var projected = Compile(projectTenant: true);
        await Assert.That(() => new LocalDispatcher(projected.Service.Dispatcher, Bind(projected, Echo), projected.Service.Digest,
            Limits(4, 3, 1))).Throws<NotSupportedException>();
        await CheckAsync(projected, HostProfile.Development, expected: typeof(HostPreflightException));
        await CheckAsync(Compile(), HostProfile.Production, expected: typeof(HostPreflightException));

        static async Task CheckAsync(Fixture fixture, HostProfile profile, Type expected)
        {
            var listener = new Listener();
            var builder = Host.CreateApplicationBuilder();
            builder.Services.AddSingleton<IHostedService>(listener);
            builder.Services.AddBifrostHostProfile(profile);
            builder.Services.AddBifrostLocalExecution(fixture.Service, Bind(fixture, Echo), Limits(4, 3, 1));
            var host = builder.Build();
            await using var owner = (IAsyncDisposable)host;
            try
            {
                await host.StartAsync();
                throw new InvalidOperationException("Unsupported local startup succeeded.");
            }
            catch (Exception error) when (error.GetType() == expected)
            {
                await Assert.That(listener.Started).IsFalse();
                if (profile == HostProfile.Production && error is HostPreflightException failure)
                {
                    await ProcessConfigurationErrorsAsync(failure);
                }
            }

            static async ValueTask ProcessConfigurationErrorsAsync(HostPreflightException failure)
            {
                await Assert.That(failure.Report.ConfigurationErrors.Any(item => item.Requirement == "durable-continuation"))
                    .IsTrue();
            }
        }
    }

    [Test]
    public async Task DeadlineIsExclusiveAndShutdownStopsAdmission()
    {
        var fixture = Compile();
        var clock = new FakeTimeProvider(Start);
        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, Bind(fixture, Echo), fixture.Service.Digest,
            Limits(4, 3, 1), clock);
        var request = Request("tenant", "deadline", clock) with { Deadline = Start.AddSeconds(1) };
        clock.Advance(TimeSpan.FromSeconds(1));
        await Assert.That(local.TryDispatch(fixture.First, request).Outcome).IsEqualTo(LocalAdmissionOutcome.DeadlineElapsed);
        await Assert.That(local.TryDispatch(fixture.First, request with { Deadline = Start.AddSeconds(2) },
            new CancellationToken(canceled: true)).Outcome).IsEqualTo(LocalAdmissionOutcome.Cancelled);
        await local.DisposeAsync();
        await Assert.That(local.TryDispatch(fixture.First, request with { Deadline = Start.AddSeconds(2) }).Outcome)
            .IsEqualTo(LocalAdmissionOutcome.Stopped);
    }

    [Test]
    public async Task FailureToStartTheAttemptTimerFaultsTheTicketAndReleasesTheWorker()
    {
        var fixture = Compile();
        var failure = new InvalidOperationException("Timer unavailable.");
        var clock = new UnavailableTimerClock(failure);
        int calls = 0;
        var worker = Bind(fixture, (_, input, _) =>
        {
            Interlocked.Increment(ref calls);
            return ValueTask.FromResult(input);
        });
        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, worker, fixture.Service.Digest, Limits(4, 3, 1), clock);
        var timed = Request("tenant", "timed", clock) with { AttemptTimeout = TimeSpan.FromSeconds(1) };
        var attempt = local.TryDispatch(fixture.First, timed);
        await Assert.That(attempt.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        var ticket = TestValue.Required(attempt.Ticket);
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => ticket.Completion.WaitAsync(Timeout));
        await Assert.That(ReferenceEquals(error, failure)).IsTrue();
        await Assert.That(calls).IsEqualTo(0);
        await Assert.That(await Completion(local.TryDispatch(fixture.First, Request("tenant", "next", clock)))).IsEqualTo("next");
        await Assert.That(calls).IsEqualTo(1);
    }

    [Test]
    public async Task HandlerCancellationWithAnInnerTimeoutDoesNotTriggerLocalRetries()
    {
        var fixture = Compile();
        var clock = new FakeTimeProvider(Start);
        var canceled = new TaskCanceledException("Provider canceled.", new TimeoutException(), new CancellationToken(canceled: true));
        var retry = new LocalHandlerRetry
        {
            Budget = TimeSpan.FromMinutes(2),
            PerAttemptTimeout = TimeSpan.FromMinutes(1),
            MaximumAttempts = 2,
            Delay = TimeSpan.Zero,
            ShouldRetry = static error => error is TimeoutException,
        };
        int calls = 0;
        var worker = new WorkerBindings(fixture.Service.Worker, fixture.Service.Digest)
            .BindLocal(fixture.First, "local.first", (_, _, _) =>
            {
                Interlocked.Increment(ref calls);
                return ValueTask.FromException<string>(canceled);
            }, retry)
            .Bind(fixture.Second, "local.second", Echo)
            .Build();
        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, worker, fixture.Service.Digest, Limits(4, 3, 1), clock);
        var attempt = local.TryDispatch(fixture.First, Request("tenant", "timed", clock));
        await Assert.That(attempt.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        var ticket = TestValue.Required(attempt.Ticket);
        var error = await Assert.ThrowsAsync<TaskCanceledException>(() => ticket.Completion.WaitAsync(Timeout));
        await Assert.That(ReferenceEquals(error, canceled)).IsTrue();
        await Assert.That(calls).IsEqualTo(1);
    }

    [Test]
    public async Task AttemptTimeoutStartsAtExecutionAndKeepsTheWorkerUntilTheHandlerExits()
    {
        var fixture = Compile();
        var clock = new FakeTimeProvider(Start);
        var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var canceled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseTimed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = Bind(fixture, async (_, input, token) =>
        {
            if (input == "blocker")
            {
                blocked.TrySetResult();
                await releaseFirst.Task.WaitAsync(Timeout);
            }
            else if (input == "timed")
            {
                using var registration = token.Register(() => canceled.TrySetResult());
                started.TrySetResult();
                await releaseTimed.Task.WaitAsync(Timeout);
            }

            return input;
        });
        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, worker, fixture.Service.Digest, Limits(4, 3, 1), clock);
        try
        {
            var first = local.TryDispatch(fixture.First, Request("tenant", "blocker", clock));
            await blocked.Task.WaitAsync(Timeout);
            var timed = Request("tenant", "timed", clock) with { AttemptTimeout = TimeSpan.FromSeconds(1) };
            await Assert.That(() => local.TryDispatch(fixture.First, timed with { AttemptTimeout = TimeSpan.Zero }))
                .Throws<ArgumentOutOfRangeException>();
            var second = local.TryDispatch(fixture.First, timed);
            await Assert.That(second.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            clock.Advance(TimeSpan.FromSeconds(2));
            await Assert.That((second.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.IsCompleted).IsFalse();
            releaseFirst.TrySetResult();
            await Completion(first);
            await started.Task.WaitAsync(Timeout);
            await Assert.That(canceled.Task.IsCompleted).IsFalse();
            var third = local.TryDispatch(fixture.First, Request("tenant", "next", clock));
            clock.Advance(TimeSpan.FromSeconds(1));
            await canceled.Task.WaitAsync(Timeout);
            await Assert.That(TestValue.Required(third.Ticket).Completion.IsCompleted).IsFalse();
            releaseTimed.TrySetResult();
            var timeout = await Assert.ThrowsAsync<TimeoutException>(() => second.Ticket!.Completion.WaitAsync(Timeout));
            await Assert.That(timeout!.InnerException is OperationCanceledException).IsTrue();
            await Assert.That(await Completion(third)).IsEqualTo("next");
        }
        finally
        {
            releaseFirst.TrySetResult();
            releaseTimed.TrySetResult();
        }
    }

    [Test]
    public async Task TypedWorkersRejectMismatchedBindingsAndExecutablePins()
    {
        var fixture = Compile();
        await Assert.That(() => new WorkerBindings(fixture.Service.Worker, fixture.Service.Digest)
            .Bind(fixture.First, "local.second", Echo)).Throws<InvalidOperationException>();

        using var settings = JsonDocument.Parse("{}");
        var executables = fixture.Service.Worker.Jobs.Select(job =>
            new ActivatedJobExecutable(job.Key, job.Handler.Id, Digest, Digest, Digest, Digest)).ToArray();
        var activation = ActivationManifest.Create(fixture.Service.Coordinator, fixture.Service.Worker, Digest, [], [],
            executables, settings.RootElement);
        var worker = new WorkerBindings(fixture.Service.Worker, fixture.Service.Digest, activation, executables)
            .Bind(fixture.First, "local.first", Echo).Bind(fixture.Second, "local.second", Echo).Build();
        var clock = new FakeTimeProvider(Start);
        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, worker, fixture.Service.Digest, Limits(4, 3, 1), clock);
        var request = Request("tenant", "value", clock) with
        {
            ActivationId = activation.Identity,
            Executable = activation.GetExecutable(fixture.First.Key),
        };
        await Assert.That(await Completion(local.TryDispatch(fixture.First, request))).IsEqualTo("value");
        await Assert.That(() => local.TryDispatch(fixture.Second, request)).Throws<InvalidOperationException>();
    }

    private static Fixture Compile(PoolOrdering ordering = PoolOrdering.TenantRotation, bool projectTenant = false)
    {
        var builder = Service.Create("local-test");
        var pool = builder.Pool("shared").OrderBy(ordering).PerTenantConcurrency(1);
        if (projectTenant)
        {
            pool.Tenant("local.tenant", ValueSchema, TenantFromInput);
        }

        var first = builder.Job("first", 1, ValueSchema, ValueSchema).In(pool).Handler("local.first");
        var second = builder.Job("second", 1, ValueSchema, ValueSchema).In(pool).Handler("local.second");
        var result = ServiceCompiler.Compile(builder.Build());
        return new(result.Service ?? throw new InvalidOperationException(string.Join(' ', result.Diagnostics)),
            TypedJob<string, string>.From(first), TypedJob<string, string>.From(second));
    }

    private static BoundWorker Bind(Fixture fixture, Func<JobAttemptContext, string, CancellationToken, ValueTask<string>> first) =>
        new WorkerBindings(fixture.Service.Worker, fixture.Service.Digest)
            .Bind(fixture.First, "local.first", first)
            .Bind(fixture.Second, "local.second", (_, input, _) => ValueTask.FromResult($"second:{input}"))
            .Build();

    private static string TenantFromInput(string input) => input;

    private static ValueTask<string> Echo(JobAttemptContext _, string input, CancellationToken __) => ValueTask.FromResult(input);

    private static LocalDispatchRequest<string> Request(string tenant, string input, TimeProvider clock)
    {
        var invocation = Guid.NewGuid();
        return new(tenant, invocation, new OperationKey(invocation.ToString("N")), clock.GetUtcNow().AddMinutes(5), input);
    }

    private static Dictionary<string, LocalPoolLimits> Limits(int pending, int perTenant, int concurrency, TimeSpan? credit = null) =>
        new(StringComparer.Ordinal) { ["shared"] = new() { Pending = pending, PendingPerTenant = perTenant, Concurrency = concurrency, InteractiveBoost = credit ?? TimeSpan.Zero } };

    private static async Task<string> Completion(LocalAdmission<string> result)
    {
        await Assert.That(result.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        return await (result.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.WaitAsync(Timeout);
    }

    private static async Task AssertCancelledAsync(LocalAdmission<string> result)
    {
        await Assert.That(result.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        var task = (result.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion;
        try
        {
            await task.WaitAsync(Timeout);
        }
        catch (OperationCanceledException)
        {
            await Assert.That(task.IsCanceled).IsTrue();
            return;
        }

        throw new InvalidOperationException("Expected a cancelled attempt.");
    }

    private sealed record Fixture(CompiledService Service, TypedJob<string, string> First, TypedJob<string, string> Second);

    private sealed class UnavailableTimerClock(Exception failure) : TimeProvider
    {
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) => throw failure;
    }

    private sealed class Listener : IHostedService
    {
        public bool Started { get; private set; }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            this.Started = true;
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}

[System.Text.Json.Serialization.JsonSerializable(typeof(string))]
internal partial class LocalCommandJson : System.Text.Json.Serialization.JsonSerializerContext;
