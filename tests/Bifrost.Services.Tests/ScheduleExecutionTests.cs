using System.Diagnostics.Metrics;

using Bifrost.Tests.Systematic;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

namespace Bifrost.Services.Tests;

public sealed class ScheduleExecutionTests
{
    private static readonly VersionedKey JobKey = new("report", 1);

    // The original corpus used 100 ns ticks. Two database microseconds represent each logical tick
    // so the inclusive checkpoint can be placed strictly after the last due time.
    [Test]
    public async Task HistoricalS2CounterexampleCoalescesTheLatestMissedInterval()
    {
        using var fixture = typeof(ScheduleExecutionTests).Assembly.GetManifestResourceStream("scheduler-coalesce-replay.json")!;
        using var reader = new StreamReader(fixture);
        var record = ReplayRecord.FromJson(await reader.ReadToEndAsync());
        await Assert.That(record.Observation).IsEqualTo(new HistoryObservation("S2.latest-missed", "101", "100"));
        var corrected = record.Replay(history => history.Commands is [{ Kind: "coalesce", Value: > 0 }], (history, _) =>
        {
            var period = TimeSpan.FromMicroseconds(2 * history.Configuration["intervalTicks"]);
            var anchor = DateTimeOffset.UnixEpoch.AddMicroseconds(2 * history.Configuration["lastTicks"]);
            var checkpoint = anchor + period * history.Commands[0].Value;
            var state = ScheduleOccurrenceCalculator.Initialize(Spec(anchor, CadenceDefinition.Every(period)));
            var plan = ScheduleOccurrenceCalculator.Reconcile(state, checkpoint.AddMicroseconds(1));
            var actual = plan.Occurrences.Single().NominalAt;
            var logical = (actual - DateTimeOffset.UnixEpoch).Ticks / (2 * TimeSpan.TicksPerMicrosecond);
            return new(actual == checkpoint ? "" : "S2.latest-missed", record.Observation.Expected, logical.ToString(System.Globalization.CultureInfo.InvariantCulture));
        });
        await Assert.That(corrected).IsEqualTo(new HistoryObservation("", "101", "101"));
    }

    [Test]
    public async Task CronFastForwardKeepsFreshDeliveryInTheNextBatch()
    {
        var anchor = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var state = ScheduleOccurrenceCalculator.Initialize(Spec(anchor, CadenceDefinition.CronExpression("* * * * *")));
        var now = anchor.AddMinutes(513);
        var missed = ScheduleOccurrenceCalculator.Reconcile(state, now);

        await Assert.That(missed.Occurrences.Single().NominalAt).IsEqualTo(anchor.AddMinutes(512));
        await Assert.That(missed.State.NextAt).IsEqualTo(now);
        var fresh = ScheduleOccurrenceCalculator.Reconcile(missed.State, now);
        await Assert.That(fresh.Occurrences.Single().NominalAt).IsEqualTo(now);
    }

    [Test]
    public async Task NewYorkCalendarSkipsTheGapAndUsesOnlyTheEarlierFoldInstant()
    {
        var spring = Spec(new(2026, 3, 8, 0, 0, 0, TimeSpan.Zero), CadenceDefinition.CronExpression("30 2 * * *"),
            timeZone: "America/New_York");
        await Assert.That(ScheduleOccurrenceCalculator.Initialize(spring).NextAt)
            .IsEqualTo(new DateTimeOffset(2026, 3, 9, 6, 30, 0, TimeSpan.Zero));
        var fall = Spec(new(2026, 11, 1, 4, 0, 0, TimeSpan.Zero), CadenceDefinition.CronExpression("30 1 * * *"),
            timeZone: "America/New_York");
        var state = ScheduleOccurrenceCalculator.Initialize(fall);
        var plan = ScheduleOccurrenceCalculator.Reconcile(state, new(2026, 11, 1, 6, 45, 0, TimeSpan.Zero));
        await Assert.That(plan.Occurrences.Length).IsEqualTo(1);
        await Assert.That(plan.Occurrences.Single().NominalAt).IsEqualTo(new DateTimeOffset(2026, 11, 1, 5, 30, 0, TimeSpan.Zero));
        await Assert.That(plan.State.NextAt).IsEqualTo(new DateTimeOffset(2026, 11, 2, 6, 30, 0, TimeSpan.Zero));
        await Assert.That(ScheduleOccurrenceCalculator.IsValid(fall.Definition with
        {
            Cadence = CadenceDefinition.CronExpression("0 30 1 * * *"),
        })).IsFalse();
        await Assert.That(ScheduleOccurrenceCalculator.IsValid(fall.Definition with { TimeZone = "Eastern Standard Time" })).IsFalse();
    }

    [Test]
    public async Task AdoptedClocksReplayThePortableSeedAndSpringGap()
    {
        var anchor = DateTimeOffset.UnixEpoch;
        var portable = Spec(anchor, CadenceDefinition.Every(TimeSpan.FromMinutes(1), 0.25, TimeSpan.FromSeconds(10))) with
        {
            PortableIntervalSeed = Guid.Parse("00112233-4455-6677-8899-aabbccddeeff"),
        };
        var first = ScheduleOccurrenceCalculator.Initialize(portable);
        await Assert.That(first.NextAt).IsEqualTo(anchor.AddMinutes(1).AddMicroseconds(-909_976));
        var next = ScheduleOccurrenceCalculator.Reconcile(first, TestValue.Required(first.NextAt)).State;
        await Assert.That(next.NextAt).IsEqualTo(anchor.AddMinutes(2).AddMicroseconds(6_529_465));
        await Assert.That(next.NextNominalAt).IsEqualTo(anchor.AddMinutes(2));

        var cron = Spec(new(2026, 3, 8, 0, 0, 0, TimeSpan.Zero), CadenceDefinition.CronExpression("30 2 * * *"),
            timeZone: "America/New_York") with { PortableCronTransitions = true };
        var gap = ScheduleOccurrenceCalculator.Initialize(cron);
        await Assert.That(gap.NextAt).IsEqualTo(new DateTimeOffset(2026, 3, 8, 7, 0, 0, TimeSpan.Zero));
        var following = ScheduleOccurrenceCalculator.Reconcile(gap, TestValue.Required(gap.NextAt));
        await Assert.That(following.State.NextAt).IsEqualTo(new DateTimeOffset(2026, 3, 9, 6, 30, 0, TimeSpan.Zero));
    }

    [Test]
    [Arguments(MissedOccurrencePolicy.Skip, "5")]
    [Arguments(MissedOccurrencePolicy.Coalesce, "4,5")]
    [Arguments(MissedOccurrencePolicy.Replay, "1,2,5")]
    public async Task InMemoryJournalUsesTheSharedUtcCalculatorAndMissedPolicy(MissedOccurrencePolicy missed, string expected)
    {
        var anchor = DateTimeOffset.UnixEpoch;
        var schedule = Spec(anchor, CadenceDefinition.Every(TimeSpan.FromSeconds(1)), missed);
        var clock = new FakeTimeProvider(anchor.AddSeconds(5));
        using var events = new LocalScheduleEventLog(32);
        var journal = new InMemoryWorkflowScheduleJournal(new(), null, clock, events);
        await journal.RegisterAsync(schedule);
        var runner = new WorkflowScheduleRunner(journal, clock);
        var observed = new List<int>();
        int recorded = await runner.WakeDueAsync(schedule.Scope.Service, 5);
        while (await journal.ClaimAsync(schedule.Scope.Service, clock.GetUtcNow(), TimeSpan.FromSeconds(1)) is { } claim)
        {
            observed.Add((int)(claim.Occurrence.NominalAt - anchor).TotalSeconds);
            var replay = ScheduleOccurrenceCalculator.OccurrenceId(schedule.Scope, 1, claim.Occurrence.NominalAt.AddTicks(9));
            await Assert.That(replay).IsEqualTo(claim.Occurrence.Id);
            await journal.SettleAsync(claim, ScheduleSettlement.Delivered, clock.GetUtcNow());
        }

        var notices = events.Read(schedule.Scope).Items;
        var missedNotice = notices.Single(e => e.Change == LocalScheduleChange.Missed);
        await Assert.That(missedNotice.MissedCount).IsEqualTo(4L);
        await Assert.That(missedNotice.MissedPolicy).IsEqualTo(missed);
        await Assert.That(notices.Count(e => e.Status == WorkflowOccurrenceStatus.Delivered)).IsEqualTo(observed.Count);
        await Assert.That(recorded).IsEqualTo(observed.Count);
        await Assert.That(string.Join(',', observed)).IsEqualTo(expected);
    }

    [Test]
    public async Task JitterKeepsNominalIdentityAndCoalescesALargeMissedWindow()
    {
        var anchor = DateTimeOffset.UnixEpoch;
        var period = TimeSpan.FromSeconds(30);
        var minimumSpacing = TimeSpan.FromSeconds(15);
        var cadence = CadenceDefinition.Every(period, 1, minimumSpacing);
        var spec = Spec(anchor, cadence);
        var individual = ScheduleOccurrenceCalculator.Initialize(spec);
        var plan = ScheduleOccurrenceCalculator.Reconcile(individual, individual.NextAt ?? throw new InvalidOperationException("Expected non-null value."));
        var first = plan.Occurrences.Single();
        await Assert.That(first.NominalAt).IsEqualTo(anchor + period);
        await Assert.That(first.Id).IsEqualTo(ScheduleOccurrenceCalculator.OccurrenceId(spec.Scope, 1, first.NominalAt));
        await Assert.That(first.JitteredDueAt).IsEqualTo(individual.NextAt);
        var current = plan.State;
        var previous = first;
        for (int ordinal = 2; ordinal <= 700; ordinal++)
        {
            plan = ScheduleOccurrenceCalculator.Reconcile(current, TestValue.Required(current.NextAt));
            var observed = plan.Occurrences.Single();
            var due = observed.JitteredDueAt ?? observed.NominalAt;
            await Assert.That(observed.NominalAt).IsEqualTo(anchor + (ordinal * period));
            await Assert.That((due - observed.NominalAt).Duration()).IsLessThanOrEqualTo(TimeSpan.FromSeconds(7.5));
            await Assert.That(due - (previous.JitteredDueAt ?? previous.NominalAt)).IsGreaterThanOrEqualTo(minimumSpacing);
            previous = observed;
            current = plan.State;
        }

        var cutoff = TestValue.Required(current.NextAt).AddTicks(-10);
        var coalesced = ScheduleOccurrenceCalculator.Reconcile(individual, cutoff);
        var retained = coalesced.Occurrences.Single();
        await Assert.That(retained.Id).IsEqualTo(previous.Id);
        await Assert.That(retained.NominalAt).IsEqualTo(previous.NominalAt);
        await Assert.That(retained.JitteredDueAt).IsEqualTo(previous.JitteredDueAt);
        await Assert.That(coalesced.State.NextAt).IsEqualTo(current.NextAt);
        await Assert.That(coalesced.State.NextNominalAt).IsEqualTo(current.NextNominalAt);
        var manual = ScheduleOccurrenceCalculator.ManualOccurrence(individual, "manual", anchor);
        await Assert.That(manual.NominalAt).IsEqualTo(anchor);
        await Assert.That(manual.JitteredDueAt).IsNull();
        await Assert.That(ScheduleOccurrenceCalculator.IsValid(spec.Definition with
        {
            Cadence = CadenceDefinition.Every(period, double.NaN, minimumSpacing),
        })).IsFalse();
        await Assert.That(ScheduleOccurrenceCalculator.IsValid(spec.Definition with
        {
            Cadence = CadenceDefinition.Every(period, 0.25, period.Add(TimeSpan.FromSeconds(1))),
        })).IsFalse();
    }

    [Test]
    [NotInParallel]
    public async Task SharedScheduleWakeRecordsCommittedOccurrencesAndCursorLagWithoutIdentity()
    {
        var anchor = DateTimeOffset.UnixEpoch;
        var schedule = Spec(anchor, CadenceDefinition.Once(anchor.AddSeconds(1)));
        var clock = new FakeTimeProvider(anchor.AddSeconds(5));
        var journal = new InMemoryWorkflowScheduleJournal();
        await journal.RegisterAsync(schedule);
        var runner = new WorkflowScheduleRunner(journal, clock);
        var samples = new List<(string Name, double Value, KeyValuePair<string, object?>[] Tags)>();
        using var listener = new MeterListener
        {
            InstrumentPublished = static (instrument, owner) =>
            {
                if (instrument.Meter.Name == "Bifrost.Scheduling")
                {
                    owner.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) => samples.Add((instrument.Name, value, tags.ToArray())));
        listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) => samples.Add((instrument.Name, value, tags.ToArray())));
        listener.Start();

        await Assert.That(await runner.WakeDueAsync(schedule.Scope.Service, 5)).IsEqualTo(1);
        await Assert.That(await runner.WakeDueAsync(schedule.Scope.Service, 5)).IsEqualTo(0);
        await Assert.That(samples.Single(sample => sample.Name == "bifrost.scheduling.transitions").Value).IsEqualTo(1d);
        await Assert.That(samples.Single(sample => sample.Name == "bifrost.scheduling.lag").Value).IsEqualTo(4d);
        await Assert.That(samples.SelectMany(sample => sample.Tags)
            .All(tag => tag.Key is "provider" or "operation" or "outcome" or "phase")).IsTrue();
        await Assert.That(samples.SelectMany(sample => sample.Tags)
            .Any(tag => Equals(tag.Value, schedule.Scope.Service) || Equals(tag.Value, schedule.Scope.Tenant))).IsFalse();
    }

    [Test]
    public async Task LocalHostRequiresScheduleBindingsAndDeliversTheOriginalOccurrenceIdentity()
    {
        var builder = Service.Create("scheduled-local");
        var input = new Schema<string>("schedule.input");
        var pool = builder.Pool("daily");
        var job = builder.Job("report", 1, input, input).In(pool).Handler("report.worker");
        var now = new DateTimeOffset(2028, 1, 1, 12, 0, 0, TimeSpan.Zero);
        builder.Schedule("daily", 1, job, CadenceDefinition.Once(now)).Input("report.request", Project);
        var compiled = ServiceCompiler.Compile(builder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var typedJob = TypedJob<string, string>.From(job);
        var completed = new TaskCompletionSource<(string Input, string Operation)>(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(typedJob, "report.worker",
            (context, payload, _) =>
            {
                completed.TrySetResult((payload, context.Operation.Value));
                return ValueTask.FromResult(payload);
            }).Build();
        var options = new Dictionary<string, LocalPoolLimits> { [pool.Key] = new() { Pending = 10, PendingPerTenant = 10, Concurrency = 1 } };

        var missing = Host.CreateApplicationBuilder();
        missing.Services.AddBifrostHostProfile(HostProfile.Development);
        missing.Services.AddBifrostLocalExecution(compiled, worker, options);
        var missingHost = missing.Build();
        await using (var owner = (IAsyncDisposable)missingHost)
        {
            var failure = await Assert.ThrowsAsync<HostPreflightException>(() => missingHost.StartAsync());
            await Assert.That(failure!.Report.ConfigurationErrors.Any(error => error.Requirement.Contains("daily", StringComparison.Ordinal))).IsTrue();
        }

        var bound = new LocalScheduleBindings(compiled.Dispatcher, [LocalScheduleBinding.Create("daily", "report.request", typedJob, Project)]);
        var normal = Host.CreateApplicationBuilder();
        normal.Services.AddSingleton<TimeProvider>(new FakeTimeProvider(now));
        normal.Services.AddBifrostHostProfile(HostProfile.Development);
        normal.Services.AddBifrostLocalExecution(compiled, worker, options, schedules: bound);
        var host = normal.Build();
        await using var running = (IAsyncDisposable)host;
        var scope = new ScheduleScope("scheduled-local", "tenant", "daily");
        var journal = host.Services.GetRequiredService<IWorkflowScheduleJournal>();
        await journal.RegisterAsync(new(scope, compiled.Dispatcher.Schedules.Single(), compiled.Digest, now.AddMinutes(-1),
            TimeSpan.Zero, TimeSpan.FromMinutes(1)));
        await host.StartAsync();
        var delivery = await completed.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(5)));
        await Assert.That(delivery.Input).IsEqualTo("daily");
        await Assert.That(delivery.Operation).IsEqualTo(ScheduleOccurrenceCalculator.OccurrenceId(scope, 1, now));
        await Assert.That(await journal.ClaimAsync(scope.Service, now, TimeSpan.FromSeconds(1))).IsNull();
        await host.StopAsync();
    }

    [Test]
    public async Task NormalLocalHostDeliversAndReadsAManualOccurrenceBeforeTheCalendarIsDue()
    {
        var builder = Service.Create("manual-local");
        var input = new Schema<string>("schedule.input");
        var pool = builder.Pool("daily");
        var job = builder.Job("report", 1, input, input).In(pool).Handler("report.worker");
        var now = new DateTimeOffset(2028, 1, 1, 12, 0, 0, TimeSpan.Zero);
        var due = now.AddHours(1);
        builder.Schedule("daily", 1, job, CadenceDefinition.Once(due)).Input("report.request", Project);
        var compiled = ServiceCompiler.Compile(builder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var typedJob = TypedJob<string, string>.From(job);
        var completed = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(typedJob, "report.worker",
            async (context, payload, cancellationToken) =>
            {
                completed.TrySetResult(context.Operation.Value);
                await resume.Task.WaitAsync(cancellationToken);
                return payload;
            }).Build();
        var bindings = new LocalScheduleBindings(compiled.Dispatcher,
            [LocalScheduleBinding.Create("daily", "report.request", typedJob, Project)]);
        var app = Host.CreateApplicationBuilder();
        app.Services.AddSingleton<TimeProvider>(new FakeTimeProvider(now));
        app.Services.AddBifrostHostProfile(HostProfile.Development);
        app.Services.AddBifrostLocalExecution(compiled, worker,
            new Dictionary<string, LocalPoolLimits> { [pool.Key] = new() { Pending = 1, PendingPerTenant = 1, Concurrency = 1 } }, schedules: bindings);
        var host = app.Build();
        await using var running = (IAsyncDisposable)host;
        var scope = new ScheduleScope("manual-local", "tenant", "daily");
        var journal = host.Services.GetRequiredService<IWorkflowScheduleJournal>();
        var operations = host.Services.GetRequiredService<IWorkflowScheduleOperations>();
        await Assert.That(ReferenceEquals(journal, operations)).IsTrue();
        await journal.RegisterAsync(new(scope, compiled.Dispatcher.Schedules.Single(), compiled.Digest, now,
            TimeSpan.Zero, TimeSpan.FromMinutes(1)) { RejectOnFull = true });
        var triggered = await operations.TriggerAsync(scope, new(1, 0), "request", now);
        await Assert.That(triggered.Outcome).IsEqualTo(ManualScheduleOutcome.Accepted);
        var id = triggered.OccurrenceId ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(await operations.TriggerAsync(scope, new(1, 0), "request", now.AddMinutes(1)))
            .IsEqualTo(new ManualScheduleResult(ManualScheduleOutcome.Duplicate, id));
        await Assert.That(((await operations.ReadScheduleAsync(scope)) ?? throw new InvalidOperationException("Expected non-null value.")).NextAt).IsEqualTo(due);
        await Assert.That(await operations.ReadOccurrenceAsync(scope with { Tenant = "other" }, id)).IsNull();
        await host.StartAsync();
        try
        {
            await Assert.That(await completed.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(5)))).IsEqualTo(id);
            var receipt = (await operations.ReadOccurrenceAsync(scope, id)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(receipt.Status).IsEqualTo(WorkflowOccurrenceStatus.Delivered);
            await Assert.That(receipt.WorkId).IsNotNull();

            var paused = await operations.ChangeLifecycleAsync(scope, new(1, 0), ScheduleControl.Pause);
            await Assert.That(paused.Outcome).IsEqualTo(ScheduleControlOutcome.Updated);
            await Assert.That((paused.State ?? throw new InvalidOperationException("Expected non-null value.")).Wake).IsNull();
            await Assert.That(((await operations.ReadOccurrenceAsync(scope, id)) ?? throw new InvalidOperationException("Expected non-null value.")).WorkId).IsEqualTo(receipt.WorkId);
            var resumed = await operations.ChangeLifecycleAsync(scope, new(1, paused.State!.Revision), ScheduleControl.Resume);
            await Assert.That(resumed.Outcome).IsEqualTo(ScheduleControlOutcome.Updated);
            await Assert.That(TestValue.Required(resumed.State).NextAt).IsEqualTo(due);
            var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
            var filler = dispatcher.TryDispatch(typedJob, new(scope.Tenant, Guid.NewGuid(), new("filler"), due, "queued"));
            await Assert.That(filler.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            var second = await operations.TriggerAsync(scope, new(1, resumed.State!.Revision), "while-full", now);
            var health = host.Services.GetRequiredService<LocalScheduleHealth>();
            using var limit = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(5)));
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                _ => Task.FromResult(health.Read().RecentOffers >= 2),
                TestTiming.Deadline(TimeSpan.FromSeconds(5)),
                limit.Token);

            var refused = (await operations.ReadOccurrenceAsync(scope, second.OccurrenceId ?? throw new InvalidOperationException("Expected non-null value."), limit.Token)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(refused.Status).IsEqualTo(WorkflowOccurrenceStatus.Rejected);
            await Assert.That(refused.Reason).IsEqualTo("Full");
            await Assert.That(refused.WorkId).IsNull();
            await Assert.That(health.Read()).IsEqualTo(new LocalScheduleHealthSnapshot(LocalScheduleHealthState.Running, 2, 1));
        }
        finally
        {
            resume.TrySetResult();
            await host.StopAsync();
        }
    }

    [Test]
    public async Task PausedLocalCalendarKeepsItsCursorAndFencesStaleWakesAfterResume()
    {
        var now = DateTimeOffset.UnixEpoch.AddSeconds(1);
        var spec = Spec(DateTimeOffset.UnixEpoch, CadenceDefinition.Once(now));
        var journal = new InMemoryWorkflowScheduleJournal();
        await journal.RegisterAsync(spec);
        var initial = (await journal.ReadSchedulesAsync(spec.Scope.Service, spec.Scope.Tenant)).Single();
        var pause = await journal.ChangeLifecycleAsync(spec.Scope, new(1, 0), ScheduleControl.Pause);
        await Assert.That(pause.Outcome).IsEqualTo(ScheduleControlOutcome.Updated);
        await Assert.That((pause.State ?? throw new InvalidOperationException("Expected non-null value.")).NextAt).IsEqualTo(now);
        await Assert.That(pause.State!.Wake).IsNull();
        var manual = await journal.TriggerAsync(spec.Scope, new(1, pause.State!.Revision), "paused", now);
        await Assert.That(manual.Outcome).IsEqualTo(ManualScheduleOutcome.Accepted);
        var resume = await journal.ChangeLifecycleAsync(spec.Scope, new(1, pause.State!.Revision), ScheduleControl.Resume);
        await Assert.That(resume.Outcome).IsEqualTo(ScheduleControlOutcome.Updated);
        await Assert.That(await journal.ReconcileAsync(TestValue.Required(initial.Wake), now)).IsEqualTo(0);
        var resumed = TestValue.Required(resume.State);
        await Assert.That(await journal.ReconcileAsync(TestValue.Required(resumed.Wake), now)).IsEqualTo(1);
        await Assert.That((await journal.ChangeLifecycleAsync(spec.Scope, new(1, resumed.Revision), ScheduleControl.Remove)).Outcome)
            .IsEqualTo(ScheduleControlOutcome.Updated);
        await Assert.That(await journal.ReadScheduleAsync(spec.Scope)).IsNull();
        await Assert.That(((await journal.ReadOccurrenceAsync(spec.Scope, manual.OccurrenceId ?? throw new InvalidOperationException("Expected non-null value."))) ?? throw new InvalidOperationException("Expected non-null value.")).Status)
            .IsEqualTo(WorkflowOccurrenceStatus.Pending);
    }

    [Test]
    public async Task ReplacingRemovedCalendarFencesOldClaimAndReportsScopedMutationHistory()
    {
        var now = DateTimeOffset.UnixEpoch;
        var spec = Spec(now, CadenceDefinition.Every(TimeSpan.FromHours(1)));
        var clock = new FakeTimeProvider(now);
        using var log = new LocalScheduleEventLog(4);
        var journal = new InMemoryWorkflowScheduleJournal(new(), null, clock, log);
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(5)));
        var ct = timeout.Token;
        var foreign = spec.Scope with { Tenant = "foreign" };
        await using var reader = log.Observe(spec.Scope, cancellationToken: ct).GetAsyncEnumerator();
        var waiting = reader.MoveNextAsync().AsTask();
        await journal.RegisterAsync(spec with { Scope = foreign }, ct);
        await journal.RegisterAsync(spec, ct);
        await Assert.That(await waiting.WaitAsync(ct)).IsTrue();
        var initial = reader.Current;
        await Assert.That(initial.Items.Single().Change).IsEqualTo(LocalScheduleChange.Registered);
        var manual = await journal.TriggerAsync(spec.Scope, new(1, 0), "generation-one", now, ct);
        var claimed = (await journal.ClaimAsync(spec.Scope.Service, now, TimeSpan.FromMinutes(1), ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        var paused = await journal.ChangeLifecycleAsync(spec.Scope, new(1, 0), ScheduleControl.Pause, ct);
        var resumed = await journal.ChangeLifecycleAsync(spec.Scope, new(1, (paused.State ?? throw new InvalidOperationException("Expected non-null value.")).Revision), ScheduleControl.Resume, ct);
        var removed = await journal.ChangeLifecycleAsync(spec.Scope, new(1, (resumed.State ?? throw new InvalidOperationException("Expected non-null value.")).Revision), ScheduleControl.Remove, ct);
        await Assert.That(removed.Outcome).IsEqualTo(ScheduleControlOutcome.Updated);
        var changes = log.Read(spec.Scope, initial.Through);
        await Assert.That(changes.LostHistory).IsFalse();
        await Assert.That(changes.Items.Select(e => e.Change).SequenceEqual(
            [LocalScheduleChange.Triggered, LocalScheduleChange.Paused, LocalScheduleChange.Resumed, LocalScheduleChange.Removed])).IsTrue();
        await Assert.That(await journal.ReadScheduleAsync(spec.Scope, ct)).IsNull();
        var replacement = spec with { Definition = spec.Definition with { Generation = 2, Cadence = CadenceDefinition.Every(TimeSpan.FromHours(2)) } };
        await Assert.That(await journal.RegisterAsync(replacement, ct)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That(await journal.SettleAsync(claimed, ScheduleSettlement.Delivered, now, cancellationToken: ct)).IsFalse();
        await Assert.That(((await journal.ReadOccurrenceAsync(spec.Scope, manual.OccurrenceId ?? throw new InvalidOperationException("Expected non-null value."), ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Status)
            .IsEqualTo(WorkflowOccurrenceStatus.Superseded);
        await Assert.That(TestValue.Required(await journal.ReadScheduleAsync(spec.Scope, ct)).Schedule.Definition.Generation).IsEqualTo(2L);
        var expired = log.Read(spec.Scope);
        await Assert.That(expired.LostHistory).IsTrue();
        await Assert.That(expired.Items[^1].Change).IsEqualTo(LocalScheduleChange.Replaced);
        await Assert.That(expired.Items.All(e => e.Scope == spec.Scope)).IsTrue();
        await Assert.That(log.Read(foreign).Items).IsEmpty();
        var final = expired.Through;
        await Assert.That(await journal.RegisterAsync(replacement, ct)).IsEqualTo(ScheduleRegistrationOutcome.Duplicate);
        await Assert.That(log.Read(spec.Scope, final).Items).IsEmpty();
    }

    // Reconciliation records the occurrence before the miss. A live reader may
    // wake between those writes and receive the notices in separate pages.
    [Test]
    public async Task ScopedCalendarStreamsDeliverMissesToIndependentReadersAndReleaseCanceledReaders()
    {
        var now = DateTimeOffset.UnixEpoch;
        var spec = Spec(now, CadenceDefinition.Every(TimeSpan.FromSeconds(1)));
        using var log = new LocalScheduleEventLog(4);
        var journal = new InMemoryWorkflowScheduleJournal(new(), null, new FakeTimeProvider(now), log);
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(5)));
        var ct = timeout.Token;
        await journal.RegisterAsync(spec, ct);
        var cursor = log.Read(spec.Scope).Through;
        await using var fast = log.Observe(spec.Scope, cursor, ct).GetAsyncEnumerator();
        await using var slow = log.Observe(spec.Scope, cursor, ct).GetAsyncEnumerator();
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(ct);
        await using var canceled = log.Observe(spec.Scope, cursor, cancel.Token).GetAsyncEnumerator();
        var fastNext = fast.MoveNextAsync().AsTask();
        var canceledNext = canceled.MoveNextAsync().AsTask();
        await cancel.CancelAsync();
        await Assert.ThrowsAsync<OperationCanceledException>(() => canceledNext.WaitAsync(ct));

        var wake = (await journal.ReadDueAsync(spec.Scope.Service, now.AddSeconds(5), 1, ct)).Single();
        await journal.ReconcileAsync(wake, now.AddSeconds(5), ct);
        await Assert.That(await fastNext.WaitAsync(ct)).IsTrue();
        var notices = fast.Current.Items.ToList();
        if (notices.All(entry => entry.Change != LocalScheduleChange.Missed))
        {
            await Assert.That(await fast.MoveNextAsync().AsTask().WaitAsync(ct)).IsTrue();
            notices.AddRange(fast.Current.Items);
        }

        var missed = notices.Single(entry => entry.Change == LocalScheduleChange.Missed);
        await Assert.That(missed.MissedCount).IsEqualTo(4L);
        await Assert.That(missed.MissedPolicy).IsEqualTo(MissedOccurrencePolicy.Coalesce);
        var fastMutation = fast.MoveNextAsync().AsTask();
        await journal.ChangeLifecycleAsync(spec.Scope, new(1, 0), ScheduleControl.Pause, ct);
        await Assert.That(await fastMutation.WaitAsync(ct)).IsTrue();
        await Assert.That(fast.Current.Items.Any(entry => entry.Change == LocalScheduleChange.Paused)).IsTrue();
        var paused = (await journal.ReadScheduleAsync(spec.Scope, ct))!;
        await journal.ChangeLifecycleAsync(spec.Scope, new(1, paused.Revision), ScheduleControl.Resume, ct);
        await Assert.That(await slow.MoveNextAsync().AsTask().WaitAsync(ct)).IsTrue();
        await Assert.That(slow.Current.LostHistory).IsTrue();
        await Assert.That(slow.Current.Items.TakeLast(2).Select(entry => entry.Change).SequenceEqual(
            [LocalScheduleChange.Paused, LocalScheduleChange.Resumed])).IsTrue();
        var tail = log.Read(spec.Scope).Through;
        await using var stopping = log.Observe(spec.Scope, tail, ct).GetAsyncEnumerator();
        var end = stopping.MoveNextAsync().AsTask();
        log.Dispose();
        await Assert.That(await end.WaitAsync(ct)).IsFalse();
    }

    // Drop the successful return value to simulate a caller losing the acknowledgement.
    [Test]
    public async Task LocalRelayRecoversACanceledLeaseAndIgnoresLostOfferResponses()
    {
        var now = DateTimeOffset.UnixEpoch;
        var spec = Spec(now, CadenceDefinition.Once(now));
        var journal = new InMemoryWorkflowScheduleJournal();
        await journal.RegisterAsync(spec);
        var wake = (await journal.ReadDueAsync(spec.Scope.Service, now, 1)).Single();
        await journal.ReconcileAsync(wake, now);
        var lease = TimeSpan.FromSeconds(1);
        var first = (await journal.ClaimAsync(spec.Scope.Service, now, lease))!;
        var offers = new List<string>();
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            Task.FromResult(journal.OfferLocal(first, now, lease, Admit, cancelled.Token)));
        await Assert.That(offers).IsEmpty();

        var again = (await journal.ClaimAsync(spec.Scope.Service, now + lease, lease))!;
        await Assert.That(again.Occurrence.Id).IsEqualTo(first.Occurrence.Id);
        await Assert.That(again.Token).IsNotEqualTo(first.Token);
        await Assert.That(journal.OfferLocal(first, now + lease, lease, Admit)).IsFalse();
        _ = journal.OfferLocal(again, now + lease, lease, Admit);
        await Assert.That(journal.OfferLocal(again, now + lease, lease, Admit)).IsFalse();
        await Assert.That(await journal.ClaimAsync(spec.Scope.Service, now + lease + lease, lease)).IsNull();
        await Assert.That(offers.Single()).IsEqualTo(first.Occurrence.Id);
        var record = await journal.ReadOccurrenceAsync(spec.Scope, first.Occurrence.Id);
        await Assert.That(record!.Status).IsEqualTo(WorkflowOccurrenceStatus.Delivered);

        ScheduleSettlement Admit(WorkflowOccurrence occurrence)
        {
            offers.Add(occurrence.Id);
            return ScheduleSettlement.Delivered;
        }
    }

    [Test]
    [Arguments(ScheduleOverlapPolicy.KeepOnePending)]
    [Arguments(ScheduleOverlapPolicy.SkipIfActive)]
    public async Task LocalOverlapFollowsExecutionAfterDelivery(ScheduleOverlapPolicy policy)
    {
        var now = DateTimeOffset.UnixEpoch;
        var spec = Spec(now, CadenceDefinition.Every(TimeSpan.FromSeconds(30))) with { Overlap = policy };
        var journal = new InMemoryWorkflowScheduleJournal();
        await journal.RegisterAsync(spec);
        var service = spec.Scope.Service;
        var lease = TimeSpan.FromSeconds(1);
        var first = (await journal.ReadDueAsync(service, now.AddMinutes(1), 1)).Single();
        now = first.DueAt;
        await journal.ReconcileAsync(first, now);
        var claim = (await journal.ClaimAsync(service, now, lease)) ?? throw new InvalidOperationException("Expected non-null value.");
        var execution = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        journal.OfferLocal(claim, now, lease, occurrence =>
        {
            journal.TrackExecution(occurrence, execution.Task);
            return ScheduleSettlement.Delivered;
        });
        for (int i = 0; i < 24; i++)
        {
            now = now.AddSeconds(30);
            await journal.ReconcileAsync((await journal.ReadDueAsync(service, now, 1)).Single(), now);
            await Assert.That(await journal.ClaimAsync(service, now, lease)).IsNull();
        }

        execution.SetResult();
        var next = await journal.ClaimAsync(service, now, lease);
        await Assert.That(next?.Occurrence.NominalAt).IsEqualTo(policy == ScheduleOverlapPolicy.KeepOnePending ? first.DueAt.AddSeconds(30) : (DateTimeOffset?)null);
        await Assert.That(await journal.ClaimAsync(service, now, lease)).IsNull();
    }

    private static string Project(ScheduleOccurrence occurrence) => occurrence.Schedule;

    private static WorkflowSchedule Spec(DateTimeOffset anchor, CadenceDefinition cadence,
        MissedOccurrencePolicy policy = MissedOccurrencePolicy.Coalesce, string timeZone = "UTC") =>
        new(new("calendar", "tenant", "report"),
            new("report", 1, JobKey, cadence, timeZone, policy, policy == MissedOccurrencePolicy.Replay ? 2 : null,
                new("report.request", [PlatformSchemas.Occurrence], "report.input")),
            new('a', 64), anchor, TimeSpan.Zero, TimeSpan.FromMinutes(10));
}
