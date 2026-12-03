using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;

using Strategos.Builders;
using Strategos.Execution;
using Strategos.Execution.Scheduling;
using Strategos.Services;
using Strategos.Services.Compilation;
using Strategos.Services.Scheduling;

namespace Strategos.Services.Tests;

public sealed class ScheduleExecutionTests
{
    private static readonly VersionedKey JobKey = new("report", 1);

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
    [Arguments(MissedOccurrencePolicy.Skip, "5")]
    [Arguments(MissedOccurrencePolicy.Coalesce, "4,5")]
    [Arguments(MissedOccurrencePolicy.Replay, "1,2,5")]
    public async Task InMemoryJournalUsesTheSharedUtcCalculatorAndMissedPolicy(MissedOccurrencePolicy missed, string expected)
    {
        var anchor = DateTimeOffset.UnixEpoch;
        var schedule = Spec(anchor, CadenceDefinition.Every(TimeSpan.FromSeconds(1)), missed);
        var journal = new InMemoryWorkflowScheduleJournal();
        var clock = new FakeTimeProvider(anchor.AddSeconds(5));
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

        await Assert.That(recorded).IsEqualTo(observed.Count);
        await Assert.That(string.Join(',', observed)).IsEqualTo(expected);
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
        var compiled = ServiceCompiler.Compile(builder.Build()).Service!;
        var typedJob = TypedJob<string, string>.From(job);
        var completed = new TaskCompletionSource<(string Input, string Operation)>(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(typedJob, "report.worker",
            (context, payload, _) =>
            {
                completed.TrySetResult((payload, context.Operation.Value));
                return ValueTask.FromResult(payload);
            }).Build();
        var options = new Dictionary<string, LocalPoolLimits> { [pool.Key] = new(10, 10, 1, TimeSpan.Zero) };

        var missing = Host.CreateApplicationBuilder();
        missing.Services.AddStrategosHostProfile(HostProfile.Development);
        missing.Services.AddStrategosLocalExecution(compiled, worker, options);
        var missingHost = missing.Build();
        await using (var owner = (IAsyncDisposable)missingHost)
        {
            var failure = await Assert.ThrowsAsync<HostPreflightException>(() => missingHost.StartAsync());
            await Assert.That(failure!.Report.ConfigurationErrors.Any(error => error.Requirement.Contains("daily", StringComparison.Ordinal))).IsTrue();
        }

        var bound = new LocalScheduleBindings(compiled.Dispatcher, [LocalScheduleBinding.Create("daily", "report.request", typedJob, Project)]);
        var normal = Host.CreateApplicationBuilder();
        normal.Services.AddSingleton<TimeProvider>(new FakeTimeProvider(now));
        normal.Services.AddStrategosHostProfile(HostProfile.Development);
        normal.Services.AddStrategosLocalExecution(compiled, worker, options, schedules: bound);
        var host = normal.Build();
        await using var running = (IAsyncDisposable)host;
        var scope = new ScheduleScope("scheduled-local", "tenant", "daily");
        var journal = host.Services.GetRequiredService<IWorkflowScheduleJournal>();
        await journal.RegisterAsync(new(scope, compiled.Dispatcher.Schedules.Single(), compiled.Digest, now.AddMinutes(-1),
            TimeSpan.Zero, TimeSpan.FromMinutes(1)));
        await host.StartAsync();
        var delivery = await completed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.That(delivery.Input).IsEqualTo("daily");
        await Assert.That(delivery.Operation).IsEqualTo(ScheduleOccurrenceCalculator.OccurrenceId(scope, 1, now));
        await Assert.That(await journal.ClaimAsync(scope.Service, now, TimeSpan.FromSeconds(1))).IsNull();
        await host.StopAsync();
    }

    private static string Project(ScheduleOccurrence occurrence) => occurrence.Schedule;

    private static WorkflowSchedule Spec(DateTimeOffset anchor, CadenceDefinition cadence,
        MissedOccurrencePolicy policy = MissedOccurrencePolicy.Coalesce, string timeZone = "UTC") =>
        new(new("calendar", "tenant", "report"),
            new("report", 1, JobKey, cadence, timeZone, policy, policy == MissedOccurrencePolicy.Replay ? 2 : null,
                new("report.request", [PlatformSchemas.Occurrence], "report.input")),
            new('a', 64), anchor, TimeSpan.Zero, TimeSpan.FromMinutes(10));
}
