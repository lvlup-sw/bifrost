using System.Diagnostics;
using System.Text.Json;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

namespace Bifrost.Benchmarks.Subsystems.Scheduling;

internal static class SchedulingOverheadProbe
{
    private const string ServiceName = "schedule-overhead";
    private const string Tenant = "probe-tenant";
    private const string Projection = "schedule.request";
    private const int Actors = 64;
    private const int OperationsPerActor = 10;
    private const int Repeats = 3;
    private const int RegistrationIterations = 1_000;
    private const int MaximumWakePasses = 4_096;
    private static readonly DateTimeOffset Cutoff = new(2026, 11, 10, 0, 0, 0, TimeSpan.Zero);
    private static readonly string[] IndependentKeys = Enumerable.Range(1, Actors).Select(index => $"job-{index}").ToArray();

    internal static async Task WriteAsync(TextWriter output, CancellationToken cancellationToken)
    {
        var uncontended = new List<UncontendedSample>();
        var contention = new List<ContentionSample>();
        var calendar = new List<CalendarSample>();
        _ = await MeasureCalendarAsync("cron", 1, 0, cancellationToken);
        _ = await MeasureCalendarAsync("interval", 1, 0, cancellationToken);
        for (int repeat = 1; repeat <= Repeats; repeat++)
        {
            uncontended.Add(await MeasureRegistrationAsync(repeat, cancellationToken));
            foreach (bool hot in repeat % 2 == 1 ? new[] { false, true } : [true, false])
            {
                contention.Add(await MeasureContentionAsync(hot, repeat, cancellationToken));
            }

            foreach (int backlog in new[] { 1, 100, 1_000, 1_000_000 })
            {
                await MeasureCalendarBacklogAsync(calendar, backlog, repeat, cancellationToken);
            }
        }

        var report = new
        {
            Runtime = Environment.Version.ToString(),
            Processors = Environment.ProcessorCount,
            UncontendedRegistrationReplay = uncontended,
            ConcurrentRegistrationReplay = contention,
            LocalCalendarCatchUp = calendar,
        };
        string json = JsonSerializer.Serialize(report, new JsonSerializerOptions { WriteIndented = true, PropertyNamingPolicy = JsonNamingPolicy.CamelCase });
        await output.WriteLineAsync(json.AsMemory(), cancellationToken);
    }

    private static async Task MeasureCalendarBacklogAsync(
        List<CalendarSample> calendar,
        int backlog,
        int repeat,
        CancellationToken cancellationToken)
    {
        foreach (string cadence in repeat % 2 == 1 ? new[] { "cron", "interval" } : ["interval", "cron"])
        {
            calendar.Add(await MeasureCalendarAsync(cadence, backlog, repeat, cancellationToken));
        }
    }

    private static async Task<UncontendedSample> MeasureRegistrationAsync(int repeat, CancellationToken cancellationToken)
    {
        await using var probe = await CreateHostAsync(["single"], CadenceDefinition.Every(TimeSpan.FromMinutes(1)), Cutoff, null, cancellationToken);
        var schedule = probe.Schedules.Single();
        for (int iteration = 0; iteration < 100; iteration++)
        {
            await RegisterAgainAsync(probe.Journal, schedule, cancellationToken);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        long started = Stopwatch.GetTimestamp();
        for (int iteration = 0; iteration < RegistrationIterations; iteration++)
        {
            await RegisterAgainAsync(probe.Journal, schedule, cancellationToken);
        }

        var elapsed = Stopwatch.GetElapsedTime(started);
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        return new(repeat, RegistrationIterations, elapsed.TotalNanoseconds / RegistrationIterations,
            (double)allocated / RegistrationIterations);
    }

    private static async Task<ContentionSample> MeasureContentionAsync(bool hot, int repeat, CancellationToken cancellationToken)
    {
        await using var probe = await CreateHostAsync(hot ? ["hot"] : IndependentKeys,
            CadenceDefinition.Every(TimeSpan.FromMinutes(1)), Cutoff, null, cancellationToken);
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var latencies = new double[Actors * OperationsPerActor];
        var tasks = Enumerable.Range(0, Actors).Select(actor => ReplayAsync(actor)).ToArray();
        long started = Stopwatch.GetTimestamp();
        ready.SetResult();
        await Task.WhenAll(tasks);
        var elapsed = Stopwatch.GetElapsedTime(started);
        Array.Sort(latencies);
        return new(hot ? "hot" : "independent", repeat, Actors, OperationsPerActor,
            elapsed.TotalMilliseconds, Percentile(latencies, 0.50), Percentile(latencies, 0.99));

        async Task ReplayAsync(int actor)
        {
            var schedule = probe.Schedules[hot ? 0 : actor];
            await ready.Task.WaitAsync(cancellationToken);
            for (int iteration = 0; iteration < OperationsPerActor; iteration++)
            {
                long arrived = Stopwatch.GetTimestamp();
                await RegisterAgainAsync(probe.Journal, schedule, cancellationToken);
                latencies[(actor * OperationsPerActor) + iteration] = Stopwatch.GetElapsedTime(arrived).TotalMicroseconds;
            }
        }
    }

    // The allocation measurement is confined to a thread and requires the synchronous local provider.
    private static async ValueTask RegisterAgainAsync(IWorkflowScheduleJournal journal, WorkflowSchedule schedule, CancellationToken cancellationToken)
    {
        var replay = journal.RegisterAsync(schedule, cancellationToken);
        if (!replay.IsCompletedSuccessfully)
        {
            _ = await replay;
            throw new InvalidOperationException("The local registration replay did not finish synchronously.");
        }

        if (await replay != ScheduleRegistrationOutcome.Duplicate)
        {
            throw new InvalidOperationException("The registration replay changed the installed schedule.");
        }
    }

    private static async Task<CalendarSample> MeasureCalendarAsync(string calendar, int backlog, int repeat, CancellationToken cancellationToken)
    {
        var cadence = calendar == "cron"
            ? CadenceDefinition.CronExpression("* * * * *") : CadenceDefinition.Every(TimeSpan.FromMinutes(1));
        var executed = new TaskCompletionSource<JobAttemptContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var probe = await CreateHostAsync(["coalesce"], cadence, Cutoff.AddMinutes(-backlog),
            context => executed.TrySetResult(context), cancellationToken);
        var schedule = probe.Schedules.Single();

        long started = Stopwatch.GetTimestamp();
        int passes = 0;
        DateTimeOffset? next;
        do
        {
            if (++passes > MaximumWakePasses)
            {
                throw new InvalidOperationException("Catch-up did not finish within the bounded pass budget.");
            }

            await probe.Delivery.RunDueAsync(1, cancellationToken);
            next = (await probe.Operations.ReadScheduleAsync(schedule.Scope, cancellationToken))?.NextAt;
        }
        while (next <= ProbeClock.ReconcileAt);

        if (next != Cutoff.AddMinutes(1))
        {
            throw new InvalidOperationException("Catch-up moved the cursor to an unexpected calendar instant.");
        }

        var attempt = await executed.Task.WaitAsync(TimeSpan.FromSeconds(10), cancellationToken);
        double milliseconds = Stopwatch.GetElapsedTime(started).TotalMilliseconds;
        var history = await probe.History.ReadHistoryAsync(schedule.Scope, cancellationToken: cancellationToken);
        string expectedId = ScheduleOccurrenceCalculator.OccurrenceId(schedule.Scope, 1, Cutoff);
        if (history.Occurrences.Count != 1 || history.Occurrences[0] is not
            { Status: WorkflowOccurrenceStatus.Delivered, WorkId: { } workId } receipt ||
            receipt.Occurrence.Id != expectedId || receipt.Occurrence.NominalAt != Cutoff ||
            attempt.WorkId != workId || attempt.Operation.Value != expectedId)
        {
            throw new InvalidOperationException("Catch-up did not deliver exactly the latest nominal occurrence.");
        }

        return new(calendar, backlog, repeat, passes, milliseconds);
    }

    private static async Task<ProbeHost> CreateHostAsync(
        IReadOnlyList<string> keys, CadenceDefinition cadence, DateTimeOffset anchor, Action<JobAttemptContext>? onRun, CancellationToken cancellationToken)
    {
        var schema = new Schema<string>("schedule.input");
        var typedJob = new TypedJob<string, string>(new("report", 1), schema, schema);
        var pool = new PoolDefinition("reports", PoolOrdering.TenantRotation, 64, 1, 1, 64);
        var job = new JobDefinition(typedJob.Key, pool.Key, schema.Id, schema.Id, JobRecovery.Reconcile,
            null, null, new("report.worker", [schema.Id], schema.Id));
        var input = new BindingReference(Projection, [PlatformSchemas.Occurrence], schema.Id);
        var service = new ServiceDefinition(ServiceName, 1, [pool], [job], [],
            [.. keys.Select(key => new ScheduleDefinition(key, 1, job.Key, cadence, "UTC", MissedOccurrencePolicy.Coalesce, null, input))],
            [], [], []);
        var compiled = ServiceCompiler.Compile(service).Service
            ?? throw new InvalidOperationException("The benchmark schedule did not compile.");
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(typedJob, "report.worker", (context, input, _) =>
        {
            onRun?.Invoke(context);
            return ValueTask.FromResult(input);
        }).Build();
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton<TimeProvider>(new ProbeClock());
        builder.Services.AddSingleton(new WorkflowScheduleLimits { SchedulesPerTenant = Actors });
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddBifrostLocalExecution(compiled, worker,
            new Dictionary<string, LocalPoolLimits> { [pool.Key] = new() { Pending = 1, PendingPerTenant = 1, Concurrency = 1 } },
            schedules: new LocalScheduleBindings(compiled.Dispatcher,
                keys.Select(key => LocalScheduleBinding.Create(key, Projection, typedJob, Project))));
        var schedules = compiled.Dispatcher.Schedules.Select(definition => new WorkflowSchedule(
            new(ServiceName, Tenant, definition.Key), definition, compiled.Digest, anchor, TimeSpan.Zero, TimeSpan.FromMinutes(1))).ToArray();
        var probe = new ProbeHost(builder.Build(), schedules);
        try
        {
            foreach (var schedule in schedules)
            {
                if (await probe.Journal.RegisterAsync(schedule, cancellationToken) != ScheduleRegistrationOutcome.Registered)
                {
                    throw new InvalidOperationException("The benchmark could not install its expected schedule workload.");
                }
            }

            return probe;
        }
        catch
        {
            await probe.DisposeAsync();
            throw;
        }
    }

    private static string Project(ScheduleOccurrence occurrence) => occurrence.Schedule;

    private static double Percentile(double[] ordered, double quantile) =>
        ordered[(int)Math.Ceiling(ordered.Length * quantile) - 1];

    private sealed class ProbeClock : TimeProvider
    {
        internal static readonly DateTimeOffset ReconcileAt = Cutoff.AddMilliseconds(500);

        public override DateTimeOffset GetUtcNow() => ReconcileAt;
    }

    private sealed class ProbeHost(IHost host, WorkflowSchedule[] schedules) : IAsyncDisposable
    {
        internal IWorkflowScheduleJournal Journal => host.Services.GetRequiredService<IWorkflowScheduleJournal>();

        internal IWorkflowScheduleOperations Operations => host.Services.GetRequiredService<IWorkflowScheduleOperations>();

        internal IWorkflowScheduleHistory History => host.Services.GetRequiredService<IWorkflowScheduleHistory>();

        internal LocalScheduleDelivery Delivery => host.Services.GetRequiredService<LocalScheduleDelivery>();

        internal WorkflowSchedule[] Schedules { get; } = schedules;

        public ValueTask DisposeAsync() => ((IAsyncDisposable)host).DisposeAsync();
    }

    private sealed record UncontendedSample(int Repeat, int Registrations, double NanosecondsPerRegistration, double BytesPerRegistration);

    private sealed record ContentionSample(string Scope, int Repeat, int Actors, int RegistrationsPerActor,
        double BatchMilliseconds, double P50Microseconds, double P99Microseconds);

    private sealed record CalendarSample(string Cadence, int Backlog, int Repeat, int WakePasses, double Milliseconds);
}
