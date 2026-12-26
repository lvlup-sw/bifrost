using System.Text.Json;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

namespace Bifrost.Services.Tests;

public sealed class LocalScheduleRestartTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task HostedScheduleBoundsRepeatedFaultsAndCanStopDuringBackoff(bool stopEarly)
    {
        var anchor = DateTimeOffset.UnixEpoch;
        var next = anchor.AddSeconds(1);
        var backoff = TimeSpan.FromSeconds(7);
        var clock = new BackoffClock(next, backoff);
        var service = Service.Create("restart-proof");
        var schema = new Schema<string>("restart.input");
        var pool = service.Pool("reports");
        var job = service.Job("report", 1, schema, schema).In(pool).Handler("report.worker");
        service.Schedule("scheduled-report", 1, job,
            CadenceDefinition.Custom("faulting-cadence", 1, "{}", TimeSpan.FromSeconds(1)))
            .Input("project.request", Project);
        var compiled = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var typedJob = TypedJob<string, string>.From(job);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(typedJob, "report.worker", static (_, input, _) => ValueTask.FromResult(input)).Build();
        var bindings = new LocalScheduleBindings(compiled.Dispatcher,
            [LocalScheduleBinding.Create("scheduled-report", "project.request", typedJob, Project)]);
        var logger = new StopSignal();
        var cadence = new FaultingCadence(anchor, next);

        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Logging.AddProvider(logger);
        builder.Services.AddSingleton<TimeProvider>(clock);
        builder.Services.AddSingleton(_ => new LocalScheduleEventLog(16));
        builder.Services.AddSingleton(new LocalScheduleRestartPolicy(2, TimeSpan.FromMinutes(1), backoff));
        builder.Services.AddBifrostScheduleCadence(_ => cadence);
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddBifrostLocalExecution(compiled, worker,
            new Dictionary<string, LocalPoolLimits> { [pool.Key] = new() { Pending = 4, PendingPerTenant = 2, Concurrency = 1 } }, schedules: bindings);

        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(12)));
        var ct = timeout.Token;
        var host = builder.Build();
        await using var owner = (IAsyncDisposable)host;
        var scope = new ScheduleScope("restart-proof", "tenant", "scheduled-report");
        var journal = host.Services.GetRequiredService<IWorkflowScheduleJournal>();
        var health = host.Services.GetRequiredService<LocalScheduleHealth>();
        await Assert.That(health.Read().State).IsEqualTo(LocalScheduleHealthState.Starting);
        await journal.RegisterAsync(new(scope, compiled.Dispatcher.Schedules.Single(), compiled.Digest, anchor,
            TimeSpan.Zero, TimeSpan.FromMinutes(3)), ct);
        var events = host.Services.GetRequiredService<LocalScheduleEventLog>();
        await using var faults = events.ObserveFaults(scope.Service, cancellationToken: ct).GetAsyncEnumerator();
        var waitingForFault = faults.MoveNextAsync().AsTask();
        await host.StartAsync(ct);
        await clock.Armed.WaitAsync(ct);
        await Assert.That(await waitingForFault.WaitAsync(ct)).IsTrue();
        await Assert.That(faults.Current.Items.All(e => e.Change == LocalScheduleChange.Fault &&
            e.ErrorType == nameof(InvalidOperationException) && e.Scope == null)).IsTrue();
        await Assert.That(cadence.Faults).IsEqualTo(2);
        await Assert.That(health.Read().State).IsEqualTo(LocalScheduleHealthState.Retrying);
        if (stopEarly)
        {
            await host.StopAsync(ct);
            clock.Advance(backoff);
            await Assert.That(cadence.Faults).IsEqualTo(2);
            await Assert.That(logger.Stopped.IsCompleted).IsFalse();
            await Assert.That(health.Read().State).IsEqualTo(LocalScheduleHealthState.Stopped);
            return;
        }

        clock.Advance(backoff - TimeSpan.FromSeconds(1));
        await Assert.That(cadence.Faults).IsEqualTo(2);
        await Assert.That(health.Read().State).IsEqualTo(LocalScheduleHealthState.Retrying);
        clock.Advance(TimeSpan.FromSeconds(1));
        await logger.Stopped.WaitAsync(ct);
        await Assert.That(health.Read().State).IsEqualTo(LocalScheduleHealthState.Faulted);
        clock.Advance(TimeSpan.FromMinutes(1));
        await Assert.That(cadence.Faults).IsEqualTo(3);
        var history = host.Services.GetRequiredService<IWorkflowScheduleHistory>();
        await Assert.That((await history.ReadHistoryAsync(scope, cancellationToken: ct)).Occurrences).IsEmpty();
        await Assert.That((await journal.ReadDueAsync(scope.Service, clock.GetUtcNow(), 1, ct)).Single().DueAt).IsEqualTo(next);
        await host.StopAsync(ct);
    }

    private static string Project(ScheduleOccurrence occurrence) => occurrence.Schedule;

    private sealed class FaultingCadence(DateTimeOffset anchor, DateTimeOffset due) : IWorkflowScheduleCadence
    {
        private int faults;

        public VersionedKey Key { get; } = new("faulting-cadence", 1);

        public int Faults => Volatile.Read(ref this.faults);

        public void Validate(JsonElement payload, TimeSpan minimumSpacing)
        {
        }

        public DateTimeOffset? Next(JsonElement payload, DateTimeOffset exclusiveAfter)
        {
            if (exclusiveAfter == anchor)
            {
                return due;
            }

            Interlocked.Increment(ref this.faults);
            throw new InvalidOperationException("Controlled schedule fault.");
        }
    }

    private sealed class BackoffClock(DateTimeOffset now, TimeSpan backoff) : FakeTimeProvider(now)
    {
        private readonly TaskCompletionSource armed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Armed => this.armed.Task;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = base.CreateTimer(callback, state, dueTime, period);
            if (dueTime == backoff && period == Timeout.InfiniteTimeSpan)
            {
                this.armed.TrySetResult();
            }

            return timer;
        }
    }

    private sealed class StopSignal : ILoggerProvider, ILogger
    {
        private readonly TaskCompletionSource stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Stopped => this.stopped.Task;

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel == LogLevel.Error;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (eventId.Name == "LogScheduleStopped")
            {
                this.stopped.TrySetResult();
            }
        }

        public void Dispose()
        {
        }
    }
}
