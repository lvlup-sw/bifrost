using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;

using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Property("Consumer", "204")]
    public async Task CentralFailureObserverIsIsolated()
    {
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = NpgsqlDataSource.Create(db.ConnectionString);
        var seen = new ConcurrentQueue<Guid>();
        using var diagnostics = new ExecutionDiagnostics(source, [], failure =>
        {
            seen.Enqueue(failure.LaunchId);
            throw new InvalidOperationException("observer unavailable");
        });
        await diagnostics.InstallAsync();
        var local = RunCustomAction(Guid.NewGuid());
        await Task.WhenAll(diagnostics.ReportFailureAsync("tenant-test", local), diagnostics.ReportFailureAsync("tenant-test", local));
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        foreach (var isolated in new[] { false, true })
        {
            await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true,
                supervisedRunner: isolated ? runner : null, effects: true, effectPlan: new FixtureRerunEffectPlan(),
                configureProducer: services => services.AddSingleton(diagnostics),
                inProcessWorker: isolated ? null : (_, _, _) => throw new InvalidOperationException("action"));
            runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
            var claim = await StartSupervisedAsync(fixture);
            var launch = (await fixture.Supervisor.AdvanceAsync(claim)).LaunchId!.Value;
            if (isolated) runner.FailWith(launch, RunCustomAction(launch), true);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var closed = await ReadLaunchWhenClosedAsync(fixture, claim, launch, timeout.Token);
            await Assert.That(closed.Failure).IsNotNull();
            await Assert.That(seen.Count(x => x == launch)).IsEqualTo(1);
            await diagnostics.ReportFailureAsync(claim.Address.Tenant, closed.Failure!);
            await Assert.That(seen.Count(x => x == launch)).IsEqualTo(1);
            await Assert.That(closed.Outcome).IsNotNull();
        }

        await Assert.That(seen.Count).IsEqualTo(3);
    }

    [Test]
    [NotInParallel]
    [Property("Consumer", "248")]
    public async Task MetricDimensionsStayBounded()
    {
        await using var source = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN")!);
        using var metrics = new ExecutionDiagnostics(source, ["orders", "reports"], _ => { });
        var observed = new ConcurrentDictionary<string, long>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, owner) =>
            {
                if (instrument.Meter.Name == BifrostDurableTelemetry.ScalingMeterName && instrument.Name == "bifrost.workflow.starts") owner.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
        {
            var label = tags.Length == 1 && tags[0].Key == "service" ? (string)tags[0].Value! : "unexpected";
            observed.AddOrUpdate(label, value, (_, count) => count + value);
        });
        listener.Start();
        for (int i = 0; i < 10000; i++)
        {
            var id = Guid.NewGuid();
            var service = (i % 4) switch { 0 => "orders", 1 => "reports", _ => id.ToString("D") };
            await DurableTracing.TraceWorkflowStartAsync(service, 1, 1, id, () =>
            {
                metrics.RecordStart(service);
                return Task.FromResult(id);
            });
        }

        await Assert.That(observed.Count).IsEqualTo(3);
        await Assert.That(observed["orders"]).IsEqualTo(2500L);
        await Assert.That(observed["reports"]).IsEqualTo(2500L);
        await Assert.That(observed["other"]).IsEqualTo(5000L);
        await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(new ExecutionDiagnostics(source, ["user=id"], _ => { })));
    }

    [Test]
    [NotInParallel]
    [Property("Consumer", "249")]
    public async Task LogicalDurationCountsOnce()
    {
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = NpgsqlDataSource.Create(db.ConnectionString);
        var run = Guid.NewGuid();
        var elapsed = new ConcurrentQueue<double>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, owner) =>
            {
                if (instrument.Meter.Name == BifrostDurableTelemetry.ScalingMeterName && instrument.Name == "bifrost.workflow.logical.duration") owner.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<double>((_, seconds, _, _) => elapsed.Enqueue(seconds));
        listener.Start();
        using var first = new ExecutionDiagnostics(source, [], _ => { });
        await first.InstallAsync();
        var start = DateTimeOffset.UnixEpoch;
        var failedAt = start.AddSeconds(5);
        var resumed = failedAt.AddMinutes(3);
        var completed = resumed.AddSeconds(8);
        await using var create = source.CreateCommand("CREATE TABLE timeline(id uuid PRIMARY KEY, started timestamptz, finished timestamptz)");
        await create.ExecuteNonQueryAsync();
        await using var timeline = source.CreateCommand("INSERT INTO timeline VALUES ($1,$2,$3)");
        timeline.Parameters.AddWithValue(run);
        timeline.Parameters.AddWithValue(start);
        timeline.Parameters.AddWithValue(completed);
        await timeline.ExecuteNonQueryAsync();
        await first.ReportDurationAsync("tenant", run, start, completed);
        await using var reopened = NpgsqlDataSource.Create(db.ConnectionString);
        using var peer = new ExecutionDiagnostics(reopened, [], _ => { });
        await peer.ReportDurationAsync("tenant", run, start, completed);
        await using var check = reopened.CreateCommand("""
            SELECT extract(epoch FROM t.finished-t.started)::float8 FROM timeline t
            JOIN bifrost_diagnostics.receipt r ON r.id=t.id AND r.elapsed=t.finished-t.started
            """);
        await Assert.That(elapsed.Single()).IsEqualTo((double)(await check.ExecuteScalarAsync())!);
        await Assert.That(elapsed.Single()).IsEqualTo(193d);
    }

    [Test]
    [NotInParallel]
    [Property("Consumer", "233")]
    public async Task RecurringTracesStayBounded()
    {
        var traces = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == BifrostDurableTelemetry.ActivitySourceName,
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity =>
            {
                if (activity.OperationName == DurableTracing.WorkflowStart) traces.Enqueue(activity);
            },
        };
        ActivitySource.AddActivityListener(listener);
        var parent = Activity.Current;
        try
        {
            Activity.Current = null;
            for (int i = 0; i < 1000; i++)
            {
                var occurrence = Guid.NewGuid();
                await DurableTracing.TraceWorkflowStartAsync("weekly", 1, i + 1, occurrence, () => Task.FromResult(occurrence));
                await Assert.That(Activity.Current).IsNull();
            }
        }
        finally
        {
            Activity.Current = parent;
        }

        await Assert.That(traces.Select(a => a.TraceId).Distinct().Count()).IsEqualTo(1000);
        await Assert.That(traces.All(a => a.Parent is null && !a.Links.Any() &&
            a.GetTagItem(DurableTracing.WorkflowTag)?.ToString() == "weekly@1")).IsTrue();
    }

    [Test]
    [NotInParallel]
    [Property("Consumer", "240")]
    public async Task TraceSamplingPreservesLogs()
    {
        var spans = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == BifrostDurableTelemetry.ActivitySourceName,
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                if (activity.Source.Name != BifrostDurableTelemetry.ActivitySourceName) spans.Enqueue(activity);
            },
        };
        ActivitySource.AddActivityListener(listener);
        var log = new HandlerFaultLog();
        await using var host = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits() with { SpendLimit = 30 },
            terminalFirst: true, effects: true, effectPlan: new FixtureRerunEffectPlan(),
            configureProducer: services => services.AddSingleton<ILoggerProvider>(log),
            inProcessWorker: (_, _, _) => throw new InvalidOperationException("filtered activity"));
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        for (int i = 0; i < 3; i++)
        {
            var claim = await StartSupervisedAsync(host, token: timeout.Token);
            var launch = (await host.Supervisor.AdvanceAsync(claim, timeout.Token)).LaunchId!.Value;
            await ReadLaunchWhenClosedAsync(host, claim, launch, timeout.Token);
        }

        await Assert.That(log.Faults.Count(item => item.Id.Id == 1210)).IsEqualTo(3);
        await Assert.That(log.Faults.Any(item => item.Message.Contains("filtered activity", StringComparison.Ordinal))).IsFalse();
        await Assert.That(spans).IsEmpty();
    }
}
