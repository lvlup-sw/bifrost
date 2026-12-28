using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Scheduling;
using Bifrost.Postgres;
using Bifrost.Services.Scheduling;
using System.Text.Json;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using OpenTelemetry;
using OpenTelemetry.Trace;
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
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var seen = new ConcurrentQueue<Guid>();
        using var diagnostics = new ExecutionDiagnostics(source, [], failure =>
        {
            seen.Enqueue(failure.LaunchId);
            throw new InvalidOperationException("observer unavailable");
        });
        await diagnostics.InstallAsync();
        var graph = ParityBilling.CompiledService;
        var job = new TypedJob<int, ParityPayment>(new VersionedKey("charge", 1), new(Schema), new("payment.decision.v1"));
        var worker = new WorkerBindings(graph.Worker, graph.Digest).Bind(job, "charge", (_, _, _) =>
            throw new InvalidOperationException("unavailable")).Build();
        await using var dispatcher = new LocalDispatcher(graph.Dispatcher, worker, graph.Digest,
            new Dictionary<string, LocalPoolLimits> { ["billing"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 1 } });
        var jobs = new LocalWorkflowJobs { FailureObserver = diagnostics.ReportLocalAsync };
        var local = new LocalWorkflowRunner(graph, new ParityBindings(), dispatcher,
            jobs.Bind(job, ParityJson.Default.Int32, ParityJson.Default.ParityPayment));
        var result = await local.RunAsync(new("pay", 1), new LocalWorkflowScope { Tenant = "tenant-test", Scope = "local" },
            NewOrder(), ParityJson.Default.ParityOrder);
        await Assert.That(result.State.Status).IsEqualTo("failed");
        await Assert.That(seen.Count).IsEqualTo(1);
        var pending = RunCustomAction(Guid.NewGuid());
        await diagnostics.EnqueueFailureAsync("tenant-test", pending, default);
        await using var reopened = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        using var replacement = new ExecutionDiagnostics(reopened, [], failure => seen.Enqueue(failure.LaunchId));
        var drained = await Task.WhenAll(replacement.ReplayPendingAsync(10), diagnostics.ReplayPendingAsync(10));
        await Assert.That(drained.Sum()).IsEqualTo(1);
        await diagnostics.ReportFailureAsync("tenant-test", pending);
        await Assert.That(seen.Count(id => id == pending.LaunchId)).IsEqualTo(1);
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        foreach (var isolated in new[] { false, true })
        {
            await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true,
                supervisedRunner: isolated ? runner : null, effects: true, effectPlan: new FixtureRerunEffectPlan(),
                configureProducer: services => services.AddSingleton(diagnostics),
                inProcessWorker: isolated ? null : (_, _, _) => throw new InvalidOperationException("action"));
            runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
            var claim = await StartSupervisedAsync(fixture);
            var launch = TestValue.Required((await fixture.Supervisor.AdvanceAsync(claim)).LaunchId);
            if (isolated) runner.FailWith(launch, RunCustomAction(launch), true);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var closed = await ReadLaunchWhenClosedAsync(fixture, claim, launch, timeout.Token);
            await Assert.That(closed.Failure).IsNotNull();
            await Assert.That(seen.Count(x => x == launch)).IsEqualTo(1);
            await diagnostics.ReportFailureAsync(claim.Address.Tenant, closed.Failure!);
            await Assert.That(seen.Count(x => x == launch)).IsEqualTo(1);
            await Assert.That(closed.Outcome).IsNotNull();
        }

        await Assert.That(seen.Count).IsEqualTo(4);
    }

    [Test]
    [NotInParallel]
    [Property("Consumer", "248")]
    public async Task MetricDimensionsStayBounded()
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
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
            var label = tags.Length == 1 && tags[0].Key == "service" ? (string)(tags[0].Value ?? throw new InvalidOperationException("Expected non-null value.")) : "unexpected";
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
    [Bifrost.Conventions.LockWaitTimingControl]
    public async Task LogicalDurationCountsOnce()
    {
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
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
        var limits = NewSupervisorLimits();
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        await using var host = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits,
            service: Compile(supervisedRetry: true, terminalFirst: true, retryDelay: TimeSpan.FromMilliseconds(100)));
        runner.VerifyAuthority = host.Supervisor.VerifyLaunchAuthorityAsync;
        var run = host.NewRun();
        var clock = DateTimeOffset.UtcNow.AddMinutes(-3);
        var inputs = WorkflowActivationInputs.Capture(clock, JsonSerializer.SerializeToElement(clock.AddMinutes(10)));
        var intent = (await host.Coordinator.StartAsync(run, Json(2), inputs)) ?? throw new InvalidOperationException("Expected non-null value.");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var claim = await ClaimSupervisedAsync(host, intent, timeout.Token);
        var work = claim.WorkId;
        var original = (await host.Supervisor.AdvanceAsync(claim)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        runner.Wait(original);
        await Assert.That((await host.Supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        runner.FailWith(original, RunCustomAction(original), false);
        await host.Supervisor.AdvanceAsync(claim);
        await host.ExpireLeaseAsync(claim);
        var successor = host.NewSupervisor(runner, limits);
        runner.VerifyAuthority = successor.VerifyLaunchAuthorityAsync;
        await Task.Delay(200);
        var takeover = (await successor.ClaimAsync(intent.Address, work)) ?? throw new InvalidOperationException("Expected non-null value.");
        var retry = TestValue.Required((await successor.AdvanceAsync(takeover)).LaunchId);
        await Assert.That(retry).IsNotEqualTo(original);
        runner.Succeed(retry, 27);
        await Assert.That((await successor.AdvanceAsync(takeover)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        var document = (await host.ReadRunAsync(run)) ?? throw new InvalidOperationException("Expected non-null value.");
        var finish = ((await host.FindOutcomeAsync(run.Tenant, work, 1)) ?? throw new InvalidOperationException("Expected non-null value.")).RecordedAt;
        await first.ReportDurationAsync(run.Tenant, document.Id, document.Inputs.CapturedAt, finish);
        await using var reopened = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        using var peer = new ExecutionDiagnostics(reopened, [], _ => { });
        await peer.ReportDurationAsync(run.Tenant, document.Id, document.Inputs.CapturedAt, finish);
        await Assert.That(elapsed.Single()).IsEqualTo((finish - clock).TotalSeconds);
        await Assert.That(elapsed.Single()).IsGreaterThan(180d);
    }

    [Test]
    [NotInParallel]
    [Property("Consumer", "233")]
    public async Task RecurringTracesStayBounded()
    {
        var traces = new List<Activity>();
        using var provider = Sdk.CreateTracerProviderBuilder().AddSource(BifrostDurableTelemetry.ActivitySourceName)
            .AddInMemoryExporter(traces).Build();
        var parent = Activity.Current;
        try
        {
            Activity.Current = null;
            await ScheduleJournalTests.DeliverRecurringAsync(async (occurrence, index) =>
            {
                await ProcessDurableTracingAsync(occurrence, index);
            });
        }
        finally
        {
            Activity.Current = parent;
        }

        traces.RemoveAll(a => a.OperationName != DurableTracing.WorkflowStart);
        await Assert.That(traces.Count).IsEqualTo(1000);
        await Assert.That(traces.Select(a => a.TraceId).Distinct().Count()).IsEqualTo(1000);
        await Assert.That(traces.All(a => a.Parent is null && !a.Links.Any() &&
            a.GetTagItem(DurableTracing.WorkflowTag)?.ToString() == "weekly@1")).IsTrue();

        static async ValueTask ProcessDurableTracingAsync(Guid occurrence, int index)
        {
            await DurableTracing.TraceWorkflowStartAsync("weekly", 1, index, occurrence, () => Task.FromResult(occurrence));
            await Assert.That(Activity.Current).IsNull();
        }
    }

    [Test]
    [NotInParallel]
    [Property("Consumer", "240")]
    public async Task TraceSamplingPreservesLogs()
    {
        var spans = new List<Activity>();
        using (var control = Sdk.CreateTracerProviderBuilder().AddSource(BifrostDurableTelemetry.ActivitySourceName)
            .AddInMemoryExporter(spans).Build())
        {
            await DurableTracing.TraceWorkflowStartAsync("probe", 1, 1, Guid.NewGuid(), () => Task.FromResult(true));
            await Assert.That(spans.Any(a => a.OperationName == DurableTracing.WorkflowStart)).IsTrue();
        }

        spans.Clear();
        var filter = new SuppressExport();
        using var provider = Sdk.CreateTracerProviderBuilder().AddSource(BifrostDurableTelemetry.ActivitySourceName)
            .AddProcessor(filter).AddInMemoryExporter(spans).Build();
        var log = new HandlerFaultLog();
        await using var host = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits() with { SpendLimit = 30 },
            terminalFirst: true, effects: true, effectPlan: new FixtureRerunEffectPlan(),
            configureProducer: services => services.AddSingleton<ILoggerProvider>(log),
            inProcessWorker: (_, _, _) => throw new InvalidOperationException("filtered activity"));
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        for (int i = 0; i < 3; i++)
        {
            var claim = await StartSupervisedAsync(host, token: timeout.Token);
            var launch = (await host.Supervisor.AdvanceAsync(claim, timeout.Token)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
            await ReadLaunchWhenClosedAsync(host, claim, launch, timeout.Token);
        }

        await Assert.That(log.Faults.Count(item => item.Id.Id == 1210)).IsEqualTo(3);
        await Assert.That(log.Faults.Any(item => item.Message.Contains("filtered activity", StringComparison.Ordinal))).IsFalse();
        await Assert.That(filter.Observed).IsGreaterThan(0);
        await Assert.That(spans).IsEmpty();
    }

    private sealed class SuppressExport : BaseProcessor<Activity>
    {
        private int observed;

        internal int Observed => Volatile.Read(ref this.observed);

        public override void OnEnd(Activity data)
        {
            Interlocked.Increment(ref this.observed);
            data.ActivityTraceFlags &= ~ActivityTraceFlags.Recorded;
        }
    }
}

public sealed partial class ScheduleJournalTests
{
    internal static async Task DeliverRecurringAsync(Func<Guid, int, Task> deliver)
    {
        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var start = DateTimeOffset.UnixEpoch;
        var seed = ScheduleAt(start);
        var schedule = seed with
        {
            Anchor = start,
            Definition = seed.Definition with { Cadence = CadenceDefinition.Every(TimeSpan.FromSeconds(1)) },
        };
        await journal.RegisterAsync(schedule);
        var ids = new HashSet<string>();
        for (int index = 1; index <= 1000; index++)
        {
            var now = start.AddSeconds(index);
            var wake = (await journal.ReadDueAsync(schedule.Scope.Service, now, 1)).Single();
            await journal.ReconcileAsync(wake, now);
            var claim = (await journal.ClaimAsync(schedule.Scope.Service, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(ids.Add(claim.Occurrence.Id)).IsTrue();
            await deliver(new Guid(Convert.FromHexString(claim.Occurrence.Id.AsSpan(0, 32))), index);
            await journal.SettleAsync(claim, ScheduleSettlement.Delivered, now);
        }
    }
}
