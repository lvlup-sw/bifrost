using System.Collections.Concurrent;
using System.Text.Json.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;
using R = Bifrost.Services.Routes;

// These catalogs do not exercise review; BF113 asks production catalogs for an onReviewRequired reducer.
#pragma warning disable BF113

namespace Bifrost.Durable.Tests;

[Service("scheduled-flows")]
[R.IncludesWorkflow(typeof(ScheduledTally))]
[Bifrost.Conventions.LockWaitTimingControl]
internal static partial class ScheduledFlows
{
    internal static R.Pool Work { get; } = new("work");

    internal static R.Job<int, int> Add { get; } = new("add", 1)
    {
        InputSchema = "tally.value",
        ResultSchema = "tally.value",
        Pool = Work,
        HandlerKey = "tally.add",
    };

    internal static R.Schedule<int> Nightly { get; } = new("nightly", 1)
    {
        Target = new R.WorkflowTarget<ScheduledTally, int>(),
        Cadence = CadenceDefinition.Every(TimeSpan.FromDays(1)),
        Input = Seed,
    };

    internal static R.Schedule<int> Hourly { get; } = new("hourly", 1)
    {
        Target = Add,
        Cadence = CadenceDefinition.Every(TimeSpan.FromHours(1)),
        Input = Direct,
    };

    [R.Binding("tally.seed")]
    internal static int Seed(ScheduleOccurrence occurrence) => 40;

    [R.Binding("tally.direct")]
    internal static int Direct(ScheduleOccurrence occurrence) => 7;
}

[Workflow("tally", 1, "tally.value")]
internal sealed class ScheduledTally : R.WorkflowDefinition<int>
{
    public override void Define(R.WorkflowRoute<int> flow) => flow.StartWith(Step).FinishWith(Done);

    [R.Node("step")]
    public R.Dispatch<int, int, int> Step { get; } = new()
    {
        Job = ScheduledFlows.Add,
        Request = Request,
        AdmissionDeadline = AdmitBy,
        OnSuccess = Apply,
    };

    [R.Node("done")]
    public R.End<int> Done { get; } = new();

    [R.Binding("tally.request")]
    internal static int Request(int state) => state;

    [R.Binding("tally.deadline")]
    internal static DateTimeOffset AdmitBy(int state) => DateTimeOffset.MaxValue;

    [R.Binding("tally.apply")]
    internal static int Apply(int state, int result) => result;
}

[JsonSerializable(typeof(int))]
internal sealed partial class TallyJson : JsonSerializerContext;

public sealed partial class ScheduleJournalTests
{
    [Test]
    public async Task GeneratedLocalBindingsStartOneWorkflowRunPerOccurrence()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        var ct = timeout.Token;
        var compiled = ScheduledFlows.CompiledService;
        var calls = new ConcurrentQueue<(int Input, string Tenant)>();
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddBifrost(compiled, TallyJson.Default.Options)
            .UseLocalExecution()
            .Bind(ScheduledFlows.Jobs.AddV1, (_, input, context, _) =>
            {
                calls.Enqueue((input, context.Tenant));
                return ValueTask.FromResult(input + 2);
            });
        builder.Services.AddSingleton(provider => new LocalWorkflowRunner(compiled,
            new ScheduledFlowsContinuationBindings(TallyJson.Default.Options), provider.GetRequiredService<LocalDispatcher>(),
            new LocalWorkflowJobs().Bind(ScheduledFlows.Add.ToTypedJob(), TallyJson.Default.Int32, TallyJson.Default.Int32)));
        using var host = builder.Build();
        await host.StartAsync(ct);
        try
        {
            var journal = host.Services.GetRequiredService<IWorkflowScheduleJournal>();
            var operations = host.Services.GetRequiredService<IWorkflowScheduleOperations>();
            var history = host.Services.GetRequiredService<IWorkflowScheduleHistory>();
            var delivery = host.Services.GetRequiredService<LocalScheduleDelivery>();
            var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
            var nightly = new ScheduleScope("scheduled-flows", "tenant-a", "nightly");
            var hourly = nightly with { Key = "hourly" };
            await RegisterAsync(journal, nightly, now);
            await RegisterAsync(journal, hourly, now);

            var first = await operations.TriggerAsync(nightly, new(1, 0), "run-1", now, ct);
            await Assert.That(first.Outcome).IsEqualTo(ManualScheduleOutcome.Accepted);
            await Assert.That((await operations.TriggerAsync(nightly, new(1, 0), "run-1", now, ct)).Outcome).IsEqualTo(ManualScheduleOutcome.Duplicate);
            await Assert.That((await operations.TriggerAsync(hourly, new(1, 0), "job-1", now, ct)).Outcome).IsEqualTo(ManualScheduleOutcome.Accepted);

            for (int pass = 0; pass < 100 && calls.Count < 2; pass++)
            {
                await delivery.RunDueAsync(8, ct);
                await Task.Delay(20, ct);
            }

            await Assert.That(calls.Order().SequenceEqual([(7, "tenant-a"), (40, "tenant-a")])).IsTrue();
            var runs = await history.ReadHistoryAsync(nightly, cancellationToken: ct);
            await Assert.That(runs.Occurrences.Single().Occurrence.Id).IsEqualTo(first.OccurrenceId);
            await Assert.That(runs.Occurrences.Single().Status).IsEqualTo(WorkflowOccurrenceStatus.Delivered);
            await Assert.That((await history.ReadHistoryAsync(hourly, cancellationToken: ct)).Occurrences.Single().Status)
                .IsEqualTo(WorkflowOccurrenceStatus.Delivered);

            await delivery.RunDueAsync(8, ct);
            await Task.Delay(100, ct);
            await Assert.That(calls.Count).IsEqualTo(2);
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }

        async Task RegisterAsync(IWorkflowScheduleJournal journal, ScheduleScope scope, DateTimeOffset now)
        {
            var definition = compiled.Dispatcher.Schedules.Single(schedule => schedule.Key == scope.Key);
            await Assert.That(await journal.RegisterAsync(new WorkflowSchedule(scope, definition, compiled.Digest, now.AddDays(1),
                TimeSpan.Zero, TimeSpan.FromMinutes(5)), ct)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        }
    }

    [Test]
    public async Task WorkflowScheduleWithoutARunnerFailsAtStart()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddBifrost(ScheduledFlows.CompiledService, TallyJson.Default.Options)
            .UseLocalExecution()
            .Bind(ScheduledFlows.Jobs.AddV1, (_, input, _, _) => ValueTask.FromResult(input));
        using var host = builder.Build();
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            Task.FromResult(host.Services.GetRequiredService<LocalScheduleDelivery>()));
        await Assert.That(failure!.Message).Contains("LocalWorkflowRunner");
    }

    [Test]
    public async Task HandBuiltManifestWithSchedulesStillNeedsBindings()
    {
        var builder = Service.Create("unbound-schedules");
        var schema = new Schema<int>("unbound.value");
        var job = builder.Job("work", 1, schema, schema).In(builder.Pool("pool")).Handler("unbound.work");
        builder.Schedule("tick", 1, job, CadenceDefinition.Every(TimeSpan.FromHours(1))).Input("unbound.tick", UnboundTick);
        var compiled = ServiceCompiler.Compile(builder.Build()).Service!;
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(TypedJob<int, int>.From(job), "unbound.work", static (_, input, _) => ValueTask.FromResult(input)).Build();
        var failure = await Assert.ThrowsAsync<NotSupportedException>(() => Task.FromResult(new LocalDispatcher(compiled.Dispatcher, worker,
            compiled.Digest, new Dictionary<string, LocalPoolLimits> { ["pool"] = new() { Pending = 1, PendingPerTenant = 1, Concurrency = 1 } }, null, null, null, [])));
        await Assert.That(failure!.Message).Contains("bindings");
    }

    private static int UnboundTick(ScheduleOccurrence occurrence) => 1;
}
