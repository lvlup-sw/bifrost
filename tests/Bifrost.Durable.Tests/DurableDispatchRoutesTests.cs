using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Tests;

public sealed class DurableDispatchRoutesTests
{
    [Test]
    [Arguments(0)]
    [Arguments(30)]
    [Arguments(60)]
    public async Task WorkflowAndScheduleAcceptRoutesThatMeetTheVersionedJobMinimum(int retentionSeconds)
    {
        var service = Compile(TimeSpan.FromSeconds(30));
        var route = Route(service, retentionSeconds == 0 ? null : TimeSpan.FromSeconds(retentionSeconds));

        var workflow = new DurableDispatchRoutes([service.Dispatcher], [route]);
        var scheduled = Scheduled(service, route);

        await Assert.That(workflow).IsNotNull();
        await Assert.That(scheduled.GraphDigest).IsEqualTo(service.Digest);
    }

    [Test]
    [Arguments(10_000_000L, 9_999_990L)]
    [Arguments(11L, 11L)]
    public async Task WorkflowAndScheduleRejectRoutesWithLessStoredRetention(long minimumTicks, long configuredTicks)
    {
        var service = Compile(TimeSpan.FromTicks(minimumTicks));
        var route = Route(service, TimeSpan.FromTicks(configuredTicks));

        var workflow = Assert.Throws<ArgumentException>(() => new DurableDispatchRoutes([service.Dispatcher], [route]));
        var scheduled = Assert.Throws<ArgumentException>(() => Scheduled(service, route));

        await Assert.That(workflow!.Message).Contains("must meet the compiled job minimum");
        await Assert.That(scheduled!.Message).IsEqualTo(workflow.Message);
    }

    [Test]
    public async Task WorkflowRejectsTenantClassWatermarksThatDecreaseAtRegistration()
    {
        var service = Compile(TimeSpan.FromSeconds(30));
        var route = Route(service, TimeSpan.FromSeconds(30)) with
        {
            Pending = new WorkflowPendingLimits { Pool = 64, PerTenant = 16, TenantClassWatermarks = new() { Batch = 0.9, Default = 0.5 } },
        };

        await Assert.That(() => new DurableDispatchRoutes([service.Dispatcher], [route])).Throws<ArgumentException>();
    }

    [Test]
    public async Task WorkflowRejectsRouteClassWatermarksThatDecreaseAtRegistration()
    {
        var service = Compile(TimeSpan.FromSeconds(30));
        var route = Route(service, TimeSpan.FromSeconds(30)) with
        {
            Pending = new WorkflowPendingLimits { Pool = 64, PerTenant = 16, ClassWatermarks = new() { Batch = 0.9, Default = 0.5 } },
        };

        await Assert.That(() => new DurableDispatchRoutes([service.Dispatcher], [route])).Throws<ArgumentException>();
    }

    [Test]
    public async Task WorkflowRejectsAnUnknownGraphOrJobVersion()
    {
        var service = Compile(TimeSpan.FromSeconds(30));
        var route = Route(service, TimeSpan.FromSeconds(30));

        var graph = Assert.Throws<ArgumentException>(() => new DurableDispatchRoutes([service.Dispatcher],
            [route with { GraphDigest = new('f', 64) }]));
        var job = Assert.Throws<ArgumentException>(() => new DurableDispatchRoutes([service.Dispatcher],
            [route with { Job = new VersionedKey(route.Job.Name, route.Job.Version + 1) }]));

        await Assert.That(graph!.Message).Contains("versioned job from a registered dispatcher manifest");
        await Assert.That(job!.Message).IsEqualTo(graph.Message);
    }

    [Test]
    public async Task DurableRoutesRequireTheExactFairnessProjectionAndLimitsForKeyedJobs()
    {
        var service = Service.Create("mixed-dispatch");
        var input = new Schema<string>("job.input");
        var keyedPool = service.Pool("keyed").FairnessKey("arbitrary.key", input, FairnessKey);
        var ordinaryPool = service.Pool("ordinary");
        var keyed = service.Job("keyed", 1, input, input).In(keyedPool).Handler("keyed.worker");
        var ordinary = service.Job("ordinary", 1, input, input).In(ordinaryPool).Handler("ordinary.worker");
        var graph = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var ordinaryRoutes = new DurableDispatchRoutes([graph.Dispatcher], [new(graph.Digest, ordinary.Key, "ordinary", new() { Pool = 1, PerTenant = 1 })]);
        var route = new DurableJobRoute(graph.Digest, keyed.Key, "keyed", new() { Pool = 1, PerTenant = 1, FairnessKey = new() { Pending = 1, Concurrency = 1 } });
        var codec = (JsonTypeInfo<string>)JsonSerializerOptions.Default.GetTypeInfo(typeof(string));
        var projection = DurableFairnessBinding.Create(graph.Digest, "keyed", "arbitrary.key", input, codec, FairnessKey);
        var wrongBinding = DurableFairnessBinding.Create(graph.Digest, "keyed", "wrong.key", input, codec, FairnessKey);
        var missing = Assert.Throws<ArgumentException>(() => new DurableDispatchRoutes([graph.Dispatcher], [route]));
        var mismatch = Assert.Throws<ArgumentException>(() => new DurableDispatchRoutes([graph.Dispatcher], [route], [wrongBinding]));
        var mixed = Assert.Throws<ArgumentException>(() => new DurableDispatchRoutes([graph.Dispatcher],
            [route, new(graph.Digest, ordinary.Key, route.Pool, new() { Pool = 1, PerTenant = 1 })], [projection]));
        var matching = new DurableDispatchRoutes([graph.Dispatcher], [route], [projection]);

        await Assert.That(ordinaryRoutes).IsNotNull();
        await Assert.That(matching).IsNotNull();
        await Assert.That(missing!.Message).Contains("requires its compiled projection");
        await Assert.That(mismatch!.Message).Contains("requires its exact compiled input");
        await Assert.That(mixed!.Message).Contains("same physical pool must agree");
    }

    [Test]
    public async Task DurableWorkflowAndScheduleRequireMatchingRelaxedPriorityTopology()
    {
        var compiled = Compile(TimeSpan.FromSeconds(30), PoolOrdering.TenantRotationRelaxedPriority);
        var missing = Route(compiled, null);
        var configured = missing with { Limits = missing.Limits with { RelaxedPriority = new(3, 16) } };
        var ordinary = Compile(TimeSpan.FromSeconds(30));
        var unexpected = Route(ordinary, null) with { Limits = configured.Limits };

        var workflowError = Assert.Throws<ArgumentException>(() => new DurableDispatchRoutes([compiled.Dispatcher], [missing]));
        var scheduleError = Assert.Throws<ArgumentException>(() => Scheduled(compiled, missing));
        var ordinaryError = Assert.Throws<ArgumentException>(() => Scheduled(ordinary, unexpected));
        var mixed = Assert.Throws<ArgumentException>(() =>
            new DurableDispatchRoutes([compiled.Dispatcher, ordinary.Dispatcher], [configured, Route(ordinary, null)]));
        var workflow = new DurableDispatchRoutes([compiled.Dispatcher], [configured]);
        var schedule = Scheduled(compiled, configured);

        await Assert.That(workflowError!.Message).Contains("requires its deployment-wide stripe topology");
        await Assert.That(scheduleError!.Message).IsEqualTo(workflowError.Message);
        await Assert.That(ordinaryError!.Message).IsEqualTo(workflowError.Message);
        await Assert.That(mixed!.Message).Contains("same physical pool");
        await Assert.That((workflow.GetRelaxedTopology(configured.Pool) ?? throw new InvalidOperationException("Expected non-null value.")).StripeCount).IsEqualTo(16);
        await Assert.That(schedule.GraphDigest).IsEqualTo(compiled.Digest);
    }

    [Test]
    public async Task GlobalVirtualPriorityMustBeExplicitInBothManifestAndAllocator()
    {
        var fifo = Compile(TimeSpan.FromSeconds(1), PoolOrdering.FirstInFirstOut);
        var fifoRoute = Route(fifo, TimeSpan.FromSeconds(1));
        Assert.Throws<ArgumentException>(() => new DurableDispatchRoutes([fifo.Dispatcher], [fifoRoute]));
        var ordered = fifoRoute with { Limits = fifoRoute.Limits with { FirstInFirstOut = true } };
        await Assert.That(Scheduled(fifo, ordered).GraphDigest).IsEqualTo(fifo.Digest);
        Assert.Throws<ArgumentException>(() => new DurableDispatchRoutes([fifo.Dispatcher], [ordered with { Priority = 2 }]));

        var global = Compile(TimeSpan.FromSeconds(1), PoolOrdering.PoolWidePriority);
        var fair = Compile(TimeSpan.FromSeconds(1));
        var globalRoute = Route(global, TimeSpan.FromSeconds(1));
        var fairRoute = Route(fair, TimeSpan.FromSeconds(1));
        var configured = globalRoute with { Limits = globalRoute.Limits with { VirtualPriority = new(TimeSpan.FromSeconds(1), TimeSpan.Zero, true) } };

        await Assert.That(new DurableDispatchRoutes([global.Dispatcher], [configured])).IsNotNull();
        await Assert.That(Scheduled(global, configured).GraphDigest).IsEqualTo(global.Digest);
        Assert.Throws<ArgumentException>(() => new DurableDispatchRoutes([global.Dispatcher], [globalRoute]));
        Assert.Throws<ArgumentException>(() => new DurableDispatchRoutes([global.Dispatcher], [configured with { Priority = 1 }]));
        Assert.Throws<ArgumentException>(() => new DurableDispatchRoutes([fair.Dispatcher], [fairRoute with { Limits = configured.Limits }]));
    }

    private static CompiledService Compile(TimeSpan minimum, PoolOrdering ordering = PoolOrdering.TenantRotation)
    {
        var service = Service.Create("retention-test");
        var payload = new Schema<string>("retention.payload");
        var pool = service.Pool("reports").OrderBy(ordering);
        var job = service.Job("report", 1, payload, payload).In(pool).KeepReceiptsFor(minimum).Handler("report.worker");
        service.Schedule("daily", 1, job, CadenceDefinition.Once(DateTimeOffset.UnixEpoch)).Input("report.request", Project);
        return ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
    }

    private static DurableJobRoute Route(CompiledService service, TimeSpan? retention) =>
        new(service.Digest, service.Dispatcher.Jobs.Single().Key, "deployment-pool", new() { Pool = 1, PerTenant = 1, ReceiptRetention = retention });

    private static PostgresScheduleBindings Scheduled(CompiledService service, DurableJobRoute route) =>
        new(service.Dispatcher, service.Digest,
            [ScheduleProjection.Create("report.request", new Schema<string>("retention.payload"),
                (JsonTypeInfo<string>)JsonSerializerOptions.Default.GetTypeInfo(typeof(string)), Project)],
            [route]);

    private static string Project(ScheduleOccurrence occurrence) => occurrence.Schedule;

    private static string FairnessKey(string input) => input;
}
