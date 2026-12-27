using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RelaxedScheduleUsesTheSharedReservationAndPreservesItsOccurrenceAfterReplacement(bool keyed)
    {
        await using var source = DataSource();
        var allocator = new PostgresAllocator();
        var journal = new PostgresWorkflowScheduleJournal(source, allocator);
        await journal.InitializeAsync();

        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        string service = $"relaxed-{Guid.NewGuid():N}";
        string tenant = $"tenant-{Guid.NewGuid():N}";
        var definition = Service.Create(service);
        var schema = new Schema<string>("scheduled-text");
        var pool = definition.Pool("reports").OrderBy(PoolOrdering.TenantRotationRelaxedPriority);
        if (keyed)
        {
            pool.FairnessKey("schedule.group", schema, ReadKey);
        }

        var job = definition.Job("deliver", 1, schema, schema).In(pool).Handler("schedule.deliver");
        definition.Schedule("first", 1, job, CadenceDefinition.Once(now)).Input("schedule.input", Input);
        definition.Schedule("next", 1, job, CadenceDefinition.Once(now)).Input("schedule.input", Input);
        var compiled = ServiceCompiler.Compile(definition.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var route = new DurableJobRoute(compiled.Digest, job.Key, service, new()
        {
            Pool = 1,
            PerTenant = 1,
            RelaxedPriority = new(4),
            FairnessKey = keyed ? new() { Pending = 1, Concurrency = 1 } : null,
        });
        var bindings = new PostgresScheduleBindings(compiled.Dispatcher, compiled.Digest,
            [ScheduleProjection.Create("schedule.input", schema, ScheduleFairnessJson.Default.String, Input)], [route],
            keyed ? [DurableFairnessBinding.Create(compiled.Digest, pool.Key, "schedule.group", schema, ScheduleFairnessJson.Default.String, ReadKey)] : []);

        var first = await Start("first");
        var admitted = await bindings.DeliverAsync(journal, first, now, Lease);
        await Assert.That(admitted?.Status).IsEqualTo(AdmissionStatus.Accepted);

        var next = await Start("next");
        var deferred = await bindings.DeliverAsync(journal, next, now, Lease);
        await Assert.That(deferred?.Status).IsEqualTo(AdmissionStatus.Full);
        await Assert.That(await Pending()).IsEqualTo(1L);
        await Assert.That(await ReadScalarAsync(source, "SELECT relaxed_stripes FROM bifrost_allocation.pool WHERE pool = $1", route.Pool))
            .IsEqualTo(16);

        var restarted = new PostgresWorkflowScheduleJournal(source, new PostgresAllocator());
        var retry = (await restarted.ClaimCompatibleAsync(service, [compiled.Digest], now + Lease, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(retry.Occurrence.Id).IsEqualTo(next.Occurrence.Id);
        await Assert.That(retry.Token).IsNotEqualTo(next.Token);
        var spec = Spec("next");
        await Assert.That(await restarted.RegisterAsync(spec with { Definition = spec.Definition with { Generation = 2 } }))
            .IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That(await Pending()).IsEqualTo(0L);
        await Assert.That(await bindings.DeliverAsync(restarted, retry, now + Lease, Lease)).IsNull();
        await Assert.That(((await restarted.ReadOccurrenceAsync(next.Occurrence.Scope, next.Occurrence.Id)) ?? throw new InvalidOperationException("Expected non-null value.")).Status)
            .IsEqualTo(WorkflowOccurrenceStatus.Superseded);

        WorkflowSchedule Spec(string name) => new(new(service, tenant, name),
            compiled.Dispatcher.Schedules.Single(schedule => schedule.Key == name), compiled.Digest,
            now.AddMinutes(-1), TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5));

        async Task<ScheduleDeliveryClaim> Start(string name)
        {
            await Assert.That(await journal.RegisterAsync(Spec(name))).IsEqualTo(ScheduleRegistrationOutcome.Registered);
            var wake = (await journal.ReadDueAsync(service, now, 1)).Single();
            await Assert.That(await journal.ReconcileAsync(wake, now)).IsEqualTo(1);
            return (await journal.ClaimCompatibleAsync(service, [compiled.Digest], now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
        }

        Task<object?> Pending() => ReadScalarAsync(source, "SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1", route.Pool);

        static string ReadKey(string schedule) => schedule;

        static string Input(ScheduleOccurrence occurrence) => occurrence.Schedule;
    }
}
