using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>Only the installed binding with a live claim may project a new job input or reject it on failure.</summary>
    /// <returns>A task that completes after checking the stored occurrence and the absence of a visit.</returns>
    [Test]
    public async Task OnlyTheInstalledScheduleBindingCanRejectAFailedJobInput()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        string service = "projection-" + Guid.NewGuid().ToString("N");
        var compiled = CompileRebindService(service, attempts: 2);
        var job = compiled.Worker.Jobs.Single().Key;
        var key = new JobKeyV1(service, job.Name, job.Version);
        var limits = new AllocationLimits { Pool = 2, PerTenant = 2 };
        int calls = 0;
        int Fail(ScheduleOccurrence occurrence)
        {
            calls++;
            throw new InvalidOperationException(occurrence.Schedule);
        }

        var installed = RebindBindings(compiled, service, limits, Fail);
        var foreign = RebindBindings(compiled, service, limits, Fail);
        var schedule = new ScheduleScope(service, service, "invoice");
        await using var fixture = await Fixture.StartAsync(service: compiled, physicalPool: service,
            allocationLimits: limits, configureProducer: RebindProducer(compiled, installed, key));
        await using var scope = fixture.OpenEffectScope();
        var journal = scope.ServiceProvider.GetRequiredService<PostgresWorkflowScheduleJournal>();
        await journal.InitializeAsync(ct);
        var registration = new WorkflowSchedule(schedule, compiled.Dispatcher.Schedules.Single(), compiled.Digest, DateTimeOffset.UtcNow,
            TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5));
        await Assert.That(await journal.RegisterAsync(registration, ct)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        var trigger = await journal.TriggerAsync(schedule, new(1, 0), "manual", DateTimeOffset.UtcNow, ct);
        var claim = (await journal.ClaimCompatibleAsync(service, [compiled.Digest], DateTimeOffset.UtcNow, TimeSpan.FromMinutes(1), ct))!;
        await Assert.That(claim.Occurrence.Id).IsEqualTo(trigger.OccurrenceId);
        var delay = TimeSpan.FromSeconds(1);
        await Assert.That(await foreign.DeliverAsync(journal, claim, DateTimeOffset.UtcNow, delay, ct)).IsNull();
        await Assert.That(await installed.DeliverAsync(journal, claim with { Token = Guid.NewGuid() }, DateTimeOffset.UtcNow, delay, ct)).IsNull();
        await Assert.That(calls).IsEqualTo(0);
        await Assert.That(await installed.DeliverAsync(journal, claim, DateTimeOffset.UtcNow, delay, ct)).IsNull();
        await Assert.That(calls).IsEqualTo(1);
        var rejected = (await journal.ReadOccurrenceAsync(schedule, claim.Occurrence.Id, ct))!;
        await Assert.That(rejected.Status).IsEqualTo(WorkflowOccurrenceStatus.Rejected);
        await Assert.That(rejected.Reason).IsNotNull();
        await Assert.That(rejected.WorkId).IsNull();
        await Assert.That(await fixture.ReadVisitAsync(OccurrenceInvocation(claim.Occurrence.Id))).IsNull();
    }

    // A digest-only rebind never turns a deliverable occurrence into review. Delivery into a full pool saved a
    // never-issued visit under the old digest and left the occurrence pending; after the rebind and once capacity
    // exists, the next delivery issues the same occurrence under the new digest with its pinned payload.
    [Test]
    [Bifrost.Conventions.LockWaitTimingControl]
    public async Task ADeferredScheduledVisitIsDeliveredUnderTheReboundDigestOnceCapacityExists()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        var serviceKey = "rebind-" + Guid.NewGuid().ToString("N");
        var before = CompileRebindService(serviceKey, attempts: 2);
        var after = CompileRebindService(serviceKey, attempts: 3);
        await Assert.That(after.Digest).IsNotEqualTo(before.Digest);
        var job = before.Worker.Jobs.Single();
        var key = new JobKeyV1(serviceKey, job.Key.Name, job.Key.Version);
        var providerSchema = "p" + Guid.NewGuid().ToString("N");
        var pool = "rebind-" + Guid.NewGuid().ToString("N");
        var full = new AllocationLimits { Pool = 1, PerTenant = 1 };
        var wider = new AllocationLimits { Pool = 2, PerTenant = 2 };
        var beforeBindings = RebindBindings(before, pool, full);
        var afterBindings = RebindBindings(after, pool, wider, static _ => throw new InvalidOperationException("The saved visit already has its input."));
        var schedule = new ScheduleScope(serviceKey, "rebind-" + Guid.NewGuid().ToString("N"), "invoice");
        var retryDelay = TimeSpan.FromMilliseconds(1);
        var registration = new WorkflowSchedule(schedule, before.Dispatcher.Schedules.Single(), before.Digest, DateTimeOffset.UtcNow,
            TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5));
        string deferred;
        await using (var db = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!))
        {
            await new PostgresWorkflowScheduleJournal(db).InitializeAsync(ct);
        }

        await using (var first = await Fixture.StartAsync(service: before, providerSchema: providerSchema, physicalPool: pool,
            allocationLimits: full, configureProducer: RebindProducer(before, beforeBindings, key)))
        {
            await using var scope = first.OpenEffectScope();
            var journal = scope.ServiceProvider.GetRequiredService<PostgresWorkflowScheduleJournal>();
            await journal.InitializeAsync(ct);
            await Assert.That(await journal.RegisterAsync(registration, ct)).IsEqualTo(ScheduleRegistrationOutcome.Registered);

            var occupying = await TriggerAndDeliverAsync(journal, beforeBindings, "occupying");
            await Assert.That(occupying.Admission).IsEqualTo(AdmissionStatus.Accepted);
            var refused = await TriggerAndDeliverAsync(journal, beforeBindings, "deferred");
            await Assert.That(refused.Admission).IsEqualTo(AdmissionStatus.Full);
            deferred = refused.Occurrence;
            await Assert.That((await journal.ReadOccurrenceAsync(schedule, deferred, ct))!.Status).IsEqualTo(WorkflowOccurrenceStatus.Pending);
            await Assert.That((await first.ReadVisitAsync(OccurrenceInvocation(deferred)))!.Visit.Intent.Run.GraphDigest).IsEqualTo(before.Digest);
        }

        await using var second = await Fixture.StartAsync(service: after, providerSchema: providerSchema, physicalPool: pool,
            allocationLimits: wider, configureProducer: RebindProducer(after, afterBindings, key));
        await using var nextScope = second.OpenEffectScope();
        var rebound = nextScope.ServiceProvider.GetRequiredService<PostgresWorkflowScheduleJournal>();
        var moved = registration with { Definition = after.Dispatcher.Schedules.Single(), GraphDigest = after.Digest };
        await Assert.That(await rebound.RegisterAsync(moved, ct)).IsEqualTo(ScheduleRegistrationOutcome.Rebound);
        await Task.Delay(retryDelay * 10, ct);
        var claim = (await rebound.ClaimCompatibleAsync(serviceKey, [after.Digest], DateTimeOffset.UtcNow, TimeSpan.FromMinutes(1), ct))!;
        await Assert.That(claim).IsNotNull();
        await Assert.That(claim.Occurrence.Id).IsEqualTo(deferred);
        var admitted = await afterBindings.DeliverAsync(rebound, claim, DateTimeOffset.UtcNow, retryDelay, ct);
        await Assert.That(admitted?.Status).IsEqualTo(AdmissionStatus.Accepted);
        var settled = (await rebound.ReadOccurrenceAsync(schedule, deferred, ct))!;
        await Assert.That(settled.Status).IsEqualTo(WorkflowOccurrenceStatus.Delivered);
        var visit = (await second.ReadVisitAsync(OccurrenceInvocation(deferred)))!;
        await Assert.That(visit.Visit.Intent.Run.GraphDigest).IsEqualTo(after.Digest);
        await Assert.That(visit.Visit.Intent.OperationKey).IsEqualTo(deferred);
        await Assert.That(JsonSerializer.Deserialize<int>(visit.Visit.Intent.InputBytes.AsSpan())).IsEqualTo(ProjectInvoice(claim.Occurrence.Projection));

        async Task<(string Occurrence, AdmissionStatus? Admission)> TriggerAndDeliverAsync(PostgresWorkflowScheduleJournal journal,
            PostgresScheduleBindings bindings, string request)
        {
            var state = (await journal.ReadScheduleAsync(schedule, ct))!;
            var trigger = await journal.TriggerAsync(schedule, new(1, state.Revision), request, DateTimeOffset.UtcNow, ct);
            var delivery = (await journal.ClaimCompatibleAsync(serviceKey, [bindings.GraphDigest], DateTimeOffset.UtcNow, TimeSpan.FromMinutes(1), ct))!;
            await Assert.That(delivery.Occurrence.Id).IsEqualTo(trigger.OccurrenceId);
            return (trigger.OccurrenceId!, (await bindings.DeliverAsync(journal, delivery, DateTimeOffset.UtcNow, retryDelay, ct))?.Status);
        }
    }

    // Changing only the standalone retry moves the graph digest and leaves the schedule's fingerprint as it was.
    private static CompiledService CompileRebindService(string serviceKey, int attempts)
    {
        var service = Service.Create(serviceKey);
        var schema = new Schema<int>(Schema);
        var declaration = service.Job("execute", 1, schema, schema).In(service.Pool("logical")).Handler("durable.execute");
        declaration.RetryDurableStandaloneAttempts(attempts, TimeSpan.Zero);
        service.Schedule("invoice", 1, declaration, CadenceDefinition.Every(TimeSpan.FromHours(24))).Input("daily.input", ProjectInvoice);
        return ServiceCompiler.Compile(service.Build()).Service!;
    }

    // The scheduled route must equal the fixture's dispatch route for the same physical pool and limits.
    private static PostgresScheduleBindings RebindBindings(CompiledService compiled, string pool, AllocationLimits limits, Func<ScheduleOccurrence, int>? project = null) =>
        new(compiled.Dispatcher, compiled.Digest,
            [ScheduleProjection.Create("daily.input", new Schema<int>(Schema), FixtureFairnessJson.Default.Int32, project ?? ProjectInvoice)],
            [new DurableJobRoute(compiled.Digest, compiled.Worker.Jobs.Single().Key, pool, limits) { Pending = new() { Pool = 64, PerTenant = 16 } }]);

    // Registers the installed bindings without the polling host, so the test owns every claim.
    private static Action<IServiceCollection> RebindProducer(CompiledService compiled, PostgresScheduleBindings bindings, JobKeyV1 key) =>
        services =>
        {
            services.AddBifrostPostgresSchedules();
            services.AddSingleton<IReadOnlyDictionary<string, PostgresScheduleBindings>>(
                new Dictionary<string, PostgresScheduleBindings>(StringComparer.Ordinal) { [compiled.Digest] = bindings });
            services.AddSingleton<IJobStartPolicy>(new ProducerPolicy());
            services.AddSingleton(RemoteJobInput.Create(key, compiled.Worker.Jobs.Single().InputSchema, FixtureFairnessJson.Default.Int32));
            services.AddDurableJobStarts(compiled.JobsFor(ServiceRole.Worker));
        };

    private static Guid OccurrenceInvocation(string occurrenceId) => new(Convert.FromHexString(occurrenceId.AsSpan(0, 32)));
}
