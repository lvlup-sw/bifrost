using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

// A rollback across a schedule generation: the older graph takes over a newer calendar that it can deliver, keeps the
// stored generation and cadence, and roll-forward takes it back. A calendar the older graph cannot deliver stays Superseded.
public sealed partial class ScheduleJournalTests
{
    /// <summary>An older graph with the same target and input rebinds a higher stored generation, and roll-forward rebinds it back.</summary>
    /// <param name="postgres">Whether the test runs on the PostgreSQL journal.</param>
    /// <returns>A task that completes after the roll-forward.</returns>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AnOlderGraphRebindsAHigherGenerationItCanDeliverAndRollForwardTakesItBack(bool postgres)
    {
        await using var source = DataSource();
        var journal = await JournalAsync(source, postgres, new WorkflowScheduleLimits());
        var now = DateTimeOffset.UtcNow;
        var service = $"rollback-{Guid.NewGuid():N}";
        var tenant = $"tenant-{Guid.NewGuid():N}";
        var scope = new ScheduleScope(service, tenant, "report");
        var newer = CompileRollbackService(service, generation: 2, jobVersion: 1, TimeSpan.FromMinutes(1));
        var older = CompileRollbackService(service, generation: 1, jobVersion: 1, TimeSpan.FromMinutes(2));
        await Assert.That(older.Digest).IsNotEqualTo(newer.Digest);

        await Assert.That((await InstallAsync(journal, newer.Dispatcher, newer.Digest, service, tenant, now.AddSeconds(-90))).Single().Outcome)
            .IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That((await InstallAsync(journal, older.Dispatcher, older.Digest, service, tenant, now)).Single().Outcome)
            .IsEqualTo(ScheduleRegistrationOutcome.Rebound);
        var rolledBack = (await journal.ReadScheduleAsync(scope))!;
        await Assert.That(rolledBack.Schedule.GraphDigest).IsEqualTo(older.Digest);
        await Assert.That(rolledBack.Schedule.Definition.Generation).IsEqualTo(2L);
        await Assert.That(rolledBack.Schedule.Definition.Cadence).IsEqualTo(newer.Dispatcher.Schedules.Single().Cadence);

        await Assert.That(await journal.ReconcileAsync(rolledBack.Wake!, now)).IsGreaterThanOrEqualTo(1);
        var claim = postgres
            ? await ((PostgresWorkflowScheduleJournal)journal.Raw).ClaimCompatibleAsync(service, [older.Digest], now, Lease)
            : await journal.ClaimAsync(service, now, Lease);
        await Assert.That(claim).IsNotNull();
        await Assert.That(claim!.Occurrence.GraphDigest).IsEqualTo(older.Digest);
        await Assert.That(claim.Occurrence.Generation).IsEqualTo(2L);
        await Assert.That(RollbackPostgresBindings(older).Resolve(claim.Occurrence)).IsNotNull();
        var local = CompileRollback(service, generation: 1, jobVersion: 1, TimeSpan.FromMinutes(2));
        await Assert.That(local.Compiled.Digest).IsEqualTo(older.Digest);
        var localBindings = new LocalScheduleBindings(local.Compiled.Dispatcher,
            [LocalScheduleBinding.Create("report", "rollback.request", local.Job, ProjectRollback)]);
        await Assert.That(localBindings.Resolve(claim.Occurrence)).IsNotNull();
        var otherJob = claim.Occurrence with { Job = new(claim.Occurrence.Job.Name, claim.Occurrence.Job.Version + 1) };
        var otherInput = claim.Occurrence with { Input = claim.Occurrence.Input with { Id = "rollback.other" } };
        await Assert.That(RollbackPostgresBindings(older).Resolve(otherJob)).IsNull();
        await Assert.That(RollbackPostgresBindings(older).Resolve(otherInput)).IsNull();
        await Assert.That(localBindings.Resolve(otherJob)).IsNull();
        await Assert.That(localBindings.Resolve(otherInput)).IsNull();

        await Assert.That((await InstallAsync(journal, newer.Dispatcher, newer.Digest, service, tenant, now)).Single().Outcome)
            .IsEqualTo(ScheduleRegistrationOutcome.Rebound);
        await Assert.That((await journal.ReadScheduleAsync(scope))!.Schedule.GraphDigest).IsEqualTo(newer.Digest);
    }

    /// <summary>An older graph whose schedule targets another job version leaves the higher generation alone.</summary>
    /// <param name="postgres">Whether the test runs on the PostgreSQL journal.</param>
    /// <returns>A task that completes after the refused install.</returns>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AnOlderGraphWithAnotherTargetLeavesAHigherGenerationSuperseded(bool postgres)
    {
        await using var source = DataSource();
        var journal = await JournalAsync(source, postgres, new WorkflowScheduleLimits());
        var now = DateTimeOffset.UtcNow;
        var service = $"rollback-{Guid.NewGuid():N}";
        var tenant = $"tenant-{Guid.NewGuid():N}";
        var newer = CompileRollbackService(service, generation: 2, jobVersion: 2, TimeSpan.FromMinutes(1));
        var older = CompileRollbackService(service, generation: 1, jobVersion: 1, TimeSpan.FromMinutes(1));

        await InstallAsync(journal, newer.Dispatcher, newer.Digest, service, tenant, now);
        var before = (await journal.ReadScheduleAsync(new(service, tenant, "report")))!;
        await Assert.That((await InstallAsync(journal, older.Dispatcher, older.Digest, service, tenant, now)).Single().Outcome)
            .IsEqualTo(ScheduleRegistrationOutcome.Superseded);
        var after = (await journal.ReadScheduleAsync(new(service, tenant, "report")))!;
        await Assert.That(after.Schedule.GraphDigest).IsEqualTo(newer.Digest);
        await Assert.That(after.Schedule.Definition.Job).IsEqualTo(before.Schedule.Definition.Job);
        await Assert.That(after.Revision).IsEqualTo(before.Revision);
    }

    /// <summary>A rollback host whose minimum interval is above the stored cadence leaves the newer calendar Superseded.</summary>
    /// <returns>A task that completes after the refused rebind.</returns>
    [Test]
    public async Task AnOlderGraphOnAStricterHostLeavesAFasterHigherGenerationSuperseded()
    {
        await using var source = DataSource();
        var loose = await JournalAsync(source, true, new WorkflowScheduleLimits());
        var strict = await JournalAsync(source, true, new WorkflowScheduleLimits { MinimumInterval = TimeSpan.FromMinutes(1) });
        var now = DateTimeOffset.UtcNow;
        var service = $"rollback-{Guid.NewGuid():N}";
        var tenant = $"tenant-{Guid.NewGuid():N}";
        var newer = CompileRollbackService(service, generation: 2, jobVersion: 1, TimeSpan.FromSeconds(30));
        var older = CompileRollbackService(service, generation: 1, jobVersion: 1, TimeSpan.FromMinutes(1));

        await Assert.That((await InstallAsync(loose, newer.Dispatcher, newer.Digest, service, tenant, now)).Single().Outcome)
            .IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That((await InstallAsync(strict, older.Dispatcher, older.Digest, service, tenant, now)).Single().Outcome)
            .IsEqualTo(ScheduleRegistrationOutcome.Superseded);
        var kept = (await loose.ReadScheduleAsync(new(service, tenant, "report")))!;
        await Assert.That(kept.Schedule.GraphDigest).IsEqualTo(newer.Digest);
    }

    private static CompiledService CompileRollbackService(string serviceKey, long generation, int jobVersion, TimeSpan every) =>
        CompileRollback(serviceKey, generation, jobVersion, every).Compiled;

    private static (CompiledService Compiled, TypedJob<string, string> Job) CompileRollback(
        string serviceKey, long generation, int jobVersion, TimeSpan every)
    {
        var service = Service.Create(serviceKey);
        var schema = new Schema<string>("rollback.input");
        var job = service.Job("report", jobVersion, schema, schema).In(service.Pool("rollback")).Handler("rollback.worker");
        service.Schedule("report", generation, job, CadenceDefinition.Every(every)).Input("rollback.request", ProjectRollback);
        return (ServiceCompiler.Compile(service.Build()).Service!, TypedJob<string, string>.From(job));
    }

    private static PostgresScheduleBindings RollbackPostgresBindings(CompiledService compiled) =>
        new(compiled.Dispatcher, compiled.Digest,
            [ScheduleProjection.Create("rollback.request", new Schema<string>("rollback.input"), RollbackJson.Default.String, ProjectRollback)],
            [new DurableJobRoute(compiled.Digest, compiled.Worker.Jobs.Single().Key, "rollback", new AllocationLimits { Pool = 1, PerTenant = 1 })]);

    private static string ProjectRollback(ScheduleOccurrence occurrence) => occurrence.Schedule;
}

public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// After a rollback across a schedule generation, the older graph delivers the newer calendar's occurrence to its own target.
    /// The visit runs on the older graph and keeps the calendar's higher generation in its dispatch address.
    /// </summary>
    /// <returns>A task that completes after the delivery.</returns>
    [Test]
    public async Task AnOlderGraphDeliversARolledBackCalendarToItsOwnTarget()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        var serviceKey = "rollback-" + Guid.NewGuid().ToString("N");
        var newer = CompileRollbackDelivery(serviceKey, generation: 2, TimeSpan.FromHours(1));
        var older = CompileRollbackDelivery(serviceKey, generation: 1, TimeSpan.FromHours(24));
        await Assert.That(older.Digest).IsNotEqualTo(newer.Digest);
        var job = older.Worker.Jobs.Single();
        var key = new JobKeyV1(serviceKey, job.Key.Name, job.Key.Version);
        var providerSchema = "p" + Guid.NewGuid().ToString("N");
        var pool = "rollback-" + Guid.NewGuid().ToString("N");
        var limits = new AllocationLimits { Pool = 2, PerTenant = 2 };
        var bindings = RebindBindings(older, pool, limits);
        var tenant = "rollback-" + Guid.NewGuid().ToString("N");
        var schedule = new ScheduleScope(serviceKey, tenant, "invoice");

        await using var fixture = await Fixture.StartAsync(service: older, providerSchema: providerSchema, physicalPool: pool,
            allocationLimits: limits, configureProducer: RebindProducer(older, bindings, key));
        await using var scope = fixture.OpenEffectScope();
        var journal = scope.ServiceProvider.GetRequiredService<PostgresWorkflowScheduleJournal>();
        await journal.InitializeAsync(ct);
        var anchor = DateTimeOffset.UtcNow;
        CatalogScheduleInstallation Install(CompiledService compiled) => new()
        {
            Dispatcher = compiled.Dispatcher, GraphDigest = compiled.Digest, Service = serviceKey, Tenant = tenant, Anchor = anchor,
        };
        await Assert.That((await journal.InstallCatalogSchedulesAsync(Install(newer), ct)).Single().Outcome)
            .IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That((await journal.InstallCatalogSchedulesAsync(Install(older), ct)).Single().Outcome)
            .IsEqualTo(ScheduleRegistrationOutcome.Rebound);

        var state = (await journal.ReadScheduleAsync(schedule, ct))!;
        await Assert.That(state.Schedule.Definition.Generation).IsEqualTo(2L);
        var trigger = await journal.TriggerAsync(schedule, new(2, state.Revision), "after-rollback", DateTimeOffset.UtcNow, ct);
        var claim = (await journal.ClaimCompatibleAsync(serviceKey, [older.Digest], DateTimeOffset.UtcNow, TimeSpan.FromMinutes(1), ct))!;
        await Assert.That(claim).IsNotNull();
        await Assert.That(claim.Occurrence.Id).IsEqualTo(trigger.OccurrenceId);
        await Assert.That(claim.Occurrence.Generation).IsEqualTo(2L);

        var admitted = await bindings.DeliverAsync(journal, claim, DateTimeOffset.UtcNow, TimeSpan.FromMilliseconds(1), ct);
        await Assert.That(admitted?.Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That((await journal.ReadOccurrenceAsync(schedule, trigger.OccurrenceId!, ct))!.Status)
            .IsEqualTo(WorkflowOccurrenceStatus.Delivered);
        var visit = (await fixture.ReadVisitAsync(OccurrenceInvocation(trigger.OccurrenceId!)))!;
        await Assert.That(visit.Visit.Intent.Run.GraphDigest).IsEqualTo(older.Digest);
        await Assert.That(visit.Visit.Intent.Address.Generation).IsEqualTo(2L);
    }

    /// <summary>Compiles one schedule generation of the same job and input, with its own cadence.</summary>
    private static CompiledService CompileRollbackDelivery(string serviceKey, long generation, TimeSpan every)
    {
        var service = Service.Create(serviceKey);
        var schema = new Schema<int>(Schema);
        var declaration = service.Job("execute", 1, schema, schema).In(service.Pool("logical")).Handler("durable.execute");
        service.Schedule("invoice", generation, declaration, CadenceDefinition.Every(every)).Input("daily.input", ProjectInvoice);
        return ServiceCompiler.Compile(service.Build()).Service!;
    }
}

[System.Text.Json.Serialization.JsonSerializable(typeof(string))]
internal sealed partial class RollbackJson : System.Text.Json.Serialization.JsonSerializerContext;
