using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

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

[System.Text.Json.Serialization.JsonSerializable(typeof(string))]
internal sealed partial class RollbackJson : System.Text.Json.Serialization.JsonSerializerContext;
