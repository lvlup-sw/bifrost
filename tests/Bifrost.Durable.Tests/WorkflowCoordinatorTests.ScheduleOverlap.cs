using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    // Isolate calendar work. A parked owner only has its next tick. A terminal owner needs
    // immediate journal reconciliation, even before that tick and with no delivery pending.
    [Test]
    [Property("Consumer", "89")]
    public async Task SingletonSurvivesParking()
    {
        var service = Service.Create("park-" + Guid.NewGuid().ToString("N"));
        var number = new Schema<int>(Schema);
        var seed = new Schema<JsonElement>("nullable-seed");
        service.Job("execute", 1, number, number).In(service.Pool("logical")).Handler("durable.execute");
        var flow = service.Workflow("flow", 1, seed);
        flow.Signal("park", "release", number, "receive", ReceiveRelease, signaled: "done").End("done");
        service.Schedule("singleton", 1, flow, CadenceDefinition.CronExpression("* * * * *")).Input("seed", NullSeed);
        var compiler = ServiceCompiler.Compile(service.Build());
        var compiled = compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));
        var bindings = new PostgresScheduleBindings(compiled.Dispatcher, compiled.Digest,
            [ScheduleProjection.Create("seed", seed, NullSeedJson.Default.JsonElement, NullSeed)], []);
        await using var db = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        await new PostgresWorkflowScheduleJournal(db).InitializeAsync();
        var shared = "park" + Guid.NewGuid().ToString("N");
        Task<Fixture> HostAsync() => Fixture.StartAsync(providerSchema: shared, service: compiled, customBindings: (_, args, _) => args[1],
            configureProducer: services => services.AddBifrostPostgresSchedules());
        await using var fixture = await HostAsync();
        await using var peer = await HostAsync();
        await using var peerScope = peer.OpenEffectScope();
        await using var scope = fixture.OpenEffectScope();
        var journal = scope.ServiceProvider.GetRequiredService<PostgresWorkflowScheduleJournal>();
        var replica = peerScope.ServiceProvider.GetRequiredService<PostgresWorkflowScheduleJournal>();
        var calendar = new ScheduleScope(compiled.Dispatcher.Header.ServiceKey, "park-" + Guid.NewGuid().ToString("N"), "singleton");
        var now = DateTimeOffset.UtcNow;
        var spec = new WorkflowSchedule(calendar, compiled.Dispatcher.Schedules.Single(), compiled.Digest, now)
        { Overlap = ScheduleOverlapPolicy.SkipIfActive };
        await journal.RegisterAsync(spec);
        var wake = (await journal.ReadDueAsync(calendar.Service, now.AddMinutes(2), 1)).Single();
        now = wake.DueAt;
        var race = await Task.WhenAll(journal.ReconcileAsync(wake, now).AsTask(), replica.ReconcileAsync(wake, now).AsTask());
        await Assert.That(race.Sum()).IsEqualTo(1);
        var claim = (await journal.ClaimAsync(calendar.Service, now, TimeSpan.FromMinutes(2))) ?? throw new InvalidOperationException("Expected non-null value.");
        await bindings.DeliverAsync(journal, claim, now, TimeSpan.FromSeconds(1));
        var run = new WorkflowRunIdentity(calendar.Tenant, $"schedule-singleton-{claim.Occurrence.Id}", 1, new("flow", 1), compiled.Digest);
        var parked = (await fixture.ReadRunAsync(run)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(parked.State.ValueKind).IsEqualTo(JsonValueKind.Null);
        await Assert.That(parked.NextNode).IsEqualTo("park");
        await Assert.That(parked.CurrentInvocation).IsNull();
        await replica.ReconcileDueAsync(calendar.Service, now.AddMinutes(1), 2);
        await Assert.That(await replica.ClaimAsync(calendar.Service, now.AddMinutes(1), TimeSpan.FromMinutes(1))).IsNull();
        var probe = new WorkflowWakeScope(db, fixture.Documents.Options.DatabaseSchemaName, () => [new("other", 1, 1)], [], () => true);
        await Assert.That(await WorkflowWakePlan.ReadAsync(probe, calendar.Service, default)).IsTypeOf<WorkflowWakePlan.Scheduled>();
        await peer.Coordinator.DeliverSignalAsync(parked.Run,
            new WorkflowSignal { Name = "release", DeliveryKey = "release-1", PayloadSchema = Schema }, Json(1), actor: "operator");
        await Assert.That(((await fixture.ReadRunAsync(run)) ?? throw new InvalidOperationException("Expected non-null value.")).TerminalOutcome).IsNotNull();
        var other = new WorkflowWakeScope(db, "other-" + shared, () => [new("other", 1, 1)], [], () => true);
        await Assert.That(await WorkflowWakePlan.ReadAsync(other, calendar.Service, default)).IsTypeOf<WorkflowWakePlan.Scheduled>();
        await Assert.That(await WorkflowWakePlan.ReadAsync(probe, calendar.Service, default)).IsTypeOf<WorkflowWakePlan.Ready>();
        await replica.ReconcileDueAsync(calendar.Service, now.AddMinutes(2), 2);
        var next = await journal.ClaimAsync(calendar.Service, now.AddMinutes(2), TimeSpan.FromMinutes(1));
        await Assert.That((next ?? throw new InvalidOperationException("Expected non-null value.")).Occurrence.NominalAt).IsEqualTo(now.AddMinutes(2));
    }

    private static JsonElement NullSeed(ScheduleOccurrence occurrence) => JsonSerializer.SerializeToElement<object?>(null);

    private static JsonElement ReceiveRelease(JsonElement state, int delta) => Json(delta);
}

[JsonSerializable(typeof(JsonElement))]
internal sealed partial class NullSeedJson : JsonSerializerContext;
