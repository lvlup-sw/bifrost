using System.Collections.Immutable;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Bifrost.Builders;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    // S1: a workflow schedule starts exactly one durable run per occurrence, in the claim's transaction,
    // under the schedule's own principal and without consulting the host's workflow start policy.
    // A second delivery of the same occurrence replays the committed start instead of opening another run.
    [Test]
    public async Task WorkflowScheduleStartsOneDurableRunPerOccurrence()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(45)));
        var ct = timeout.Token;
        var service = Service.Create("scheduled-flow-" + Guid.NewGuid().ToString("N"));
        var number = new Schema<int>(Schema);
        var job = service.Job("execute", 1, number, number).In(service.Pool("logical")).Handler("durable.execute");
        var flow = service.Workflow("flow", 1, number);
        flow.Dispatch("first", job, dispatch => dispatch.Request("scheduled.request", Project).Deadline("scheduled.deadline", Deadline)
                .OnSuccess("scheduled.reduce", Reduce, "done"))
            .End("done");
        service.Schedule("nightly", 1, flow, CadenceDefinition.Every(TimeSpan.FromDays(1))).Input("flow.seed", SeedFlow);
        var compiler = ServiceCompiler.Compile(service.Build());
        var compiled = compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));
        var declared = compiled.Dispatcher.Schedules.Single();
        await Assert.That(declared.Target).IsEqualTo(ScheduleTargetKind.Workflow);
        var bindings = new PostgresScheduleBindings(compiled.Dispatcher, compiled.Digest,
            [ScheduleProjection.Create("flow.seed", number, FixtureFairnessJson.Default.Int32, SeedFlow)], []);
        var policy = new ProducerPolicy { Allowed = false };
        await using var db = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await new PostgresWorkflowScheduleJournal(db).InitializeAsync(ct);
        await using var fixture = await Fixture.StartAsync(service: compiled, customBindings: InvokeScheduledBindings, configureProducer: services =>
        {
            services.AddSingleton<IDurableWorkflowStartPolicy>(policy);
            services.AddBifrostPostgresSchedules();
            services.AddBifrostPostgresScheduleDelivery([bindings], options =>
            {
                options.Service = compiled.Dispatcher.Header.ServiceKey;
                options.PollInterval = TimeSpan.FromHours(1);
            });
        });
        await using var scope = fixture.OpenEffectScope();
        var journal = scope.ServiceProvider.GetRequiredService<PostgresWorkflowScheduleJournal>();
        var tenant = "scheduled-" + Guid.NewGuid().ToString("N");
        var schedule = new ScheduleScope(compiled.Dispatcher.Header.ServiceKey, tenant, "nightly");
        var now = DateTimeOffset.UtcNow;
        await journal.RegisterAsync(new WorkflowSchedule(schedule, declared, compiled.Digest, now,
            TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5)), ct);

        var first = await DeliverManualAsync("request-a");
        var second = await DeliverManualAsync("request-b");
        await Assert.That(second.Run.Scope).IsNotEqualTo(first.Run.Scope);
        var history = await journal.ReadHistoryAsync(schedule, WorkflowOccurrenceStatus.Delivered, cancellationToken: ct);
        await Assert.That(history.Occurrences.Count).IsEqualTo(2);

        async Task<(string Occurrence, WorkflowRunIdentity Run)> DeliverManualAsync(string request)
        {
            var state = (await journal.ReadScheduleAsync(schedule, ct))!;
            var trigger = await journal.TriggerAsync(schedule, new(1, state.Revision), request, DateTimeOffset.UtcNow, ct);
            var claim = (await journal.ClaimCompatibleAsync(schedule.Service, [compiled.Digest], DateTimeOffset.UtcNow,
                TimeSpan.FromMinutes(1), ct))!;
            await Assert.That(claim.Occurrence.Id).IsEqualTo(trigger.OccurrenceId);
            await Assert.That(await bindings.DeliverAsync(journal, claim, DateTimeOffset.UtcNow, TimeSpan.FromSeconds(1), ct)).IsNull();
            var settled = (await journal.ReadOccurrenceAsync(schedule, trigger.OccurrenceId!, ct))!;
            await Assert.That(settled.Status).IsEqualTo(WorkflowOccurrenceStatus.Delivered);
            var run = new WorkflowRunIdentity(tenant, $"schedule-nightly-{trigger.OccurrenceId}", 1, new("flow", 1), compiled.Digest);
            var saved = (await fixture.ReadRunAsync(run))!;
            await Assert.That(saved.Run.Tenant).IsEqualTo(tenant);
            await Assert.That(saved.Run.Workflow).IsEqualTo(new VersionedKey("flow", 1));
            await Assert.That(saved.Run.Scope).IsEqualTo(run.Scope);
            await Assert.That(saved.FirstInvocation).IsNotNull();
            await Assert.That(saved.FirstInvocation).IsEqualTo(settled.WorkId);
            await Assert.That(saved.State.GetInt32()).IsEqualTo(5);

            await using var replayScope = fixture.OpenEffectScope();
            var coordinator = replayScope.ServiceProvider.GetRequiredService<DurableCoordinator>();
            var replay = await coordinator.StartProducerAsync(new RemoteJobPrincipal { TenantId = tenant, ActorId = "schedule:nightly" },
                new JobKeyV1(schedule.Service, "flow", 1), new("flow", 1), Schema, JsonSerializer.SerializeToElement(5),
                trigger.OccurrenceId!, new(JobStartAccess.Allowed, JsonSerializer.SerializeToElement(new { }), run.Scope, 1), ct);
            await Assert.That(((WorkflowStartResult.Accepted)replay).Replayed).IsTrue();
            return (trigger.OccurrenceId!, run);
        }
    }

    private static int SeedFlow(ScheduleOccurrence occurrence) => 5;

    // A scheduled run has no start facts, so its deadline comes from the activation clock, not from facts.
    private static JsonElement InvokeScheduledBindings(
        BindingReference binding, ImmutableArray<JsonElement> args, WorkflowActivationContext context) =>
        binding.Id switch
        {
            "scheduled.request" => args[0],
            "scheduled.deadline" => JsonSerializer.SerializeToElement(context.CapturedAt.AddHours(1)),
            "scheduled.reduce" => args[1],
            _ => throw new InvalidOperationException($"Unknown scheduled fixture binding {binding.Id}."),
        };
}
