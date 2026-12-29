using Bifrost.Contracts;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Services.Scheduling;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    // Previously issued children stored the decision on the parent only.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ReviewedProducerChildRetainsItsOriginAndReplaysOnlyTheGrantedDecision(bool scheduled)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(45)));
        var ct = timeout.Token;
        var service = Service.Create("one-job-" + Guid.NewGuid().ToString("N"));
        var schema = new Schema<int>(Schema);
        var declaration = service.Job("execute", 1, schema, schema).In(service.Pool("logical")).Handler("durable.execute");
        declaration.RetryDurableStandaloneAttempts(2, TimeSpan.Zero);
        service.Schedule("invoice", 1, declaration, CadenceDefinition.Every(TimeSpan.FromHours(24))).Input("daily.input", ProjectInvoice);
        var compiled = ServiceCompiler.Compile(service.Build()).Service!;
        var job = compiled.Worker.Jobs.Single();
        var key = new JobKeyV1(compiled.Worker.Header.ServiceKey, job.Key.Name, job.Key.Version);
        var pool = "rerun-" + Guid.NewGuid().ToString("N");
        var route = new DurableJobRoute(compiled.Digest, job.Key, pool, new() { Pool = 4, PerTenant = 4 }) { Pending = new() { Pool = 64, PerTenant = 16 } };
        var bindings = new PostgresScheduleBindings(compiled.Dispatcher, compiled.Digest,
            [ScheduleProjection.Create("daily.input", schema, FixtureFairnessJson.Default.Int32, ProjectInvoice)], [route]);
        var operatorAccess = new ProducerRepeatAccess();
        var runner = new SupervisorRunner { LoseResponse = false };
        var plan = new FixtureRerunEffectPlan();
        await using var db = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await new PostgresWorkflowScheduleJournal(db).InitializeAsync(ct);
        await using var fixture = await Fixture.StartAsync(service: compiled, physicalPool: pool, allocationLimits: new() { Pool = 4, PerTenant = 4 },
            effects: true, effectPlan: plan, rerunAccess: new FixtureRerunAccess(), supervisedRunner: runner,
            supervisedLimits: NewSupervisorLimits(), configureProducer: services =>
            {
                services.AddSingleton<IProducerRepeatReviewAccess>(operatorAccess);
                services.AddDurableProducerRepeatReviews<ProducerRepeatAccess>();
                services.AddBifrostPostgresSchedules();
                services.AddBifrostPostgresScheduleDelivery([bindings], options =>
                {
                    options.Service = key.Service;
                    options.PollInterval = TimeSpan.FromHours(1);
                });
                services.AddSingleton<IJobStartPolicy>(new ProducerPolicy());
                services.AddSingleton(RemoteJobInput.Create(key, job.InputSchema, FixtureFairnessJson.Default.Int32));
                services.AddDurableJobStarts(compiled.JobsFor(ServiceRole.Worker));
            });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        await using var firstScope = fixture.OpenEffectScope();
        var store = firstScope.ServiceProvider.GetRequiredService<IStandaloneJobStore>();
        var caller = new RemoteJobPrincipal { TenantId = "rerun-" + Guid.NewGuid().ToString("N"), ActorId = "author" };
        var request = new JobStartV1(1, key, "invoice", job.InputSchema, Json(2));
        var journal = firstScope.ServiceProvider.GetRequiredService<PostgresWorkflowScheduleJournal>();
        await journal.InitializeAsync(ct);
        Guid invocation, work;
        string? occurrence = null;
        var schedule = new ScheduleScope(key.Service, caller.TenantId, "invoice");
        if (scheduled)
        {
            var now = DateTimeOffset.UtcNow;
            var registration = new WorkflowSchedule(schedule, compiled.Dispatcher.Schedules.Single(), compiled.Digest, now,
                TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5));
            await journal.RegisterAsync(registration, ct);
            var trigger = await journal.TriggerAsync(schedule, new(1, 0), "invoice", now, ct);
            occurrence = trigger.OccurrenceId;
            var delivery = (await journal.ClaimCompatibleAsync(key.Service, [compiled.Digest], DateTimeOffset.UtcNow, TimeSpan.FromMinutes(1), ct))!;
            var admitted = (await bindings.DeliverAsync(journal, delivery, DateTimeOffset.UtcNow, TimeSpan.FromSeconds(1), ct))!.Value.Receipt!;
            (invocation, work) = (admitted.InvocationId, admitted.WorkId);
        }
        else
        {
            var submitted = ((JobStartResult.Accepted)await store.StartAsync(caller, request, ct)).Receipt;
            (invocation, work) = (Guid.Parse(submitted.InvocationId), Guid.Parse(submitted.WorkId));
        }

        var parent = (await fixture.ReadVisitAsync(invocation))!;
        var claim = (await supervisor.ClaimAsync(parent.Visit.Intent.Address, work, ct))!;
        var launch = await supervisor.AdvanceAsync(claim, ct);
        var (original, originalResult) = await DispatchTypedAsync(launch.LaunchId!.Value, 13);
        await Assert.That(original.SubmittedWork?.Source).IsEqualTo(scheduled ? DurableSubmissionSource.Schedule : DurableSubmissionSource.Immediate);
        await Assert.That(original.SubmittedWork?.DeliveryKey).IsEqualTo(occurrence ?? "invoice");
        runner.Succeed(launch.LaunchId.Value, originalResult);
        await Assert.That((await supervisor.AdvanceAsync(claim, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        var action = new WorkflowWorkRerun(claim.Address, claim.WorkId, Guid.NewGuid(), 1, "Verified no send.");
        var issuer = firstScope.ServiceProvider.GetRequiredService<DurableWorkReruns>();
        var actor = caller with { ActorId = "operator" };
        await Assert.That((await issuer.IssueAsync(caller, action, ct)).Status).IsEqualTo(WorkflowWorkRerunStatus.NotFound);
        await Assert.That((await issuer.IssueAsync(actor with { TenantId = "foreign" }, action, ct)).Status).IsEqualTo(WorkflowWorkRerunStatus.NotFound);
        await Assert.That((await issuer.IssueAsync(actor, action with { ExpectedWorkRevision = 9 }, ct)).Status).IsEqualTo(WorkflowWorkRerunStatus.Conflict);
        await Assert.That((await issuer.IssueAsync(actor, action, ct)).Status).IsEqualTo(WorkflowWorkRerunStatus.Ineligible);
        var approvals = firstScope.ServiceProvider.GetRequiredService<DurableProducerRepeatReviews>();
        var review = new ProducerRepeatDecision(claim.Address, claim.WorkId, Guid.NewGuid(), 1, "Provider checked", "review-1");
        await Assert.That(await approvals.ApproveSafeToRepeatAsync(caller, review, ct)).IsNull();
        await Assert.That(await approvals.ApproveSafeToRepeatAsync(actor with { TenantId = "foreign" }, review, ct)).IsNull();
        await Assert.That(await approvals.ApproveSafeToRepeatAsync(actor, review with { ExpectedRevision = 2 }, ct)).IsNull();
        await Assert.ThrowsAsync<ArgumentException>(() => approvals.ApproveSafeToRepeatAsync(actor, review with { Reason = " " }, ct));
        var approved = (await approvals.ApproveSafeToRepeatAsync(actor, review, ct))!;
        await Assert.That(approved.Revision).IsEqualTo(2L);
        operatorAccess.Allowed = false;
        await Assert.That(await approvals.ApproveSafeToRepeatAsync(actor, review, ct)).IsNull();
        operatorAccess.Allowed = true;
        await Assert.That(await approvals.ApproveSafeToRepeatAsync(actor, review, ct)).IsEqualTo(approved);
        await Assert.That((await issuer.IssueAsync(actor, action, ct)).Status).IsEqualTo(WorkflowWorkRerunStatus.Conflict);
        action = action with { ExpectedWorkRevision = approved.Revision };
        plan.AllowEffectFree = false;
        await Assert.That((await issuer.IssueAsync(actor, action, ct)).Status).IsEqualTo(WorkflowWorkRerunStatus.Ineligible);
        plan.AllowEffectFree = true;
        await Assert.ThrowsAsync<ArgumentException>(() => issuer.IssueAsync(actor, action with { Reason = " " }, ct));
        var absentRoutes = new DurableDispatchRoutes([], []);
        var retiredCoordinator = ActivatorUtilities.CreateInstance<DurableCoordinator>(firstScope.ServiceProvider, absentRoutes);
        var retired = ActivatorUtilities.CreateInstance<DurableWorkReruns>(firstScope.ServiceProvider, retiredCoordinator);
        await Assert.That((await retired.IssueAsync(actor, action, ct)).Status).IsEqualTo(WorkflowWorkRerunStatus.Ineligible);
        var first = await issuer.IssueAsync(actor, action, ct);
        await Assert.That(first.Status).IsEqualTo(WorkflowWorkRerunStatus.Issued);
        var child = first.Receipt!;
        await Assert.That((await retired.IssueAsync(actor, action, ct)).Receipt).IsEqualTo(child);
        await using var nextScope = fixture.OpenEffectScope();
        var next = nextScope.ServiceProvider.GetRequiredService<DurableWorkReruns>();
        plan.AllowEffectFree = false;
        await Assert.That((await next.IssueAsync(actor, action, ct)).Receipt).IsEqualTo(child);
        await Assert.That((await next.IssueAsync(actor, action with { DecisionId = Guid.NewGuid() }, ct)).Status).IsEqualTo(WorkflowWorkRerunStatus.Conflict);
        await Assert.That((await fixture.ReadVisitAsync(child.Child.InvocationId))!.Origin).IsEqualTo(parent.Origin);
        await Assert.That(child.Lineage).IsEqualTo(new WorkflowWorkLineage(claim.WorkId, claim.WorkId));
        await Assert.That(await fixture.CountIntentsAsync(parent.Visit.Intent.Run)).IsEqualTo(2L);
        if (scheduled)
        {
            var previous = (await fixture.ReadVisitAsync(child.Child.InvocationId))!;
            await using var documents = fixture.Documents.LightweightSession();
            documents.Store(previous with { RerunDecisionId = null });
            await documents.SaveChangesAsync(ct);
        }

        plan.AllowEffectFree = true;
        var recovered = nextScope.ServiceProvider.GetRequiredService<AttemptSupervisor>();
        var childClaim = (await recovered.ClaimAsync(child.Child, child.Allocation.WorkId, ct))!;
        var attempt = await recovered.AdvanceAsync(childClaim, ct);
        var (firstAttempt, _) = await DispatchTypedAsync(attempt.LaunchId!.Value, 27);
        await Assert.That(firstAttempt.SubmittedWork?.Source).IsEqualTo(DurableSubmissionSource.Rerun);
        await Assert.That(firstAttempt.SubmittedWork?.DeliveryKey).IsEqualTo(action.DecisionId.ToString("N"));
        await Assert.That(firstAttempt.SubmittedWork?.RerunDecisionId).IsEqualTo(action.DecisionId);
        await Assert.That(firstAttempt.SubmittedWork!.ScheduleKey).IsNull();
        await Assert.That(firstAttempt.EffectId).IsEqualTo(original.EffectId);
        await Assert.That(firstAttempt.WorkId).IsEqualTo(child.Allocation.WorkId);
        await Assert.That((await fixture.ReadVisitAsync(child.Child.InvocationId))!.RerunDecisionId).IsEqualTo(action.DecisionId);
        runner.Fail(attempt.LaunchId.Value);
        await Assert.That((await recovered.AdvanceAsync(childClaim, ct)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        var retried = await recovered.AdvanceAsync(childClaim, ct);
        var (retry, retryResult) = await DispatchTypedAsync(retried.LaunchId!.Value, 27);
        await Assert.That(retry.SubmittedWork).IsEqualTo(firstAttempt.SubmittedWork);
        await Assert.That(retry.WorkId).IsEqualTo(firstAttempt.WorkId);
        await Assert.That(retry.EffectId).IsEqualTo(firstAttempt.EffectId);
        await Assert.That(retry.AttemptId).IsNotEqualTo(firstAttempt.AttemptId);
        runner.Succeed(retried.LaunchId.Value, retryResult);
        await Assert.That((await recovered.AdvanceAsync(childClaim, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);

        if (scheduled)
        {
            await Assert.That((await journal.TriggerAsync(schedule, new(1, 0), "invoice", DateTimeOffset.UtcNow, ct)).OccurrenceId).IsEqualTo(occurrence);
            await Assert.That((await journal.ReadOccurrenceAsync(schedule, occurrence!, ct))!.WorkId).IsEqualTo(work);
        }
        else
        {
            await Assert.That(Guid.Parse(((JobStartResult.Accepted)await store.StartAsync(caller, request, ct)).Receipt.WorkId)).IsEqualTo(work);
        }

        async Task<(JobAttemptContext Context, int Result)> DispatchTypedAsync(Guid launchId, int output)
        {
            var activation = firstScope.ServiceProvider.GetRequiredService<WorkflowActivationCatalog>().Current.Manifest;
            var services = new ServiceCollection();
            JobAttemptContext? received = null;
            services.AddBifrostDurableWorker(compiled.Worker, activation, activation.Workers, FixtureFairnessJson.Default.Options)
                .Bind(new JobHandle<int, int>(key, job.InputSchema, job.ResultSchema), (_, input, context, _) =>
                {
                    received = context;
                    return ValueTask.FromResult(input == 2 ? output : throw new InvalidOperationException("Unexpected dispatch input."));
                });
            await using var worker = services.BuildServiceProvider();
            var result = await worker.GetRequiredService<DurableWorkerHandlers>().InvokeAsync(runner.RequestFor(launchId), ct);
            return (received!, result.GetInt32());
        }
    }

    private sealed class ProducerRepeatAccess : IProducerRepeatReviewAccess
    {
        public bool Allowed { get; set; } = true;

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, Bifrost.Execution.Continuation.DispatchIntent intent,
            ProducerRepeatDecision decision, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.Allowed && principal.TenantId == intent.Run.Tenant && principal.ActorId == "operator");
    }

    private static int ProjectInvoice(ScheduleOccurrence _) => 2;
}
