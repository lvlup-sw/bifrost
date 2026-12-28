using System.Collections.Concurrent;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Client;
using Bifrost.Contracts;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task WorkerDemandCountsOpenSupervisedWorkWithoutQueryErrors()
    {
        var runner = new SupervisorRunner();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits());
        var demand = fixture.Services.GetRequiredService<IWorkerDemandSource>();
        var empty = await demand.GetDemandAsync(fixture.PhysicalPool, tenantConcurrency: 1);
        await StartSupervisedAsync(fixture);
        var busy = await demand.GetDemandAsync(fixture.PhysicalPool, tenantConcurrency: 1);
        await Assert.That(busy.Active + busy.Runnable + busy.Blocked).IsGreaterThan(empty.Active + empty.Runnable + empty.Blocked);
    }

    [Test]
    public async Task LostLaunchResponseAndDispatcherTakeoverRecoverOnePinnedLaunch()
    {
        var runner = new SupervisorRunner();
        var limits = NewSupervisorLimits();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var waiting = await supervisor.AdvanceAsync(claim);
        await Assert.That(waiting.Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        await Assert.That(waiting.LaunchId).IsNotNull();
        await Assert.That(runner.StartCount).IsEqualTo(1);

        await fixture.ExpireLeaseAsync(claim);
        var replacement = fixture.NewSupervisor(runner, limits);
        runner.VerifyAuthority = replacement.VerifyLaunchAuthorityAsync;
        var takeover = (await replacement.ClaimAsync(claim.Address, claim.WorkId)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(takeover.LeaseId).IsNotEqualTo(claim.LeaseId);
        await Assert.That(await supervisor.VerifyLaunchAuthorityAsync(claim, TestValue.Required(waiting.LaunchId))).IsFalse();
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.LeaseLost);
        await Assert.That((await replacement.AdvanceAsync(takeover)).LaunchId).IsEqualTo(waiting.LaunchId);
        await Assert.That(runner.StartCount).IsEqualTo(1);

        runner.Succeed(waiting.LaunchId.Value, 27);
        var settled = await replacement.AdvanceAsync(takeover);
        await Assert.That(settled.Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That(((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.Succeeded);
        await Assert.That(runner.VerifiedArtifact?.ObjectVersion).IsEqualTo("version-one");
    }

    [Test]
    public async Task ExternalWaitReleasesCpuButKeepsProviderAndSpendBudgets()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits,
            allocationLimits: new() { Pool = 3, PerTenant = 3 });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var first = await StartSupervisedAsync(fixture);
        var second = await StartSupervisedAsync(fixture);
        var third = await StartSupervisedAsync(fixture);
        var active = await supervisor.AdvanceAsync(first);
        await Assert.That(active.LaunchId).IsNotNull();
        await Assert.That((await supervisor.AdvanceAsync(second)).Disposition).IsEqualTo(SupervisorDisposition.Throttled);

        runner.Wait(active.LaunchId!.Value);
        await Assert.That((await supervisor.AdvanceAsync(first)).LaunchId).IsEqualTo(active.LaunchId);
        var concurrentlyActive = await supervisor.AdvanceAsync(second);
        await Assert.That(concurrentlyActive.LaunchId).IsNotNull();
        await Assert.That((await supervisor.AdvanceAsync(third)).Disposition).IsEqualTo(SupervisorDisposition.Throttled);
        await Assert.That(runner.StartCount).IsEqualTo(2);

        runner.Fail(concurrentlyActive.LaunchId!.Value);
        var failure = await supervisor.AdvanceAsync(second);
        await Assert.That(failure.Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That(((await fixture.FindOutcomeAsync(second.Address.Tenant, second.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.ReviewRequired);
        await Assert.That(runner.Reconciled).IsEqualTo(1);
        await Assert.That((await supervisor.AdvanceAsync(third)).Disposition).IsEqualTo(SupervisorDisposition.Throttled);
        await Assert.That(runner.StartCount).IsEqualTo(2);
    }

    [Test]
    public async Task ScheduledExternalRechecksRelinquishClaimAndKeepIdentityAndFailureBudget()
    {
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        var limits = NewSupervisorLimits();
        var pool = "waits-" + Guid.NewGuid().ToString("N");
        var access = new FixturePoolSearchAccess { PhysicalPool = pool, Discovery = true };
        var service = Compile(supervisedRetry: true, retryDelay: TimeSpan.FromSeconds(3));
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits, service: service,
            physicalPool: pool, countAccess: new FixtureCountAccess(pool), poolSearchAccess: access);
        await using var host = await StartProducerAdmissionAsync(service, fixture, CancellationToken.None);
        using var http = new HttpClient { BaseAddress = new(host.Urls.Single()) };
        http.DefaultRequestHeaders.Authorization = new("Bearer", "producer-fixture");
        var client = new BifrostClient(http);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var visit = ((await fixture.ReadVisitAsync(claim.Address.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).Visit.Intent;
        var job = ToWire(visit).Job;
        var principal = new RemoteJobPrincipal { TenantId = claim.Address.Tenant, ActorId = "producer" };
        async Task<JobTenantCountsV1> CountsAsync() => (await client.ReadTenantCountsAsync(job, principal.TenantId, pool)) ?? throw new InvalidOperationException("Expected non-null value.");
        async Task FindAsync(JobStateV1 state)
        {
            var page = await client.SearchPoolAsync(new(1, job, principal.TenantId, pool, DateTimeOffset.UtcNow.AddHours(-1),
                DateTimeOffset.UtcNow.AddHours(1), 10, state));
            await Assert.That(Guid.Parse((page ?? throw new InvalidOperationException("Expected non-null value.")).Items.Single().Receipt.WorkId)).IsEqualTo(claim.WorkId);
            await Assert.That(page.Items.Single().State).IsEqualTo(state);
        }

        await fixture.ExecuteEffectFixtureSqlAsync("UPDATE bifrost_allocation.intent SET supervisor_waiting = NULL WHERE work_id = $1", claim.WorkId);
        await Assert.That((await CountsAsync()).Unclassified).IsEqualTo(1L);
        await FindAsync(JobStateV1.Unclassified);
        var launch = (await supervisor.AdvanceAsync(claim)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That((await CountsAsync()).Unclassified).IsEqualTo(0L);
        DateTimeOffset? deadline = null;
        for (int poll = 0; poll < 4; poll++)
        {
            runner.Wait(launch, DateTimeOffset.UtcNow.AddMinutes(30));
            var waiting = await supervisor.AdvanceAsync(claim);
            await Assert.That(waiting.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
            await Assert.That(waiting.LaunchId).IsEqualTo(launch);
            var counts = await CountsAsync();
            await Assert.That(counts.Waiting).IsEqualTo(1L);
            await Assert.That(counts.Running + counts.AdmittedPending + counts.ReservedPending).IsEqualTo(0L);
            await FindAsync(JobStateV1.Waiting);
            await Assert.That(await supervisor.ClaimAsync(claim.Address, claim.WorkId)).IsNull();
            await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.LeaseLost);

            var waits = (await fixture.ExternalWaitHistory.ReadAsync(principal, job, claim.WorkId, 0, 5)) ?? throw new InvalidOperationException("Expected non-null value.");
            var observed = waits.Single();
            deadline ??= observed.Deadline;
            await Assert.That(observed.Deadline).IsEqualTo(deadline.Value);
            await Assert.That(observed.RecheckAt).IsEqualTo(deadline);
            await Assert.That(observed.Observations).IsEqualTo((long)poll + 1);
            await Assert.That(observed.Reason).IsEqualTo("renderer busy");
            await Assert.That(await fixture.ExternalWaitHistory.ReadAsync(new() { TenantId = "foreign", ActorId = "producer" }, job, claim.WorkId, 0, 5)).IsNull();

            var page = await client.FindExternalWaitHistoryAsync(principal.TenantId, job, claim.WorkId, limit: 1);
            var wired = TestValue.Required(page).Entries.Single();
            await Assert.That(wired.LaunchId).IsEqualTo(launch.ToString("D"));
            await Assert.That(wired.Observations).IsEqualTo((long)poll + 1);
            await Assert.That(wired.Deadline).IsEqualTo(deadline.Value);
            await Assert.That(wired.RecheckAt).IsEqualTo(observed.RecheckAt);
            await Assert.That(wired.Reason).IsEqualTo("renderer busy");
            await Assert.That(wired.Closed).IsFalse();
            await Assert.That(((await client.FindExternalWaitHistoryAsync(principal.TenantId, job, claim.WorkId, after: wired.Number)) ?? throw new InvalidOperationException("Expected non-null value.")).Entries).IsEmpty();
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "other-actor-fixture");
            await Assert.That(await client.FindExternalWaitHistoryAsync(principal.TenantId, job, claim.WorkId)).IsNull();
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "other-tenant-fixture");
            await Assert.That(await client.FindExternalWaitHistoryAsync("tenant-other", job, claim.WorkId)).IsNull();
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "producer-fixture");

            await fixture.MakeExternalRecheckDueAsync(claim);
            supervisor = fixture.NewSupervisor(runner, limits);
            runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
            var resumed = TestValue.Required(await supervisor.ClaimAsync(claim.Address, claim.WorkId));
            await Assert.That(resumed.LeaseId).IsNotEqualTo(claim.LeaseId);
            claim = resumed;
        }

        runner.Fail(launch);
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        var retry = await CountsAsync();
        await Assert.That(retry.Waiting).IsEqualTo(0L);
        await Assert.That(retry.RetryScheduled).IsEqualTo(1L);
        await FindAsync(JobStateV1.RetryScheduled);
        await fixture.WaitForAsync("retry eligible on the database clock", async () => (await CountsAsync()).RetryDue == 1L ? claim.WorkId : null);
        await FindAsync(JobStateV1.RetryDue);
        var retried = TestValue.Required((await supervisor.AdvanceAsync(claim)).LaunchId);
        await Assert.That((await CountsAsync()).RetryDue).IsEqualTo(0L);
        await Assert.That(retried).IsNotEqualTo(launch);
        await Assert.That(runner.EffectIdFor(retried)).IsEqualTo(runner.EffectIdFor(launch));
        await Assert.That(runner.StartCount).IsEqualTo(2);
        await Assert.That(await fixture.RemoveInheritedWaitDeadlineAsync(retried)).IsTrue();
        runner.Wait(retried);
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        await Assert.That((await CountsAsync()).Waiting).IsEqualTo(1L);
        await FindAsync(JobStateV1.Waiting);
        var history = TestValue.Required(await fixture.ExternalWaitHistory.ReadAsync(principal, job, claim.WorkId, 0, 5));
        await Assert.That(history.Count).IsEqualTo(2);
        await Assert.That(history[1].Deadline).IsEqualTo(TestValue.Required(deadline));
        var stored = await fixture.ReadSupervisorLaunchAsync(retried);
        await Assert.That(stored.GetProperty("InheritedWaitUntil").GetDateTimeOffset()).IsEqualTo(deadline.Value);
    }

    [Test]
    [Bifrost.Conventions.LockWaitTimingControl]
    public async Task ExpiredExternalWaitEntersReviewAndRetainsPermitUntilConfirmedStop()
    {
        var runner = new SupervisorRunner { LoseResponse = false, ConfirmStop = false };
        var limits = new SupervisorLimits { Budget = "external-" + Guid.NewGuid().ToString("N"), CpuSlots = 1, ProviderPermits = 1, SpendLimit = 6, LaunchSpend = 3, WaitSlots = 1, ExternalWait = TimeSpan.FromMilliseconds(500), HeartbeatLease = TimeSpan.FromMinutes(1), ExecutionTimeout = TimeSpan.FromMinutes(2) };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits,
            allocationLimits: new() { Pool = 2, PerTenant = 2 });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var first = await StartSupervisedAsync(fixture);
        var second = await StartSupervisedAsync(fixture);
        var original = (await supervisor.AdvanceAsync(first)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        runner.Wait(original, DateTimeOffset.UtcNow.AddMinutes(30));
        await Assert.That((await supervisor.AdvanceAsync(first)).Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        await Task.Delay(TimeSpan.FromMilliseconds(550));
        var due = (await supervisor.ClaimAsync(first.Address, first.WorkId)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That((await supervisor.AdvanceAsync(due)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        var settled = (await fixture.FindOutcomeAsync(first.Address.Tenant, first.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(settled.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.ReviewRequired);
        await Assert.That(await supervisor.SweepRetiredAsync(2)).IsZero();
        await Assert.That((await supervisor.AdvanceAsync(second)).Disposition).IsEqualTo(SupervisorDisposition.Throttled);
        runner.ConfirmStop = true;
        await Assert.That(await supervisor.SweepRetiredAsync(2)).IsEqualTo(1);
        await Assert.That(await supervisor.SweepRetiredAsync(2)).IsZero();
        await Assert.That((await supervisor.AdvanceAsync(second)).LaunchId).IsNotNull();
    }

    [Test]
    public async Task TenantAndAggregateProviderLimitsCountParkedExternalOperations()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits() with { TenantProviderPermits = 1 };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits,
            allocationLimits: new() { Pool = 4, PerTenant = 4 });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var first = await StartSupervisedAsync(fixture);
        var sameTenant = await StartSupervisedAsync(fixture);
        var other = await StartSupervisedAsync(fixture, "other-tenant");
        var third = await StartSupervisedAsync(fixture, "third-tenant");
        var launch = (await supervisor.AdvanceAsync(first)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        runner.Wait(launch, DateTimeOffset.UtcNow.AddMinutes(30));
        await Assert.That((await supervisor.AdvanceAsync(first)).Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        await Assert.That((await supervisor.AdvanceAsync(sameTenant)).Disposition).IsEqualTo(SupervisorDisposition.Throttled);
        await Assert.That((await supervisor.AdvanceAsync(other)).LaunchId).IsNotNull();
        await Assert.That((await supervisor.AdvanceAsync(third)).Disposition).IsEqualTo(SupervisorDisposition.Throttled);
        await Assert.That(await supervisor.ReadProviderOccupancyAsync(first.Address.Tenant)).IsEqualTo(new SupervisorProviderOccupancy(2, 1, 1, 1));
        await Assert.That(await supervisor.ReadProviderOccupancyAsync(other.Address.Tenant)).IsEqualTo(new SupervisorProviderOccupancy(2, 1, 1, 0));
        await Assert.That(runner.StartCount).IsEqualTo(2);
    }

    [Test]
    public async Task ManualSupervisorClaimsThePinnedIntentOnceAndRunReadsStayInTheirService()
    {
        var runner = new SupervisorRunner();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits());
        var run = fixture.NewRun();
        var issued = (await fixture.Coordinator.StartAsync(run, Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)))) ?? throw new InvalidOperationException("Expected non-null value.");
        var history = new WorkflowHistoryReader(fixture.Documents);
        var before = await history.ReadRunAsync(run);
        await Assert.That(before?.CurrentInvocation).IsEqualTo(issued.InvocationId);
        await Assert.That(await history.ReadRunAsync(run with { Tenant = "foreign" })).IsNull();
        await Assert.That(await history.ReadRunAsync(run with { GraphDigest = new string('f', 64) })).IsNull();
        await Assert.That(await history.ReadRunAsync(run with { ActivationId = new string('a', 64) })).IsNull();
        await Assert.That(await history.ReadRunAsync(run with { Generation = run.Generation + 1 })).IsNull();
        var other = new WorkflowHistoryReader(new VisitAndResultStore(fixture.Database, "other_service"));
        await Assert.That(await other.ReadRunAsync(run)).IsNull();

        var grant = (await fixture.Dispatcher.TryClaimNextAsync(fixture.PhysicalPool)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(grant.Claim.Address).IsEqualTo(issued.Address);
        await Assert.That(grant.Intent.Address).IsEqualTo(issued.Address);
        await Assert.That(grant.Intent.OperationKey).IsEqualTo(issued.OperationKey);
        await Assert.That(grant.Intent.InputBytes.SequenceEqual(issued.InputBytes)).IsTrue();
        await Assert.That(await fixture.Dispatcher.TryClaimNextAsync(fixture.PhysicalPool)).IsNull();
    }

    [Test]
    public async Task ClaimingTheNextIntentRequiresManualSupervision()
    {
        await using var fixture = await Fixture.StartAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(() => fixture.Dispatcher.TryClaimNextAsync(fixture.PhysicalPool));
    }

    // Isolate the retirement duty from the replacement's own allocator and transport clocks.
    [Test]
    public async Task SupersessionReclaimsTheRetiredLaunchOnlyAfterTheRunnerStopsIt()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var run = fixture.NewRun();
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var intent = (await fixture.Coordinator.StartAsync(run, Json(2), window)) ?? throw new InvalidOperationException("Expected non-null value.");
        var claim = await ClaimSupervisedAsync(fixture, intent);
        var started = await supervisor.AdvanceAsync(claim);
        await Assert.That(await supervisor.SweepRetiredAsync(1)).IsEqualTo(0);
        await fixture.ExpireLeaseAsync(claim);
        await Assert.That(await supervisor.SweepRetiredAsync(1)).IsEqualTo(0);

        var replacement = (await fixture.Coordinator.StartAsync(run with { Generation = run.Generation + 1 }, Json(2), window)) ?? throw new InvalidOperationException("Expected non-null value.");
        var nextClaim = await ClaimSupervisedAsync(fixture, replacement);
        await Assert.That((await supervisor.AdvanceAsync(nextClaim)).Disposition).IsEqualTo(SupervisorDisposition.Throttled);
        await Assert.That(await supervisor.VerifyRetirementAuthorityAsync(started.LaunchId ?? throw new InvalidOperationException("Expected non-null value."))).IsTrue();
        var scope = new WorkflowWakeScope(fixture.Database, fixture.OwnedSchema + "doc", () => [new("elsewhere", 1, 1)], [], () => true, limits.Budget);
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope with { SupervisorBudget = "unrelated" }, null, default))
            .IsTypeOf<WorkflowWakePlan.Idle>();
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope with { ServiceSchema = "unrelated" }, null, default))
            .IsTypeOf<WorkflowWakePlan.Idle>();
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Ready>();
        await Assert.That(await supervisor.SweepRetiredAsync(1)).IsEqualTo(1);
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Idle>();
        await Assert.That(await supervisor.SweepRetiredAsync(1)).IsEqualTo(0);
        await Assert.That((await supervisor.AdvanceAsync(nextClaim)).LaunchId).IsNotEqualTo(started.LaunchId);
        await Assert.That(runner.StartCount).IsEqualTo(2);
    }

    [Test]
    public async Task ExactReconciledRetryUsesTheSameEffectIdentityAndSeparateLaunch()
    {
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        var limits = NewSupervisorLimits() with { IncludeHandlerProgress = true };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits, supervisedRetry: true);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var visit = ((await fixture.ReadVisitAsync(claim.Address.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).Visit.Intent;
        var principal = new RemoteJobPrincipal { TenantId = claim.Address.Tenant, ActorId = "producer" };
        var job = ToWire(visit).Job;
        var original = await supervisor.AdvanceAsync(claim);
        runner.Fail(original.LaunchId ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        await Assert.That(await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)).IsNull();
        var retryPending = (await fixture.RemoteAttemptHistoryV2.FindAttemptHistoryV2Async(principal, job, claim.WorkId, 0, 25)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(retryPending.Entries.Single().Kind).IsEqualTo(JobAttemptEventKindV2.Claimed);
        var next = await supervisor.AdvanceAsync(claim);
        await Assert.That(next.LaunchId).IsNotEqualTo(original.LaunchId);
        await Assert.That(runner.EffectIdFor(TestValue.Required(next.LaunchId))).IsEqualTo(runner.EffectIdFor(original.LaunchId.Value));
        await Assert.That(runner.ProgressFor(original.LaunchId.Value)).IsEqualTo(new DurableAttemptProgress(1, 0, 0, null));
        await Assert.That(runner.ProgressFor(next.LaunchId.Value)).IsEqualTo(new DurableAttemptProgress(1, 1, 0, null));
        runner.Fail(next.LaunchId.Value);
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That(runner.StartCount).IsEqualTo(2);
        var failed = TestValue.Required(await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1));
        await Assert.That(failed.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Failed);
        var history = (await fixture.RemoteAttemptHistoryV2.FindAttemptHistoryV2Async(principal, job, claim.WorkId, 0, 25)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(history.Entries.Length).IsEqualTo(2);
        await Assert.That(history.Entries[^1]).IsEqualTo(new JobAttemptEventV2(
            2, 1, JobAttemptEventKindV2.Finished, failed.RecordedAt, failed.Revision));
    }

    [Test]
    public async Task JournalBackedRetryRequiresAllExactEffectsToExcludeTheOriginalSend()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits,
            allocationLimits: new() { Pool = 2, PerTenant = 2 }, supervisedRetry: true, effects: true, effectPlan: new SupervisorEffectPlan());
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var incomplete = await StartSupervisedAsync(fixture);
        var first = await supervisor.AdvanceAsync(incomplete);
        await ExcludeSendAsync(incomplete, runner.EffectIdFor(first.LaunchId ?? throw new InvalidOperationException("Expected non-null value.")), "first");
        runner.Fail(first.LaunchId.Value);
        await Assert.That((await supervisor.AdvanceAsync(incomplete)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That(((await fixture.FindOutcomeAsync(incomplete.Address.Tenant, incomplete.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.ReviewRequired);

        var complete = await StartSupervisedAsync(fixture);
        var second = await supervisor.AdvanceAsync(complete);
        Guid occurrence = runner.EffectIdFor(TestValue.Required(second.LaunchId));
        await ExcludeSendAsync(complete, occurrence, "first");
        await ExcludeSendAsync(complete, occurrence, "second");
        runner.Fail(second.LaunchId.Value);
        await Assert.That((await supervisor.AdvanceAsync(complete)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        await Assert.That(await fixture.FindOutcomeAsync(complete.Address.Tenant, complete.WorkId, 1)).IsNull();

        var retry = await supervisor.AdvanceAsync(complete);
        await Assert.That(retry.LaunchId).IsNotEqualTo(second.LaunchId);
        await Assert.That(runner.EffectIdFor(TestValue.Required(retry.LaunchId))).IsEqualTo(occurrence);

        async Task ExcludeSendAsync(SupervisedClaim claim, Guid effectId, string item)
        {
            var authority = new WorkflowEffectClaim(claim.Address, claim.WorkId, claim.LeaseId);
            var effect = SupervisorEffectPlan.Create(effectId, item);
            var allowed = await fixture.Effects.AuthorizeExternalAsync(authority, effect);
            await Assert.That(allowed.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
            var excluded = await fixture.Effects.ObserveAsync(authority, (allowed.Case ?? throw new InvalidOperationException("Expected non-null value.")).Id, allowed.Case.Revision, Exclude(allowed.Case));
            await Assert.That(excluded.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        }
    }

    private sealed class SupervisorEffectPlan : IWorkerEffectPlan
    {
        public IReadOnlyCollection<WorkflowEffectIntent> Describe(IsolatedWorkerRequest request) =>
            [Create(request.EffectId, "first"), Create(request.EffectId, "second")];

        public static WorkflowEffectIntent Create(Guid effect, string item) =>
            new(new WorkflowEffectKey(effect, item), EffectDestination, Digest(item), TimeSpan.FromMinutes(5));
    }

    [Test]
    public async Task ConfiguredDispatcherAutomaticallyPollsTheExistingDurableAdmission()
    {
        var runner = new SupervisorRunner();
        var limits = NewSupervisorLimits();
        var polling = new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(100), MaxOwned = 1, ScanBatch = 8 };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits, polling: polling);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var intent = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)))) ?? throw new InvalidOperationException("Expected non-null value.");
        var launch = await fixture.WaitForAsync("automatic launch", () => Task.FromResult(runner.LaunchFor(intent.Address)));
        var work = (await fixture.ReadAssignedWorkAsync(intent)) ?? throw new InvalidOperationException("Expected non-null value.");
        runner.Succeed(launch, 27);
        var recorded = await fixture.WaitForAsync("automatic committed outcome", async () =>
            (await fixture.FindOutcomeAsync(intent.Run.Tenant, work, 1))?.Outcome.Kind == AllocationOutcomeKind.Succeeded
                ? launch : null);
        await Assert.That(recorded).IsEqualTo(launch);
        await Assert.That(runner.CountFor(intent.Address)).IsEqualTo(1);
    }

    [Test]
    public async Task SingleHostedPollingSlotRechecksTheLaunchHoldingTheOnlyProviderPermit()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = new SupervisorLimits { Budget = "test-" + Guid.NewGuid().ToString("N"), CpuSlots = 1, ProviderPermits = 1, SpendLimit = 6, LaunchSpend = 3, WaitSlots = 1, ExternalWait = TimeSpan.FromMinutes(1), HeartbeatLease = TimeSpan.FromMilliseconds(700), ExecutionTimeout = TimeSpan.FromMinutes(1) };
        var polling = new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(40), MaxOwned = 1, ScanBatch = 8 };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits, polling: polling,
            allocationLimits: new() { Pool = 2, PerTenant = 2 }, terminalFirst: true);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var first = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(1), window)) ?? throw new InvalidOperationException("Expected non-null value.");
        var launch = await fixture.WaitForAsync("provider permit", () => Task.FromResult(runner.LaunchFor(first.Address)));
        var firstWork = (await fixture.ReadAssignedWorkAsync(first)) ?? throw new InvalidOperationException("Expected non-null value.");
        runner.Wait(launch, DateTimeOffset.UtcNow.AddSeconds(2));
        await fixture.WaitForAsync("durable timed wait", async () =>
            (await fixture.Supervisor.ReadProviderOccupancyAsync(first.Run.Tenant)).Waiting == 1 ? launch : null);
        var other = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), window)) ?? throw new InvalidOperationException("Expected non-null value.");
        var otherWork = await fixture.WaitForAsync("admitted contender", async () => await fixture.ReadAssignedWorkAsync(other));
        await fixture.WaitForAsync("contender claimed", async () =>
            await fixture.HasAttemptAsync(other.Run.Tenant, otherWork) ? otherWork : null);
        await Assert.That(runner.CountFor(other.Address)).IsEqualTo(0);
        runner.Succeed(launch, 27);
        await fixture.WaitForAsync("parked work settled", async () =>
            (await fixture.FindOutcomeAsync(first.Run.Tenant, firstWork, 1))?.Outcome.Kind == AllocationOutcomeKind.Succeeded ? firstWork : null);
        await fixture.WaitForAsync("contender launch", () => Task.FromResult(runner.LaunchFor(other.Address)));
        await Assert.That(runner.CountFor(first.Address)).IsEqualTo(1);
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task ProtectedLaunchParksOnlyOnAnObservationFromItsIssuedEpoch()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new SupervisorRevocationAuthority());
        var epoch = await gate.InitializeAsync($"observation-{Guid.NewGuid():N}");
        var artifacts = new SupervisorArtifactAuthority(keyAvailable: true);
        var catalog = new PostgresRecoveryCatalog(control, new(artifacts));
        await using var system = workload.CreateCommand("SELECT system_identifier::text FROM pg_control_system()");
        await catalog.InitializeAsync(new RecoveryPosition((string)((await system.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value.")), 1, "0/0"));
        var runner = new SupervisorRunner { LoseResponse = false, ExpectedRecoveryEpoch = epoch };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            recovery: new(gate, epoch), recoveryCatalog: catalog, recoveryArtifacts: artifacts);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var started = await fixture.Supervisor.AdvanceAsync(claim);
        var id = started.LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        var initialPhase = (await fixture.ReadSupervisorLaunchAsync(id)).GetProperty("Phase").GetRawText();
        var nextCheck = DateTimeOffset.UtcNow.AddSeconds(1);
        foreach (var other in new RecoveryEpoch?[] { null, epoch with { Value = epoch.Value + 1 } })
        {
            runner.Wait(id, nextCheck, other);
            await Assert.That((await fixture.Supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
            await Assert.That((await fixture.ReadSupervisorLaunchAsync(id)).GetProperty("Phase").GetRawText()).IsEqualTo(initialPhase);
        }

        runner.Wait(id, nextCheck, epoch);
        await Assert.That((await fixture.Supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        await Assert.That((await fixture.ReadSupervisorLaunchAsync(id)).GetProperty("Phase").GetRawText()).IsNotEqualTo(initialPhase);
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    [NotInParallel]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ProtectedPollingRequiresIndependentWorkerArtifactRegistration(bool keyAvailable)
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new SupervisorRevocationAuthority());
        var epoch = await gate.InitializeAsync($"supervisor-{Guid.NewGuid():N}");
        var session = new RecoveryRuntimeSession(gate, epoch);
        var authority = new SupervisorArtifactAuthority(keyAvailable);
        var artifactCatalog = new PostgresRecoveryCatalog(control, new(authority));
        await using var systemQuery = workload.CreateCommand("SELECT (pg_control_system()).system_identifier::text");
        var systemId = (string)((await systemQuery.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
        await artifactCatalog.InitializeAsync(new RecoveryPosition(systemId, 1, "0/0"));
        var runner = new SupervisorRunner { LoseResponse = false, ExpectedRecoveryEpoch = epoch };
        var polling = new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(100), MaxOwned = 1, ScanBatch = 8 };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            terminalFirst: true, polling: polling, recovery: session, recoveryCatalog: artifactCatalog, recoveryArtifacts: authority);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var intent = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)))) ?? throw new InvalidOperationException("Expected non-null value.");
        var launch = await fixture.WaitForAsync("protected automatic launch", () => Task.FromResult(runner.LaunchFor(intent.Address)));
        runner.Succeed(launch, 27);
        await fixture.WaitForAsync("scoped launch and callback permits", async () =>
        {
            await using var query = control.CreateCommand("""
                SELECT count(*) = 2 FROM bifrost_recovery_control.permit
                WHERE installation = $1 AND epoch = $2 AND tenant = $3 AND scope = $4
                    AND operation_id = $5 AND mutation IN (3,4) AND disposition = 1
                """);
            PgParamBuilder.For(query.Parameters)
                .Text(epoch.Installation)
                .BigInt(epoch.Value)
                .Text(intent.Run.Tenant)
                .Text(intent.Run.Scope)
                .Uuid(launch);
            return await query.ExecuteScalarAsync() is true ? launch : null;
        });
        await Assert.That(runner.CountFor(intent.Address)).IsEqualTo(1);
        var launchDocument = await fixture.ReadSupervisorLaunchAsync(launch);
        var work = await fixture.WaitForAsync("protected admission", async () => await fixture.ReadAssignedWorkAsync(intent));
        await fixture.WaitForAsync("protected workflow settlement", async () =>
            (await fixture.ReadRunAsync(intent.Run))?.TerminalOutcome is not null ? launch : null);

        var outcome = await fixture.FindOutcomeAsync(intent.Run.Tenant, work, 1);
        await Assert.That(outcome?.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
        var settled = TestValue.Required(await fixture.ReadRunAsync(intent.Run));
        await Assert.That(settled.TerminalOutcome).IsEqualTo(keyAvailable ? EdgeKind.Success : EdgeKind.ReviewRequired);
        await Assert.That(settled.State.GetInt32()).IsEqualTo(keyAvailable ? 27 : 2);
        if (keyAvailable)
        {
            var receipt = launchDocument.GetProperty("ArtifactRegistration").Deserialize<RecoveryArtifactRegistration>() ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(receipt.Reference.Version).IsEqualTo("version-one");
            await Assert.That(receipt.Reference.KeyVersion).IsEqualTo("fixture-offsite-key");
            await Assert.That(receipt.Reference.Sha256).IsEqualTo(Digest("27"));
            await using var lookup = control.CreateCommand("SELECT EXISTS (SELECT 1 FROM bifrost_recovery.artifact_registration WHERE id = $1)");
            PgParamBuilder.For(lookup.Parameters).Text(receipt.Id);
            await Assert.That(await lookup.ExecuteScalarAsync() is true).IsTrue();
            var artifact = runner.VerifiedArtifact ?? throw new InvalidOperationException("Expected non-null value.");
            var registrar = new RecoveryWorkerArtifactRegistrar(workload, artifactCatalog, authority);
            var redirected = await registrar.RegisterAsync(runner.Assignment(launch), artifact with { ObjectVersion = "redirected-version" });
            await Assert.That(redirected.Failure?.Code).IsEqualTo("worker-artifact-retention-mismatch");
            var replayed = await registrar.RegisterAsync(runner.Assignment(launch), artifact);
            await Assert.That(replayed.Registration?.Id).IsEqualTo(receipt.Id);
            await Assert.That((await fixture.ReadSupervisorLaunchAsync(launch)).GetProperty("ArtifactRegistration").GetRawText())
                .IsEqualTo(launchDocument.GetProperty("ArtifactRegistration").GetRawText());
        }
        else
        {
            await Assert.That(IsMissing("ArtifactRegistration") && IsMissing("Artifact") && IsMissing("ResultJson")).IsTrue();
        }

        await gate.PauseClaimsAsync(epoch);
        await Assert.ThrowsAsync<RecoveryGateException>(() => fixture.Coordinator.StartAsync(
            fixture.NewRun(), Json(3), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))));

        bool IsMissing(string property) => !launchDocument.TryGetProperty(property, out var value) || value.ValueKind == JsonValueKind.Null;
    }

    // The closure and independent receipt commit before the interrupted workflow result.
    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    [NotInParallel]
    public async Task ProtectedSupervisorRechecksKeyRetentionWhenResumingAClosedLaunch()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN")!);
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new SupervisorRevocationAuthority());
        var epoch = await gate.InitializeAsync($"supervisor-retention-{Guid.NewGuid():N}");
        var authority = new SupervisorArtifactAuthority(keyAvailable: true);
        var artifactCatalog = new PostgresRecoveryCatalog(control, new(authority));
        await using var systemQuery = workload.CreateCommand("SELECT (pg_control_system()).system_identifier::text");
        var systemId = (string)(await systemQuery.ExecuteScalarAsync())!;
        await artifactCatalog.InitializeAsync(new RecoveryPosition(systemId, 1, "0/0"));
        var runner = new SupervisorRunner { LoseResponse = false, ExpectedRecoveryEpoch = epoch };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            recovery: new(gate, epoch), recoveryCatalog: artifactCatalog, recoveryArtifacts: authority);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var started = await fixture.Supervisor.AdvanceAsync(claim);
        await Assert.That(started.LaunchId).IsNotNull();
        runner.Succeed(started.LaunchId!.Value, 27);

        fixture.Fault.Cut(ExecutionTransaction.Outcome, "workflow-result");
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Supervisor.AdvanceAsync(claim));
        var closed = await fixture.ReadSupervisorLaunchAsync(started.LaunchId.Value);
        await Assert.That(closed.GetProperty("ArtifactRegistration").ValueKind).IsEqualTo(JsonValueKind.Object);
        await Assert.That(await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)).IsNull();
        authority.KeyRetention = DateTimeOffset.UtcNow.AddMinutes(2);
        var artifact = runner.VerifiedArtifact!;
        var retryRegistrar = new RecoveryWorkerArtifactRegistrar(workload, artifactCatalog, authority);
        var retried = await retryRegistrar.RegisterAsync(runner.Assignment(started.LaunchId.Value), artifact);
        await Assert.That(retried.Failure?.Code).IsEqualTo("artifact-key-retention-insufficient");
        var saved = closed.GetProperty("ArtifactRegistration").Deserialize<RecoveryArtifactRegistration>()!;
        var shortRetry = await artifactCatalog.RegisterArtifactAsync(new RecoveryPosition(systemId, 1, "0/0"),
            saved.Reference, DateTimeOffset.UtcNow.AddMinutes(1));
        await Assert.That(shortRetry.Failure?.Code).IsEqualTo("artifact-retention-insufficient");

        var outcome = await fixture.Supervisor.AdvanceAsync(claim);
        await Assert.That(outcome.Disposition).IsEqualTo(SupervisorDisposition.Committed);
        var recorded = await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1);
        await Assert.That(recorded!.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.ReviewRequired);
        await Assert.That(recorded.Outcome.Reason).Contains("could not be verified");
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task ProtectedSupervisorRefusesStartupWithoutAnIndependentArtifactRegistrar()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new SupervisorRevocationAuthority());
        var epoch = await gate.InitializeAsync($"no-registrar-{Guid.NewGuid():N}");
        var runner = new SupervisorRunner { ExpectedRecoveryEpoch = epoch };
        var listener = new StartupListener();
        var error = await Assert.ThrowsAsync<RecoveryGateException>(() => Fixture.StartAsync(
            configureProducer: services => services.AddSingleton<IHostedService>(listener),
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), recovery: new(gate, epoch)));
        await Assert.That(listener.Started).IsFalse();
        await Assert.That(error!.Message.Contains("independent worker artifact registrar", StringComparison.Ordinal)).IsTrue();
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task ProtectedSupervisorStartupChecksTheResolvedSupervisorEpoch()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new SupervisorRevocationAuthority());
        var epoch = await gate.InitializeAsync($"overridden-supervisor-{Guid.NewGuid():N}");
        var runner = new SupervisorRunner { ExpectedRecoveryEpoch = epoch };
        var limits = NewSupervisorLimits();
        var listener = new StartupListener();
        var error = await Assert.ThrowsAsync<RecoveryGateException>(() => Fixture.StartAsync(
            configureProducer: services => services.AddSingleton<IHostedService>(listener),
            supervisedRunner: runner, supervisedLimits: limits, recovery: new(gate, epoch),
            supervisorOverride: services => new AttemptSupervisor(
                services.GetRequiredService<WorkflowTransactions>(), services.GetRequiredService<PostgresAllocator>(),
                services.GetRequiredService<VisitAndResultStore>(), services.GetRequiredService<DurableOutcomeWriter>(),
                runner, runner, services.GetRequiredService<IDurableResultReader>(), runner, limits)));
        await Assert.That(listener.Started).IsFalse();
        await Assert.That(error!.Message).Contains("host's issued recovery epoch");
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    [Arguments("ready", null)]
    [Arguments("launcher", "The isolated runner must enforce the independent recovery epoch")]
    [Arguments("catalog", "The catalog shares the protected PostgreSQL system identifier.")]
    public async Task ProtectedSupervisorChecksTheRunnerAndCatalogBeforeListeners(string scenario, string? failure)
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new SupervisorRevocationAuthority());
        var epoch = await gate.InitializeAsync($"listener-{Guid.NewGuid():N}");
        var authority = new SupervisorArtifactAuthority(keyAvailable: true);
        var catalog = new PostgresRecoveryCatalog(scenario == "catalog" ? workload : control, new(authority));
        if (scenario != "catalog")
        {
            await using var query = workload.CreateCommand("SELECT (pg_control_system()).system_identifier::text");
            await catalog.InitializeAsync(new RecoveryPosition((string)((await query.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value.")), 1, "0/0"));
        }

        var runner = new SupervisorRunner { ExpectedRecoveryEpoch = scenario == "launcher" ? null : epoch };
        var listener = new StartupListener();
        Task<Fixture> StartAsync() => Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            recovery: new(gate, epoch), recoveryCatalog: catalog, recoveryArtifacts: authority,
            configureProducer: services => services.AddSingleton<IHostedService>(listener));
        if (failure is null)
        {
            await using var ready = await StartAsync();
            await Assert.That(listener.Started).IsTrue();
            return;
        }

        var error = await Assert.ThrowsAsync<RecoveryGateException>(StartAsync);
        await Assert.That(error!.Message).Contains(failure);
        await Assert.That(listener.Started).IsFalse();
    }

    private sealed class StartupListener : IHostedService
    {
        public bool Started { get; private set; }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            this.Started = true;
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class SupervisorArtifactAuthority(bool keyAvailable) : IWorkerRecoveryArtifactSource, IRecoveryArtifactReader
    {
        private readonly DateTimeOffset horizon = DateTimeOffset.UtcNow.AddHours(2);

        public DateTimeOffset? KeyRetention { get; set; }

        public ValueTask<WorkerRecoveryArtifact?> FindAsync(IsolatedWorkerRequest request, WorkerResultArtifact artifact,
            CancellationToken cancellationToken) => ValueTask.FromResult<WorkerRecoveryArtifact?>(new(new(request.Address.Tenant,
                RecoveryReferenceKind.Object, $"immutable/{request.LaunchId:N}", "version-one", 2, Digest("27"), "fixture-offsite-key"),
                this.horizon));

        public ValueTask<RecoveryArtifactRead> OpenVerifiedVersionAsync(RecoveryReference reference, CancellationToken cancellationToken) =>
            ValueTask.FromResult<RecoveryArtifactRead>(keyAvailable
                ? new RecoveryArtifactRead.Available(new MemoryStream("27"u8.ToArray()))
                {
                    Retention = new(reference, this.horizon, this.KeyRetention ?? this.horizon),
                }
                : new RecoveryArtifactRead.KeyUnavailable());
    }

    private sealed class SupervisorRevocationAuthority : IRecoveryFenceAuthority
    {
        public ValueTask<bool> VerifyRevocationAsync(RecoveryFenceEvidence evidence, CancellationToken cancellationToken) =>
            ValueTask.FromResult(false);
    }

    private static IsolatedWorkerStop Claimed(SupervisedClaim claim) =>
        new() { Authority = claim, Scope = new(claim.Address.Tenant, claim.Address.Scope) };

    private static SupervisorLimits NewSupervisorLimits() =>
        new SupervisorLimits { Budget = "test-" + Guid.NewGuid().ToString("N"), CpuSlots = 1, ProviderPermits = 2, SpendLimit = 6, LaunchSpend = 3, WaitSlots = 1, ExternalWait = TimeSpan.FromSeconds(15), HeartbeatLease = TimeSpan.FromMinutes(1), ExecutionTimeout = TimeSpan.FromMinutes(1) };

    /// <summary>Stage a single visit to inspect the launch receipt independently of kernel carrier reuse.</summary>
    private static async Task<SupervisedClaim> StartSupervisedAsync(Fixture fixture, string tenant = "tenant-test", CancellationToken token = default, int state = 2)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
        timeout.CancelAfter(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        var intent = await fixture.StageDispatchAsync(fixture.NewRun(tenant), Json(state), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)),
            timeout.Token, actor: "producer");
        var admitted = await fixture.Dispatcher.AdmitAsync(new(intent.Address), cancellationToken: timeout.Token);
        await Assert.That(admitted.Status).IsEqualTo(AdmissionStatus.Accepted);
        return (await fixture.Supervisor.ClaimAsync(intent.Address, admitted.Receipt!.WorkId, timeout.Token))!;
    }

    private static Task<SupervisedClaim> ClaimSupervisedAsync(Fixture fixture, DispatchIntent intent, CancellationToken token = default) =>
        ClaimSupervisedAddressAsync(fixture, intent.Address, token);

    /// <summary>
    /// A kernel visit can become current before its grant is available. Poll for that grant on each attempt because a
    /// kernel visit has no visit document. A visit admitted through the document path already has a work id to claim.
    /// </summary>
    private static async Task<SupervisedClaim> ClaimSupervisedAddressAsync(Fixture fixture, DispatchAddress address, CancellationToken token = default)
    {
        var roles = fixture.Services.GetServices<Bifrost.Services.Compilation.HostActivationCheck>().ToArray();
        var limits = fixture.Services.GetRequiredService<SupervisorLimits>();
        SupervisedClaim? claim = null;
        var work = await fixture.WaitForAsync("supervised visit admission", async () =>
        {
            claim = await fixture.Dispatcher.GrantAndClaimAsync(fixture.PhysicalPool, roles, limits.HeartbeatLease, token);
            return claim?.WorkId ?? (await fixture.ReadVisitAsync(address.InvocationId))?.Visit.WorkId;
        }, token);

        claim ??= await fixture.Supervisor.ClaimAsync(address, work, token)
            ?? throw new InvalidOperationException("The admitted visit could not be claimed.");
        await Assert.That(claim.Address).IsEqualTo(address);
        return claim;
    }

    private sealed partial class SupervisorRunner : IIsolatedWorkerLauncher, IWorkerArtifactVerifier, IWorkerEffectReconciler, IIsolatedInferenceArtifactStore
    {
        private readonly ConcurrentDictionary<Guid, (IsolatedWorkerRequest Request, IsolatedWorkerObservation Observation)> launches = new();
        private readonly ConcurrentDictionary<Guid, (WorkerResultArtifact Artifact, byte[] Bytes)> inference = new();

        public bool EnforcesLaunchAuthority => true;

        public bool EnforcesRecoveryEpoch => this.ExpectedRecoveryEpoch is not null;

        public RecoveryEpoch? ExpectedRecoveryEpoch { get; init; }

        public bool LoseResponse { get; init; } = true;

        public TimeSpan? CallTimeout { get; init; }

        public TimeSpan? KnownJobUnknownRecheckInterval { get; init; }

        public TimeSpan? VerificationTimeout { get; init; }

        public Func<IsolatedWorkerRequest, CancellationToken, Task>? VerifyInterpose { get; set; }

        public bool ForceVerifyFalse { get; set; }

        public bool ConfirmStop { get; set; } = true;

        public bool CaptureOnly { get; init; }

        public IsolatedWorkerRequest? CapturedRequest { get; private set; }

        public WorkerEffectDecision EffectDecision { get; init; } = WorkerEffectDecision.Unknown;

        public Func<SupervisedClaim, Guid, CancellationToken, Task<bool>> VerifyAuthority { get; set; } = null!;

        public int StartCount => this.launches.Count;

        public int Reconciled { get; private set; }

        public WorkerResultArtifact? VerifiedArtifact { get; private set; }

        public ValueTask<IsolatedWorkerObservation> LookupAsync(Guid launchId, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.launches.TryGetValue(launchId, out var entry)
                ? entry.Observation with { ExternalReference = this.ReportedReference } : new(IsolatedWorkerState.Missing));

        public string? ReportedReference { get; set; }

        public ConcurrentQueue<(string Call, string? Reference)> ReceivedReferences { get; } = new();

        // Every launch the supervisor handed to a lookup, start or stop, so a test can check it carries the stored request.
        public ConcurrentQueue<(string Call, IsolatedWorkerLaunch Launch, IsolatedWorkerStop? Stop)> Received { get; } = new();

        // Runs before every lookup and start the supervisor makes, so a test can make the launcher throw or hang.
        public Func<string, Guid, CancellationToken, Task>? Interpose { get; set; }

        // Answers a start before the runner creates the launch, so a test can defer or refuse it.
        public Func<IsolatedWorkerRequest, IsolatedWorkerObservation?>? StartAnswer { get; set; }

        public async ValueTask<IsolatedWorkerObservation> LookupAsync(IsolatedWorkerLaunch launch, CancellationToken cancellationToken)
        {
            this.ReceivedReferences.Enqueue(("lookup", launch.ExternalReference));
            this.Received.Enqueue(("lookup", launch, null));
            if (this.Interpose is { } interpose)
            {
                await interpose("lookup", launch.LaunchId, cancellationToken);
            }

            return await this.LookupAsync(launch.LaunchId, cancellationToken);
        }

        public Func<Guid, CancellationToken, Task>? StopProcess { get; init; }

        public async ValueTask<IsolatedWorkerObservation> StopAsync(
            IsolatedWorkerLaunch launch, IsolatedWorkerStop stop, CancellationToken cancellationToken)
        {
            if (this.StopProcess is { } stopProcess)
            {
                await stopProcess(launch.LaunchId, cancellationToken);
            }

            this.ReceivedReferences.Enqueue((stop.Retired ? "retire" : "stop", launch.ExternalReference));
            this.Received.Enqueue((stop.Retired ? "retire" : "stop", launch, stop));
            return await this.StopRetiredAsync(launch.LaunchId, cancellationToken);
        }

        public async ValueTask<IsolatedWorkerObservation> StartAsync(
            IsolatedWorkerLaunch launch, SupervisedClaim authority, CancellationToken cancellationToken)
        {
            var request = launch.Request;
            this.Received.Enqueue(("start", launch, null));
            if (this.Interpose is { } interpose)
            {
                await interpose("start", request.LaunchId, cancellationToken);
            }

            if (request.RecoveryEpoch != this.ExpectedRecoveryEpoch ||
                !await this.VerifyAuthority(authority, request.LaunchId, cancellationToken))
            {
                return new(IsolatedWorkerState.Unknown);
            }

            if (this.CaptureOnly)
            {
                this.CapturedRequest = request;
                return new(IsolatedWorkerState.Unknown);
            }

            if (this.StartAnswer?.Invoke(request) is { } answer)
            {
                return answer;
            }

            bool created = this.launches.TryAdd(request.LaunchId, (request,
                new IsolatedWorkerObservation(IsolatedWorkerState.Running) { RecoveryEpoch = request.RecoveryEpoch }));
            if (created && this.LoseResponse)
            {
                throw new WorkerLaunchUncertainException("The start response was lost after the provider committed.");
            }

            return this.launches[request.LaunchId].Observation with { ExternalReference = this.ReportedReference };
        }

        public ValueTask<IsolatedWorkerObservation> StopRetiredAsync(Guid launchId, CancellationToken cancellationToken)
        {
            if (!this.ConfirmStop)
            {
                return ValueTask.FromResult(new IsolatedWorkerObservation(IsolatedWorkerState.Unknown));
            }

            this.Observe(launchId, new(IsolatedWorkerState.Stopped, ActualSpend: 1));
            return this.LookupAsync(launchId, cancellationToken);
        }

        public Guid? LaunchFor(DispatchAddress address) => this.launches.Values
            .FirstOrDefault(value => value.Request.Address == address).Request?.LaunchId;

        public Guid OnlyLaunch() => this.launches.Keys.Single();

        public int CountFor(DispatchAddress address) => this.launches.Values.Count(value => value.Request.Address == address);

        public DurableAttemptProgress? ProgressFor(Guid launchId) => this.launches[launchId].Request.DurableProgress;

        public IsolatedWorkerRequest RequestFor(Guid launchId) => this.launches[launchId].Request;

        public Guid EffectIdFor(Guid launchId) => this.launches[launchId].Request.EffectId;

        public void Wait(Guid launchId, DateTimeOffset? recheckAt = null, RecoveryEpoch? reportedEpoch = null) =>
            this.Observe(launchId, new IsolatedWorkerObservation(IsolatedWorkerState.ExternalWait) { RecheckAt = recheckAt, WaitReason = "renderer busy", RecoveryEpoch = reportedEpoch });

        public void Fail(Guid launchId) => this.Observe(launchId, new(IsolatedWorkerState.Failed));

        public void Defer(Guid launchId, DateTimeOffset retryAt) => this.Observe(launchId, IsolatedWorkerObservation.Deferred(retryAt));

        public void DeferWithoutATime(Guid launchId) => this.Observe(launchId, new(IsolatedWorkerState.Deferred));

        public void Unknown(Guid launchId, DateTimeOffset? recheckAt = null) =>
            this.Observe(launchId, new IsolatedWorkerObservation(IsolatedWorkerState.Unknown) { RecheckAt = recheckAt });

        public void Succeed(Guid launchId, int result)
        {
            var request = this.launches[launchId].Request;
            var artifact = new WorkerResultArtifact(new ArtifactRefV1(1, $"immutable/{launchId:N}", Digest("27"),
                "application/json", 2), "version-one");
            this.Observe(launchId, new IsolatedWorkerObservation(IsolatedWorkerState.Succeeded, 1, artifact, Json(result), request.ActivationId,
                request.Executable.ArtifactDigest) { RecoveryEpoch = request.RecoveryEpoch });
        }

        public IsolatedWorkerRequest Assignment(Guid launchId) => this.launches[launchId].Request;

        public void PublishInference(Guid launchId, WorkerInferenceCandidate candidate, bool substituteBytes)
        {
            var request = this.Assignment(launchId);
            var bytes = JsonSerializer.SerializeToUtf8Bytes(candidate, JsonSerializerOptions.Web);
            var digest = Convert.ToHexStringLower(SHA256.HashData(bytes));
            var artifact = new WorkerResultArtifact(new ArtifactRefV1(1, $"immutable/{launchId:N}", digest,
                "application/json", bytes.Length), "inference-version-one");
            if (substituteBytes)
            {
                bytes[^2] ^= 1;
            }

            this.inference[launchId] = (artifact, bytes);
            this.Observe(launchId, new IsolatedWorkerObservation(IsolatedWorkerState.Succeeded, 1, artifact, candidate.Output,
                request.ActivationId, request.Executable.ArtifactDigest) { RecoveryEpoch = request.RecoveryEpoch });
        }

        public ValueTask<Stream?> OpenAsync(
            IsolatedWorkerRequest request, WorkerResultArtifact artifact, CancellationToken cancellationToken) =>
            ValueTask.FromResult<Stream?>(this.inference.TryGetValue(request.LaunchId, out var stored) && stored.Artifact == artifact
                ? new MemoryStream(stored.Bytes, writable: false)
                : null);

        public async ValueTask<bool> VerifyAsync(IsolatedWorkerRequest request, WorkerResultArtifact artifact, System.Text.Json.JsonElement result,
            CancellationToken cancellationToken)
        {
            if (this.VerifyInterpose is { } interpose)
            {
                await interpose(request, cancellationToken);
            }

            this.VerifiedArtifact = artifact;
            if (this.ForceVerifyFalse)
            {
                return false;
            }

            return (this.inference.TryGetValue(request.LaunchId, out var pinned) && pinned.Artifact == artifact) ||
                (request.LaunchId != Guid.Empty && artifact.ObjectVersion == "version-one" &&
                 artifact.Reference.Sha256 == Digest("27") && result.GetInt32() == 27);
        }

        public Func<Guid, CancellationToken, ValueTask<WorkerEffectDecision>>? ReconcileEffect { get; init; }

        public ValueTask<WorkerEffectDecision> ReconcileAsync(
            WorkflowTransactionContext context, SupervisedClaim claim, IsolatedWorkerRequest request, CancellationToken cancellationToken)
        {
            this.Reconciled++;
            return this.ReconcileEffect?.Invoke(request.EffectId, cancellationToken) ?? ValueTask.FromResult(this.EffectDecision);
        }

        private void Observe(Guid launchId, IsolatedWorkerObservation observation) =>
            this.launches[launchId] = (this.launches[launchId].Request, observation);
    }
}
