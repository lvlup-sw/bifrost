using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false, WorkerEffectDecision.SafeToRetry, 1, AllocationOutcomeKind.Failed)]
    [Arguments(true, WorkerEffectDecision.SafeToRetry, 2, AllocationOutcomeKind.Failed)]
    [Arguments(true, WorkerEffectDecision.Unknown, 1, AllocationOutcomeKind.ReviewRequired)]
    public async Task StandaloneRetriesOnlyWithAnAuthoredBudgetAndConfirmedSafeEffect(
        bool retry, WorkerEffectDecision decision, int expectedAttempts, AllocationOutcomeKind terminal)
    {
        var service = Service.Create("one-job");
        var schema = new Schema<int>(Schema);
        var declaration = service.Job("execute", 1, schema, schema).In(service.Pool("logical")).Handler("durable.execute");
        if (retry)
        {
            declaration.RetryDurableStandaloneAttempts(2, TimeSpan.Zero);
        }

        var compiled = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var job = compiled.Worker.Jobs.Single();
        var key = new JobKeyV1(compiled.Worker.Header.ServiceKey, job.Key.Name, job.Key.Version);
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = decision };
        await using var fixture = await Fixture.StartAsync(service: compiled, allocationLimits: new() { Pool = 4, PerTenant = 4 },
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), configureProducer: services =>
            {
                services.AddSingleton<IJobStartPolicy>(new ProducerPolicy());
                services.AddSingleton(RemoteJobInput.Create(key, job.InputSchema, FixtureFairnessJson.Default.Int32));
                services.AddDurableJobStarts(compiled.JobsFor(ServiceRole.Worker));
            });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        await using var scope = fixture.OpenEffectScope();
        var caller = new RemoteJobPrincipal { TenantId = "retry-" + Guid.NewGuid().ToString("N"), ActorId = "author" };
        var result = await scope.ServiceProvider.GetRequiredService<IStandaloneJobStore>()
            .StartAsync(caller, new(1, key, "delivery", job.InputSchema, Json(2)), default);
        await Assert.That(result).IsTypeOf<JobStartResult.Accepted>();
        var start = (JobStartResult.Accepted)result;
        var visit = ((await fixture.ReadVisitAsync(Guid.Parse(start.Receipt.InvocationId))) ?? throw new InvalidOperationException("Expected non-null value.")).Visit;
        await Assert.That(visit.Intent.AuthoredRetry?.MaxAttempts).IsEqualTo(retry ? (int?)2 : null);
        var claim = (await supervisor.ClaimAsync(visit.Intent.Address, Guid.Parse(start.Receipt.WorkId), default)) ?? throw new InvalidOperationException("Expected non-null value.");
        for (int attempt = 1; attempt <= expectedAttempts; attempt++)
        {
            var launch = await supervisor.AdvanceAsync(claim);
            runner.Fail(launch.LaunchId ?? throw new InvalidOperationException("Expected non-null value."));
            var observed = await supervisor.AdvanceAsync(claim);
            await Assert.That(observed.Disposition).IsEqualTo(attempt == expectedAttempts ? SupervisorDisposition.Committed : SupervisorDisposition.Waiting);
        }

        await Assert.That(runner.StartCount).IsEqualTo(expectedAttempts);
        await Assert.That(((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome.Kind).IsEqualTo(terminal);
    }

    // Drop the first accepting response, then recover using only the producer's original delivery.
    [Test]
    public async Task StandaloneProducerCommitsOnceAndReadsOnlyItsRetainedFencedResult()
    {
        var service = Service.Create("one-job");
        var pool = service.Pool("logical");
        var number = new Schema<int>(Schema);
        service.Job("execute", 1, number, number).In(pool).Handler("durable.execute");
        var compiled = ServiceCompiler.Compile(service.Build()).Service!;
        var job = compiled.Worker.Jobs.First();
        var key = new JobKeyV1(compiled.Coordinator.Header.ServiceKey, job.Key.Name, job.Key.Version);
        var policy = new ProducerPolicy();
        var caller = new RemoteJobPrincipal { TenantId = "standalone-" + Guid.NewGuid().ToString("N"), ActorId = "author" };
        var request = new JobStartV1(1, key, "delivery", job.InputSchema, Json(17));
        string schema = "p" + Guid.NewGuid().ToString("N");
        void Configure(IServiceCollection services)
        {
            services.AddSingleton<IJobStartPolicy>(policy);
            services.AddSingleton(RemoteJobInput.Create(key, job.InputSchema, FixtureFairnessJson.Default.Int32, i => i >= 0));
            services.AddDurableJobStarts(compiled.JobsFor(ServiceRole.Worker));
        }

        ReceiptV1 receipt;
        var loss = new ProducerResponseLoss();
        await using (var writer = await Fixture.StartAsync(service: compiled, allocationLimits: new AllocationLimits { Pool = 1, PerTenant = 1, ReceiptRetention = TimeSpan.FromMilliseconds(1) }, configureProducer: Configure, providerSchema: schema, transactionObserver: loss))
        {
            await using var first = writer.OpenEffectScope();
            var store = first.ServiceProvider.GetRequiredService<IStandaloneJobStore>();
            loss.At = TransactionMoment.BeforeCommit;
            await Assert.ThrowsAsync<FixtureFault>(() => store.StartAsync(caller, request, default).AsTask());
            var missing = await store.RecoverAsync(caller, new(1, key, request.DeliveryKey), default);
            await Assert.That(((JobStartResult.Rejected)missing).Reason).IsEqualTo(JobStartFailure.NotFound);
            loss.At = TransactionMoment.AfterCommit;
            await Assert.ThrowsAsync<FixtureFault>(() => store.StartAsync(caller, request, default).AsTask());
            var starts = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => store.StartAsync(caller, request, default).AsTask()));
            var accepted = starts.Cast<JobStartResult.Accepted>().ToArray();
            receipt = accepted[0].Receipt;
            await Assert.That(accepted.All(a => a.Replayed && a.Receipt == receipt)).IsTrue();
            var invalid = (JobStartResult.Rejected)await store.StartAsync(caller, request with { DeliveryKey = "bad", Input = Json(-1) }, default);
            await Assert.That(invalid.Reason).IsEqualTo(JobStartFailure.InvalidRequest);
            var full = (JobStartResult.Rejected)await store.StartAsync(caller, request with { DeliveryKey = "second" }, default);
            await Assert.That(full.Reason).IsEqualTo(JobStartFailure.Full);
        }

        await using var fixture = await Fixture.StartAsync(service: compiled, allocationLimits: new AllocationLimits { Pool = 1, PerTenant = 1, ReceiptRetention = TimeSpan.FromMilliseconds(1) }, configureProducer: Configure, providerSchema: schema,
            workerInference: JsonSerializer.SerializeToElement(new { rotated = true }));
        await using var restarted = fixture.OpenEffectScope();
        var recovered = restarted.ServiceProvider.GetRequiredService<IStandaloneJobStore>();
        var results = restarted.ServiceProvider.GetRequiredService<IStandaloneJobStore>();
        var lookup = new JobStartKeyV1(1, key, request.DeliveryKey);
        await Assert.That(((JobStartResult.Accepted)await recovered.RecoverAsync(caller, lookup, default)).Receipt).IsEqualTo(receipt);
        var mismatch = (JobStartResult.Rejected)await recovered.StartAsync(caller, request with { Input = Json(18) }, default);
        await Assert.That(mismatch.Reason).IsEqualTo(JobStartFailure.Conflict);
        var work = Guid.Parse(receipt.WorkId);
        var visit = (await fixture.ReadVisitAsync(Guid.Parse(receipt.InvocationId)))!;
        var lease = (await fixture.ClaimAsync(caller.TenantId, work))!;
        var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded);
        var output = new DurableTypedResult(job.ResultSchema, Json(34));
        var stale = await fixture.Writer.CompleteAsync(visit.Visit.Intent.Address, work, Guid.NewGuid(), success, output);
        await Assert.That(stale.Status == OutcomeStatus.Applied).IsFalse();
        await Assert.That(await results.GetResultAsync(caller, key, work, default)).IsNull();
        var outcome = await fixture.Writer.CompleteAsync(visit.Visit.Intent.Address, work, lease.LeaseId, success, output);
        await Assert.That(outcome.Status).IsEqualTo(OutcomeStatus.Applied);
        await Assert.That((await recovered.GetStatusAsync(caller, key, work, default))!.State).IsEqualTo(JobStateV1.Succeeded);
        await Assert.That((await results.GetResultAsync(caller, key, work, default))!.Result.GetInt32()).IsEqualTo(34);
        await Assert.That(await results.GetResultAsync(caller with { TenantId = "foreign" }, key, work, default)).IsNull();
        await Assert.That(await fixture.PruneReceiptAsync(caller.TenantId, work)).IsTrue();
        await Assert.That(((JobStartResult.Rejected)await recovered.RecoverAsync(caller, lookup, default)).Reason).IsEqualTo(JobStartFailure.Expired);
        await Assert.That(((JobStartResult.Rejected)await recovered.StartAsync(caller, request, default)).Reason).IsEqualTo(JobStartFailure.Expired);
        await Assert.That(await results.GetResultAsync(caller, key, work, default)).IsNull();
        var next = request with { DeliveryKey = "racing-first" };
        var race = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => recovered.StartAsync(caller, next, default).AsTask()));
        var admissions = race.Cast<JobStartResult.Accepted>().ToArray();
        await Assert.That(admissions.Count(a => !a.Replayed)).IsEqualTo(1);
        await Assert.That(admissions.All(a => a.Receipt == admissions[0].Receipt)).IsTrue();
        policy.Read = false;
        await Assert.That(((JobStartResult.Rejected)await recovered.StartAsync(caller, next, default)).Reason).IsEqualTo(JobStartFailure.Forbidden);
        policy.Allowed = false;
        await Assert.That(await results.GetResultAsync(caller, key, work, default)).IsNull();
        await Assert.That(await recovered.GetStatusAsync(caller, key, work, default)).IsNull();
        await Assert.That(((JobStartResult.Rejected)await recovered.StartAsync(caller, next, default)).Reason).IsEqualTo(JobStartFailure.Forbidden);
        await Assert.That(((JobStartResult.Rejected)await recovered.RecoverAsync(caller, lookup, default)).Reason).IsEqualTo(JobStartFailure.Forbidden);
    }

    [Test]
    public async Task StandaloneProducerWaitPreservesLaunchAndTenantProviderQuota()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var compiled = Compile();
        var job = compiled.Worker.Jobs.First();
        var key = new JobKeyV1(compiled.Coordinator.Header.ServiceKey, job.Key.Name, job.Key.Version);
        var caller = new RemoteJobPrincipal { TenantId = "wait-" + Guid.NewGuid().ToString("N"), ActorId = "author" };
        var limits = NewSupervisorLimits() with { TenantProviderPermits = 1 };
        await using var fixture = await Fixture.StartAsync(service: compiled, allocationLimits: new() { Pool = 4, PerTenant = 4 }, supervisedRunner: runner,
            supervisedLimits: limits, configureProducer: services =>
            {
                services.AddSingleton<IJobStartPolicy>(new ProducerPolicy());
                services.AddSingleton(RemoteJobInput.Create(key, job.InputSchema, FixtureFairnessJson.Default.Int32));
                services.AddDurableJobStarts(compiled.JobsFor(ServiceRole.Worker));
            });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        await using var scope = fixture.OpenEffectScope();
        var store = scope.ServiceProvider.GetRequiredService<IStandaloneJobStore>();
        async Task<SupervisedClaim> Start(RemoteJobPrincipal who, string delivery)
        {
            var start = (JobStartResult.Accepted)await store.StartAsync(who, new(1, key, delivery, job.InputSchema, Json(2)), default);
            var visit = (await fixture.ReadVisitAsync(Guid.Parse(start.Receipt.InvocationId))) ?? throw new InvalidOperationException("Expected non-null value.");
            return (await supervisor.ClaimAsync(visit.Visit.Intent.Address, Guid.Parse(start.Receipt.WorkId), default)) ?? throw new InvalidOperationException("Expected non-null value.");
        }

        var first = await Start(caller, "one");
        var second = await Start(caller, "two");
        var other = await Start(caller with { TenantId = caller.TenantId + "-other" }, "one");
        var active = await supervisor.AdvanceAsync(first);
        runner.Wait(active.LaunchId ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That((await supervisor.AdvanceAsync(first)).LaunchId).IsEqualTo(active.LaunchId);
        await Assert.That((await supervisor.AdvanceAsync(second)).Disposition).IsEqualTo(SupervisorDisposition.Throttled);
        await Assert.That((await supervisor.AdvanceAsync(other)).LaunchId).IsNotNull();
        await Assert.That(runner.StartCount).IsEqualTo(2);
        await Assert.That(((await store.GetStatusAsync(caller, key, first.WorkId, default)) ?? throw new InvalidOperationException("Expected non-null value.")).State).IsEqualTo(JobStateV1.Waiting);
        await Assert.That(await supervisor.ReadProviderOccupancyAsync(caller.TenantId)).IsEqualTo(new SupervisorProviderOccupancy(2, 1, 1, 1));
        runner.Succeed(active.LaunchId.Value, 27);
        await Assert.That((await supervisor.AdvanceAsync(first)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That(await supervisor.ReadProviderOccupancyAsync(caller.TenantId)).IsEqualTo(new SupervisorProviderOccupancy(1, 0, 0, 0));
        await supervisor.AdvanceAsync(first);
        await Assert.That(await supervisor.ReadProviderOccupancyAsync(caller.TenantId)).IsEqualTo(new SupervisorProviderOccupancy(1, 0, 0, 0));
        await Assert.That(runner.CountFor(first.Address)).IsEqualTo(1);
    }

    [Test]
    public async Task WorkflowHandleIssuesItsApprovedGenerationAndReplaysOriginalDelivery()
    {
        var compiled = Compile();
        var declared = compiled.Coordinator.Workflows.First();
        var handle = new WorkflowHandle<int>(compiled.Coordinator.Header.ServiceKey, declared.Key.Name, declared.Key.Version, declared.StateSchema);
        var policy = new ProducerPolicy();
        string tenant = "flow-" + Guid.NewGuid().ToString("N");
        var pool = "supersede-" + Guid.NewGuid().ToString("N");
        await using var fixture = await Fixture.StartAsync(service: compiled, physicalPool: pool, workClass: WorkflowWorkClass.Batch,
            pending: new WorkflowPendingLimits { Pool = 4, PerTenant = 4, ClassWatermarks = new() { Batch = 0.5 } },
            configureProducer: services =>
        {
            services.AddSingleton<IDurableWorkflowStartPolicy>(policy);
            services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
            services.AddDurableWorkflowStarts(JsonSerializerOptions.Web);
        });
        await using var scope = fixture.OpenEffectScope();
        var client = scope.ServiceProvider.GetRequiredService<IWorkflowClient>();
        var first = (WorkflowStartResult.Accepted)await client.StartWorkflowAsync(handle, 17, "head-a");
        var replay = (WorkflowStartResult.Accepted)await client.StartWorkflowAsync(handle, 17, "head-a");
        await Assert.That(first.Receipt.FirstInvocation).IsNotNull();
        await Assert.That(first.Replayed).IsFalse();
        await Assert.That(replay.Receipt).IsEqualTo(first.Receipt);
        await Assert.That(replay.Replayed).IsTrue();
        await Assert.That(((WorkflowStartResult.Rejected)await client.StartWorkflowAsync(handle, 23, "head-a")).Reason).IsEqualTo(JobStartFailure.Conflict);
        var kernel = scope.ServiceProvider.GetRequiredService<EmbeddedWorkflowKernelService>();
        await Assert.That(kernel.TryGetPoolKernel(pool, out var poolKernel)).IsTrue();
        var intake = await poolKernel!.ClaimCarriedStepsAsync(pool, poolKernel.ConfiguredAllocationLimits,
            poolKernel.CarrierPoolCeiling, TimeSpan.FromMinutes(1), 1, CancellationToken.None);
        var lease = intake.Steps.Single().Claim;
        var work = lease.Work.Value;
        var updated = (WorkflowStartResult.Accepted)await client.StartWorkflowAsync(handle, 29, "head-b");
        await Assert.That(updated.Receipt.Scope).IsEqualTo(first.Receipt.Scope);
        await Assert.That(updated.Receipt.Generation).IsEqualTo(2L);
        var superseded = (await fixture.FindOutcomeAsync(tenant, work, 1)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(superseded.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Superseded);
        var allocator = scope.ServiceProvider.GetRequiredService<PostgresAllocator>();
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database))
        await using (var transaction = await connectionScope.Connection.BeginTransactionAsync())
        {
            var stale = await allocator.CompleteAsync(transaction, tenant, work, lease.Lease.Value,
                new(AllocationOutcomeKind.Succeeded) { ResultReference = "result:1" });
            await Assert.That(stale.Status == OutcomeStatus.Applied).IsFalse();
            await FencedCommit.CommitOnceAsync(transaction);
        }

        await Assert.That(((WorkflowStartResult.Accepted)await client.StartWorkflowAsync(handle, 17, "head-a")).Receipt).IsEqualTo(first.Receipt);
        policy.Allowed = false;
        await Assert.That(((WorkflowStartResult.Rejected)await client.StartWorkflowAsync(handle, 17, "head-a")).Reason).IsEqualTo(JobStartFailure.Forbidden);
    }

    private sealed class ProducerResponseLoss : ITransactionObserver
    {
        public TransactionMoment? At { get; set; }

        public ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
        {
            if (checkpoint.Transaction == ExecutionTransaction.Request && checkpoint.Moment == this.At)
            {
                this.At = null;
                throw new FixtureFault();
            }

            return ValueTask.CompletedTask;
        }
    }

    private sealed class ProducerPolicy : IJobStartPolicy, IDurableWorkflowStartPolicy
    {
        public bool Allowed { get; set; } = true;

        public bool Read { get; set; } = true;

        public ValueTask<JobStartAccess> AuthorizeAsync(RemoteJobPrincipal principal, JobKeyV1 job, JobStartOperation operation, CancellationToken ct) =>
            ValueTask.FromResult(this.Allowed && (operation == JobStartOperation.Start || this.Read) ? JobStartAccess.Allowed : JobStartAccess.Forbidden);

        public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(RemoteJobPrincipal principal, string service, VersionedKey workflow, string schema,
            JsonElement state, string delivery, CancellationToken ct) => ValueTask.FromResult(new DurableWorkflowStartGrant(
                this.Allowed ? JobStartAccess.Allowed : JobStartAccess.Forbidden, JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddHours(1)),
                "approved-scope", delivery == "head-b" ? 2 : 1));
    }
}
