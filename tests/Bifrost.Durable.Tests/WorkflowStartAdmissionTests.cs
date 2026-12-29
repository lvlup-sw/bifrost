using System.Data;
using System.Text.Json;

using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;

using Npgsql;

namespace Bifrost.Durable.Tests;

// A typed workflow start is admitted or refused: a first visit over its route's pending limit refuses the start with Full and
// leaves nothing behind. A repeat start with the same content is a duplicate whoever sends it.
public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TypedStartOverThePendingLimitReturnsFullAndLeavesNoRunVisitOrCase(bool callerTransaction)
    {
        var compiled = Compile();
        var declared = compiled.Coordinator.Workflows.First();
        var handle = new WorkflowHandle<int>(compiled.Coordinator.Header.ServiceKey, declared.Key.Name, declared.Key.Version, declared.StateSchema);
        string pool = "start-full-" + Guid.NewGuid().ToString("N");
        string tenant = "flow-" + Guid.NewGuid().ToString("N");
        var limits = new WorkflowPendingLimits { Pool = 4, PerTenant = 4, ClassWatermarks = new() { Batch = 0.5, Default = 0.75 } };
        await using var fixture = await Fixture.StartAsync(service: compiled, pending: limits, physicalPool: pool, workClass: WorkflowWorkClass.Batch,
            configureProducer: services =>
            {
                services.AddSingleton<IDurableWorkflowStartPolicy>(new ProducerPolicy());
                services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
                services.AddDurableWorkflowStarts(JsonSerializerOptions.Web);
            });
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        for (int index = 0; index < 2; index++)
        {
            await fixture.Coordinator.StartAsync(fixture.NewRun(tenant), Json(index), window);
        }

        async Task<(long Runs, long Visits, long Cases)> CountAsync()
        {
            long runCount = (long)(await fixture.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_run WHERE service_schema = $1 AND tenant = $2",
                fixture.Documents.SchemaName,
                tenant))!;
            await using var session = fixture.Documents.QuerySession();
            return (runCount,
                await session.Query<WorkflowVisitDocument>().CountAsync(),
                (await Bifrost.Durable.Workflow.Supervisor.SqlSupervisorAndBatchStore.ListReconciliationCasesAsync(fixture.Documents)).Count);
        }

        var before = await CountAsync();
        await using var scope = fixture.OpenEffectScope();
        var client = scope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
        WorkflowStartResult result;
        if (callerTransaction)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
            var connection = connectionScope.Connection;
            await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            var staged = await client.StartWorkflowAsync(handle, 41, "over-the-limit", transaction);
            result = staged.Result;
            await FencedCommit.CommitOnceAsync(transaction);
            await staged.Commit.AfterCommitAsync();
        }
        else
        {
            result = await client.StartWorkflowAsync(handle, 41, "over-the-limit");
        }

        await Assert.That(result).IsEqualTo(new WorkflowStartResult.Rejected(JobStartFailure.Full));
        await Assert.That(await CountAsync()).IsEqualTo(before);
    }

    // A refused later generation must not advance the scope: the admitted earlier generation keeps its generation row, its
    // lease and its open outcome, so its worker can still complete it and no supersession is left without its notice.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RefusedLaterGenerationLeavesTheAdmittedEarlierGenerationActive(bool callerTransaction)
    {
        var compiled = Compile();
        var declared = compiled.Coordinator.Workflows.First();
        var handle = new WorkflowHandle<int>(compiled.Coordinator.Header.ServiceKey, declared.Key.Name, declared.Key.Version, declared.StateSchema);
        string pool = "start-full-" + Guid.NewGuid().ToString("N");
        string tenant = "flow-" + Guid.NewGuid().ToString("N");
        var limits = new WorkflowPendingLimits { Pool = 4, PerTenant = 4, ClassWatermarks = new() { Batch = 0.5, Default = 0.75 } };
        await using var fixture = await Fixture.StartAsync(service: compiled, pending: limits, physicalPool: pool, workClass: WorkflowWorkClass.Batch,
            configureProducer: services =>
            {
                services.AddSingleton<IDurableWorkflowStartPolicy>(new ProducerPolicy());
                services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
                services.AddDurableWorkflowStarts(JsonSerializerOptions.Web);
            });
        await using var scope = fixture.OpenEffectScope();
        var client = scope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
        var first = (WorkflowStartResult.Accepted)await client.StartWorkflowAsync(handle, 17, "head-a");
        var kernelService = scope.ServiceProvider.GetRequiredService<EmbeddedWorkflowKernelService>();
        await Assert.That(kernelService.TryGetPoolKernel(pool, out var poolKernel)).IsTrue();
        var intake = await poolKernel!.ClaimCarriedStepsAsync(
            poolKernel.PoolName,
            poolKernel.ConfiguredAllocationLimits,
            poolKernel.CarrierPoolCeiling,
            TimeSpan.FromMinutes(1),
            1,
            CancellationToken.None);
        await Assert.That(intake.Steps.Count).IsEqualTo(1);
        var carried = intake.Steps[0];
        var workId = carried.Claim.Work.Value;
        var leaseId = carried.Claim.Lease.Value;
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        for (int index = 0; index < 2; index++)
        {
            await fixture.Coordinator.StartAsync(fixture.NewRun(tenant), Json(index), window);
        }

        WorkflowStartResult result;
        if (callerTransaction)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
            var connection = connectionScope.Connection;
            await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            var staged = await client.StartWorkflowAsync(handle, 29, "head-b", transaction);
            result = staged.Result;
            await FencedCommit.CommitOnceAsync(transaction);
            await staged.Commit.AfterCommitAsync();
        }
        else
        {
            result = await client.StartWorkflowAsync(handle, 29, "head-b");
        }

        await Assert.That(result).IsEqualTo(new WorkflowStartResult.Rejected(JobStartFailure.Full));
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database))
        {
            var connection = connectionScope.Connection;
            await using var generation = new NpgsqlCommand(
                "SELECT generation FROM bifrost_allocation.generation WHERE tenant = $1 AND scope = $2", connection);
            PgParamBuilder.For(generation.Parameters)
                .Text(tenant)
                .Text(first.Receipt.Scope);
            await Assert.That((long)(await generation.ExecuteScalarAsync())!).IsEqualTo(1L);
        }

        await Assert.That(await fixture.FindOutcomeAsync(tenant, workId, 1)).IsNull();
        var activeRun = await fixture.ReadRunAsync(new WorkflowRunIdentity(tenant, first.Receipt.Scope, 1, declared.Key, first.Receipt.GraphDigest));
        await Assert.That(activeRun).IsNotNull();
        await Assert.That(activeRun!.Run.Generation).IsEqualTo(1L);
        var allocator = scope.ServiceProvider.GetRequiredService<PostgresAllocator>();
        OutcomeResult completed;
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database))
        await using (var tx = await connectionScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            completed = await allocator.CompleteAsync(tx, tenant, workId, leaseId, new(AllocationOutcomeKind.Succeeded) { ResultReference = "result:1" });
            await FencedCommit.CommitOnceAsync(tx);
        }

        await Assert.That(completed.Status).IsEqualTo(OutcomeStatus.Applied);
    }

    [Test]
    public async Task SameContentRestartByAnotherActorIsADuplicateAndADifferentStateConflicts()
    {
        await using var fixture = await Fixture.StartAsync();
        var run = fixture.NewRun();
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var scheduled = (await fixture.Coordinator.StartAuthenticatedAsync(new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "scheduled-batch" }, run, Json(7), window))!;

        var repeated = await fixture.Coordinator.StartAuthenticatedAsync(new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "interactive-user" }, run, Json(7), window);
        await Assert.That(repeated?.InvocationId).IsEqualTo(scheduled.InvocationId);
        var again = await fixture.Coordinator.StartAsync(run, Json(7), window, WorkflowWorkClass.Interactive);
        await Assert.That(again?.InvocationId).IsEqualTo(scheduled.InvocationId);
        var stored = (await fixture.ReadRunAsync(run))!;
        await Assert.That(stored.IngressActor).IsEqualTo("scheduled-batch");
        await Assert.That(stored.WorkClass).IsNull();

        await Assert.That(async () => await fixture.Coordinator.StartAuthenticatedAsync(
            new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "interactive-user" }, run, Json(8), window)).Throws<WorkflowStartConflictException>();
    }
}
