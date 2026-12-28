// =============================================================================
// <copyright file="WorkflowCoordinatorTests.DirectStepExecution.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// Verifies that in-process routes without external work, spend budgets, or dependency quotas execute steps
    /// directly via <see cref="IStepExecutor"/> with zero supervisor or launch-output documents.
    /// </summary>
    [Test]
    public async Task DirectInProcessRouteRunsMultiStepWorkflowWithZeroSupervisorDocuments()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        int executedSteps = 0;

        await using var fixture = await Fixture.StartAsync(
            supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy
            {
                Interval = TimeSpan.FromMilliseconds(15),
                MaxOwned = 8,
                ScanBatch = 16,
            },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            inProcessWorker: (input, _, _) =>
            {
                Interlocked.Increment(ref executedSteps);
                return ValueTask.FromResult(input + 10);
            });

        var run = fixture.NewRun();
        var started = await fixture.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
        await Assert.That(started).IsNotNull();

        await fixture.WaitForAsync("two-step workflow completion", async () =>
        {
            var doc = await fixture.ReadRunAsync(run);
            return doc?.TerminalOutcome == Bifrost.Services.EdgeKind.Success ? doc.LastTerminalInvocation : null;
        });

        await Assert.That(Volatile.Read(ref executedSteps)).IsEqualTo(2);

        int launchCount = await SqlSupervisorAndBatchStore.CountAllLaunchesAsync(fixture.Documents, ct);
        int budgetCount = await SqlSupervisorAndBatchStore.CountBudgetsAsync(fixture.Documents, ct);
        int depTransitionCount = await SqlSupervisorAndBatchStore.CountDependencyTransitionsAsync(fixture.Documents, ct);
        int outputDocCount = await SqlSupervisorAndBatchStore.CountLaunchOutputsAsync(fixture.Documents, ct);

        await Assert.That(launchCount).IsEqualTo(0);
        await Assert.That(budgetCount).IsEqualTo(0);
        await Assert.That(depTransitionCount).IsEqualTo(0);
        await Assert.That(outputDocCount).IsEqualTo(0);
    }

    /// <summary>
    /// Verifies that in-process routes declaring a spend budget (<see cref="DurableJobRoute.LaunchSpend"/>)
    /// retain <see cref="AttemptSupervisor"/> supervision and persist supervisor launch and budget records.
    /// </summary>
    [Test]
    public async Task InProcessRouteWithLaunchSpendBudgetRetainsTheSupervisor()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;

        await using var fixture = await Fixture.StartAsync(
            supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy
            {
                Interval = TimeSpan.FromMilliseconds(15),
                MaxOwned = 4,
                ScanBatch = 8,
            },
            configureRoute: route => route with { LaunchSpend = 1 },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            inProcessWorker: (input, _, _) => ValueTask.FromResult(input + 1));

        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);

        await fixture.WaitForAsync("supervised spend-budget workflow completion", async () =>
        {
            var doc = await fixture.ReadRunAsync(run);
            return doc?.TerminalOutcome == Bifrost.Services.EdgeKind.Success ? doc.LastTerminalInvocation : null;
        });

        int launchCount = await SqlSupervisorAndBatchStore.CountAllLaunchesAsync(fixture.Documents, ct);
        int budgetCount = await SqlSupervisorAndBatchStore.CountBudgetsAsync(fixture.Documents, ct);

        await Assert.That(launchCount).IsGreaterThanOrEqualTo(2);
        await Assert.That(budgetCount).IsEqualTo(1);
    }

    /// <summary>
    /// Verifies that <see cref="PostgresAllocator.RenewLeaseBatchAsync"/> renews active leases in one SQL statement
    /// and excludes superseded or expired leases.
    /// </summary>
    [Test]
    public async Task BatchedDirectLeaseRenewalRenewsLiveClaimsAndDropsSupersededClaimsInOneStatement()
    {
        await using var fixture = await Fixture.StartAsync(
            allocationLimits: new() { Pool = 4, PerTenant = 4 },
            pending: new WorkflowPendingLimits { Pool = 16, PerTenant = 16, ClassWatermarks = new() { Batch = 0.5, Default = 0.75 } });
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var runA = fixture.NewRun();
        var runB = fixture.NewRun();
        await fixture.Coordinator.StartAsync(runA, Json(1), inputs);
        await fixture.Coordinator.StartAsync(runB, Json(2), inputs);

        var claims = await ClaimCarriedIntentsAsync(fixture, TimeSpan.FromSeconds(5), 4);
        await Assert.That(claims.Count).IsEqualTo(2);

        var claimB = claims.Single(c => c.Address.Scope == runB.Scope);
        await fixture.ExecuteEffectFixtureSqlAsync(
            "UPDATE bifrost_allocation.generation SET generation = generation + 1 WHERE tenant = $1 AND scope = $2",
            runB.Tenant,
            runB.Scope);

        var renewed = await PostgresAllocator.RenewLeaseBatchAsync(
            fixture.Database,
            claims,
            TimeSpan.FromSeconds(30),
            default);

        await Assert.That(renewed.Count).IsEqualTo(1);
        await Assert.That(renewed.Contains(claimB.WorkId)).IsFalse();
    }

    /// <summary>A completion holding one claim can still lock its peer while renewal waits.</summary>
    [Test]
    [Arguments("live")]
    [Arguments("superseded")]
    [Arguments("expired")]
    public async Task BatchedRenewalReleasesPeersBeforeWaitingForAContendedClaim(string state)
    {
        await using var fixture = await Fixture.StartAsync(
            allocationLimits: new() { Pool = 4, PerTenant = 4 },
            pending: new WorkflowPendingLimits { Pool = 16, PerTenant = 16, ClassWatermarks = new() { Batch = 0.5, Default = 0.75 } });
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(1), inputs);
        await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), inputs);
        var claims = await ClaimCarriedIntentsAsync(fixture, TimeSpan.FromSeconds(30), 4);
        await Assert.That(claims.Count).IsEqualTo(2);
        var free = claims[0];
        var busy = claims[1];
        await using var blockerScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
        var blocker = blockerScope.Connection;

        await using var transaction = await blocker.BeginTransactionAsync();
        await using var hold = new NpgsqlCommand(
            "SELECT 1 FROM bifrost_allocation.intent WHERE tenant = $1 AND work_id = $2 FOR UPDATE", blocker, transaction);
        PgParamBuilder.For(hold.Parameters)
            .Text(busy.Address.Tenant)
            .Uuid(busy.WorkId);
        await hold.ExecuteScalarAsync();

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        HashSet<Guid> renewed;
        var renewal = PostgresAllocator.RenewLeaseBatchAsync(fixture.Database, claims, TimeSpan.FromMinutes(3), timeout.Token);
        try
        {
            await using var waiting = fixture.Database.CreateCommand(
                "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))");
            PgParamBuilder.For(waiting.Parameters).Int(blocker.ProcessID);
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async ct => await waiting.ExecuteScalarAsync(ct) is true,
                TimeSpan.FromSeconds(30),
                timeout.Token);

            await using var peer = new NpgsqlCommand(
                """
                SELECT lease_expires_at > clock_timestamp() + interval '2 minutes'
                FROM bifrost_allocation.intent WHERE tenant = $1 AND work_id = $2 FOR UPDATE NOWAIT
                """, blocker, transaction);
            PgParamBuilder.For(peer.Parameters)
                .Text(free.Address.Tenant)
                .Uuid(free.WorkId);
            await Assert.That(await peer.ExecuteScalarAsync(timeout.Token) is true).IsTrue();
            if (state == "expired")
            {
                await using var expire = new NpgsqlCommand(
                    "UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE tenant = $1 AND work_id = $2",
                    blocker, transaction);
                PgParamBuilder.For(expire.Parameters)
                    .Text(busy.Address.Tenant)
                    .Uuid(busy.WorkId);
                await expire.ExecuteNonQueryAsync(timeout.Token);
            }
            else if (state == "superseded")
            {
                await using var change = new NpgsqlCommand(
                    "UPDATE bifrost_allocation.intent SET lease_id = gen_random_uuid() WHERE tenant = $1 AND work_id = $2",
                    blocker, transaction);
                PgParamBuilder.For(change.Parameters)
                    .Text(busy.Address.Tenant)
                    .Uuid(busy.WorkId);
                await change.ExecuteNonQueryAsync(timeout.Token);
            }

            await FencedCommit.CommitOnceAsync(transaction, timeout.Token);
        }
        finally
        {
            await transaction.DisposeAsync();
            renewed = await renewal;
        }

        await Assert.That(renewed.Contains(free.WorkId)).IsTrue();
        await Assert.That(renewed.Contains(busy.WorkId)).IsEqualTo(state == "live");
    }

    private static async Task<IReadOnlyList<SupervisedClaim>> ClaimCarriedIntentsAsync(Fixture fixture, TimeSpan duration, int limit)
    {
        var kernelService = fixture.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
        if (!kernelService.TryGetPoolKernel(fixture.PhysicalPool, out var poolKernel))
        {
            throw new InvalidOperationException($"Pool '{fixture.PhysicalPool}' is not enrolled on the embedded kernel.");
        }

        var intake = await poolKernel.ClaimCarriedStepsAsync(
            poolKernel.PoolName,
            poolKernel.ConfiguredAllocationLimits,
            poolKernel.CarrierPoolCeiling,
            duration,
            limit,
            CancellationToken.None);
        return intake.Steps.Select(step => new SupervisedClaim(step.Address, step.Claim.Work.Value, step.Claim.Lease.Value)).ToArray();
    }
}
