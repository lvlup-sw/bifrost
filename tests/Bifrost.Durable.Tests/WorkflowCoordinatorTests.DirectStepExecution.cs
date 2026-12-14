// =============================================================================
// <copyright file="WorkflowCoordinatorTests.DirectStepExecution.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Marten;
using Microsoft.Extensions.DependencyInjection;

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
            await using var query = fixture.Documents.QuerySession();
            var doc = await query.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), ct);
            return doc?.TerminalOutcome == Bifrost.Services.EdgeKind.Success ? doc.LastTerminalInvocation : null;
        });

        await Assert.That(Volatile.Read(ref executedSteps)).IsEqualTo(2);

        await using var verify = fixture.Documents.QuerySession();
        int launchCount = await verify.Query<WorkflowSupervisorLaunch>().CountAsync(ct);
        int budgetCount = await verify.Query<WorkflowSupervisorBudget>().CountAsync(ct);
        int depTransitionCount = await verify.Query<WorkflowDependencyTransition>().CountAsync(ct);
        int outputDocCount = await verify.Query<InProcessLaunchOutputDocument>().CountAsync(ct);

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
            await using var query = fixture.Documents.QuerySession();
            var doc = await query.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), ct);
            return doc?.TerminalOutcome == Bifrost.Services.EdgeKind.Success ? doc.LastTerminalInvocation : null;
        });

        await using var verify = fixture.Documents.QuerySession();
        int launchCount = await verify.Query<WorkflowSupervisorLaunch>().CountAsync(ct);
        int budgetCount = await verify.Query<WorkflowSupervisorBudget>().CountAsync(ct);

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
        await using var fixture = await StartBatchFixtureAsync(new() { Pool = 4, PerTenant = 4 });
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var runA = fixture.NewRun();
        var runB = fixture.NewRun();
        await fixture.Coordinator.StartAsync(runA, Json(1), inputs);
        await fixture.Coordinator.StartAsync(runB, Json(2), inputs);

        var claims = (await fixture.Dispatcher.GrantBatchAndClaimAsync(
            fixture.PhysicalPool,
            [DispatcherRole()],
            TimeSpan.FromSeconds(5),
            4,
            default))!;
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
}
