using Microsoft.Extensions.DependencyInjection;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;

namespace Bifrost.Durable.Tests;

// A stopping supervisor gives its claims back so another replica reclaims them on its next poll, and never while a handler in
// its own process still runs.
public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task GiveBack_RunningInProcessLaunch_CancelsItThenLetsAnotherSupervisorReclaim()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            effectPlan: new FixtureRerunEffectPlan(), inProcessWorker: async (input, _, token) =>
            {
                entered.TrySetResult();
                try
                {
                    await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
                    return input;
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    cancelled.TrySetResult();
                    throw;
                }
            });
        var claim = await StartSupervisedAsync(fixture);
        await fixture.Supervisor.AdvanceAsync(claim, ct);
        await entered.Task.WaitAsync(ct);
        await Assert.That(await fixture.Supervisor.ClaimAsync(claim.Address, claim.WorkId, ct)).IsNull();

        await using var scope = fixture.OpenEffectScope();
        var released = await SupervisorPollingService.GiveBackAsync(scope.ServiceProvider, [claim], TimeSpan.FromSeconds(10), ct);

        await Assert.That(cancelled.Task.IsCompleted).IsTrue();
        await Assert.That(released).IsEqualTo(1);
        var reclaimed = await fixture.Supervisor.ClaimAsync(claim.Address, claim.WorkId, ct);
        await Assert.That(reclaimed).IsNotNull();
        await Assert.That(reclaimed!.LeaseId).IsNotEqualTo(claim.LeaseId);
    }

    [Test]
    public async Task GiveBack_HandlerIgnoresCancellation_KeepsTheLease()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new SemaphoreSlim(0);
        await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            effectPlan: new FixtureRerunEffectPlan(), inProcessWorker: async (input, _, _) =>
            {
                entered.TrySetResult();
                await release.WaitAsync(CancellationToken.None);
                return input;
            });
        try
        {
            var claim = await StartSupervisedAsync(fixture);
            await fixture.Supervisor.AdvanceAsync(claim, ct);
            await entered.Task.WaitAsync(ct);

            await using var scope = fixture.OpenEffectScope();
            var released = await SupervisorPollingService.GiveBackAsync(scope.ServiceProvider, [claim], TimeSpan.FromMilliseconds(300), ct);

            await Assert.That(released).IsNull();
            await Assert.That(await fixture.Supervisor.ClaimAsync(claim.Address, claim.WorkId, ct)).IsNull();
        }
        finally
        {
            release.Release();
        }
    }

    [Test]
    public async Task ExpireOwnedLeases_LeaseHeldByAnotherSupervisor_LeavesItUnchanged()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits());
        var claim = await StartSupervisedAsync(fixture);
        var source = DurableWorkflowRegistration.DataSource(fixture.Services);

        await Assert.That(await PostgresAllocator.ExpireOwnedLeasesAsync(source, [claim], ct)).IsEqualTo(1);
        var next = (await fixture.Supervisor.ClaimAsync(claim.Address, claim.WorkId, ct))!;

        await Assert.That(await PostgresAllocator.ExpireOwnedLeasesAsync(source, [claim], ct)).IsEqualTo(0);
        await Assert.That(await fixture.Supervisor.ClaimAsync(claim.Address, claim.WorkId, ct)).IsNull();
        await Assert.That((await fixture.Supervisor.AdvanceAsync(claim, ct)).Disposition).IsEqualTo(SupervisorDisposition.LeaseLost);
        await Assert.That(next.LeaseId).IsNotEqualTo(claim.LeaseId);
    }
}
