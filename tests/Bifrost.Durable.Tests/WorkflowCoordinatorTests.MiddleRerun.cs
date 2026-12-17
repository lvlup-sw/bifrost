using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task OperatorRetriesOnlyFailedActivity()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits() with { SpendLimit = 40, ReviewFailedActivities = true },
            service: CompileThreeStepWorkflow(), effects: true, effectPlan: new FixtureRerunEffectPlan(),
            rerunAccess: new FixtureRerunAccess());
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var first = await StartSupervisedAsync(fixture, token: ct);
        var run = (await fixture.ReadVisitAsync(first.Address.InvocationId))!.Visit.Intent.Run;
        await ExecuteAsync(first, false);
        var evidence = await fixture.FindOutcomeAsync(run.Tenant, first.WorkId, 1);
        var middle = await ClaimCurrentAsync();
        await ExecuteAsync(middle, true);
        var command = new WorkflowWorkRerun(middle.Address, middle.WorkId, Guid.NewGuid(), 1, "Retry after verifying no external writes.");
        var principal = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "operator" };
        await using var scope = fixture.OpenEffectScope();
        var reruns = scope.ServiceProvider.GetRequiredService<DurableWorkReruns>();
        await Assert.That((await reruns.IssueAsync(principal with { TenantId = "foreign" }, command, ct)).Status)
            .IsEqualTo(WorkflowWorkRerunStatus.NotFound);
        var decisions = await Task.WhenAll(Enumerable.Range(0, 3).Select(_ => reruns.IssueAsync(principal, command, ct)));
        var child = decisions.Single(d => d.Status == WorkflowWorkRerunStatus.Issued).Receipt!;
        await Assert.That(decisions.Count(d => d.Status == WorkflowWorkRerunStatus.Existing && d.Receipt == child)).IsEqualTo(2);
        await Assert.That(child.Lineage).IsEqualTo(new WorkflowWorkLineage(middle.WorkId, middle.WorkId));
        var replacement = (await supervisor.ClaimAsync(child.Child, child.Allocation.WorkId, ct))!;
        await ExecuteAsync(replacement, false);
        var last = await ClaimCurrentAsync();
        await ExecuteAsync(last, false);
        await Assert.That((await fixture.ReadRunAsync(run))!.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(await fixture.FindOutcomeAsync(run.Tenant, first.WorkId, 1)).IsEqualTo(evidence);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(4L);
        await Assert.That(runner.StartCount).IsEqualTo(4);
        await Assert.That(runner.CountFor(first.Address)).IsEqualTo(1);
        await Assert.That(runner.CountFor(last.Address)).IsEqualTo(1);
        await Assert.That((await reruns.IssueAsync(principal, command, ct)).Receipt).IsEqualTo(child);

        async Task<SupervisedClaim> ClaimCurrentAsync()
        {
            var id = (await fixture.ReadRunAsync(run))!.CurrentInvocation!.Value;
            var work = await fixture.WaitForAsync("next step", async () => (await fixture.ReadVisitAsync(id))?.Visit.WorkId, ct);
            return (await supervisor.ClaimAsync((await fixture.ReadVisitAsync(id))!.Visit.Intent.Address, work, ct))!;
        }

        async Task ExecuteAsync(SupervisedClaim claim, bool fail)
        {
            var launch = (await supervisor.AdvanceAsync(claim, ct)).LaunchId!.Value;
            if (fail) runner.Fail(launch);
            else runner.Succeed(launch, 27);
            await Assert.That((await supervisor.AdvanceAsync(claim, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
            await Assert.That((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1))!.Outcome.Kind)
                .IsEqualTo(fail ? AllocationOutcomeKind.ReviewRequired : AllocationOutcomeKind.Succeeded);
            await fixture.Coordinator.ResumeAsync(new(claim.Address, claim.WorkId, 1), cancellationToken: ct);
        }
    }
}
