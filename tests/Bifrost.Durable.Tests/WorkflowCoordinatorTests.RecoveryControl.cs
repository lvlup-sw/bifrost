using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private sealed class RecoveryAccess : IWorkflowRecoveryAccess
    {
        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, WorkflowRecoveryChange change,
            CancellationToken cancellationToken) => ValueTask.FromResult(principal.ActorId == "operator" && principal.TenantId == intent.Run.Tenant);
    }

    [Test]
    public async Task OperatorControlsRunResume()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;
        var schema = "p" + Guid.NewGuid().ToString("N");
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits() with { SpendLimit = 30 };
        Task<Fixture> HostAsync() => Fixture.StartAsync(providerSchema: schema, supervisedRunner: runner, supervisedLimits: limits,
            allocationLimits: new() { Pool = 4, PerTenant = 4 }, terminalFirst: true);
        static WorkflowRecoveryControl Control(Fixture host) =>
            new(host.Services.GetRequiredService<WorkflowTransactions>(), new RecoveryAccess());
        try
        {
            var principal = new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "operator" };
            SupervisedClaim interrupted;
            SupervisedClaim other;
            WorkflowRecoveryChange pause;
            WorkflowRecoveryDecision held;
            await using (var host = await HostAsync())
            {
                interrupted = await StartSupervisedAsync(host, token: ct);
                other = await StartSupervisedAsync(host, token: ct);
                pause = new(interrupted.Address, interrupted.WorkId, Guid.NewGuid(), 1, true, "Check interrupted imports.");
                var control = Control(host);
                await Assert.That(await control.ChangeAsync(principal, pause, ct)).IsNull();
                await host.ExpireLeaseAsync(interrupted);
                await host.ExpireLeaseAsync(other);
                host.Fault.Cut(ExecutionTransaction.Resume, "workflow-recovery-control");
                await Assert.ThrowsAsync<FixtureFault>(() => control.ChangeAsync(principal, pause, ct));
                held = (await control.ChangeAsync(principal, pause, ct))!;
                await Assert.That(held.Revision).IsEqualTo(2);
                await Assert.That(await host.ClaimAsync(principal.TenantId, interrupted.WorkId)).IsNull();
            }

            await using var peer = await HostAsync();
            var controller = Control(peer);
            var supervisor = peer.Supervisor;
            runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
            await Assert.That(await controller.ChangeAsync(principal, pause, ct)).IsEqualTo(held);
            await Assert.That(await supervisor.ClaimAsync(interrupted.Address, interrupted.WorkId, ct)).IsNull();
            await FinishAsync(other);
            var resume = pause with { Pause = false, DecisionId = Guid.NewGuid(), Reason = "Import is safe.", ExpectedRunRevision = held.Revision };
            await Assert.That(await controller.ChangeAsync(principal with { TenantId = "foreign" }, resume, ct)).IsNull();
            await Assert.That(await controller.ChangeAsync(principal with { ActorId = "reader" }, resume, ct)).IsNull();
            await Assert.That(await controller.ChangeAsync(principal, resume with { ExpectedRunRevision = 1 }, ct)).IsNull();
            await Assert.That(await supervisor.ClaimAsync(interrupted.Address, interrupted.WorkId, ct)).IsNull();
            var decisions = await Task.WhenAll(controller.ChangeAsync(principal, resume, ct), controller.ChangeAsync(principal, resume, ct));
            await Assert.That(decisions[0]!.Revision).IsEqualTo(3);
            await Assert.That(decisions[1]).IsEqualTo(decisions[0]);
            await FinishAsync(interrupted);
            var audit = (await peer.ReadVisitAsync(interrupted.Address.InvocationId))!.RecoveryDecisions;
            await Assert.That(audit.Length).IsEqualTo(2);
            await Assert.That(audit[0]).IsEqualTo(held);
            await Assert.That(audit[1]).IsEqualTo(decisions[0]);
            await Assert.That(runner.StartCount).IsEqualTo(2);

            async Task FinishAsync(SupervisedClaim old)
            {
                var fresh = (await supervisor.ClaimAsync(old.Address, old.WorkId, ct))!;
                await Assert.That(fresh.LeaseId).IsNotEqualTo(old.LeaseId);
                var launch = (await supervisor.AdvanceAsync(fresh, ct)).LaunchId!.Value;
                runner.Succeed(launch, 27);
                await Assert.That((await supervisor.AdvanceAsync(fresh, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
                await peer.Coordinator.ResumeAsync(new(fresh.Address, fresh.WorkId, 1), cancellationToken: ct);
            }
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }
}
