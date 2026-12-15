using Bifrost.Testing;
using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Services;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DurableOperatorRoutesCarryTheSharedProviderProtocol(bool consumeCancellation)
    {
        string pool = "parity-" + Guid.NewGuid().ToString("N");
        var compiled = Compile();
        var access = new FixturePoolSearchAccess { PhysicalPool = pool, Discovery = true };
        await using var fixture = await Fixture.StartAsync(service: compiled, physicalPool: pool, remoteAccess: access,
            poolSearchAccess: access, countAccess: new FixtureCountAccess(pool), allocationLimits: new AllocationLimits { Pool = 2, PerTenant = 2 },
            operatorParity: true);
        var start = DateTimeOffset.UtcNow.AddSeconds(-1);
        var window = Inputs(start.AddMinutes(5));
        var first = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(1), window))!;
        var firstId = (await fixture.Dispatcher.AdmitAsync(new(first.Address))).Receipt!.WorkId;
        var last = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), window))!;
        var lastId = (await fixture.Dispatcher.AdmitAsync(new(last.Address))).Receipt!.WorkId;
        await using var app = await StartProducerAdmissionAsync(compiled, fixture, CancellationToken.None);
        using var authorized = Connect("producer-fixture");
        using var denied = Connect("other-actor-fixture");
        await BifrostOperatorParity.CheckAsync(authorized, denied, ToWire(first).Job, first.Run.Tenant, pool, start, firstId,
            lastId, Guid.NewGuid(), 0);

        if (consumeCancellation)
        {
            await fixture.Coordinator.ResumeAsync(new(first.Address, firstId, 1));
            await Assert.That((await fixture.ReadRunAsync(first.Run))!.TerminalOutcome).IsEqualTo(EdgeKind.Cancelled);
        }

        var job = ToWire(first).Job;
        var occupying = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(7), window))!;
        var occupyingWork = (await fixture.Dispatcher.AdmitAsync(new(occupying.Address))).Receipt!.WorkId;
        var issuer = new BifrostEffectFreeRerunClient(authorized);
        var full = await issuer.IssueAsync(new EffectFreeRerunTarget { Job = job, WorkId = firstId, DecisionId = Guid.NewGuid() }, new(1, "capacity checked"));
        await Assert.That(full.Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.Full);
        await Assert.That((await fixture.ReadVisitAsync(first.InvocationId))!.IssuedRerun).IsNull();
        await new BifrostWorkStopClient(authorized).RequestStopAsync(new WorkDecisionTarget { Job = job, WorkId = occupyingWork, DecisionId = Guid.NewGuid() }, "release capacity");
        var childId = await BifrostOperatorParity.ReplaceUnstartedAsync(authorized, job, firstId);
        var child = (await fixture.ReadVisitAsync((await fixture.ReadVisitAsync(first.InvocationId))!.IssuedRerun!.Receipt.Child.InvocationId))!;
        await Assert.That(child.Visit.WorkId).IsEqualTo(childId);
        await Assert.That(child.RerunLineage).IsEqualTo(new WorkflowWorkLineage(firstId, firstId));
        await Assert.That(child.Visit.Intent.InputBytes.AsSpan().SequenceEqual(first.InputBytes.AsSpan())).IsTrue();
        await Assert.That(child.Visit.Intent.Executable).IsEqualTo(first.Executable);
        await Assert.That(child.Visit.Intent.AdmissionDeadline).IsEqualTo(first.AdmissionDeadline);
        await Assert.That((await fixture.ReadRunAsync(child.Visit.Intent.Run))!.CurrentInvocation).IsEqualTo(child.Id);
        await Assert.That(child.Visit.Intent.Run.Scope != first.Run.Scope).IsEqualTo(consumeCancellation);
        await Assert.That((await fixture.ReadRunAsync(first.Run))!.CurrentInvocation).IsEqualTo(consumeCancellation ? (Guid?)null : child.Id);
        var lease = await fixture.ClaimAsync(last.Run.Tenant, lastId, TimeSpan.FromMilliseconds(10));
        await Assert.That(lease).IsNotNull();
        var stop = await new BifrostWorkStopClient(authorized).RequestStopAsync(new WorkDecisionTarget { Job = job, WorkId = lastId, DecisionId = Guid.NewGuid() }, "prior worker");
        await Assert.That(stop.Audit!.Outcome).IsEqualTo(OutcomeKindV1.ReviewRequired);
        var ineligible = await new BifrostEffectFreeRerunClient(authorized).IssueAsync(new EffectFreeRerunTarget { Job = job, WorkId = lastId, DecisionId = Guid.NewGuid() }, new(1, "unknown outcome"));
        await Assert.That(ineligible.Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.Ineligible);

        HttpClient Connect(string token) => new()
        {
            BaseAddress = new(app.Urls.Single()),
            DefaultRequestHeaders = { Authorization = new("Bearer", token) },
        };
    }

    [Test]
    public async Task CancellationReplacementProtectsTheAuthoredSuccessorAndNewerGeneration()
    {
        var compiled = Compile(cancellationSuccessor: true);
        var pool = "stop-branch-" + Guid.NewGuid().ToString("N");
        var policy = new FixturePoolSearchAccess { PhysicalPool = pool, Discovery = true };
        await using var fixture = await Fixture.StartAsync(service: compiled, physicalPool: pool, remoteAccess: policy, operatorParity: true);
        var run = fixture.NewRun();
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var first = (await fixture.Coordinator.StartAsync(run, Json(3), window))!;
        var work = (await fixture.Dispatcher.AdmitAsync(new(first.Address))).Receipt!.WorkId;
        var actor = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "producer" };
        var job = ToWire(first).Job;
        await fixture.WorkStop!.RequestStopAsync(actor, job, work, Guid.NewGuid(), "withdraw");
        var request = new JobEffectFreeRerunRequestV1(1, "replace");
        var action = Guid.NewGuid();
        var reruns = fixture.EffectFreeReruns!;
        await Assert.That((await reruns.IssueEffectFreeRerunAsync(actor, new EffectFreeRerunTarget { Job = job, WorkId = work, DecisionId = action }, request)).Status)
            .IsEqualTo(RemoteJobEffectFreeRerunStatus.Ineligible);
        var successor = (await fixture.Coordinator.ResumeAsync(new(first.Address, work, 1))).Mutation!.NextIntent!;
        await Assert.That((await reruns.IssueEffectFreeRerunAsync(actor, new EffectFreeRerunTarget { Job = job, WorkId = work, DecisionId = action }, request)).Status)
            .IsEqualTo(RemoteJobEffectFreeRerunStatus.Ineligible);
        await Assert.That((await fixture.ReadRunAsync(run))!.CurrentInvocation).IsEqualTo(successor.InvocationId);
        await fixture.Coordinator.StartAsync(run with { Generation = 2 }, Json(4), window);
        await Assert.That((await reruns.IssueEffectFreeRerunAsync(actor, new EffectFreeRerunTarget { Job = job, WorkId = work, DecisionId = action }, request)).Status)
            .IsEqualTo(RemoteJobEffectFreeRerunStatus.Conflict);
        await Assert.That((await fixture.ReadVisitAsync(first.InvocationId))!.IssuedRerun).IsNull();
    }

    private sealed class ParityAuthority : IRemoteWorkflowWorkStopAccess, IRemoteWorkflowActionAuditAccess, IWorkflowWorkRerunAccess,
        IRemoteWorkflowWorkReviewAccess
    {
        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, Guid decisionId, RemoteJobReviewOutcome outcome,
            string reason, CancellationToken ct) =>
            this.AllowsAsync(principal, intent, decisionId, ct);

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, WorkflowWorkRerun rerun, CancellationToken ct) =>
            this.AllowsAsync(principal, intent, rerun.DecisionId, ct);

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, Guid decisionId, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == intent.Run.Tenant && principal.ActorId == "producer");

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, Guid decisionId, string reason, CancellationToken ct) =>
            this.AllowsAsync(principal, intent, decisionId, ct);
    }
}
