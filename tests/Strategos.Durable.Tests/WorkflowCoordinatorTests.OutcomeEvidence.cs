using Marten;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Effects;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task ExactEffectOutcomeCommitsSelectedAppliedEventWithResultAndCompensatesOnlyIt()
    {
        var plan = new CompensationEffectPlan();
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            effects: true, effectPlan: plan, terminalFirst: true, exactEvidence: true);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var launched = await fixture.Supervisor.AdvanceAsync(claim);
        var effectOccurrence = runner.EffectIdFor(launched.LaunchId!.Value);
        var selected = await ApplyExactEffectAsync(fixture, claim, effectOccurrence, "first");
        var sibling = await ApplyExactEffectAsync(fixture, claim, effectOccurrence, "second");
        await Assert.That(selected.Id).IsNotEqualTo(sibling.Id);

        var proof = new OutcomeNotification(claim.Address, claim.WorkId, 1);
        var run = (await fixture.ReadVisitAsync(claim.Address.InvocationId))!.Visit.Intent.Run;
        var compensate = new DurableCompensationRequest(Guid.NewGuid(), "operator",
            new HashSet<string> { DurableCoordinator.CompensationGrant }, proof);
        plan.Selected = "second";
        runner.Succeed(launched.LaunchId.Value, 27);
        fixture.Fault.Cut(ExecutionTransaction.Outcome, "outcome-notice");
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Supervisor.AdvanceAsync(claim));
        await Assert.That(await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)).IsNull();
        await Assert.That(await fixture.ReadExactEffectAsync(proof)).IsNull();
        using (var documents = fixture.Documents.QuerySession())
        {
            await Assert.That(await documents.Query<WorkflowResultDocument>().AnyAsync(
                result => result.Address.InvocationId == claim.Address.InvocationId)).IsFalse();
        }

        await Assert.That((await fixture.Coordinator.CancelAndCompensateAsync(run, compensate)).Applied).IsFalse();
        var settled = await fixture.Supervisor.AdvanceAsync(claim);
        await Assert.That(settled.Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That(await fixture.ReadExactEffectAsync(proof)).IsEqualTo(selected.Id.ToString("N"));
        await Assert.That(await fixture.ReadExactEffectAsync(proof with { Revision = 2 })).IsNull();
        await Assert.That(await fixture.ReadExactEffectAsync(proof with { WorkId = Guid.NewGuid() })).IsNull();
        await Assert.That(await fixture.ReadExactEffectAsync(proof with { Address = claim.Address with { Tenant = "other" } })).IsNull();
        await Assert.That(await fixture.ReadExactEffectAsync(proof with { Address = claim.Address with { Scope = "other" } })).IsNull();
        await Assert.That(await fixture.ReadExactEffectAsync(proof with { Address = claim.Address with { Generation = 2 } })).IsNull();
        await Assert.That(await fixture.ReadExactEffectAsync(proof with { Address = claim.Address with { InvocationId = Guid.NewGuid() } })).IsNull();

        var compensated = await fixture.Coordinator.CancelAndCompensateAsync(run, compensate);
        await Assert.That(compensated.Applied).IsTrue();
        await Assert.That(compensated.Receipt!.Effect).IsEqualTo(selected.Id.ToString("N"));
        await Assert.That(compensated.Receipt.State.GetInt32()).IsEqualTo(-27);
    }

    [Test]
    public async Task ExactEffectOutcomeEscalatesWhenOnlyAnUnrelatedSiblingApplied()
    {
        var plan = new CompensationEffectPlan();
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            effects: true, effectPlan: plan, terminalFirst: true, exactEvidence: true);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var launched = await fixture.Supervisor.AdvanceAsync(claim);
        await ApplyExactEffectAsync(fixture, claim, runner.EffectIdFor(launched.LaunchId!.Value), "second");
        runner.Succeed(launched.LaunchId.Value, 27);
        await Assert.That((await fixture.Supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1))!.Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.ReviewRequired);
        await Assert.That(await fixture.ReadExactEffectAsync(new(claim.Address, claim.WorkId, 1))).IsNull();
    }

    [Test]
    public async Task ExactEffectOutcomeDoesNotInferFromASoleAppliedCaseOnOrdinarySuccess()
    {
        await using var fixture = await Fixture.StartAsync(effects: true, exactEvidence: true);
        var (intent, claim) = await StartEffectVisitAsync(fixture);
        await ApplyExactEffectAsync(fixture,
            new SupervisedClaim(claim.Address, claim.WorkId, claim.LeaseId), Guid.NewGuid(), "first");
        var ordinary = await fixture.Writer.CompleteAsync(intent.Address, claim.WorkId, claim.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(27)));
        await Assert.That(ordinary.Status).IsEqualTo(OutcomeStatus.Applied);
        var proof = new OutcomeNotification(claim.Address, claim.WorkId, 1);
        var compensate = new DurableCompensationRequest(Guid.NewGuid(), "operator",
            new HashSet<string> { DurableCoordinator.CompensationGrant }, proof);
        await Assert.That((await fixture.Coordinator.CancelAndCompensateAsync(intent.Run, compensate)).Applied).IsFalse();
        await Assert.That(await fixture.ReadExactEffectAsync(new(claim.Address, claim.WorkId, 1))).IsNull();
    }

    private static async Task<WorkflowEffectCase> ApplyExactEffectAsync(
        Fixture fixture, SupervisedClaim claim, Guid occurrence, string item)
    {
        var authority = new WorkflowEffectClaim(claim.Address, claim.WorkId, claim.LeaseId);
        var authorized = await fixture.Effects.AuthorizeExternalAsync(authority, SupervisorEffectPlan.Create(occurrence, item));
        await Assert.That(authorized.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        var effect = authorized.Case!;
        var observed = await fixture.Effects.ObserveAsync(authority, effect.Id, effect.Revision, Applied(effect));
        await Assert.That(observed.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        return observed.Case!;
    }

    private sealed class CompensationEffectPlan : IWorkerEffectPlan
    {
        public string Selected { get; set; } = "first";

        public IReadOnlyCollection<WorkflowEffectIntent> Describe(IsolatedWorkerRequest request) =>
            [SupervisorEffectPlan.Create(request.EffectId, "first"), SupervisorEffectPlan.Create(request.EffectId, "second")];

        public WorkflowEffectKey SelectCompensableEffect(IsolatedWorkerRequest request) => new(request.EffectId, this.Selected);
    }
}
