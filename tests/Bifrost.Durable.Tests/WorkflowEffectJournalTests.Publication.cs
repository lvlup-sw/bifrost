using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task PublicationCommitsOneSendAndBlocksTheNextGenerationUntilExactLateEvidence()
    {
        await using var fixture = await Fixture.StartAsync(effects: true, terminalFirst: true);
        var run = fixture.NewRun();
        var original = await FinishPublicationSourceAsync(fixture, run);
        var intent = NewEffect("publish-original") with { ReplayWindow = TimeSpan.Zero };
        var forged = original with { WorkflowRevision = original.WorkflowRevision + 1 };
        await Assert.That(await fixture.Effects.ReadPublicationCaseAsync(original, intent.Key)).IsNull();
        await Assert.That((await fixture.Effects.AuthorizePublicationAsync(forged, intent)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Ineligible);

        fixture.Fault.Cut(ExecutionTransaction.Resume, "publication-anchor");
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Effects.AuthorizePublicationAsync(original, intent));
        await Assert.That(await fixture.Effects.ListVisitAsync(original.Outcome.Address)).IsEmpty();

        var concurrent = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => fixture.Effects.AuthorizePublicationAsync(original, intent)));
        var accepted = concurrent.Single(item => item.Disposition == WorkflowEffectDisposition.SendAuthorized).Case!;
        await Assert.That(concurrent.Count(item => item.Disposition == WorkflowEffectDisposition.Existing)).IsEqualTo(3);
        await Assert.That(concurrent.All(item => item.Case?.Id == accepted.Id)).IsTrue();
        await Assert.That(accepted.WorkId).IsEqualTo(original.Outcome.WorkId);
        var recovered = await fixture.Effects.ReadPublicationCaseAsync(original, intent.Key);
        await Assert.That(recovered?.Id).IsEqualTo(accepted.Id);
        await Assert.That(recovered?.Revision).IsEqualTo(accepted.Revision);
        await Assert.That(await fixture.Effects.ReadPublicationCaseAsync(forged, intent.Key)).IsNull();
        await Assert.That((await fixture.Effects.ObservePublicationAsync(original, accepted.Id, accepted.Revision,
            new WorkflowEffectObservation.ProvenNotApplied("empty lookup", accepted.LastSendRevision!.Value))).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Ineligible);

        var unknown = (await fixture.Effects.ObservePublicationAsync(original, accepted.Id, accepted.Revision,
            new WorkflowEffectObservation.Unknown("lookup empty while original delivery is delayed"))).Case!;
        var nextRun = run with { Generation = run.Generation + 1 };
        var next = await FinishPublicationSourceAsync(fixture, nextRun);
        await Assert.That(await fixture.Effects.ReadPublicationAnchorAsync(original.Run)).IsEqualTo(original);
        var nextIntent = NewEffect("publish-successor");
        await Assert.That((await fixture.Effects.AuthorizePublicationAsync(original, intent)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Ineligible);
        var blocked = await fixture.Effects.AuthorizePublicationAsync(next, nextIntent);
        await Assert.That(blocked.Disposition).IsEqualTo(WorkflowEffectDisposition.BlockedByPriorPublication);
        await Assert.That(blocked.Case!.Id).IsEqualTo(accepted.Id);
        await Assert.That(blocked.Case.Address).IsEqualTo(original.Outcome.Address);
        await Assert.That(await fixture.Effects.ReadPublicationAnchorAsync(blocked.Case.Address, blocked.Case.Id)).IsEqualTo(original);
        await Assert.That(await fixture.Effects.ReadPublicationAnchorAsync(blocked.Case.Address with { Tenant = "other" }, blocked.Case.Id))
            .IsNull();

        var independent = await FinishPublicationSourceAsync(fixture, fixture.NewRun());
        await Assert.That((await fixture.Effects.AuthorizePublicationAsync(independent, nextIntent)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.SendAuthorized);

        var receipt = Applied(accepted);
        var otherActivation = original with { Run = original.Run with { ActivationId = new string('f', 64) } };
        await Assert.That((await fixture.Effects.ObservePublicationAsync(otherActivation, accepted.Id, unknown.Revision, receipt)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Ineligible);
        await Assert.That((await fixture.Effects.ObservePublicationAsync(original, accepted.Id, accepted.Revision, receipt)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Conflict);
        await Assert.That((await fixture.Effects.DecideAsync(original.Outcome.Address, accepted.Id, Decision(unknown, receipt))).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Ineligible);
        await Assert.That((await fixture.Effects.ObservePublicationAsync(original, accepted.Id, unknown.Revision, receipt)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Recorded);
        await Assert.That((await fixture.Effects.AuthorizePublicationAsync(next, nextIntent)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
    }

    [Test]
    public async Task PublicationRequiresTheExactCommittedTypedResult()
    {
        await using var fixture = await Fixture.StartAsync(effects: true, terminalFirst: true);
        var original = await FinishPublicationSourceAsync(fixture, fixture.NewRun());
        await using (var session = fixture.Documents.LightweightSession())
        {
            session.Delete<WorkflowResultDocument>($"{original.Outcome.WorkId:N}:{original.Outcome.Revision}");
            await session.SaveChangesAsync();
        }

        await Assert.That(await fixture.Effects.ReadPublicationAnchorAsync(original.Run)).IsNull();
        await Assert.That((await fixture.Effects.AuthorizePublicationAsync(original, NewEffect("missing-result"))).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Ineligible);
    }

    private static async Task<WorkflowPublicationAnchor> FinishPublicationSourceAsync(Fixture fixture, WorkflowRunIdentity run)
    {
        var intent = (await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        await Assert.That(await fixture.Effects.ReadPublicationAnchorAsync(intent.Run)).IsNull();
        var work = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!.WorkId;
        var lease = (await fixture.ClaimAsync(run.Tenant, work))!;
        var outcome = await fixture.Writer.CompleteAsync(intent.Address, work, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(11)));
        var notice = new OutcomeNotification(intent.Address, work, outcome.Receipt!.Revision);
        await Assert.That((await fixture.Coordinator.ResumeAsync(notice)).Disposition).IsEqualTo(ContinuationDisposition.Selected);
        var anchor = await fixture.Effects.ReadPublicationAnchorAsync(intent.Run);
        await Assert.That(anchor?.Outcome).IsEqualTo(notice);
        return anchor!;
    }
}
