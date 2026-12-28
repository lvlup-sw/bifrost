using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Effects;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task WorkerEffectKeepsAUniqueOriginalVisitAndReplayWindowAcrossCompetingClaims()
    {
        await using var fixture = await Fixture.StartAsync(effects: true, allocationLimits: new AllocationLimits { Pool = 2, PerTenant = 2 });
        var (_, left) = await StartEffectVisitAsync(fixture);
        var (_, right) = await StartEffectVisitAsync(fixture);
        var effect = NewEffect("shared-worker-effect");

        var candidates = await Task.WhenAll(fixture.Effects.AuthorizeExternalAsync(left, effect),
            fixture.Effects.AuthorizeExternalAsync(right, effect));
        await Assert.That(candidates.Count(result => result.Disposition == WorkflowEffectDisposition.SendAuthorized)).IsEqualTo(1);
        await Assert.That(candidates.Single(result => result.Disposition == WorkflowEffectDisposition.Conflict).Case).IsNull();
        var leftOwns = candidates[0].Disposition == WorkflowEffectDisposition.SendAuthorized;
        var winner = leftOwns ? left : right;
        var other = leftOwns ? right : left;
        var initial = TestValue.Required(candidates.Single(result => result.Disposition == WorkflowEffectDisposition.SendAuthorized).Case);

        var excluded = await fixture.Effects.ObserveAsync(winner, initial.Id, initial.Revision, Exclude(initial));
        await Assert.That(excluded.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        await Assert.That((await fixture.Effects.AuthorizeExternalAsync(other, effect)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Conflict);
        bool callbackRan = false;
        var transactional = await fixture.Effects.ExecuteTransactionalAsync(other, effect with { ReplayWindow = TimeSpan.Zero },
            (_, _, _) =>
            {
                callbackRan = true;
                return Task.FromResult(new WorkflowEffectObservation.Applied("fixture receipt"));
            });
        await Assert.That(transactional.Disposition).IsEqualTo(WorkflowEffectDisposition.Conflict);
        await Assert.That(callbackRan).IsFalse();
        await Assert.That(await fixture.Effects.ListVisitAsync(other.Address)).IsEmpty();

        var retried = (await fixture.Effects.AuthorizeExternalAsync(winner, effect)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(retried.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        await Assert.That(TestValue.Required(retried.Case).Id).IsEqualTo(initial.Id);
        await Assert.That(retried.Case.WorkId).IsEqualTo(winner.WorkId);
        await Assert.That(retried.Case.FirstSendAt).IsEqualTo(initial.FirstSendAt);
        await Assert.That(retried.Case.ReplayUntil).IsEqualTo(initial.ReplayUntil);
        await Assert.That(retried.Case.LastSendRevision).IsEqualTo(TestValue.Required(excluded.Case).Revision + 1L);

        var distinctItem = effect with { Key = effect.Key with { ItemKey = "another-item" } };
        await Assert.That((await fixture.Effects.AuthorizeExternalAsync(other, distinctItem)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
    }

    [Test]
    public async Task HistoricalWorkerOccurrenceCollisionsRemainReadableAndCannotOpenAnotherSend()
    {
        await using var fixture = await Fixture.StartAsync(effects: true, allocationLimits: new AllocationLimits { Pool = 2, PerTenant = 2 });
        var (_, owner) = await StartEffectVisitAsync(fixture);
        var (_, other) = await StartEffectVisitAsync(fixture);
        var effect = NewEffect("historical-collision");
        var original = (await fixture.Effects.AuthorizeExternalAsync(owner, effect)).Case ?? throw new InvalidOperationException("Expected non-null value.");
        var historicalCaseId = Guid.NewGuid();
        await fixture.ExecuteEffectFixtureSqlAsync("""
            WITH imported AS (
                INSERT INTO bifrost_effects.review_case
                    (tenant, scope, generation, invocation_id, case_id, work_id, kind, occurrence_id, item_key,
                     destination, account, adapter_version, payload_digest, replay_ticks, first_send_at, replay_until,
                     last_send_revision, revision)
                SELECT tenant, $1, $2, $3, $4, $5, kind, occurrence_id, item_key, destination, account,
                       adapter_version, payload_digest, replay_ticks, first_send_at, replay_until, 1, 1
                FROM bifrost_effects.review_case WHERE tenant = $6 AND case_id = $7
                RETURNING tenant, case_id
            )
            INSERT INTO bifrost_effects.event (tenant, case_id, revision)
            SELECT tenant, case_id, 1 FROM imported
            RETURNING case_id
            """, other.Address.Scope, other.Address.Generation, other.Address.InvocationId, historicalCaseId, other.WorkId,
            owner.Address.Tenant, original.Id);

        var imported = (await fixture.Effects.FindAsync(other.Address, historicalCaseId)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(imported.WorkId).IsEqualTo(other.WorkId);
        await Assert.That((await fixture.Effects.ObserveAsync(owner, original.Id, original.Revision, Exclude(original))).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Recorded);
        await Assert.That((await fixture.Effects.ObserveAsync(other, imported.Id, imported.Revision, Exclude(imported))).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Recorded);
        await Assert.That((await fixture.Effects.AuthorizeExternalAsync(owner, effect)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Conflict);
        await Assert.That((await fixture.Effects.AuthorizeExternalAsync(other, effect)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Conflict);

        var saved = (await fixture.Effects.FindAsync(owner.Address, original.Id)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(saved.LastSendRevision).IsEqualTo(1L);
        await Assert.That(saved.ReplayUntil).IsEqualTo(original.ReplayUntil);
        await Assert.That(TestValue.Required(await fixture.Effects.FindAsync(other.Address, historicalCaseId)).LastSendRevision).IsEqualTo(1L);
    }
}
