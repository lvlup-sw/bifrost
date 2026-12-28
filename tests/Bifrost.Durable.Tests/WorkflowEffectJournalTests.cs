using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static readonly WorkflowEffectDestination EffectDestination = new("fixture", "account", "v1");

    [Test]
    public async Task EffectJournalEffectSendRequiresTheExactOccurrenceAndVerifiedExclusionWithinItsOriginalWindow()
    {
        await using var fixture = await Fixture.StartAsync(effects: true);
        var (intent, claim) = await StartEffectVisitAsync(fixture);
        var effect = NewEffect("main");
        var competing = await Task.WhenAll(fixture.Effects.AuthorizeExternalAsync(claim, effect),
            fixture.Effects.AuthorizeExternalAsync(claim, effect));
        var initial = competing.Single(item => item.Disposition == WorkflowEffectDisposition.SendAuthorized).Case ?? throw new InvalidOperationException("Expected non-null value.");
        var existing = TestValue.Required(competing.Single(item => item.Disposition == WorkflowEffectDisposition.Existing).Case);
        await Assert.That(initial.Id).IsEqualTo(existing.Id);
        await Assert.That(initial.FirstSendAt).IsEqualTo(existing.FirstSendAt);
        await Assert.That(initial.ReplayUntil).IsEqualTo(existing.ReplayUntil);
        await Assert.That((await fixture.Effects.AuthorizeExternalAsync(claim,
            effect with { PayloadDigest = Digest("different") })).Disposition).IsEqualTo(WorkflowEffectDisposition.Conflict);
        await Assert.That((await fixture.Effects.AuthorizeExternalAsync(claim,
            effect with { Destination = EffectDestination with { Account = "wrong" } })).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Ineligible);
        await Assert.That((await fixture.Effects.ObserveAsync(claim, initial.Id, initial.Revision,
            new WorkflowEffectObservation.ProvenNotApplied("empty lookup", initial.LastSendRevision ?? throw new InvalidOperationException("Expected non-null value.")))).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Ineligible);

        var ambiguous = TestValue.Required((await fixture.Effects.ObserveAsync(claim, initial.Id, initial.Revision,
            new WorkflowEffectObservation.Unknown("original send could still arrive"))).Case);
        await Assert.That((await fixture.Effects.AuthorizeExternalAsync(claim, effect)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Existing);

        var excluded = TestValue.Required((await fixture.Effects.ObserveAsync(claim, initial.Id, ambiguous.Revision, Exclude(initial))).Case);
        var repeated = TestValue.Required((await fixture.Effects.AuthorizeExternalAsync(claim, effect)).Case);
        await Assert.That(repeated.Id).IsEqualTo(initial.Id);
        await Assert.That(repeated.FirstSendAt).IsEqualTo(initial.FirstSendAt);
        await Assert.That(repeated.ReplayUntil).IsEqualTo(initial.ReplayUntil);
        await Assert.That(repeated.LastSendRevision).IsEqualTo(excluded.Revision + 1);
        await Assert.That((await fixture.Effects.ObserveAsync(claim, repeated.Id, repeated.Revision, Exclude(initial))).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Ineligible);

        var expiring = NewEffect("short") with { ReplayWindow = TimeSpan.FromMicroseconds(1) };
        var shortEffect = TestValue.Required((await fixture.Effects.AuthorizeExternalAsync(claim, expiring)).Case);
        var beforeLeaseLoss = await fixture.Effects.ObserveAsync(claim, shortEffect.Id, shortEffect.Revision, Exclude(shortEffect));
        await Assert.That(beforeLeaseLoss.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);

        await fixture.ExecuteEffectFixtureSqlAsync("""
            UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second'
            WHERE tenant = $1 AND work_id = $2 RETURNING lease_id
            """, claim.Address.Tenant, claim.WorkId);
        await Assert.That((await fixture.Effects.ObserveAsync(claim, repeated.Id, repeated.Revision, Applied(repeated))).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Ineligible);

        var nextLease = (await fixture.ClaimAsync(claim.Address.Tenant, claim.WorkId)) ?? throw new InvalidOperationException("Expected non-null value.");
        var replacement = claim with { LeaseId = nextLease.LeaseId };
        await using var recoveringScope = fixture.OpenEffectScope();
        var restoredJournal = recoveringScope.ServiceProvider.GetRequiredService<WorkflowEffectJournal>();
        var expiredReplay = await restoredJournal.AuthorizeExternalAsync(replacement, expiring);
        await Assert.That(expiredReplay.Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);
        await Assert.That(expiredReplay.Case?.ReplayUntil).IsEqualTo(shortEffect.ReplayUntil);
        var applied = await restoredJournal.ObserveAsync(replacement, repeated.Id, repeated.Revision, Applied(repeated));
        await Assert.That(applied.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        var journal = await restoredJournal.ListVisitAsync(intent.Address);
        await Assert.That(journal.Count).IsEqualTo(2);
        await Assert.That(journal.All(item => item.Age >= TimeSpan.Zero)).IsTrue();
        await Assert.That(await restoredJournal.ListVisitAsync(intent.Address with { Tenant = "other" })).IsEmpty();
    }

    [Test]
    public async Task EffectJournalTransactionalEffectAndJournalRollBackTogether()
    {
        await using var fixture = await Fixture.StartAsync(effects: true);
        await fixture.ExecuteEffectFixtureSqlAsync("""
            CREATE TABLE IF NOT EXISTS public.bifrost_fixture_write (effect_id uuid PRIMARY KEY)
            """);
        var (_, claim) = await StartEffectVisitAsync(fixture);
        var effect = NewEffect("sql") with { ReplayWindow = TimeSpan.Zero };
        Guid effectId = Guid.Empty;

        async Task<WorkflowEffectObservation.Applied> ApplyAsync(NpgsqlTransaction transaction, Guid id, CancellationToken ct)
        {
            effectId = id;
            await using var insert = new NpgsqlCommand(
                "INSERT INTO public.bifrost_fixture_write (effect_id) VALUES ($1)", transaction.Connection, transaction);
            PgParamBuilder.For(insert.Parameters).Uuid(id);
            await insert.ExecuteNonQueryAsync(ct);
            return new("same-transaction:" + id.ToString("N"));
        }

        fixture.Fault.Cut(ExecutionTransaction.Outcome);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Effects.ExecuteTransactionalAsync(claim, effect, ApplyAsync));
        await Assert.That(await fixture.Effects.FindAsync(claim.Address, effectId)).IsNull();
        await Assert.That(await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM public.bifrost_fixture_write WHERE effect_id = $1", effectId)).IsEqualTo((object)0L);
        var committed = await fixture.Effects.ExecuteTransactionalAsync(claim, effect, ApplyAsync);
        await Assert.That(committed.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        await Assert.That((committed.Case ?? throw new InvalidOperationException("Expected non-null value.")).Id).IsEqualTo(effectId);
        await Assert.That((await fixture.Effects.ExecuteTransactionalAsync(claim, effect, ApplyAsync)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Existing);
        await Assert.That(await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM public.bifrost_fixture_write WHERE effect_id = $1", effectId)).IsEqualTo((object)1L);
    }

    [Test]
    public async Task EffectJournalOperatorEvidenceCommitsWithPinnedResultAndOutcomeOnlyAfterAllSiblingsAreResolved()
    {
        await using var fixture = await Fixture.StartAsync(effects: true);
        var (intent, claim) = await StartEffectVisitAsync(fixture);
        var firstEffect = NewEffect("one");
        var secondEffect = NewEffect("two") with { Key = firstEffect.Key with { ItemKey = "two" } };
        var one = (await fixture.Effects.AuthorizeExternalAsync(claim, firstEffect)).Case ?? throw new InvalidOperationException("Expected non-null value.");
        var two = (await fixture.Effects.AuthorizeExternalAsync(claim, secondEffect)).Case ?? throw new InvalidOperationException("Expected non-null value.");
        var review = await fixture.Writer.CompleteAsync(intent.Address, claim.WorkId, claim.LeaseId,
            new(AllocationOutcomeKind.ReviewRequired, Reason: "unresolved write"));
        var firstDecision = Decision(one, Applied(one));
        var secondDecision = Decision(two, Applied(two));
        var complete = new WorkflowEffectCompletion(claim.WorkId, 1, WorkflowEffectResolution.ConfirmResult, new(Schema, Json(37)));

        await Assert.That((await fixture.Effects.DecideAsync(intent.Address, one.Id, firstDecision, complete)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Conflict);
        await Assert.That(((await fixture.Effects.FindAsync(intent.Address, one.Id)) ?? throw new InvalidOperationException("Expected non-null value.")).Revision).IsEqualTo(one.Revision);
        var uncertainty = Decision(one, new WorkflowEffectObservation.Unknown("waiting for destination evidence"));
        var firstReceipt = await fixture.Effects.DecideAsync(intent.Address, one.Id, uncertainty);
        await Assert.That(firstReceipt.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        await Assert.That((await fixture.Effects.DecideAsync(intent.Address, one.Id,
            firstDecision with { ExpectedRevision = firstReceipt.CaseRevision ?? throw new InvalidOperationException("Expected non-null value.") })).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Recorded);

        var priorAudit = await fixture.Effects.FindDecisionAuditAsync(intent.Address, one.Id, uncertainty.DecisionId);
        await Assert.That((priorAudit ?? throw new InvalidOperationException("Expected non-null value.")).Observation).IsEqualTo(uncertainty.Observation);
        await Assert.That(priorAudit.Receipt).IsEqualTo(firstReceipt);
        await Assert.That((await fixture.Effects.DecideAsync(intent.Address, two.Id, secondDecision, complete with { Result = null })).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Conflict);
        await Assert.That(await fixture.FindOutcomeAsync(intent.Run.Tenant, claim.WorkId, 2)).IsNull();

        fixture.Fault.Cut(ExecutionTransaction.Outcome);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Effects.DecideAsync(intent.Address, two.Id, secondDecision, complete));
        await Assert.That(await fixture.FindOutcomeAsync(intent.Run.Tenant, claim.WorkId, 2)).IsNull();
        await Assert.That(await fixture.Effects.FindDecisionAuditAsync(intent.Address, two.Id, secondDecision.DecisionId)).IsNull();
        await Assert.That(((await fixture.Effects.FindAsync(intent.Address, two.Id)) ?? throw new InvalidOperationException("Expected non-null value.")).Revision).IsEqualTo(two.Revision);
        var competing = secondDecision with { DecisionId = Guid.NewGuid(), Actor = "other" };
        var results = await Task.WhenAll(fixture.Effects.DecideAsync(intent.Address, two.Id, secondDecision, complete),
            fixture.Effects.DecideAsync(intent.Address, two.Id, competing, complete));
        var winner = results[0].Disposition == WorkflowEffectDisposition.Recorded ? secondDecision : competing;
        await Assert.That(results.Count(item => item.Disposition == WorkflowEffectDisposition.Conflict)).IsEqualTo(1);
        var durable = results.Single(item => item.Disposition == WorkflowEffectDisposition.Recorded);
        await Assert.That(durable.WorkRevision).IsEqualTo(2);
        await Assert.That(await fixture.Effects.DecideAsync(intent.Address, two.Id, winner, complete)).IsEqualTo(durable);
        var audit = await fixture.Effects.FindDecisionAuditAsync(intent.Address, two.Id, winner.DecisionId);
        await Assert.That((audit ?? throw new InvalidOperationException("Expected non-null value.")).DecisionId).IsEqualTo(winner.DecisionId);
        await Assert.That(audit.CaseId).IsEqualTo(two.Id);
        await Assert.That(audit.Actor).IsEqualTo(winner.Actor);
        await Assert.That(audit.Reason).IsEqualTo(winner.Reason);
        await Assert.That(audit.Observation).IsEqualTo(winner.Observation);
        await Assert.That(audit.Receipt).IsEqualTo(durable);
        var loser = winner == secondDecision ? competing : secondDecision;
        await Assert.That(await fixture.Effects.FindDecisionAuditAsync(intent.Address, two.Id, loser.DecisionId)).IsNull();
        await Assert.That(await fixture.Effects.FindDecisionAuditAsync(intent.Address, one.Id, winner.DecisionId)).IsNull();

        var address = intent.Address;
        foreach (var other in new[]
        {
            address with { Tenant = "other" },
            address with { Scope = "other" },
            address with { Generation = address.Generation + 1 },
            address with { InvocationId = Guid.NewGuid() },
        })
        {
            await Assert.That(await fixture.Effects.FindDecisionAuditAsync(other, two.Id, winner.DecisionId)).IsNull();
        }

        await Assert.That(TestValue.Required(await fixture.Effects.FindAsync(intent.Address, two.Id)).Owner).IsEqualTo("review-owner");
    }

    [Test]
    public async Task EffectJournalCancellationDoesNotEraseAWriteThatRacedTheWorkerFence()
    {
        await using var fixture = await Fixture.StartAsync(effects: true);
        var (intent, claim) = await StartEffectVisitAsync(fixture);
        var effect = (await fixture.Effects.AuthorizeExternalAsync(claim, NewEffect("cancel"))).Case ?? throw new InvalidOperationException("Expected non-null value.");
        var cancelled = await fixture.Writer.DecideAsync(intent.Address, claim.WorkId,
            new(Guid.NewGuid(), 0, "operator", "cancelled", new(AllocationOutcomeKind.Cancelled, Reason: "cancelled")));
        await Assert.That(cancelled.Status).IsEqualTo(OutcomeStatus.Applied);
        await Assert.That((await fixture.Effects.ObserveAsync(claim, effect.Id, effect.Revision, Applied(effect))).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Ineligible);

        var decision = Decision(effect, Applied(effect));
        var completion = new WorkflowEffectCompletion(claim.WorkId, 1, WorkflowEffectResolution.ConfirmResult, new(Schema, Json(9)));
        await Assert.That((await fixture.Effects.DecideAsync(intent.Address, effect.Id, decision, completion)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Conflict);
        var evidence = await fixture.Effects.DecideAsync(intent.Address, effect.Id, decision);
        await Assert.That(evidence.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        await Assert.That(((await fixture.Effects.FindAsync(intent.Address, effect.Id)) ?? throw new InvalidOperationException("Expected non-null value.")).Observation).IsEqualTo(Applied(effect));
        await Assert.That(await fixture.FindOutcomeAsync(intent.Run.Tenant, claim.WorkId, 2)).IsNull();
    }

    [Test]
    public async Task EffectJournalPreAdmissionCaseHasNoReceiptAndAcceptsOnlyAdmissionProof()
    {
        await using var fixture = await Fixture.StartAsync(effects: true);
        var run = fixture.NewRun();
        var expired = await StageEffectIntentAsync(fixture, run, DateTimeOffset.UtcNow.AddMinutes(-1));
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(expired.Address))).Status).IsEqualTo(AdmissionStatus.Expired);
        var reviewed = (await fixture.Effects.OpenPreAdmissionReviewAsync(expired.Address)).Case ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(reviewed.Intent).IsNull();
        await Assert.That(reviewed.WorkId).IsNull();
        await Assert.That((await fixture.Effects.DecideAsync(expired.Address, reviewed.Id, Decision(reviewed, Applied(reviewed)))).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Ineligible);
        var decision = Decision(reviewed, new WorkflowEffectObservation.ProvenNotApplied("admission expired", 0));
        var written = await fixture.Effects.DecideAsync(expired.Address, reviewed.Id, decision);
        await Assert.That(written.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        await Assert.That(written.WorkRevision).IsNull();
        await Assert.That(await fixture.Effects.DecideAsync(expired.Address, reviewed.Id, decision)).IsEqualTo(written);
    }

    // Simulate pending metadata left behind by an earlier dispatcher.
    [Test]
    public async Task EffectJournalClosesAnUnadmittedCursorAndReleasesPendingStateAtomically()
    {
        await using var fixture = await Fixture.StartAsync(effects: true);
        var run = fixture.NewRun();
        var intent = await StageEffectIntentAsync(fixture, run, DateTimeOffset.UtcNow.AddMinutes(-1));
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Status).IsEqualTo(AdmissionStatus.Expired);

        await fixture.ExecuteEffectFixtureSqlAsync("""
            INSERT INTO bifrost_allocation.workflow_pending (tenant, invocation_id, pool, priority)
            SELECT tenant, invocation_id, pool, 0 FROM bifrost_allocation.intent WHERE tenant = $1 AND invocation_id = $2
            """, intent.Run.Tenant, intent.InvocationId);
        var effect = (await fixture.Effects.OpenPreAdmissionReviewAsync(intent.Address)).Case!;
        var stored = (await fixture.ReadRunAsync(run))!;
        var closure = new WorkflowPreAdmissionClosure(stored.Revision, intent.CursorId, intent.Node);
        var decision = Decision(effect, new WorkflowEffectObservation.ProvenNotApplied("admission expired", 0));
        await Assert.That((await fixture.Effects.CloseBeforeAdmissionAsync(
            intent.Address, effect.Id, decision, closure with { CursorId = Guid.NewGuid() })).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Conflict);
        await Assert.That((await fixture.Effects.FindAsync(intent.Address, effect.Id))!.Revision).IsEqualTo(effect.Revision);
        fixture.Fault.Cut(ExecutionTransaction.Resume);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Effects.CloseBeforeAdmissionAsync(intent.Address, effect.Id, decision, closure));
        await Assert.That((await fixture.ReadRunAsync(run))!.CurrentInvocation).IsEqualTo(intent.InvocationId);
        await Assert.That(await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE tenant = $1 AND invocation_id = $2", intent.Run.Tenant, intent.InvocationId)).IsEqualTo((object)1L);

        var result = await fixture.Effects.CloseBeforeAdmissionAsync(intent.Address, effect.Id, decision, closure);
        await Assert.That(result.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        await Assert.That(result.WorkflowRevision).IsEqualTo(stored.Revision + 1);
        await Assert.That(result.WorkRevision).IsNull();
        await Assert.That((await fixture.ReadRunAsync(run))!.CurrentInvocation).IsNull();
        await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))!.Visit.Phase).IsEqualTo(DispatchPhase.Completed);
        await Assert.That(await fixture.FindReceiptAsync(intent)).IsNull();
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Status).IsEqualTo(AdmissionStatus.UnknownInvocation);
        await Assert.That(await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE tenant = $1 AND invocation_id = $2", intent.Run.Tenant, intent.InvocationId)).IsEqualTo((object)0L);
        await Assert.That(await fixture.Effects.CloseBeforeAdmissionAsync(intent.Address, effect.Id, decision, closure))
            .IsEqualTo(result);
    }

    private static async Task<DispatchIntent> StageEffectIntentAsync(Fixture fixture, WorkflowRunIdentity run, DateTimeOffset admissionDeadline, bool reservePending = false)
    {
        var started = (await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)))) ?? throw new InvalidOperationException("Expected non-null value.");
        return await StageIssuedIntentAsync(fixture, started with { AdmissionDeadline = admissionDeadline }, reservePending);
    }

    private static async Task<DispatchIntent> StageIssuedIntentAsync(Fixture fixture, DispatchIntent intent, bool reservePending = false)
    {
        await using var scope = fixture.OpenEffectScope();
        var allocator = scope.ServiceProvider.GetRequiredService<PostgresAllocator>();
        var routes = scope.ServiceProvider.GetRequiredService<DurableDispatchRoutes>();
        var route = routes.Find(intent.Run.GraphDigest, intent.Job) ?? throw new InvalidOperationException("Expected non-null value.");
        var visit = new WorkflowVisitDocument(intent.InvocationId, new DispatchVisit(intent, DispatchPhase.AwaitingAdmission, null, 0, false), route, PendingReserved: reservePending);
        await using var connScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync();
        await using (var batch = new NpgsqlBatch(conn, tx))
        {
            var delQueue = new NpgsqlBatchCommand("DELETE FROM bifrost_server.workflow_queue WHERE tenant = $1 AND scope = $2");
            PgParamBuilder.For(delQueue.Parameters)
                .Text(intent.Run.Tenant)
                .Text(intent.Run.Scope);
            batch.BatchCommands.Add(delQueue);

            var delSlot = new NpgsqlBatchCommand("DELETE FROM bifrost_server.workflow_slot WHERE tenant = $1 AND scope = $2");
            PgParamBuilder.For(delSlot.Parameters)
                .Text(intent.Run.Tenant)
                .Text(intent.Run.Scope);
            batch.BatchCommands.Add(delSlot);

            var resetPool = new NpgsqlBatchCommand("UPDATE bifrost_allocation.pool SET active_count = 0 WHERE pool = $1");
            PgParamBuilder.For(resetPool.Parameters).Text(route.Pool);
            batch.BatchCommands.Add(resetPool);

            var resetTenantActive = new NpgsqlBatchCommand("DELETE FROM bifrost_allocation.pool_tenant_active WHERE pool = $1");
            PgParamBuilder.For(resetTenantActive.Parameters).Text(route.Pool);
            batch.BatchCommands.Add(resetTenantActive);

            await batch.ExecuteNonQueryAsync();
        }

        await allocator.SetGenerationAsync(tx, intent.Run.Tenant, intent.Run.Scope, intent.Run.Generation);
        var request = DurableDispatchRoutes.Request(visit);
        var recorded = reservePending
            ? await allocator.RecordWorkflowIntentAsync(tx, request, route.Pending, route.Priority, route.Limits)
            : await allocator.RecordIntentAsync(tx, request);
        await Assert.That(recorded).IsEqualTo(IntentStatus.Recorded);
        await using (var session = fixture.Documents.LightweightSession(tx))
        {
            session.Store(visit);
            await session.SaveChangesAsync();
        }

        await FencedCommit.CommitOnceAsync(tx);
        return intent;
    }

    private static async Task<(DispatchIntent Intent, WorkflowEffectClaim Claim)> StartEffectVisitAsync(Fixture fixture)
    {
        var run = fixture.NewRun();
        var intent = await StageEffectIntentAsync(fixture, run, DateTimeOffset.UtcNow.AddMinutes(5));
        var admitted = await fixture.Dispatcher.AdmitAsync(new(intent.Address));
        var work = (admitted.Receipt ?? throw new InvalidOperationException($"Expected admission receipt, got {admitted.Status}.")).WorkId;
        var lease = (await fixture.ClaimAsync(run.Tenant, work)) ?? throw new InvalidOperationException("Expected non-null value.");
        return (intent, new(intent.Address, work, lease.LeaseId));
    }

    private static WorkflowEffectIntent NewEffect(string item) =>
        new(new(Guid.NewGuid(), item), EffectDestination, Digest(item), TimeSpan.FromMinutes(1));

    private static WorkflowEffectObservation.Applied Applied(WorkflowEffectCase effect) =>
        new("accepted:" + effect.Id.ToString("N"));

    private static WorkflowEffectObservation.ProvenNotApplied Exclude(WorkflowEffectCase effect) =>
        new("excluding:" + effect.Id.ToString("N"), effect.LastSendRevision ?? throw new InvalidOperationException("Expected non-null value."));

    private static WorkflowEffectDecision Decision(WorkflowEffectCase effect, WorkflowEffectObservation observation) =>
        new(Guid.NewGuid(), effect.Revision, "operator", "verified destination", observation, "review-owner");

    private sealed class FixtureEffectVerifier : IWorkflowEffectEvidenceVerifier
    {
        public bool Accepts(WorkflowEffectCase effect, WorkflowEffectObservation observation) =>
            observation == Applied(effect) || observation == Exclude(effect);
    }
}
