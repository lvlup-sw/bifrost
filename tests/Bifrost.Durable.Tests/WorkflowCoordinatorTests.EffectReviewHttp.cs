using System.Net;
using System.Net.Http.Headers;
using Bifrost.Client;
using Bifrost.Contracts;
using Npgsql;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task EffectReviewHttpChecksTransactionalGrantsEvidenceAndExactReplay()
    {
        var compiled = Compile();
        await using var fixture = await Fixture.StartAsync(service: compiled, effects: true);
        var (intent, claim) = await StartEffectVisitAsync(fixture);
        var effect = (await fixture.Effects.AuthorizeExternalAsync(claim, NewEffect("archive"))).Case!;
        var review = await fixture.Writer.CompleteAsync(intent.Address, claim.WorkId, claim.LeaseId,
            new(AllocationOutcomeKind.ReviewRequired, Reason: "lost provider reply"));
        await fixture.Coordinator.ResumeAsync(new(intent.Address, claim.WorkId, review.Receipt!.Revision));
        await fixture.ExecuteEffectFixtureSqlAsync("""
            CREATE TABLE IF NOT EXISTS public.bifrost_fixture_review_grant (
                tenant text, actor text, work_id uuid, case_id uuid, decide boolean, audit boolean,
                PRIMARY KEY(tenant, actor, work_id, case_id))
            """);
        var target = new EffectReviewTarget { Job = ToWire(intent).Job, WorkId = claim.WorkId, CaseId = effect.Id, DecisionId = Guid.NewGuid() };
        var command = new EffectReviewCommandV1(1, effect.Revision, "checked original receipt",
            new(EffectObservationKindV1.Applied, Applied(effect).Receipt),
            new(EffectReviewResolutionV1.ConfirmResult, review.Receipt.Revision, Schema, Json(33)));
        await using var app = await StartProducerAdmissionAsync(compiled, fixture, CancellationToken.None);
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "producer-fixture");
        var client = new BifrostClient(http);
        var tenant = intent.Run.Tenant;
        await Assert.That(await client.DecideEffectAsync(tenant, target, command)).IsNull();
        await fixture.ExecuteEffectFixtureSqlAsync("""
            INSERT INTO public.bifrost_fixture_review_grant VALUES ($1, 'producer', $2, $3, true, false)
            """, tenant, claim.WorkId, effect.Id);
        async Task ConflictAsync(EffectReviewTarget request, EffectReviewCommandV1 proposed)
        {
            var failure = await Assert.ThrowsAsync<HttpRequestException>(() => client.DecideEffectAsync(tenant, request, proposed));
            await Assert.That(failure!.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
        }

        await ConflictAsync(target, command with { ExpectedCaseRevision = effect.Revision + 1 });
        await ConflictAsync(target, command with
        {
            Observation = new(EffectObservationKindV1.ProvenNotApplied, "empty lookup", effect.LastSendRevision),
            Completion = new(EffectReviewResolutionV1.ConfirmNotApplied, review.Receipt.Revision),
        });
        await Assert.That(await client.DecideEffectAsync(tenant, target with { CaseId = Guid.NewGuid() }, command)).IsNull();
        await Assert.That(await client.DecideEffectAsync(tenant, target with { WorkId = Guid.NewGuid() }, command)).IsNull();
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "other-tenant-fixture");
        await Assert.That(await client.DecideEffectAsync("tenant-other", target, command)).IsNull();
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "producer-fixture");

        var gate = fixture.EffectReviewAccess;
        gate.Pause = true;
        var committing = client.DecideEffectAsync(tenant, target, command);
        try
        {
            await gate.GrantRead.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(15)));
            var locked = await Assert.ThrowsAsync<PostgresException>(() => fixture.ExecuteEffectFixtureSqlAsync(
                "SELECT decide FROM public.bifrost_fixture_review_grant WHERE work_id=$1 AND case_id=$2 FOR UPDATE NOWAIT",
                claim.WorkId, effect.Id));
            await Assert.That(locked!.SqlState).IsEqualTo(PostgresErrorCodes.LockNotAvailable);
        }
        finally
        {
            gate.Continue.TrySetResult();
        }

        var receipt = await committing;
        await Assert.That(receipt!.WorkRevision).IsEqualTo(review.Receipt.Revision + 1);
        await Assert.That(await client.DecideEffectAsync(tenant, target, command)).IsEqualTo(receipt);
        await ConflictAsync(target, command with { Reason = "changed metadata" });
        await Assert.That(await client.ReadEffectReviewAuditAsync(tenant, target)).IsNull();
        await fixture.ExecuteEffectFixtureSqlAsync("""
            UPDATE public.bifrost_fixture_review_grant SET decide=false, audit=true WHERE work_id=$1 AND case_id=$2
            """, claim.WorkId, effect.Id);
        await Assert.That(await client.DecideEffectAsync(tenant, target, command)).IsNull();
        var audit = await client.ReadEffectReviewAuditAsync(tenant, target);
        await Assert.That(audit!.Receipt).IsEqualTo(receipt);
        await Assert.That(audit.Actor).IsEqualTo("producer");
        await Assert.That(audit.Observation).IsEqualTo(command.Observation);
        await Assert.That((await fixture.FindOutcomeAsync(tenant, claim.WorkId, receipt.WorkRevision!.Value))!.Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.Succeeded);
    }

    private sealed class FixtureEffectReviewAccess : IWorkflowEffectReviewAccess
    {
        public bool Pause { get; set; }

        public TaskCompletionSource GrantRead { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Continue { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask<bool> AllowsDecisionAsync(NpgsqlTransaction transaction, RemoteJobPrincipal principal, DispatchIntent visit,
            WorkflowEffectCase effect, Guid decisionId, EffectReviewCommandV1 command, CancellationToken cancellationToken)
        {
            bool approved = await HasGrantAsync(transaction, principal, effect, audit: false, cancellationToken);
            if (approved && this.Pause)
            {
                this.GrantRead.TrySetResult();
                await this.Continue.Task.WaitAsync(cancellationToken);
            }

            return approved;
        }

        public ValueTask<bool> AllowsAuditAsync(NpgsqlTransaction transaction, RemoteJobPrincipal principal, DispatchIntent visit,
            WorkflowEffectCase effect, Guid decisionId, CancellationToken cancellationToken) =>
            HasGrantAsync(transaction, principal, effect, audit: true, cancellationToken);

        private static async ValueTask<bool> HasGrantAsync(NpgsqlTransaction tx, RemoteJobPrincipal principal, WorkflowEffectCase effect,
            bool audit, CancellationToken ct)
        {
            var sql = "SELECT " + (audit ? "audit" : "decide") +
                " FROM public.bifrost_fixture_review_grant WHERE tenant=$1 AND actor=$2 AND work_id=$3 AND case_id=$4" +
                (audit ? string.Empty : " FOR SHARE");
            await using var grant = new NpgsqlCommand(sql, tx.Connection, tx);
            grant.Parameters.AddWithValue(principal.TenantId);
            grant.Parameters.AddWithValue(principal.ActorId);
            grant.Parameters.AddWithValue(effect.WorkId!.Value);
            grant.Parameters.AddWithValue(effect.Id);
            return await grant.ExecuteScalarAsync(ct) is true;
        }
    }
}
