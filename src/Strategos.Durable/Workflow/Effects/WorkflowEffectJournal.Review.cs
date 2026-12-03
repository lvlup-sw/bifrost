using System.Text.Json;

using Npgsql;
using NpgsqlTypes;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow.Effects;

public sealed partial class WorkflowEffectJournal
{
    /// <summary>Surfaces the durable reconciliation case for an expired, unadmitted intent in the effect journal.</summary>
    public Task<WorkflowEffectResult> OpenPreAdmissionReviewAsync(
        DispatchAddress address, CancellationToken cancellationToken = default)
    {
        Validate(address);
        return transactions.ExecuteScopedAsync(ExecutionTransaction.Admit, address.InvocationId, null,
            new RecoveryScope(address.Tenant, address.Scope),
            (context, ct) => this.OpenPreAdmissionReviewAsync(context, address, ct), cancellationToken);
    }

    internal async Task<WorkflowEffectResult> OpenPreAdmissionReviewAsync(
        WorkflowTransactionContext context, DispatchAddress address, CancellationToken cancellationToken)
    {
        var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope,
            address.InvocationId, cancellationToken).ConfigureAwait(false);
        if (observed?.ActiveGeneration != address.Generation || observed.VisitGeneration != address.Generation ||
            observed.WorkId is not null)
        {
            return new(WorkflowEffectDisposition.Ineligible);
        }

        var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken)
            .ConfigureAwait(false);
        var review = await context.Documents.LoadAsync<WorkflowReconciliationDocument>(
            WorkflowReconciliationDocument.Key(address.InvocationId, 0), cancellationToken).ConfigureAwait(false);
        if (visit?.Visit.Intent.Address != address || visit.Visit.Phase != DispatchPhase.AwaitingReview ||
            review?.Address != address || !await HasExpiredUnadmittedIntentAsync(context.Transaction, address, cancellationToken)
                .ConfigureAwait(false))
        {
            return new(WorkflowEffectDisposition.Ineligible);
        }

        var tx = context.Transaction;
        var id = Identity(address, null);
        var existing = await ReadAsync(tx.Connection!, tx, address, id, true, cancellationToken).ConfigureAwait(false);
        if (existing is not null)
        {
            return new(WorkflowEffectDisposition.Existing, existing.Case);
        }

        var observation = new WorkflowEffectObservation.Unknown(review.Reason);
        var encoded = Encode(observation);
        await using var create = Command(tx, """
            INSERT INTO strategos_effects.review_case
                (tenant, scope, generation, invocation_id, case_id, kind, created_at, observation, evidence)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId, id, Admission, review.OpenedAt,
            encoded.Kind, encoded.Value);
        await create.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        var effect = (await ReadAsync(tx.Connection!, tx, address, id, true, cancellationToken).ConfigureAwait(false))!.Case;
        await RecordEventAsync(context, effect, null, cancellationToken).ConfigureAwait(false);
        return new(WorkflowEffectDisposition.Recorded, effect);
    }

    /// <summary>Records one authorized operator decision and, when valid, its outcome and notification atomically.</summary>
    /// <remarks>The caller supplies trusted operator identity. Evidence without a typed result may settle the case without resuming the visit.</remarks>
    public Task<WorkflowEffectDecisionReceipt> DecideAsync(
        DispatchAddress address, Guid caseId, WorkflowEffectDecision decision, WorkflowEffectCompletion? completion = null,
        CancellationToken cancellationToken = default) =>
        this.DecideCoreAsync(address, caseId, decision, completion, null, cancellationToken);

    /// <summary>Commits the admission-exclusion proof and closes the exact unadmitted visit with its coordinator callback.</summary>
    public Task<WorkflowEffectDecisionReceipt> CloseBeforeAdmissionAsync(
        DispatchAddress address, Guid caseId, WorkflowEffectDecision decision, WorkflowPreAdmissionClosure closure,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(closure);
        ArgumentOutOfRangeException.ThrowIfNegative(closure.ExpectedWorkflowRevision);
        ArgumentOutOfRangeException.ThrowIfEqual(closure.CursorId, Guid.Empty);
        CheckText(closure.Node, 128);
        return this.DecideCoreAsync(address, caseId, decision, null, closure, cancellationToken);
    }

    private Task<WorkflowEffectDecisionReceipt> DecideCoreAsync(
        DispatchAddress address, Guid caseId, WorkflowEffectDecision decision, WorkflowEffectCompletion? completion,
        WorkflowPreAdmissionClosure? closure, CancellationToken cancellationToken)
    {
        Validate(address);
        ArgumentOutOfRangeException.ThrowIfEqual(caseId, Guid.Empty);
        ArgumentNullException.ThrowIfNull(decision);
        ArgumentOutOfRangeException.ThrowIfEqual(decision.DecisionId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(decision.ExpectedRevision);
        CheckText(decision.Actor, 128);
        CheckText(decision.Reason, 512);
        if (decision.Owner is not null)
        {
            CheckText(decision.Owner, 128);
        }

        var evidence = Encode(decision.Observation);
        if (completion is not null)
        {
            ArgumentOutOfRangeException.ThrowIfEqual(completion.WorkId, Guid.Empty);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(completion.ExpectedWorkRevision);
            if (!SupportsCompletion(completion, decision.Observation))
            {
                return Task.FromResult(new WorkflowEffectDecisionReceipt(WorkflowEffectDisposition.Conflict));
            }
        }

        if (closure is not null && decision.Observation is not WorkflowEffectObservation.ProvenNotApplied { SendRevision: 0 })
        {
            return Task.FromResult(new WorkflowEffectDecisionReceipt(WorkflowEffectDisposition.Conflict));
        }

        var fingerprint = DurableOutcomeWriter.Digest(JsonSerializer.Serialize(new
        {
            caseId,
            decision.ExpectedRevision,
            decision.Actor,
            decision.Reason,
            decision.Owner,
            evidence,
            completion,
            closure,
        }));

        var step = closure is null ? ExecutionTransaction.Outcome : ExecutionTransaction.Resume;
        return transactions.ExecuteScopedAsync(step, address.InvocationId, null,
            new RecoveryScope(address.Tenant, address.Scope), async (context, ct) =>
        {
            var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId, ct)
                .ConfigureAwait(false);
            if (observed?.VisitGeneration != address.Generation)
            {
                return new WorkflowEffectDecisionReceipt(WorkflowEffectDisposition.Ineligible);
            }

            var tx = context.Transaction;
            var saved = await ReadAsync(tx.Connection!, tx, address, caseId, true, ct).ConfigureAwait(false);
            if (saved is null || saved.Kind == Publication)
            {
                return new(WorkflowEffectDisposition.Ineligible);
            }

            if (await ReplayDecisionAsync(tx, saved.Case, decision.DecisionId, fingerprint, ct).ConfigureAwait(false) is { } replay)
            {
                return replay;
            }

            if (observed.ActiveGeneration != address.Generation || saved.Case.Revision != decision.ExpectedRevision ||
                (saved.Case.Observation is not (null or WorkflowEffectObservation.Unknown) &&
                    saved.Case.Observation != decision.Observation) ||
                (completion is not null && saved.Case.WorkId != completion.WorkId) ||
                (closure is not null && saved.Kind != Admission))
            {
                return new(WorkflowEffectDisposition.Conflict);
            }

            bool accepted = saved.Kind switch
            {
                Admission => await this.AcceptsAdmissionDecisionAsync(
                    context, address, decision.Observation, observed.WorkId, ct).ConfigureAwait(false),
                Transactional => saved.Case.Observation is WorkflowEffectObservation.Applied
                    && saved.Case.Observation == decision.Observation,
                _ => this.Accepts(saved.Case, decision.Observation),
            };
            if (!accepted)
            {
                return new(WorkflowEffectDisposition.Ineligible);
            }

            const string savepoint = "effect_decision";
            await tx.SaveAsync(savepoint, ct).ConfigureAwait(false);
            var updated = await RecordAsync(context, saved.Case, decision.Observation, null, decision.Owner ?? saved.Case.Owner, ct)
                .ConfigureAwait(false);
            if (!await StoreDecisionAsync(tx, updated, decision, fingerprint, ct).ConfigureAwait(false))
            {
                await tx.RollbackAsync(savepoint, ct).ConfigureAwait(false);
                return new(WorkflowEffectDisposition.Conflict);
            }

            long? workRevision = null;
            if (completion is not null)
            {
                workRevision = await this.CompleteAsync(context, updated, decision, completion, ct).ConfigureAwait(false);
                if (workRevision is null)
                {
                    await tx.RollbackAsync(savepoint, ct).ConfigureAwait(false);
                    return new(WorkflowEffectDisposition.Conflict);
                }

                await using var link = Command(tx, """
                    UPDATE strategos_effects.decision SET work_revision = $3 WHERE tenant = $1 AND decision_id = $2
                    """, address.Tenant, decision.DecisionId, workRevision.Value);
                await link.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            long? workflowRevision = null;
            if (closure is not null)
            {
                workflowRevision = preAdmissionCloser is null ? null :
                    await preAdmissionCloser.CloseAsync(context, address, closure, ct).ConfigureAwait(false);
                if (workflowRevision is null)
                {
                    await tx.RollbackAsync(savepoint, ct).ConfigureAwait(false);
                    return new(WorkflowEffectDisposition.Conflict);
                }

                await using var link = Command(tx, """
                    UPDATE strategos_effects.decision SET workflow_revision = $3 WHERE tenant = $1 AND decision_id = $2
                    """, address.Tenant, decision.DecisionId, workflowRevision.Value);
                await link.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await context.ObserveWriteAsync("effect-decision", ct).ConfigureAwait(false);
            return new(WorkflowEffectDisposition.Recorded, updated.Revision, workRevision) { WorkflowRevision = workflowRevision };
        }, cancellationToken);
    }

    private async Task<bool> AcceptsAdmissionDecisionAsync(
        WorkflowTransactionContext context, DispatchAddress address, WorkflowEffectObservation observation, Guid? workId, CancellationToken ct)
    {
        if (workId is not null || observation is not (WorkflowEffectObservation.Unknown or
            WorkflowEffectObservation.ProvenNotApplied { SendRevision: 0 }))
        {
            return false;
        }

        var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, ct).ConfigureAwait(false);
        return visit?.Visit.Intent.Address == address && visit.Visit.WorkId is null &&
            visit.Visit.Phase == DispatchPhase.AwaitingReview &&
            await HasExpiredUnadmittedIntentAsync(context.Transaction, address, ct).ConfigureAwait(false);
    }

    private static async Task<bool> HasExpiredUnadmittedIntentAsync(NpgsqlTransaction tx, DispatchAddress address, CancellationToken ct)
    {
        await using var expiry = Command(tx, """
            SELECT deadline <= clock_timestamp() FROM strategos_allocation.intent
            WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4 AND work_id IS NULL
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId);
        return await expiry.ExecuteScalarAsync(ct).ConfigureAwait(false) is true;
    }

    private async Task<long?> CompleteAsync(
        WorkflowTransactionContext context, WorkflowEffectCase effect, WorkflowEffectDecision decision,
        WorkflowEffectCompletion completion, CancellationToken ct)
    {
        if (outcomeWriter is null)
        {
            return null;
        }

        var address = effect.Address;
        bool success = completion.Resolution == WorkflowEffectResolution.ConfirmResult;
        short requiredObservation = success ? (short)3 : (short)2;
        await using var siblings = Command(context.Transaction, """
            SELECT NOT EXISTS (
                SELECT 1 FROM strategos_effects.review_case
                WHERE tenant = $1 AND invocation_id = $2 AND kind IN (1, 2)
                    AND observation IS DISTINCT FROM $3)
            """, address.Tenant, address.InvocationId, requiredObservation);
        if (await siblings.ExecuteScalarAsync(ct).ConfigureAwait(false) is not true)
        {
            return null;
        }

        var outcome = success
            ? new AllocationOutcome(AllocationOutcomeKind.Succeeded)
            : new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "effect confirmed not applied");
        var staged = await outcomeWriter.DecideInTransactionAsync(context, address, completion.WorkId,
            new AllocationDecision(decision.DecisionId, completion.ExpectedWorkRevision, decision.Actor, decision.Reason, outcome),
            completion.Result, ct).ConfigureAwait(false);
        return staged.Status == OutcomeStatus.Applied ? staged.Receipt?.Revision : null;
    }

    private static bool SupportsCompletion(WorkflowEffectCompletion completion, WorkflowEffectObservation observation) =>
        completion.Resolution switch
        {
            WorkflowEffectResolution.ConfirmResult => observation is WorkflowEffectObservation.Applied &&
                completion.Result is { Value.ValueKind: not (JsonValueKind.Undefined or JsonValueKind.Null) },
            WorkflowEffectResolution.ConfirmNotApplied => observation is WorkflowEffectObservation.ProvenNotApplied &&
                completion.Result is null,
            _ => false,
        };

    private static async Task<WorkflowEffectDecisionReceipt?> ReplayDecisionAsync(
        NpgsqlTransaction tx, WorkflowEffectCase effect, Guid id, string fingerprint, CancellationToken ct)
    {
        await using var lookup = Command(tx, """
            SELECT case_id, fingerprint, case_revision, work_revision, workflow_revision
            FROM strategos_effects.decision WHERE tenant = $1 AND decision_id = $2
            """, effect.Address.Tenant, id);
        await using var reader = await lookup.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        if (reader.GetGuid(0) != effect.Id || reader.GetString(1) != fingerprint)
        {
            return new(WorkflowEffectDisposition.Conflict);
        }

        long? revision = await reader.IsDBNullAsync(3, ct).ConfigureAwait(false) ? null : reader.GetInt64(3);
        long? workflow = await reader.IsDBNullAsync(4, ct).ConfigureAwait(false) ? null : reader.GetInt64(4);
        return new(WorkflowEffectDisposition.Recorded, reader.GetInt64(2), revision) { WorkflowRevision = workflow };
    }

    private static async Task<bool> StoreDecisionAsync(
        NpgsqlTransaction tx, WorkflowEffectCase effect, WorkflowEffectDecision decision, string fingerprint, CancellationToken ct)
    {
        await using var insert = Command(tx, """
            INSERT INTO strategos_effects.decision
                (tenant, decision_id, case_id, case_revision, actor, reason, fingerprint)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT DO NOTHING
            """, effect.Address.Tenant, decision.DecisionId, effect.Id, effect.Revision, decision.Actor, decision.Reason, fingerprint);
        return await insert.ExecuteNonQueryAsync(ct).ConfigureAwait(false) == 1;
    }
}
