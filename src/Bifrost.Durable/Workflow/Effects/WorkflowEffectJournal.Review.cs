using System.Text.Json;

using Npgsql;
using NpgsqlTypes;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;

namespace Bifrost.Durable.Workflow.Effects;

public sealed partial class WorkflowEffectJournal
{
    /// <summary>Surfaces the durable reconciliation case for an expired, unadmitted intent in the effect journal.</summary>
    public Task<WorkflowEffectResult> OpenPreAdmissionReviewAsync(
        DispatchAddress address, CancellationToken cancellationToken = default)
    {
        Validate(address);
        return transactions.ExecuteScopedAsync(ExecutionTransaction.Admit, address.InvocationId, null,
            new RecoveryScope(address.Tenant, address.Scope),
            (owner: this, address),
            static (state, context, cancellationToken) => state.owner.OpenPreAdmissionReviewAsync(context, state.address, cancellationToken), cancellationToken);
    }

    internal async Task<WorkflowEffectResult> OpenPreAdmissionReviewAsync(
        WorkflowTransactionContext context, DispatchAddress address, CancellationToken cancellationToken)
    {
        var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope,
            address.InvocationId, cancellationToken);
        if (observed?.ActiveGeneration != address.Generation || observed.VisitGeneration != address.Generation ||
            observed.WorkId is not null)
        {
            return new(WorkflowEffectDisposition.Ineligible);
        }

        var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken);
        var review = await Supervisor.SqlSupervisorAndBatchStore.LoadReconciliationCaseAsync(
            context, WorkflowReconciliationDocument.Key(address.InvocationId, 0), cancellationToken);
        if (visit?.Visit.Intent.Address != address || visit.Visit.Phase != DispatchPhase.AwaitingReview ||
            review?.Address != address || !await HasExpiredUnadmittedIntentAsync(context.Transaction, address, cancellationToken))
        {
            return new(WorkflowEffectDisposition.Ineligible);
        }

        var tx = context.Transaction;
        var id = Identity(address, null);
        var existing = await ReadAsync(tx.Connection!, tx, address, id, true, cancellationToken);
        if (existing is not null)
        {
            return new(WorkflowEffectDisposition.Existing, existing.Case);
        }

        var observation = new WorkflowEffectObservation.Unknown(review.Reason);
        var encoded = Encode(observation);
        await using var create = Command(tx, $"""
            INSERT INTO bifrost_effects.review_case
                (tenant, scope, generation, invocation_id, case_id, kind, created_at, observation, evidence)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            RETURNING {Fields}
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId, id, Admission, review.OpenedAt,
            encoded.Kind, encoded.Value);
        WorkflowEffectCase effect;
        await using (var reader = await create.ExecuteReaderAsync(cancellationToken))
        {
            _ = await reader.ReadAsync(cancellationToken);
            effect = ReadCase(reader, address).Case;
        }

        await RecordEventAsync(context, effect, null, cancellationToken);
        return new(WorkflowEffectDisposition.Recorded, effect);
    }

    /// <summary>Records one authorized operator decision and, when valid, its outcome and notification atomically.</summary>
    /// <remarks>The caller supplies trusted operator identity. Evidence without a typed result may settle the case without resuming the visit.</remarks>
    public Task<WorkflowEffectDecisionReceipt> DecideAsync(
        DispatchAddress address, Guid caseId, WorkflowEffectDecision decision, WorkflowEffectCompletion? completion = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(address);
        return this.DecideCoreAsync(address, caseId, decision, completion, null, cancellationToken);
    }

    /// <summary>Commits the admission-exclusion proof and closes the exact unadmitted visit with its coordinator callback.</summary>
    public Task<WorkflowEffectDecisionReceipt> CloseBeforeAdmissionAsync(
        DispatchAddress address, Guid caseId, WorkflowEffectDecision decision, WorkflowPreAdmissionClosure closure,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(address);
        ArgumentNullException.ThrowIfNull(closure);
        ArgumentOutOfRangeException.ThrowIfNegative(closure.ExpectedWorkflowRevision);
        ArgumentOutOfRangeException.ThrowIfEqual(closure.CursorId, Guid.Empty);
        CheckText(closure.Node, 128);
        return this.DecideCoreAsync(address, caseId, decision, null, closure, cancellationToken);
    }

    /// <summary>Reads the original evidence and receipt for a committed decision in one visit.</summary>
    /// <remarks>The host must independently authorize the operator to read audit evidence for this exact address.</remarks>
    public async Task<WorkflowEffectDecisionAudit?> FindDecisionAuditAsync(
        DispatchAddress address, Guid caseId, Guid decisionId, CancellationToken cancellationToken = default)
    {
        Validate(address);
        ArgumentOutOfRangeException.ThrowIfEqual(caseId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(decisionId, Guid.Empty);

        await using var connectionScope = await Bifrost.Postgres.WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        return await ReadDecisionAuditAsync(connectionScope.Connection, null, address, caseId, decisionId, cancellationToken);
    }

    internal static async Task<WorkflowEffectCase?> ReadAdmittedCaseAsync(NpgsqlTransaction tx, DispatchAddress address,
        Guid caseId, Guid workId, CancellationToken cancellationToken)
    {
        var saved = await ReadAsync(tx.Connection!, tx, address, caseId, false, cancellationToken);
        return saved is not null && saved.Kind != Publication && saved.Case.WorkId == workId ? saved.Case : null;
    }

    internal static async Task<WorkflowEffectDecisionAudit?> ReadDecisionAuditAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction,
        DispatchAddress address, Guid caseId, Guid decisionId, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            SELECT d.case_revision, d.work_revision, d.workflow_revision,
                   d.actor, d.reason, e.recorded_at, e.observation, e.evidence, e.proof_revision
            FROM bifrost_effects.decision d
            JOIN bifrost_effects.event e
              ON (e.tenant, e.case_id, e.revision) = (d.tenant, d.case_id, d.case_revision)
            JOIN bifrost_effects.review_case c
              ON (c.tenant, c.case_id) = (d.tenant, d.case_id)
            WHERE c.tenant = $1 AND c.scope = $2 AND c.generation = $3
              AND c.invocation_id = $4 AND c.case_id = $5 AND d.decision_id = $6
            """, connection, transaction);
        PgParamBuilder.For(command.Parameters)
            .Text(address.Tenant)
            .Text(address.Scope)
            .BigInt(address.Generation)
            .Uuid(address.InvocationId)
            .Uuid(caseId)
            .Uuid(decisionId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = Bifrost.Postgres.PgRowReader.Over(reader);
        long? proofRevision = row.Int64OrNull(8);
        var observation = Decode(row.Int16(6), row.String(7), proofRevision);
        var recordedAt = row.DateTimeOffset(5);
        var receipt = ReadDecisionReceipt(row, 0);
        return new(decisionId, caseId, row.String(3), row.String(4), observation, recordedAt, receipt);
    }

    internal Task<WorkflowEffectDecisionReceipt> DecideCoreAsync(
        DispatchAddress address, Guid caseId, WorkflowEffectDecision decision, WorkflowEffectCompletion? completion,
        WorkflowPreAdmissionClosure? closure, CancellationToken cancellationToken,
        Func<WorkflowTransactionContext, WorkflowEffectCase, CancellationToken, ValueTask<bool>>? authorize = null)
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

        var fingerprint = DurableOutcomeWriter.Digest(JsonSerializer.Serialize(
            new EffectDecisionFingerprintPayload(
                caseId,
                decision.ExpectedRevision,
                decision.Actor,
                decision.Reason,
                decision.Owner,
                evidence,
                completion,
                closure),
            DurableDefaultJsonContext.Default.EffectDecisionFingerprintPayload));

        var step = closure is null ? ExecutionTransaction.Outcome : ExecutionTransaction.Resume;
        return transactions.ExecuteScopedAsync(step, address.InvocationId, null,
            new RecoveryScope(address.Tenant, address.Scope), (allocator, preAdmissionCloser, owner: this, address, caseId, decision, completion, closure, authorize, fingerprint),
            static async (state, context, cancellationToken) =>
            {
                var (allocator, preAdmissionCloser, owner, address, caseId, decision, completion, closure, authorize, fingerprint) = state;
                var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId, cancellationToken);
                if (observed?.VisitGeneration != address.Generation)
                {
                    return new WorkflowEffectDecisionReceipt(WorkflowEffectDisposition.Ineligible);
                }

                var tx = context.Transaction;
                var saved = await ReadAsync(tx.Connection!, tx, address, caseId, true, cancellationToken);
                if (saved is null || saved.Kind == Publication || (authorize is not null &&
                    !await authorize(context, saved.Case, cancellationToken)))
                {
                    return new(WorkflowEffectDisposition.Ineligible);
                }

                if (await ReplayDecisionAsync(tx, saved.Case, decision.DecisionId, fingerprint, cancellationToken) is { } replay)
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
                    Admission => await owner.AcceptsAdmissionDecisionAsync(
                        context, address, decision.Observation, observed.WorkId, cancellationToken),
                    Transactional => saved.Case.Observation is WorkflowEffectObservation.Applied
                        && saved.Case.Observation == decision.Observation,
                    _ => owner.Accepts(saved.Case, decision.Observation),
                };
                if (!accepted)
                {
                    return new(WorkflowEffectDisposition.Ineligible);
                }

                const string savepoint = "effect_decision";
                await tx.SaveAsync(savepoint, cancellationToken);
                var updated = await RecordAsync(context, saved.Case, decision.Observation, null, decision.Owner ?? saved.Case.Owner, cancellationToken);
                if (!await StoreDecisionAsync(tx, updated, decision, fingerprint, cancellationToken))
                {
                    await tx.RollbackAsync(savepoint, cancellationToken);
                    return new(WorkflowEffectDisposition.Conflict);
                }

                long? workRevision = null;
                if (completion is not null)
                {
                    workRevision = await owner.CompleteAsync(context, updated, decision, completion, cancellationToken);
                    if (workRevision is null)
                    {
                        await tx.RollbackAsync(savepoint, cancellationToken);
                        return new(WorkflowEffectDisposition.Conflict);
                    }

                    await using var link = Command(tx, """
                        UPDATE bifrost_effects.decision SET work_revision = $3 WHERE tenant = $1 AND decision_id = $2
                        """, address.Tenant, decision.DecisionId, workRevision.Value);
                    await link.ExecuteNonQueryAsync(cancellationToken);
                }

                long? workflowRevision = null;
                if (closure is not null)
                {
                    workflowRevision = preAdmissionCloser is null ? null :
                        await preAdmissionCloser.CloseAsync(context, address, closure, cancellationToken);
                    if (workflowRevision is null)
                    {
                        await tx.RollbackAsync(savepoint, cancellationToken);
                        return new(WorkflowEffectDisposition.Conflict);
                    }

                    await using var link = Command(tx, """
                        UPDATE bifrost_effects.decision SET workflow_revision = $3 WHERE tenant = $1 AND decision_id = $2
                        """, address.Tenant, decision.DecisionId, workflowRevision.Value);
                    await link.ExecuteNonQueryAsync(cancellationToken);
                }

                await context.ObserveWriteAsync("effect-decision", cancellationToken);
                return new(WorkflowEffectDisposition.Recorded, updated.Revision, workRevision) { WorkflowRevision = workflowRevision };
            }, cancellationToken);
    }

    private async Task<bool> AcceptsAdmissionDecisionAsync(
        WorkflowTransactionContext context, DispatchAddress address, WorkflowEffectObservation observation, Guid? workId, CancellationToken cancellationToken)
    {
        if (workId is not null || observation is not (WorkflowEffectObservation.Unknown or
            WorkflowEffectObservation.ProvenNotApplied { SendRevision: 0 }))
        {
            return false;
        }

        var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken);
        return visit?.Visit.Intent.Address == address && visit.Visit.WorkId is null &&
            visit.Visit.Phase == DispatchPhase.AwaitingReview &&
            await HasExpiredUnadmittedIntentAsync(context.Transaction, address, cancellationToken);
    }

    private static async Task<bool> HasExpiredUnadmittedIntentAsync(NpgsqlTransaction tx, DispatchAddress address, CancellationToken cancellationToken)
    {
        await using var expiry = Command(tx, """
            SELECT deadline <= clock_timestamp() FROM bifrost_allocation.intent
            WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4 AND work_id IS NULL
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId);
        return await expiry.ExecuteScalarAsync(cancellationToken) is true;
    }

    private async Task<long?> CompleteAsync(
        WorkflowTransactionContext context, WorkflowEffectCase effect, WorkflowEffectDecision decision,
        WorkflowEffectCompletion completion, CancellationToken cancellationToken)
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
                SELECT 1 FROM bifrost_effects.review_case
                WHERE tenant = $1 AND invocation_id = $2 AND kind IN (1, 2)
                    AND observation IS DISTINCT FROM $3)
            """, address.Tenant, address.InvocationId, requiredObservation);
        if (await siblings.ExecuteScalarAsync(cancellationToken) is not true)
        {
            return null;
        }

        var outcome = success
            ? new AllocationOutcome(AllocationOutcomeKind.Succeeded)
            : new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "effect confirmed not applied");
        var staged = await outcomeWriter.DecideInTransactionAsync(context, address, completion.WorkId,
            new AllocationDecision(decision.DecisionId, completion.ExpectedWorkRevision, decision.Actor, decision.Reason, outcome),
            completion.Result, cancellationToken);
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
        NpgsqlTransaction tx, WorkflowEffectCase effect, Guid id, string fingerprint, CancellationToken cancellationToken)
    {
        await using var lookup = Command(tx, """
            SELECT case_id, fingerprint, case_revision, work_revision, workflow_revision
            FROM bifrost_effects.decision WHERE tenant = $1 AND decision_id = $2
            """, effect.Address.Tenant, id);
        await using var reader = await lookup.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        if (reader.GetGuid(0) != effect.Id || reader.GetString(1) != fingerprint)
        {
            return new(WorkflowEffectDisposition.Conflict);
        }

        return ReadDecisionReceipt(Bifrost.Postgres.PgRowReader.Over(reader), 2);
    }

    private static WorkflowEffectDecisionReceipt ReadDecisionReceipt(Bifrost.Postgres.PgRowReader row, int start)
    {
        long? work = row.Int64OrNull(start + 1);
        long? workflow = row.Int64OrNull(start + 2);
        return new(WorkflowEffectDisposition.Recorded, row.Int64(start), work) { WorkflowRevision = workflow };
    }

    private static async Task<bool> StoreDecisionAsync(
        NpgsqlTransaction tx, WorkflowEffectCase effect, WorkflowEffectDecision decision, string fingerprint, CancellationToken cancellationToken)
    {
        await using var insert = Command(tx, """
            INSERT INTO bifrost_effects.decision
                (tenant, decision_id, case_id, case_revision, actor, reason, fingerprint)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT DO NOTHING
            """, effect.Address.Tenant, decision.DecisionId, effect.Id, effect.Revision, decision.Actor, decision.Reason, fingerprint);
        return await insert.ExecuteNonQueryAsync(cancellationToken) == 1;
    }
}
