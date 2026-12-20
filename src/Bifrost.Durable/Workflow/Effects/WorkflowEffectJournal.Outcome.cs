using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow.Effects;

public sealed partial class WorkflowEffectJournal
{
    internal static async Task<(Guid Id, long Revision)?> FindAppliedCarrierEffectAsync(
        WorkflowTransactionContext context, DispatchAddress address, Guid workId, WorkflowEffectIntent expected,
        CancellationToken cancellationToken)
    {
        var tx = context.Transaction;
        var id = Identity(address, expected.Key);
        var saved = await ReadAsync(tx.Connection!, tx, address, id, false, cancellationToken);
        return saved is { Kind: External or Transactional, Case: { Observation: WorkflowEffectObservation.Applied } effect } &&
            effect.WorkId == workId && effect.Intent == expected ? (id, effect.Revision) : null;
    }

    // The caller already holds the generation lock and staged this exact success.
    // An outcome committed without a link cannot acquire one on replay.
    internal static async Task<bool> BindSuccessfulOutcomeAsync(
        WorkflowTransactionContext context, OutcomeNotification outcome, WorkflowEffectIntent expected, OutcomeStatus status,
        CancellationToken cancellationToken)
    {
        var address = outcome.Address;
        var tx = context.Transaction;
        var id = Identity(address, expected.Key);
        var saved = await ReadAsync(tx.Connection!, tx, address, id, false, cancellationToken);
        if (saved is null || saved.Kind is not (External or Transactional) ||
            saved.Case is not { WorkId: { } work, Observation: WorkflowEffectObservation.Applied } effect ||
            work != outcome.WorkId || effect.Intent != expected)
        {
            return false;
        }

        if (status == OutcomeStatus.Duplicate)
        {
            return await ReadBoundAppliedCaseAsync(tx, outcome, cancellationToken) == id;
        }

        await using (var mat = Command(tx, "SELECT bifrost_allocation.materialize_virtual_outcome($1, $2)", address.Tenant, work))
        {
            await mat.ExecuteScalarAsync(cancellationToken);
        }

        await using var bind = Command(tx, """
            INSERT INTO bifrost_effects.outcome_effect
                (tenant, scope, generation, invocation_id, work_id, outcome_revision, case_id, case_revision)
            SELECT $1, $2, $3, $4, $5, $6, $7, $8
            FROM bifrost_effects.event
            WHERE tenant = $1 AND case_id = $7 AND revision = $8 AND observation = $9
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId, work, outcome.Revision,
            id, effect.Revision, AppliedObservation);
        if (await bind.ExecuteNonQueryAsync(cancellationToken) != 1)
        {
            return false;
        }

        await context.ObserveWriteAsync("outcome-effect-evidence", cancellationToken);
        return true;
    }

    internal static async Task<Guid?> ReadBoundAppliedCaseAsync(
        NpgsqlTransaction transaction, OutcomeNotification proof, CancellationToken cancellationToken)
    {
        var address = proof.Address;
        await using var query = Command(transaction, """
            SELECT link.case_id FROM bifrost_effects.outcome_effect AS link
            JOIN bifrost_effects.review_case AS effect
              ON effect.tenant = link.tenant AND effect.case_id = link.case_id
                AND effect.scope = link.scope AND effect.generation = link.generation
                AND effect.invocation_id = link.invocation_id AND effect.work_id = link.work_id
            JOIN bifrost_effects.event AS observed
              ON observed.tenant = link.tenant AND observed.case_id = link.case_id
                AND observed.revision = link.case_revision
            JOIN bifrost_allocation.outcome AS receipt
              ON receipt.tenant = link.tenant AND receipt.work_id = link.work_id AND receipt.revision = link.outcome_revision
            WHERE link.tenant = $1 AND link.scope = $2 AND link.generation = $3 AND link.invocation_id = $4
              AND link.work_id = $5 AND link.outcome_revision = $6 AND observed.observation = $7 AND receipt.outcome_kind = $8
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId, proof.WorkId, proof.Revision,
            AppliedObservation, (short)AllocationOutcomeKind.Succeeded);
        return await query.ExecuteScalarAsync(cancellationToken) is Guid effect ? effect : null;
    }
}

internal sealed class WorkflowOutcomeEffectEvidence : IDurableCompensationEvidence
{
    public async ValueTask<string?> FindAppliedEffectAsync(
        NpgsqlTransaction transaction, OutcomeNotification proof, CancellationToken cancellationToken) =>
        (await WorkflowEffectJournal.ReadBoundAppliedCaseAsync(transaction, proof, cancellationToken))
        ?.ToString("N");
}
