using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow.Effects;

public sealed partial class WorkflowEffectJournal
{
    internal async Task<WorkflowEffectTransfer?> VerifyTransferAsync(WorkflowTransactionContext context, WorkflowVisitDocument parent,
        ReviewedExternalEffect reviewed, WorkflowEffectIntent expected, CancellationToken ct)
    {
        var address = parent.EffectTransfer?.Original ?? parent.Visit.Intent.Address;
        var workId = parent.EffectTransfer?.OriginalWorkId ?? parent.Visit.WorkId;
        if (workId is null || (parent.EffectTransfer is { } prior && (prior.CaseId != reviewed.CaseId || prior.Intent != expected)))
        {
            return null;
        }

        await using var command = Command(context.Transaction, $"""
            SELECT {Fields} FROM strategos_effects.review_case
            WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4 AND kind IN ($5, $6, $7)
            LIMIT 2 FOR UPDATE
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId, External, Transactional, Publication);
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        var saved = ReadCase(reader, address);
        var effect = saved.Case;
        if (saved.Kind != External || effect.WorkId != workId || effect.Id != reviewed.CaseId || effect.Revision != reviewed.Revision ||
            effect.Intent != expected || effect.Observation is not WorkflowEffectObservation.ProvenNotApplied proof ||
            !this.Accepts(effect, proof) || effect.ReplayUntil is not { } until || until <= effect.CreatedAt + effect.Age ||
            await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new(address, workId.Value, effect.Id, expected);
    }

    private static async Task<WorkflowEffectTransfer?> ReadTransferAsync(
        WorkflowTransactionContext context, WorkflowEffectClaim claim, CancellationToken ct) =>
        (await context.Documents.LoadAsync<WorkflowVisitDocument>(claim.Address.InvocationId, ct).ConfigureAwait(false))?.EffectTransfer;

    internal static async Task<bool> HasVisitEffectCasesAsync(
        WorkflowTransactionContext context, DispatchAddress address, CancellationToken ct, bool unclaimed = false)
    {
        if (unclaimed)
        {
            await using var installed = Command(context.Transaction, "SELECT to_regclass('strategos_effects.review_case') IS NOT NULL");
            if (await installed.ExecuteScalarAsync(ct).ConfigureAwait(false) is false)
            {
                return false;
            }
        }

        await using var command = Command(context.Transaction, """
            SELECT EXISTS (SELECT 1 FROM strategos_effects.review_case
                WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4 AND kind IN ($5, $6, $7))
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId, External, Transactional, Publication);
        return await command.ExecuteScalarAsync(ct).ConfigureAwait(false) is true;
    }
}
