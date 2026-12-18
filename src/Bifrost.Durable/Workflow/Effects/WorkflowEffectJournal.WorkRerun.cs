using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow.Effects;

public sealed partial class WorkflowEffectJournal
{
    internal Task<WorkflowEffectTransfer?> VerifyTransferAsync(WorkflowTransactionContext context, WorkflowVisitDocument parent,
        ReviewedExternalEffect reviewed, WorkflowEffectIntent expected, CancellationToken cancellationToken)
    {
        var address = parent.EffectTransfer?.Original ?? parent.Visit.Intent.Address;
        var workId = parent.EffectTransfer?.OriginalWorkId ?? parent.Visit.WorkId;
        if (workId is null || (parent.EffectTransfer is { } prior && (prior.CaseId != reviewed.CaseId || prior.Intent != expected)))
        {
            return Task.FromResult<WorkflowEffectTransfer?>(null);
        }

        return this.VerifyTransferAsync(context, address, workId.Value, reviewed, expected, cancellationToken);
    }

    internal async Task<WorkflowEffectTransfer?> VerifyTransferAsync(
        WorkflowTransactionContext context,
        DispatchAddress address,
        Guid workId,
        ReviewedExternalEffect reviewed,
        WorkflowEffectIntent expected,
        CancellationToken cancellationToken)
    {
        await using var command = Command(context.Transaction, $"""
            SELECT {Fields} FROM bifrost_effects.review_case
            WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4 AND kind IN ($5, $6, $7)
            LIMIT 2 FOR UPDATE
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId, External, Transactional, Publication);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var saved = ReadCase(reader, address);
        var effect = saved.Case;
        if (saved.Kind != External || effect.WorkId != workId || effect.Id != reviewed.CaseId || effect.Revision != reviewed.Revision ||
            effect.Intent != expected || effect.Observation is not WorkflowEffectObservation.ProvenNotApplied proof ||
            !this.Accepts(effect, proof) || effect.ReplayUntil is not { } until || until <= effect.CreatedAt + effect.Age ||
            await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new(address, workId, effect.Id, expected);
    }

    internal static async Task<bool> HasVisitEffectCasesAsync(
        WorkflowTransactionContext context, DispatchAddress address, CancellationToken cancellationToken, bool unclaimed = false)
    {
        if (unclaimed)
        {
            await using var installed = Command(context.Transaction, "SELECT to_regclass('bifrost_effects.review_case') IS NOT NULL");
            if (await installed.ExecuteScalarAsync(cancellationToken) is false)
            {
                return false;
            }
        }

        await using var command = Command(context.Transaction, """
            SELECT EXISTS (SELECT 1 FROM bifrost_effects.review_case
                WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4 AND kind IN ($5, $6, $7))
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId, External, Transactional, Publication);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }
}
