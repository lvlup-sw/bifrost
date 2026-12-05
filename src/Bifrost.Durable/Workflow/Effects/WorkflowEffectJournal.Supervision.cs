namespace Strategos.Durable.Workflow.Effects;

public sealed partial class WorkflowEffectJournal
{
    internal async Task<IReadOnlyList<WorkflowEffectCase>?> ReadForSupervisionAsync(
        WorkflowTransactionContext context, WorkflowEffectClaim claim, int expectedCount, CancellationToken cancellationToken)
    {
        if (!await this.OwnsAsync(context, claim, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        var transfer = await ReadTransferAsync(context, claim, cancellationToken).ConfigureAwait(false);
        var address = transfer?.Original ?? claim.Address;
        await using var query = Command(context.Transaction, $"""
            SELECT {Fields} FROM strategos_effects.review_case
            WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4 AND kind IN ($5, $6)
            ORDER BY case_id LIMIT $7
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId, External, Transactional, expectedCount + 1);
        await using var reader = await query.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var cases = new List<WorkflowEffectCase>();
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var saved = ReadCase(reader, address).Case;
            if (transfer is not null && (saved.Id != transfer.CaseId || saved.WorkId != transfer.OriginalWorkId || saved.Intent != transfer.Intent))
            {
                return null;
            }

            cases.Add(transfer is null ? saved : saved with { WorkId = claim.WorkId, Address = claim.Address });
        }

        return cases;
    }
}
