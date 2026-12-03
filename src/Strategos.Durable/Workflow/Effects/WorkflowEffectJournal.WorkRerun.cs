using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow.Effects;

public sealed partial class WorkflowEffectJournal
{
    internal async Task<bool> HasVisitEffectCasesAsync(
        WorkflowTransactionContext context, DispatchAddress address, CancellationToken ct)
    {
        await using var command = Command(context.Transaction, """
            SELECT EXISTS (SELECT 1 FROM strategos_effects.review_case
                WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4 AND kind IN ($5, $6, $7))
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId, External, Transactional, Publication);
        return await command.ExecuteScalarAsync(ct).ConfigureAwait(false) is true;
    }
}
