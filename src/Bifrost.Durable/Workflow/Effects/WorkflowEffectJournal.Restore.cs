using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;

namespace Bifrost.Durable.Workflow.Effects;

/// <inheritdoc cref="WorkflowEffectJournal"/>
public sealed partial class WorkflowEffectJournal
{
    // After a managed restore the journal cannot show whether a rewound send already went out.
    // The destination decides: a confirmed receipt is recorded, and anything unproven goes to review.
    private async Task<WorkflowEffectResult> ReleaseSendAsync(WorkflowEffectResult granted, RecoveryEpoch? prepared,
        CancellationToken cancellationToken)
    {
        var effect = granted.Case!;
        var observed = await transactions.RecordExternalEffectSendAsync(effect, prepared, cancellationToken);
        if (observed is null ||
            (observed is WorkflowEffectObservation.ProvenNotApplied proof && proof.SendRevision == effect.LastSendRevision &&
                this.Accepts(effect, observed)))
        {
            return granted;
        }

        WorkflowEffectObservation held = observed switch
        {
            WorkflowEffectObservation.Applied when this.Accepts(effect, observed) => observed,
            WorkflowEffectObservation.Unknown => observed,
            _ => new WorkflowEffectObservation.Unknown("The destination did not prove the state of the effect after a restore."),
        };
        var recorded = await transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, effect.Address.InvocationId, null,
            new RecoveryScope(effect.Address.Tenant, effect.Address.Scope), (effect, held),
            static async (state, context, cancellationToken) =>
            {
                var (effect, held) = state;
                var existing = await ReadAsync(context.Transaction.Connection!, context.Transaction, effect.Address, effect.Id, true,
                    cancellationToken);
                return existing is null || existing.Case.Revision != effect.Revision
                    ? existing?.Case
                    : await RecordAsync(context, existing.Case, held, null, existing.Case.Owner, cancellationToken);
            }, cancellationToken);
        return new(WorkflowEffectDisposition.Existing, recorded ?? effect);
    }
}
