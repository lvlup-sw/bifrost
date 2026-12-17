using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Npgsql;

namespace Bifrost.Durable.Workflow;

public sealed partial class DurableOutcomeWriter
{
    /// <summary>Retries only the same fenced database transition after transient storage or commit acknowledgment loss.</summary>
    /// <remarks>Pass ReviewRequired for corrupt input or an unresolved external effect. No handler runs here.
    /// After three attempts the last exception escapes. Keep the same lease and result for reconciliation.</remarks>
    public async Task<OutcomeResult> CompleteWithRecoveryAsync(DispatchAddress address, Guid workId, Guid leaseId,
        AllocationOutcome outcome, DurableTypedResult? result = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(address);
        ArgumentNullException.ThrowIfNull(outcome);
        for (int attempt = 0; ; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                return await this.CompleteAsync(address, workId, leaseId, outcome, result, cancellationToken);
            }
            catch (Exception error) when (attempt < 2 && (error is NpgsqlException { IsTransient: true } ||
                (error is WorkflowCommitUncertainException { Step: ExecutionTransaction.Outcome } uncertain &&
                    uncertain.InvocationId == address.InvocationId)))
            {
                await Task.Delay(Random.Shared.Next(25, 51) << attempt, cancellationToken);
            }
        }
    }
}
