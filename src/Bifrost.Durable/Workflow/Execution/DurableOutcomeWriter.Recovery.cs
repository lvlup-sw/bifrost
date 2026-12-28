using System.Text.Json;

using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Bifrost.Postgres;
using Bifrost.Transport;
using Npgsql;

namespace Bifrost.Durable.Workflow;

public sealed partial class DurableOutcomeWriter
{
    /// <summary>
    /// Classifies a storage fault and never advances. One <see cref="BackoffRetry"/> counts the attempts, because a
    /// storage fault and a lost commit acknowledgment share the same limit of three.
    /// </summary>
    private static readonly PostgresTransientRetry StorageFaults = PostgresTransientRetry.Start(maxAttempts: 2);

    internal TimeProvider RetryClock { private get; init; } = TimeProvider.System;

    /// <summary>Holds a transition unless reconciliation explicitly permits retrying the effect.</summary>
    public Task<OutcomeResult> CompleteReconciledAsync(DispatchAddress address, Guid workId, Guid leaseId,
        WorkerEffectDecision decision, AllocationOutcome outcome, DurableTypedResult? result = null, CancellationToken cancellationToken = default) =>
        decision == WorkerEffectDecision.SafeToRetry
            ? this.CompleteWithRecoveryAsync(address, workId, leaseId, outcome, result, cancellationToken)
            : this.CompleteWithRecoveryAsync(address, workId, leaseId,
                new(AllocationOutcomeKind.ReviewRequired, Reason: "Unresolved external effect"), null, cancellationToken);

    /// <summary>Retries only the same fenced database transition after transient storage or commit acknowledgment loss.</summary>
    /// <remarks>Malformed typed results are held. Use CompleteReconciledAsync for external effects. No handler runs here.
    /// After three attempts the last exception escapes. Keep the same lease and result for reconciliation.</remarks>
    public async Task<OutcomeResult> CompleteWithRecoveryAsync(DispatchAddress address, Guid workId, Guid leaseId,
        AllocationOutcome outcome, DurableTypedResult? result = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(address);
        ArgumentNullException.ThrowIfNull(outcome);
        var retry = BackoffRetry.Start(this.RetryClock, TimeSpan.Zero, maxAttempts: 3);
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                return await this.CompleteAsync(address, workId, leaseId, outcome, result, cancellationToken);
            }
            catch (Exception error) when (outcome.Kind != AllocationOutcomeKind.ReviewRequired &&
                error is ArgumentException { ParamName: "result" } or JsonException)
            {
                return await this.CompleteWithRecoveryAsync(address, workId, leaseId,
                    new(AllocationOutcomeKind.ReviewRequired, Reason: "Corrupt transition"), null, cancellationToken);
            }
            catch (NpgsqlException error) when (StorageFaults.ShouldRetry(error) && retry.ShouldRetry(error))
            {
                await retry.DelayNextAsync(RetryTiming.Milliseconds(25, 51) * (1 << (retry.Attempt - 1)), cancellationToken);
            }
            catch (WorkflowCommitUncertainException error) when (error.Step == ExecutionTransaction.Outcome &&
                error.InvocationId == address.InvocationId && retry.ShouldRetry(error))
            {
                await retry.DelayNextAsync(RetryTiming.Milliseconds(25, 51) * (1 << (retry.Attempt - 1)), cancellationToken);
            }
        }
    }
}
