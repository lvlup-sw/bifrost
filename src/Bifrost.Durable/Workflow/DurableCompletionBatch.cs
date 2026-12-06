using Npgsql;
using Strategos.Durable.Allocation;
using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow;

internal sealed class DurableCompletionBatch
{
    private readonly object gate = new();
    private readonly int maxBatchSize;
    private List<Entry>? collecting;

    public DurableCompletionBatch(DurableCompletionBatchOptions? options = null)
    {
        int configured = options?.MaxBatchSize ?? DurableCompletionBatchOptions.DefaultMaxBatchSize;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(configured, nameof(options));
        this.maxBatchSize = configured;
    }

    internal int MaxBatchSize => this.maxBatchSize;

    internal Task<OutcomeResult> SubmitAsync(WorkflowTransactions transactions, DispatchAddress address,
        Func<WorkflowTransactionContext, CancellationToken, Task<OutcomeResult>> stage, CancellationToken cancellationToken)
    {
        var reply = new TaskCompletionSource<OutcomeResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var entry = new Entry(transactions, address, stage, cancellationToken, reply);
        lock (this.gate)
        {
            if (this.collecting is not { } group || this.maxBatchSize == 1 ||
                group[0].Cancellation != cancellationToken ||
                !transactions.SharesBoundary(group[0].Transactions) ||
                ContainsInvocation(group, address.InvocationId))
            {
                var nextGroup = new List<Entry>(Math.Min(this.maxBatchSize, 16)) { entry };
                this.collecting = this.maxBatchSize > 1 ? nextGroup : null;
                _ = this.FlushAsync(nextGroup);
            }
            else
            {
                group.Add(entry);
                if (group.Count >= this.maxBatchSize)
                {
                    this.collecting = null;
                }
            }
        }

        return reply.Task;
    }

    private static bool ContainsInvocation(List<Entry> group, Guid invocationId)
    {
        for (int i = 0; i < group.Count; i++)
        {
            if (group[i].Address.InvocationId == invocationId)
            {
                return true;
            }
        }

        return false;
    }

    private async Task FlushAsync(List<Entry> entries)
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        Entry first;
        lock (this.gate)
        {
            first = entries[0];
        }

        bool stagingFinished = false;
        try
        {
            var results = await first.Transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, first.Address.InvocationId,
                null, new(first.Address.Tenant, first.Address.Scope), async (context, ct) =>
                {
                    this.Seal(entries);
                    var staged = new List<OutcomeResult>(entries.Count);
                    foreach (var item in entries)
                    {
                        if (item != first)
                        {
                            await context.EnlistChildScopeAsync(new(item.Address.Tenant, item.Address.Scope),
                                item.Address.InvocationId, ct).ConfigureAwait(false);
                        }

                        staged.Add(await item.Stage(context, ct).ConfigureAwait(false));
                    }

                    stagingFinished = true;
                    return staged;
                }, first.Cancellation).ConfigureAwait(false);
            for (int i = 0; i < entries.Count; i++)
            {
                entries[i].Reply.SetResult(results[i]);
            }
        }
        catch (Exception error)
        {
            this.Seal(entries);
            if (entries.Count > 1 && (!stagingFinished || error is PostgresException { SqlState: "40P01" }))
            {
                foreach (var entry in entries)
                {
                    await this.FlushAsync([entry]).ConfigureAwait(false);
                }

                return;
            }

            foreach (var entry in entries)
            {
                if (error is OperationCanceledException canceled)
                {
                    entry.Reply.SetCanceled(canceled.CancellationToken);
                }
                else if (error is WorkflowCommitUncertainException && entry != first)
                {
                    entry.Reply.SetException(new WorkflowCommitUncertainException(ExecutionTransaction.Outcome, entry.Address.InvocationId, error));
                }
                else
                {
                    entry.Reply.SetException(error);
                }
            }
        }
    }

    private void Seal(List<Entry> entries)
    {
        lock (this.gate)
        {
            if (ReferenceEquals(this.collecting, entries))
            {
                this.collecting = null;
            }
        }
    }

    private sealed record Entry(WorkflowTransactions Transactions, DispatchAddress Address,
        Func<WorkflowTransactionContext, CancellationToken, Task<OutcomeResult>> Stage, CancellationToken Cancellation,
        TaskCompletionSource<OutcomeResult> Reply);
}
