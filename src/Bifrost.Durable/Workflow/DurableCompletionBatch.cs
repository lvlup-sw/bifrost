using Npgsql;
using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

internal sealed class DurableCompletionBatch
{
    private readonly Lock gate = new();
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
#if NET11_0_OR_GREATER
        SubmitDisposition disposition;
        lock (this.gate)
        {
            if (this.collecting is not { } group || this.maxBatchSize == 1 ||
                group[0].Cancellation != cancellationToken ||
                !transactions.SharesBoundary(group[0].Transactions) ||
                ContainsInvocation(group, address.InvocationId))
            {
                var nextGroup = new List<Entry>(Math.Min(this.maxBatchSize, 16)) { entry };
                this.collecting = this.maxBatchSize > 1 ? nextGroup : null;
                disposition = nextGroup;
            }
            else
            {
                group.Add(entry);
                if (group.Count >= this.maxBatchSize)
                {
                    this.collecting = null;
                }

                disposition = JoinedBatchToken.Instance;
            }
        }

        switch (disposition)
        {
            case List<Entry> nextGroup:
                _ = this.FlushAsync(nextGroup);
                break;
            case JoinedBatchToken:
                break;
        }
#else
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
#endif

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

#if NET11_0_OR_GREATER
        FlushOutcome outcome;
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
                                item.Address.InvocationId, ct);
                        }

                        staged.Add(await item.Stage(context, ct));
                    }

                    return staged;
                }, first.Cancellation);
            outcome = new FlushOutcome.Succeeded(results);
        }
        catch (Exception error)
        {
            this.Seal(entries);
            if (entries.Count > 1 && error is not WorkflowCommitUncertainException && error is not OperationCanceledException)
            {
                outcome = FlushOutcome.SplitRetry.Instance;
            }
            else if (error is OperationCanceledException canceled)
            {
                outcome = new FlushOutcome.Canceled(canceled.CancellationToken);
            }
            else
            {
                outcome = new FlushOutcome.Failed(error);
            }
        }

        switch (outcome)
        {
            case FlushOutcome.Succeeded succeeded:
                for (int i = 0; i < entries.Count; i++)
                {
                    entries[i].Reply.SetResult(succeeded.Results[i]);
                }

                break;
            case FlushOutcome.SplitRetry:
                foreach (var entry in entries)
                {
                    await this.FlushAsync([entry]);
                }

                break;
            case FlushOutcome.Canceled canceled:
                foreach (var entry in entries)
                {
                    entry.Reply.SetCanceled(canceled.Token);
                }

                break;
            case FlushOutcome.Failed failed:
                foreach (var entry in entries)
                {
                    if (failed.Error is WorkflowCommitUncertainException && entry != first)
                    {
                        entry.Reply.SetException(new WorkflowCommitUncertainException(ExecutionTransaction.Outcome, entry.Address.InvocationId, failed.Error));
                    }
                    else
                    {
                        entry.Reply.SetException(failed.Error);
                    }
                }

                break;
        }
#else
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
                                item.Address.InvocationId, ct);
                        }

                        staged.Add(await item.Stage(context, ct));
                    }

                    return staged;
                }, first.Cancellation);
            for (int i = 0; i < entries.Count; i++)
            {
                entries[i].Reply.SetResult(results[i]);
            }
        }
        catch (Exception error)
        {
            this.Seal(entries);
            if (entries.Count > 1 && error is not WorkflowCommitUncertainException && error is not OperationCanceledException)
            {
                foreach (var entry in entries)
                {
                    await this.FlushAsync([entry]);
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
#endif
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
#if NET11_0_OR_GREATER

    private union SubmitDisposition(List<Entry>, JoinedBatchToken);

    private sealed class JoinedBatchToken
    {
        internal static readonly JoinedBatchToken Instance = new();
    }

    private closed class FlushOutcome
    {
        private protected FlushOutcome()
        {
        }

        internal sealed class Succeeded(List<OutcomeResult> results) : FlushOutcome
        {
            internal List<OutcomeResult> Results { get; } = results;
        }

        internal sealed class SplitRetry : FlushOutcome
        {
            internal static readonly SplitRetry Instance = new();
        }

        internal sealed class Canceled(CancellationToken token) : FlushOutcome
        {
            internal CancellationToken Token { get; } = token;
        }

        internal sealed class Failed(Exception error) : FlushOutcome
        {
            internal Exception Error { get; } = error;
        }
    }
#endif
}
