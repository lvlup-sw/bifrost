// =============================================================================
// <copyright file="DurableCompletionBatch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

internal sealed class DurableCompletionBatch
{
    private readonly Lock gate = new();
    private readonly SemaphoreSlim fastFlushGate = new(2, 2);
    private readonly int maxBatchSize;
    private List<Entry>? collecting;

    private int activeSubmissions;

    public DurableCompletionBatch(DurableCompletionBatchOptions? options = null)
    {
        int configured = options?.MaxBatchSize ?? DurableCompletionBatchOptions.DefaultMaxBatchSize;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(configured, nameof(options));
        this.maxBatchSize = configured;
    }

    internal int MaxBatchSize => this.maxBatchSize;

    internal Task<OutcomeResult> SubmitAsync(
        WorkflowTransactions transactions,
        DispatchAddress address,
        Func<WorkflowTransactionContext, CancellationToken, Task<OutcomeResult>> stage,
        CancellationToken cancellationToken,
        FastBatchLeaseCompletion? fastCompletion = null)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled<OutcomeResult>(cancellationToken);
        }

        Interlocked.Increment(ref this.activeSubmissions);
        var reply = new TaskCompletionSource<OutcomeResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        _ = reply.Task.ContinueWith(
            _ => Interlocked.Decrement(ref this.activeSubmissions),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        var entry = new Entry(transactions, address, stage, cancellationToken, reply, fastCompletion);
#if NET11_0_OR_GREATER
        SubmitDisposition disposition;
        lock (this.gate)
        {
            if (this.collecting is not { } group || this.maxBatchSize == 1 ||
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

    private static int CompareEntries(Entry left, Entry right)
    {
        int tenantCmp = StringComparer.Ordinal.Compare(left.Address.Tenant, right.Address.Tenant);
        if (tenantCmp != 0)
        {
            return tenantCmp;
        }

        int scopeCmp = StringComparer.Ordinal.Compare(left.Address.Scope, right.Address.Scope);
        if (scopeCmp != 0)
        {
            return scopeCmp;
        }

        return left.Address.InvocationId.CompareTo(right.Address.InvocationId);
    }

    private static bool CanRunFastBatch(List<Entry> entries)
    {
        for (int i = 0; i < entries.Count; i++)
        {
            if (entries[i].FastCompletion is null)
            {
                return false;
            }
        }

        return true;
    }

    private static CancellationToken SelectBatchCancellation(List<Entry> entries)
    {
        var token = entries[0].Cancellation;
        for (int i = 1; i < entries.Count; i++)
        {
            if (entries[i].Cancellation != token)
            {
                return CancellationToken.None;
            }
        }

        return token;
    }

    private async Task FlushAsync(List<Entry> entries)
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        Entry initialFirst;
        lock (this.gate)
        {
            initialFirst = entries[0];
        }

        bool sealBeforeOpen = initialFirst.Transactions.FastPathEnabled;
        bool releaseFastGate = false;
        if (sealBeforeOpen && this.maxBatchSize > 1)
        {
            await this.fastFlushGate.WaitAsync();
            releaseFastGate = true;
        }

        try
        {
            Entry first;
            CancellationToken batchCancellation;
            if (sealBeforeOpen)
            {
                this.SealAndOrder(entries, pruneCancelled: true);
                if (entries.Count == 0)
                {
                    return;
                }

                first = entries[0];
                batchCancellation = SelectBatchCancellation(entries);
            }
            else
            {
                first = initialFirst;
                batchCancellation = CancellationToken.None;
            }

#if NET11_0_OR_GREATER
            FlushOutcome outcome;
            try
            {
                var results = await first.Transactions.ExecuteScopedAsync(
                    ExecutionTransaction.Outcome,
                    first.Address.InvocationId,
                    null,
                    new(first.Address.Tenant, first.Address.Scope),
                    (context, ct) => this.ExecuteEntriesInScopeAsync(first, entries, sealBeforeOpen, context, ct),
                    batchCancellation);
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

            if (releaseFastGate)
            {
                releaseFastGate = false;
                this.fastFlushGate.Release();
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
            List<Entry>? splitRetryEntries = null;
            try
            {
                var results = await first.Transactions.ExecuteScopedAsync(
                    ExecutionTransaction.Outcome,
                    first.Address.InvocationId,
                    null,
                    new(first.Address.Tenant, first.Address.Scope),
                    (context, ct) => this.ExecuteEntriesInScopeAsync(first, entries, sealBeforeOpen, context, ct),
                    batchCancellation);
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
                    splitRetryEntries = entries;
                }
                else
                {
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

            if (splitRetryEntries is not null)
            {
                if (releaseFastGate)
                {
                    releaseFastGate = false;
                    this.fastFlushGate.Release();
                }

                foreach (var entry in splitRetryEntries)
                {
                    await this.FlushAsync([entry]);
                }
            }
#endif
        }
        finally
        {
            if (releaseFastGate)
            {
                this.fastFlushGate.Release();
            }
        }
    }

    private Task<List<OutcomeResult>> ExecuteEntriesInScopeAsync(
        Entry first,
        List<Entry> entries,
        bool alreadySealed,
        WorkflowTransactionContext context,
        CancellationToken ct)
    {
        if (!alreadySealed)
        {
            this.SealAndOrder(entries, pruneCancelled: false);
        }

        return ExecuteSealedEntriesAsync(first, entries, context, ct);
    }

    private void SealAndOrder(List<Entry> entries, bool pruneCancelled)
    {
        this.Seal(entries);
        if (pruneCancelled)
        {
            for (int i = entries.Count - 1; i >= 0; i--)
            {
                if (entries[i].Cancellation.IsCancellationRequested)
                {
                    entries[i].Reply.TrySetCanceled(entries[i].Cancellation);
                    entries.RemoveAt(i);
                }
            }
        }

        if (entries.Count > 1)
        {
            entries.Sort(CompareEntries);
        }
    }

    private static async Task<List<OutcomeResult>> ExecuteSealedEntriesAsync(
        Entry first,
        List<Entry> entries,
        WorkflowTransactionContext context,
        CancellationToken ct)
    {
        if (entries.Count >= 1 && first.Transactions.FastPathEnabled && CanRunFastBatch(entries))
        {
            var fastItems = new FastBatchLeaseCompletion[entries.Count];
            for (int i = 0; i < entries.Count; i++)
            {
                fastItems[i] = entries[i].FastCompletion!;
            }

            var fastResults = await fastItems[0].Writer.CompleteFastBatchInTransactionAsync(context, fastItems, ct);
            ThrowIfCallerCanceled(entries);
            return fastResults;
        }

        if (first.Transactions.FastPathEnabled && ContainsCarriedStep(entries))
        {
            return await ExecuteMixedEntriesAsync(first, entries, context, ct);
        }

        var staged = new List<OutcomeResult>(entries.Count);
        foreach (var item in entries)
        {
            if (item != first)
            {
                await context.EnlistChildScopeAsync(
                    new(item.Address.Tenant, item.Address.Scope),
                    item.Address.InvocationId,
                    ct);
            }

            staged.Add(await item.Stage(context, ct));
        }

        ThrowIfCallerCanceled(entries);
        return staged;
    }

    private static bool ContainsCarriedStep(List<Entry> entries)
    {
        for (int i = 0; i < entries.Count; i++)
        {
            if (entries[i].FastCompletion?.Carrier is not null)
            {
                return true;
            }
        }

        return false;
    }

    // A carried step can only settle through the fused batch, so a batch that also holds slow entries splits in one transaction.
    private static async Task<List<OutcomeResult>> ExecuteMixedEntriesAsync(
        Entry first,
        List<Entry> entries,
        WorkflowTransactionContext context,
        CancellationToken ct)
    {
        var results = new OutcomeResult[entries.Count];
        var fastIndices = new List<int>(entries.Count);
        var fastItems = new List<FastBatchLeaseCompletion>(entries.Count);
        for (int i = 0; i < entries.Count; i++)
        {
            if (entries[i].FastCompletion is { } fast)
            {
                fastIndices.Add(i);
                fastItems.Add(fast);
            }
        }

        var fastResults = await fastItems[0].Writer.CompleteFastBatchInTransactionAsync(context, fastItems, ct);
        for (int i = 0; i < fastIndices.Count; i++)
        {
            results[fastIndices[i]] = fastResults[i];
        }

        for (int i = 0; i < entries.Count; i++)
        {
            var item = entries[i];
            if (item.FastCompletion is not null)
            {
                continue;
            }

            if (item != first)
            {
                await context.EnlistChildScopeAsync(new(item.Address.Tenant, item.Address.Scope), item.Address.InvocationId, ct);
            }

            results[i] = await item.Stage(context, ct);
        }

        ThrowIfCallerCanceled(entries);
        return [.. results];
    }

    /// <summary>
    /// Checks every caller's token at the commit point of a shared transaction. A lone caller gets its cancellation. In a
    /// shared batch the transaction is abandoned and split, so each caller is retried alone with its own token and one
    /// caller's cancellation never cancels or commits another caller's outcome.
    /// </summary>
    private static void ThrowIfCallerCanceled(List<Entry> entries)
    {
        if (entries.Count == 1)
        {
            entries[0].Cancellation.ThrowIfCancellationRequested();
            return;
        }

        for (int i = 0; i < entries.Count; i++)
        {
            if (entries[i].Cancellation.IsCancellationRequested)
            {
                throw new BatchCallerCanceledException();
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

    private sealed class BatchCallerCanceledException() : Exception("A caller canceled before the shared batch committed.");

    private sealed record Entry(
        WorkflowTransactions Transactions,
        DispatchAddress Address,
        Func<WorkflowTransactionContext, CancellationToken, Task<OutcomeResult>> Stage,
        CancellationToken Cancellation,
        TaskCompletionSource<OutcomeResult> Reply,
        FastBatchLeaseCompletion? FastCompletion);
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
