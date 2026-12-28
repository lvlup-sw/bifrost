// =============================================================================
// <copyright file="DurableCompletionBatch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

internal sealed class DurableCompletionBatch : IDisposable
{
    private readonly Lock gate = new();
    private readonly SemaphoreSlim fastFlushGate;
    private readonly int maxBatchSize;
    private List<Entry>? collecting;
    private int activeGroups;
    private bool disposed;

    public DurableCompletionBatch(DurableCompletionBatchOptions? options = null)
    {
        int configured = options?.MaxBatchSize ?? DurableCompletionBatchOptions.DefaultMaxBatchSize;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(configured, nameof(options));
        this.maxBatchSize = configured;
        this.fastFlushGate = new SemaphoreSlim(2, 2);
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

        var reply = new TaskCompletionSource<OutcomeResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var entry = new Entry(transactions, address, stage, cancellationToken, reply, fastCompletion);
#if NET11_0_OR_GREATER
        switch (this.Collect(entry))
        {
            case List<Entry> nextGroup:
                _ = this.ProcessGroupAsync(nextGroup);
                break;
            case JoinedBatchToken:
                break;
        }
#else
        if (this.Collect(entry) is { } nextGroup)
        {
            _ = this.ProcessGroupAsync(nextGroup);
        }
#endif
        return reply.Task;
    }

    public void Dispose()
    {
        lock (this.gate)
        {
            if (this.disposed)
            {
                return;
            }

            this.disposed = true;
            if (this.activeGroups == 0)
            {
                this.fastFlushGate.Dispose();
            }
        }
    }

#if NET11_0_OR_GREATER
    private SubmitDisposition Collect(Entry entry)
#else
    private List<Entry>? Collect(Entry entry)
#endif
    {
        lock (this.gate)
        {
            ObjectDisposedException.ThrowIf(this.disposed, this);
            if (this.collecting is { } group &&
                entry.Transactions.SharesBoundary(group[0].Transactions) &&
                !ContainsInvocation(group, entry.Address.InvocationId))
            {
                group.Add(entry);
                this.collecting = group.Count < this.maxBatchSize ? group : null;
#if NET11_0_OR_GREATER
                return JoinedBatchToken.Instance;
#else
                return null;
#endif
            }

            var nextGroup = new List<Entry>(Math.Min(this.maxBatchSize, 16)) { entry };
            this.collecting = this.maxBatchSize > 1 ? nextGroup : null;
            this.activeGroups++;
            return nextGroup;
        }
    }

    private async Task ProcessGroupAsync(List<Entry> entries)
    {
        using var active = new ActiveGroup(this);
        await this.FlushAsync(entries);
    }

    [ResourcePrimitive]
    [MustScopeResource]
    private readonly struct ActiveGroup(DurableCompletionBatch owner) : IDisposable
    {
        public void Dispose()
        {
            lock (owner.gate)
            {
                if (--owner.activeGroups == 0 && owner.disposed)
                {
                    owner.fastFlushGate.Dispose();
                }
            }
        }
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

        if (!await this.NeedsSplitAsync(entries, initialFirst))
        {
            return;
        }

        foreach (var entry in entries)
        {
            await this.FlushAsync([entry]);
        }
    }

    /// <summary>Releases the fast slot before any split entries can queue for another flush.</summary>
    private async Task<bool> NeedsSplitAsync(List<Entry> entries, Entry initialFirst)
    {
        bool sealBeforeOpen = initialFirst.Transactions.FastPathEnabled;
        using var slot = await this.AcquireFastSlotAsync(sealBeforeOpen);
        if (sealBeforeOpen)
        {
            this.SealAndOrder(entries, pruneCancelled: true);
            if (entries.Count == 0)
            {
                return false;
            }
        }

        var first = sealBeforeOpen ? entries[0] : initialFirst;
        var batchCancellation = sealBeforeOpen ? SelectBatchCancellation(entries) : CancellationToken.None;
#if NET11_0_OR_GREATER
        var outcome = await this.FlushOutcomeAsync(entries, first, sealBeforeOpen, batchCancellation);
        return ApplyOutcome(entries, first, outcome);
#else
        try
        {
            var results = await this.StageGroupAsync(entries, first, sealBeforeOpen, batchCancellation);
            CompleteEntries(entries, results);
            return false;
        }
        catch (Exception error)
        {
            this.Seal(entries);
            if (CanSplit(entries, error))
            {
                return true;
            }

            FailEntries(entries, first, error);
            return false;
        }
#endif
    }

    private async ValueTask<AsyncMutex.Lease> AcquireFastSlotAsync(bool fast)
    {
        if (!fast || this.maxBatchSize == 1)
        {
            return default;
        }

        await this.fastFlushGate.WaitAsync();
        return new AsyncMutex.Lease(this.fastFlushGate);
    }

    private Task<List<OutcomeResult>> StageGroupAsync(
        List<Entry> entries, Entry first, bool sealBeforeOpen, CancellationToken batchCancellation) =>
        first.Transactions.ExecuteScopedAsync(
            ExecutionTransaction.Outcome,
            first.Address.InvocationId,
            null,
            new(first.Address.Tenant, first.Address.Scope),
            (owner: this, entries, sealBeforeOpen, first),
            static (state, context, ct) => state.owner.ExecuteEntriesInScopeAsync(state.first, state.entries, state.sealBeforeOpen, context, ct),
            batchCancellation);

    private static bool CanSplit(List<Entry> entries, Exception error) =>
        entries.Count > 1 && error is not WorkflowCommitUncertainException and not OperationCanceledException;

    private static void CompleteEntries(List<Entry> entries, List<OutcomeResult> results)
    {
        for (int i = 0; i < entries.Count; i++)
        {
            entries[i].Reply.SetResult(results[i]);
        }
    }

    private static void FailEntries(List<Entry> entries, Entry first, Exception error)
    {
        foreach (var entry in entries)
        {
            if (error is OperationCanceledException canceled)
            {
                entry.Reply.SetCanceled(canceled.CancellationToken);
                continue;
            }

            entry.Reply.SetException(error is WorkflowCommitUncertainException && entry != first
                ? new WorkflowCommitUncertainException(ExecutionTransaction.Outcome, entry.Address.InvocationId, error)
                : error);
        }
    }

#if NET11_0_OR_GREATER
    private async Task<FlushOutcome> FlushOutcomeAsync(
        List<Entry> entries, Entry first, bool sealBeforeOpen, CancellationToken batchCancellation)
    {
        try
        {
            return new FlushOutcome.Succeeded(await this.StageGroupAsync(entries, first, sealBeforeOpen, batchCancellation));
        }
        catch (Exception error)
        {
            this.Seal(entries);
            if (CanSplit(entries, error))
            {
                return FlushOutcome.SplitRetry.Instance;
            }

            return error is OperationCanceledException canceled
                ? new FlushOutcome.Canceled(canceled.CancellationToken)
                : new FlushOutcome.Failed(error);
        }
    }

    private static bool ApplyOutcome(List<Entry> entries, Entry first, FlushOutcome outcome)
    {
        switch (outcome)
        {
            case FlushOutcome.Succeeded succeeded:
                CompleteEntries(entries, succeeded.Results);
                return false;
            case FlushOutcome.SplitRetry:
                return true;
            case FlushOutcome.Canceled canceled:
                FailEntries(entries, first, new OperationCanceledException(canceled.Token));
                return false;
            case FlushOutcome.Failed failed:
                FailEntries(entries, first, failed.Error);
                return false;
            default:
                throw new InvalidOperationException("Unknown completion batch outcome.");
        }
    }
#endif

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
                if (!entries[i].Cancellation.IsCancellationRequested)
                {
                    continue;
                }

                entries[i].Reply.TrySetCanceled(entries[i].Cancellation);
                entries.RemoveAt(i);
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
                fastItems[i] = entries[i].FastCompletion
                    ?? throw new InvalidOperationException("Fast-batch entry was missing FastCompletion.");
            }

            var fastResults = await fastItems[0].Writer.CompleteFastBatchInTransactionAsync(context, fastItems, ct);
            ThrowIfCallerCanceled(entries);
            return fastResults;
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
