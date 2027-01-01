// =============================================================================
// <copyright file="WorkflowKernel.ChildrenLane.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Buffers;
using Bifrost.Concurrency;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>
/// The composition lane: concurrent starts of children under step leases share one transaction and one
/// <c>start_children_batch_v1</c> call with amortized pool-count lowering.
/// </summary>
internal abstract partial class WorkflowKernel
{
    /// <summary>The largest number of compositions in one transaction of the lane.</summary>
    internal const int ChildrenStartBatchLimit = 64;

    /// <summary>
    /// The number of new runs at which a flush takes no more compositions, so a flush of large forks does not hold the row
    /// of the pool for long. The first composition of a flush goes out whatever its size is.
    /// </summary>
    internal const int ChildrenStartRunLimit = 512;

    private readonly Lock childrenGate = new();
    private readonly Queue<PendingChildrenStart> childrenQueue = new();
    private bool childrenActive;

    /// <summary>Gets the optional host-owned group-commit lane for coalesced child/fork starts.</summary>
    protected virtual GroupCommitLane<ChildrenStart, ChildrenStartResult>? ChildrenStartLane => null;

    /// <summary>Creates a host-owned <see cref="GroupCommitLane{TIn, TOut}"/> bound to <c>start_children_batch_v1</c>.</summary>
    internal GroupCommitLane<ChildrenStart, ChildrenStartResult> CreateChildrenStartLane() =>
        new(
            this.ExecuteChildrenStartLaneBatchAsync,
            maxBatchSize: ChildrenStartBatchLimit,
            maxConcurrency: 1,
            minLinger: TimeSpan.Zero,
            maxLinger: TimeSpan.FromMicroseconds(150),
            lifetimeToken: this.LifetimeToken,
            isolateItemAsync: this.ExecuteIsolatedChildrenStartAsync,
            isItemFault: IsBatchIsolatableFault);

    /// <summary>
    /// Gets the token that ends the life of this kernel. A busy retry that waits when it is cancelled sends nothing: its
    /// waiter is cancelled, so no callback of a stopped host commits for the host that replaces it.
    /// </summary>
    protected virtual CancellationToken LifetimeToken => CancellationToken.None;

    /// <summary>
    /// Gets a value indicating whether a shared flush of compositions locks its parents in one order before its calls. The
    /// product always does. A test turns it off only to run the broken control, in which a flush and a session that deletes
    /// a slot wait for each other.
    /// </summary>
    protected internal virtual bool ChildrenLaneLocksFirst => true;

    /// <summary>
    /// Gives a detached task of this kernel (a lane drain or a busy retry) to the owner of the kernel, which waits for it
    /// when it stops. The default owns nothing.
    /// </summary>
    /// <param name="task">The detached task.</param>
    protected virtual void TrackDetached(Task task)
    {
    }

    /// <summary>
    /// Only a composition that leaves a kernel step lease can share a commit. The other forms lock an allocator intent, the
    /// links of an open set or the pool of a carrier, or belong to the transaction of a caller. The independent recovery
    /// gate gives one permit for one call, so its calls stay alone too.
    /// </summary>
    private bool CanShareCommit(ChildrenStart start) =>
        start is { CallerTransaction: null, Claim: not null, CarrierClaim: null, Consumed: null, LapsedCarrier: null, RecoveryEpoch: null }
        && !start.Children.Any(static child => child.Carrier is not null)
        && (this.RecoveryFence is not { EnforcesNothing: false } fence || fence.Match(static _ => true, static _ => false));

    private ValueTask<ChildrenStartResult> EnqueueChildrenStartAsync(ChildrenStart start, CancellationToken cancellationToken)
    {
        if (this.ChildrenLaneLocksFirst && this.ChildrenStartLane is { } lane)
        {
            return this.EnqueueChildrenStartWithBusyFallbackAsync(lane, start, cancellationToken);
        }

        return new ValueTask<ChildrenStartResult>(this.EnqueueFallbackChildrenStartAsync(start, cancellationToken));
    }

    private async ValueTask<ChildrenStartResult> EnqueueChildrenStartWithBusyFallbackAsync(
        GroupCommitLane<ChildrenStart, ChildrenStartResult> lane,
        ChildrenStart start,
        CancellationToken cancellationToken)
    {
        ChildrenStartResult result = await lane.EnqueueAsync(start, cancellationToken);
        if (result.Code != WaitInputCode.Busy || !start.WaitForLock)
        {
            return result;
        }

        using var stop = DeadlineScope.Link(cancellationToken, this.LifetimeToken);
        return await this.SendChildrenStartAsync(start, stop.Token);
    }

    private ValueTask<ChildrenStartResult> ExecuteIsolatedChildrenStartAsync(
        ChildrenStart start,
        CancellationToken cancellationToken) =>
        this.SendChildrenStartAsync(start with { WaitForLock = false }, cancellationToken);

    private async ValueTask ExecuteChildrenStartLaneBatchAsync(
        ReadOnlyMemory<ChildrenStart> inputs,
        Memory<ChildrenStartResult> outputs,
        CancellationToken cancellationToken)
    {
        if (inputs.IsEmpty)
        {
            return;
        }

        int start = 0;
        while (start < inputs.Length)
        {
            int sliceLength = NextChildrenRunBoundedSlice(inputs.Span[start..]);
            try
            {
                await this.SendChildrenStartBatchSliceAsync(
                    inputs.Slice(start, sliceLength),
                    outputs.Slice(start, sliceLength),
                    cancellationToken);
            }
            catch (Exception error) when (start > 0 && error is not OutOfMemoryException)
            {
                throw new PartialBatchException((1UL << start) - 1, error);
            }

            start += sliceLength;
        }
    }

    private static int NextChildrenRunBoundedSlice(ReadOnlySpan<ChildrenStart> remaining)
    {
        int taken = 1;
        int runs = remaining[0].Children.Count;
        while (taken < remaining.Length)
        {
            int nextRuns = runs + remaining[taken].Children.Count;
            if (nextRuns > ChildrenStartRunLimit)
            {
                break;
            }

            runs = nextRuns;
            taken++;
        }

        return taken;
    }

    private async ValueTask SendChildrenStartBatchSliceAsync(
        ReadOnlyMemory<ChildrenStart> inputs,
        Memory<ChildrenStartResult> outputs,
        CancellationToken cancellationToken)
    {
        HashSet<string>? targetBuckets = this.CollectChildrenBatchTargetBuckets(inputs.Span);
        await using var fence = await this.EnterFenceAsync(cancellationToken, targetBuckets);
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        using var columns = PooledUnnestBatch.Open();
        await using var cmd = this.CreateChildrenStartBatchCommand(inputs.Span, waitForLock: false, recoveryEpoch: null, columns);
        cmd.Connection = connScope.Connection;
        await using var fenced = await fence.ReadEpochArgumentFunctionAsync(cmd, cancellationToken);
        await ReadChildrenStartBatchAsync(fenced.Reader, outputs, cancellationToken);
    }

    private HashSet<string>? CollectChildrenBatchTargetBuckets(ReadOnlySpan<ChildrenStart> items)
    {
        if (!this.IsBucketFencingActive)
        {
            return null;
        }

        var targetBuckets = new HashSet<string>(StringComparer.Ordinal);
        for (int i = 0; i < items.Length; i++)
        {
            this.AddTargetBuckets(items[i], targetBuckets);
        }

        return targetBuckets;
    }

    private Task<ChildrenStartResult> EnqueueFallbackChildrenStartAsync(ChildrenStart start, CancellationToken cancellationToken)
    {
        var item = new PendingChildrenStart(start, new(TaskCreationOptions.RunContinuationsAsynchronously), cancellationToken);
        bool leader;
        lock (this.childrenGate)
        {
            this.childrenQueue.Enqueue(item);
            leader = !this.childrenActive;
            this.childrenActive = true;
        }

        if (leader)
        {
            this.TrackDetached(this.DrainChildrenStartsAsync());
        }

        return item.Result.Task.WaitAsync(cancellationToken);
    }

    private async Task DrainChildrenStartsAsync()
    {
        while (this.TakeChildrenStarts() is { } batch)
        {
            try
            {
                await this.FlushChildrenStartsAsync(batch);
            }
            catch (Exception error)
            {
                FailChildrenStartBatch(batch, error);
            }
        }
    }

    private static void FailChildrenStartBatch(List<PendingChildrenStart> batch, Exception error)
    {
        foreach (PendingChildrenStart item in batch)
        {
            item.Result.TrySetException(error);
        }
    }

    /// <summary>
    /// Takes the next flush in arrival order, or ends the drain with null when nothing waits. An item whose caller left, or
    /// that waits when the life of the kernel ends, is cancelled here and sends nothing.
    /// </summary>
    private List<PendingChildrenStart>? TakeChildrenStarts()
    {
        var batch = new List<PendingChildrenStart>();
        CancellationToken lifetime = this.LifetimeToken;
        lock (this.childrenGate)
        {
            this.DequeueChildrenBatchLocked(lifetime, batch);
            this.childrenActive = batch.Count > 0;
        }

        return batch.Count > 0 ? batch : null;
    }

    private void DequeueChildrenBatchLocked(CancellationToken lifetime, List<PendingChildrenStart> batch)
    {
        int runs = 0;
        while (batch.Count < ChildrenStartBatchLimit && this.childrenQueue.TryPeek(out var next))
        {
            CancellationToken left = next.Cancellation.IsCancellationRequested ? next.Cancellation : lifetime;
            if (left.IsCancellationRequested)
            {
                _ = this.childrenQueue.Dequeue();
                next.Result.TrySetCanceled(left);
                continue;
            }

            runs += next.Start.Children.Count;
            if (batch.Count > 0 && runs > ChildrenStartRunLimit)
            {
                break;
            }

            batch.Add(this.childrenQueue.Dequeue());
        }
    }

    private async Task FlushChildrenStartsAsync(List<PendingChildrenStart> batch)
    {
        ChildrenStartResult[]? results = null;
        if (batch.Count == 1)
        {
            results = [await this.SendChildrenStartAsync(batch[0].Start with { WaitForLock = false }, CancellationToken.None)];
        }
        else
        {
            try
            {
                results = await this.SendChildrenStartsAsync(batch);
            }
            catch (Exception error) when (IsBatchIsolatableFault(error))
            {
            }
        }

        if (results is null)
        {
            for (int index = 0; index < batch.Count; index++)
            {
                await this.FallbackSendSingleChildrenStartAsync(batch[index]);
            }

            return;
        }

        for (int index = 0; index < batch.Count; index++)
        {
            PendingChildrenStart item = batch[index];
            ChildrenStartResult settled = results[index];
            if (settled.Code != WaitInputCode.Busy || !item.Start.WaitForLock)
            {
                item.Result.TrySetResult(settled);
            }
            else
            {
                this.TrackDetached(this.SendChildrenStartAloneAsync(item));
            }
        }
    }

    private async Task FallbackSendSingleChildrenStartAsync(PendingChildrenStart item)
    {
        using var stop = DeadlineScope.Link(item.Cancellation, this.LifetimeToken);
        try
        {
            ChildrenStartResult single = await this.SendChildrenStartAsync(item.Start with { WaitForLock = false }, stop.Token);
            if (single.Code == WaitInputCode.Busy && item.Start.WaitForLock)
            {
                this.TrackDetached(this.SendChildrenStartAloneAsync(item));
            }
            else
            {
                item.Result.TrySetResult(single);
            }
        }
        catch (OperationCanceledException) when (stop.Token.IsCancellationRequested)
        {
            item.Result.TrySetCanceled(item.Cancellation.IsCancellationRequested ? item.Cancellation : this.LifetimeToken);
        }
        catch (Exception error)
        {
            item.Result.TrySetException(error);
        }
    }

    /// <summary>
    /// Sends one item of the lane again as a call of its own, which waits for a held run when its caller asked for that. The
    /// caller and the life of the kernel both end that wait.
    /// </summary>
    private async Task SendChildrenStartAloneAsync(PendingChildrenStart item)
    {
        using var stop = DeadlineScope.Link(item.Cancellation, this.LifetimeToken);
        try
        {
            item.Result.TrySetResult(await this.SendChildrenStartAsync(item.Start, stop.Token));
        }
        catch (OperationCanceledException) when (stop.Token.IsCancellationRequested)
        {
            item.Result.TrySetCanceled(item.Cancellation.IsCancellationRequested ? item.Cancellation : this.LifetimeToken);
        }
        catch (Exception error)
        {
            item.Result.TrySetException(error);
        }
    }

    /// <summary>Sends a fallback shared flush using one <c>start_children_batch_v1</c> statement, or the unlocked broken control when configured.</summary>
    private async Task<ChildrenStartResult[]> SendChildrenStartsAsync(List<PendingChildrenStart> items)
    {
        if (!this.ChildrenLaneLocksFirst)
        {
            return await this.SendUnlockedControlChildrenStartsAsync(items);
        }

        using var inputLease = PooledArrayLease<ChildrenStart>.Rent(items.Count);
        for (int i = 0; i < items.Count; i++)
        {
            inputLease.Span[i] = items[i].Start;
        }

        var results = new ChildrenStartResult[items.Count];
        await this.SendChildrenStartBatchSliceAsync(inputLease.Memory[..items.Count], results, CancellationToken.None);
        return results;
    }

    private async Task<ChildrenStartResult[]> SendUnlockedControlChildrenStartsAsync(List<PendingChildrenStart> items)
    {
        HashSet<string>? targetBuckets = null;
        if (this.IsBucketFencingActive)
        {
            targetBuckets = new HashSet<string>(StringComparer.Ordinal);
            foreach (PendingChildrenStart item in items)
            {
                this.AddTargetBuckets(item.Start, targetBuckets);
            }
        }

        await using var fence = await this.EnterFenceAsync(CancellationToken.None, targetBuckets);
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, CancellationToken.None);
        using var columns = PooledUnnestBatch.Open();
        await using var batch = new NpgsqlBatch(connScope.Connection);
        if (fence.BucketClaim is { } buckets)
        {
            batch.BatchCommands.Add(FencedCall.BucketEpochCommand(buckets));
        }

        int prefix = batch.BatchCommands.Count;
        RecoveryEpochClaim? carriedEpoch = null;
        using var singleLease = PooledArrayLease<ChildrenStart>.Rent(1);
        for (int index = 0; index < items.Count; index++)
        {
            singleLease.Span[0] = items[index].Start;
            await using var call = this.CreateChildrenStartBatchCommand(
                singleLease.Span[..1], waitForLock: true, recoveryEpoch: null, columns);
            carriedEpoch = fence.BindEpochArguments(call) ?? carriedEpoch;
            batch.BatchCommands.Add(FencedCall.MoveToBatch(call));
        }

        var results = new ChildrenStartResult[items.Count];
        try
        {
            await using var reader = await batch.ExecuteReaderAsync(CancellationToken.None);
            for (int skipped = 0; skipped < prefix; skipped++)
            {
                await reader.NextResultAsync(CancellationToken.None);
            }

            for (int index = 0; index < results.Length; index++)
            {
                results[index] = await ReadSingleChildrenStartAsync(reader, CancellationToken.None);
                await reader.NextResultAsync(CancellationToken.None);
            }
        }
        catch (PostgresException error) when (error.SqlState == RecoveryEpochMovedSqlState && carriedEpoch is { } moved)
        {
            throw await fence.RefuseAsync(moved, CancellationToken.None);
        }

        return results;
    }

    private void AddTargetBuckets(ChildrenStart start, HashSet<string> targetBuckets)
    {
        targetBuckets.Add(this.BucketIdFor(start.Parent.Tenant, start.Parent.Scope));
        foreach (ChildRunStart child in start.Children)
        {
            targetBuckets.Add(this.BucketIdFor(start.Parent.Tenant, child.Run.Scope));
        }
    }

    private sealed record PendingChildrenStart(ChildrenStart Start, TaskCompletionSource<ChildrenStartResult> Result, CancellationToken Cancellation);
}
