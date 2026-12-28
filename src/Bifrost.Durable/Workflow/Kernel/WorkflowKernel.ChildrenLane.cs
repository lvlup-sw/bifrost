// =============================================================================
// <copyright file="WorkflowKernel.ChildrenLane.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Concurrency;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>
/// The composition lane: concurrent starts of children under step leases share one transaction, as the starts, the steps
/// and the continuations of the other lanes do.
/// </summary>
/// <remarks>
/// <para>
/// <c>start_children_v1</c> gives back the pool place of the parent, so it updates the row of the pool and holds that row
/// until its commit is on disk. One transaction for each parent makes all forks of a pool wait in one queue, one WAL
/// flush each. A flush of this lane sends one call for each parent in one batch with one implicit transaction. The lane
/// sends what waits when the flush before it ended. It never waits to fill a batch, so a fork that is alone goes out at
/// once, as one call.
/// </para>
/// <para>
/// Lock order of a shared flush: the runs in key order, then their slots in key order, then the pools in name order. The
/// first statement of the batch takes them (<see cref="ChildrenLockSql"/>). Without it the call of the first parent holds
/// the pool while the call of the second parent waits for its slot, and a session that deletes that slot and then lowers
/// the count of the pool closes a circle. No call of a flush waits for a run or a generation: a held one makes the item
/// busy, and the item goes out again alone with the wait that its caller asked for.
/// </para>
/// <para>
/// When a call of a shared flush raises an error, PostgreSQL commits nothing of the flush, and each item goes out again
/// alone, so only the item with the fault gets the fault. When the connection is lost, the commit is not known, so each
/// item gets the error, as a call that is alone does. A waiter gets its result only after the reader reached the end of
/// the batch, which is after the commit (U-11).
/// </para>
/// </remarks>
internal abstract partial class WorkflowKernel
{
    /// <summary>The largest number of compositions in one transaction of the lane.</summary>
    internal const int ChildrenStartBatchLimit = 32;

    /// <summary>
    /// The number of new runs at which a flush takes no more compositions, so a flush of large forks does not hold the row
    /// of the pool for long. The first composition of a flush goes out whatever its size is.
    /// </summary>
    internal const int ChildrenStartRunLimit = 512;

    /// <summary>
    /// Locks the parents of a shared flush in one order: the runs in key order with <c>SKIP LOCKED</c>, the slots of the
    /// locked runs in key order, then the pools of those slots in name order, recording the locked ordinals in
    /// transaction-local <c>bifrost.children_locked</c>.
    /// </summary>
    private const string ChildrenLockSql = "SELECT * FROM bifrost_server.lock_children_parents_v1($1, $2, $3, $4, $5, $6)";

    private readonly Lock childrenGate = new();
    private readonly Queue<PendingChildrenStart> childrenQueue = new();
    private bool childrenActive;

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

    private Task<ChildrenStartResult> EnqueueChildrenStartAsync(ChildrenStart start, CancellationToken cancellationToken)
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
            catch (Exception error) when (error is PostgresException { InvariantSeverity: "ERROR" } or BucketEpochFenceException)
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

    /// <summary>Sends the calls of a shared flush as one batch with one implicit transaction, and returns after its commit.</summary>
    private async Task<ChildrenStartResult[]> SendChildrenStartsAsync(List<PendingChildrenStart> items)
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

        bool locksFirst = this.ChildrenLaneLocksFirst;
        if (locksFirst)
        {
            batch.BatchCommands.Add(ChildrenLockCommand(items, columns));
        }

        int prefix = batch.BatchCommands.Count;
        RecoveryEpochClaim? carriedEpoch = null;
        for (int index = 0; index < items.Count; index++)
        {
            PendingChildrenStart item = items[index];
            await using var call = this.CreateChildrenStartCommand(item.Start with { WaitForLock = false }, columns);
            carriedEpoch = fence.BindEpochArguments(call) ?? carriedEpoch;
            if (locksFirst)
            {
                PgParamBuilder.For(call.Parameters).Text($",{index.ToString(System.Globalization.CultureInfo.InvariantCulture)},");
                call.CommandText = StartChildrenCallSql +
                    " WHERE strpos(current_setting('bifrost.children_locked', true), $58) > 0 " +
                    "UNION ALL SELECT 7::smallint, NULL::integer, NULL::timestamptz, 0 " +
                    "WHERE strpos(current_setting('bifrost.children_locked', true), $58) = 0";
            }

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
                results[index] = await ReadChildrenStartAsync(reader, CancellationToken.None);
                await reader.NextResultAsync(CancellationToken.None);
            }
        }
        catch (PostgresException error) when (error.SqlState == RecoveryEpochMovedSqlState && carriedEpoch is { } moved)
        {
            throw await fence.RefuseAsync(moved, CancellationToken.None);
        }

        return results;
    }

    private static NpgsqlBatchCommand ChildrenLockCommand(List<PendingChildrenStart> items, PooledUnnestBatch columns)
    {
        int count = items.Count;
        using var ords = columns.Rent<int>(count);
        using var tenants = columns.Rent<string>(count);
        using var wfNames = columns.Rent<string>(count);
        using var wfVers = columns.Rent<int>(count);
        using var scopes = columns.Rent<string>(count);
        using var workIds = columns.Rent<Guid>(count);
        for (int index = 0; index < count; index++)
        {
            ChildrenStart start = items[index].Start;
            ords[index] = index;
            tenants[index] = start.Parent.Tenant;
            wfNames[index] = start.Parent.WorkflowName;
            wfVers[index] = start.Parent.WorkflowVersion;
            scopes[index] = start.Parent.Scope;
            var claim = start.Claim ?? throw new InvalidOperationException("Shared children start requires a kernel step claim.");
            workIds[index] = claim.Work.Value;
        }

        var command = new NpgsqlBatchCommand(ChildrenLockSql);
        PgParamBuilder.For(command.Parameters)
            .Array(NpgsqlDbType.Integer, ords)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Text, wfNames)
            .Array(NpgsqlDbType.Integer, wfVers)
            .Array(NpgsqlDbType.Text, scopes)
            .Array(NpgsqlDbType.Uuid, workIds);
        return command;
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
