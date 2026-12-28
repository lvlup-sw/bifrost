// =============================================================================
// <copyright file="WorkflowKernel.Handoffs.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Globalization;
using Bifrost.Conventions;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

internal abstract partial class WorkflowKernel<TPayload, TSnapshot> : WorkflowKernel
    where TPayload : class
    where TSnapshot : class
{
    internal Task<FusedNextStepGrant?> EnqueueFusedStepHandoffAsync(
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        Run run,
        Transition continuation,
        CancellationToken cancellationToken)
    {
        long nowTicks = Stopwatch.GetTimestamp();
        var tcs = new TaskCompletionSource<FusedNextStepGrant?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var item = new PendingFusedStepHandoff(
            currentGrant,
            currentLease,
            run,
            continuation,
            tcs,
            nowTicks);
        bool isRecovery = currentGrant.RecoveredAttempt > 0;
        Interlocked.Increment(ref this.laneDepth);

        bool spawnWorker = false;
        lock (this.fusedHandoffGate)
        {
            if (isRecovery)
            {
                this.recoveryHandoffQueue.Enqueue(item);
            }
            else
            {
                this.ordinaryHandoffQueue.Enqueue(item);
            }

            if (!this.fusedHandoffActive)
            {
                this.fusedHandoffActive = true;
                spawnWorker = true;
            }
        }

        if (spawnWorker)
        {
            this.TrackDetached(this.DrainFusedStepHandoffsAsync());
        }

        return tcs.Task.WaitAsync(cancellationToken);
    }

    private CompactHandoffSlotLease RentCompactHandoffSlot(int count) =>
        new(this.compactHandoffBuffers, this.compactHandoffBuffers.Rent(count), count);

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct CompactHandoffSlotLease(
        CompactHandoffBuffers pool,
        CompactHandoffBuffers.Slot slot,
        int count) : IDisposable
    {
        internal CompactHandoffBuffers.Slot Slot => slot;

        public void Dispose() => pool.Return(slot, count);
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct RoundCompletionScope(TaskCompletionSource<bool>? round) : IDisposable
    {
        public void Dispose() => round?.TrySetResult(true);
    }

    private static int CompareFusedHandoffItems(PendingFusedStepHandoff a, PendingFusedStepHandoff b) =>
        CompareRunKeys(
            a.CurrentGrant.Tenant,
            a.Run.WorkflowName,
            a.Run.WorkflowVersion,
            a.Run.Scope,
            b.CurrentGrant.Tenant,
            b.Run.WorkflowName,
            b.Run.WorkflowVersion,
            b.Run.Scope);

    private static int CompareCrossPoolHandoffItems(PendingCrossPoolHandoff a, PendingCrossPoolHandoff b) =>
        CompareRunKeys(
            a.CurrentGrant.Tenant,
            a.Run.WorkflowName,
            a.Run.WorkflowVersion,
            a.Run.Scope,
            b.CurrentGrant.Tenant,
            b.Run.WorkflowName,
            b.Run.WorkflowVersion,
            b.Run.Scope);

    private void PopulateCompactHandoffParameters(
        List<PendingFusedStepHandoff> batch,
        CompactHandoffBuffers.Slot slot,
        NpgsqlParameterCollection parameters)
    {
        int count = batch.Count;
        if (count > 1)
        {
            batch.Sort(CompareFusedHandoffItems);
        }

        for (int i = 0; i < count; i++)
        {
            PendingFusedStepHandoff entry = batch[i];
            entry.BusyPending = false;
            int expectedRev = entry.Continuation.ExpectedRunRevision;
            Guid carrierInvId = entry.CurrentGrant.InvocationId;
            Guid nextEffectId = FastUuidV7.CreateWithHex(out string nextEffectScope);
            slot.Tenants[i] = entry.CurrentGrant.Tenant;
            slot.WfNames[i] = entry.Run.WorkflowName;
            slot.WfVers[i] = entry.Run.WorkflowVersion;
            slot.Scopes[i] = entry.Run.Scope;
            slot.ExpectedGens[i] = entry.Run.Generation;
            slot.ExpectedRevs[i] = expectedRev;
            slot.CarrierWorkIds[i] = entry.CurrentGrant.WorkId;
            slot.PrevLeaseIds[i] = entry.CurrentLease.LeaseId;
            slot.NextNodes[i] = entry.Continuation.NextNode
                ?? throw new InvalidOperationException("Fused step handoff continuation requires a next node.");
            slot.StateJsons[i] = entry.Continuation.StateJson;
            slot.LoopsJsons[i] = entry.Continuation.LoopsJson;
            slot.NextEffectScopes[i] = nextEffectScope;
            slot.StagedJsons[i] = entry.Continuation.StagedJson;
            slot.NextLeaseIds[i] = Guid.CreateVersion7();
            slot.NextPayloads[i] = entry.Continuation.CreatePayload(entry.Run, expectedRev + 1, carrierInvId, nextEffectId, nextEffectScope);
        }

        parameters.Add(new NpgsqlParameter<ArraySegment<int>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = new ArraySegment<int>(slot.Ords, 0, count) });
        parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = new ArraySegment<string>(slot.Tenants, 0, count) });
        parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = new ArraySegment<string>(slot.WfNames, 0, count) });
        parameters.Add(new NpgsqlParameter<ArraySegment<int>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = new ArraySegment<int>(slot.WfVers, 0, count) });
        parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = new ArraySegment<string>(slot.Scopes, 0, count) });
        parameters.Add(new NpgsqlParameter<ArraySegment<long>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = new ArraySegment<long>(slot.ExpectedGens, 0, count) });
        parameters.Add(new NpgsqlParameter<ArraySegment<int>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = new ArraySegment<int>(slot.ExpectedRevs, 0, count) });
        parameters.Add(new NpgsqlParameter<ArraySegment<Guid>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = new ArraySegment<Guid>(slot.CarrierWorkIds, 0, count) });
        parameters.Add(new NpgsqlParameter<ArraySegment<Guid>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = new ArraySegment<Guid>(slot.PrevLeaseIds, 0, count) });
        parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = new ArraySegment<string>(slot.NextNodes, 0, count) });
        parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = new ArraySegment<string>(slot.StateJsons, 0, count) });
        parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = new ArraySegment<string>(slot.LoopsJsons, 0, count) });
        parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = new ArraySegment<string>(slot.NextEffectScopes, 0, count) });
        parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = new ArraySegment<string>(slot.StagedJsons, 0, count) });
        parameters.Add(new NpgsqlParameter<ArraySegment<Guid>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = new ArraySegment<Guid>(slot.NextLeaseIds, 0, count) });
        parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = this.StepLeaseDuration });
        parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = !this.PrefixGenerationScope });
    }

    private void CompleteCompactHandoffBatch(
        List<PendingFusedStepHandoff> batch,
        CompactHandoffBuffers.Slot slot,
        DateTimeOffset rotatedAt)
    {
        int count = batch.Count;
        this.WorkerPool.RecordFusedCompletions(count);
        DateTimeOffset nextExpiry = rotatedAt + this.StepLeaseDuration;
        for (int i = 0; i < count; i++)
        {
            PendingFusedStepHandoff entry = batch[i];
            var nextLease = new AllocationLease(
                slot.CarrierWorkIds[i],
                slot.NextLeaseIds[i],
                nextExpiry,
                entry.CurrentLease.Payload);
            var nextGrant = new AllocatedWorkGrant(
                slot.Tenants[i],
                entry.CurrentGrant.InvocationId,
                slot.CarrierWorkIds[i],
                rotatedAt,
                nextLease)
            {
                DirectSingleSlotRunToken = entry.CurrentGrant.DirectSingleSlotRunToken,
                KernelLease = true,
            };
            entry.Tcs.TrySetResult(new FusedNextStepGrant(nextGrant, nextLease, slot.NextPayloads[i]));
        }
    }

    private static (int Depth, long OldestOrdinaryTicks, long OldestRecoveryTicks) SampleHandoffLane(
        WorkflowKernel<TPayload, TSnapshot> runtime)
    {
        lock (runtime.fusedHandoffGate)
        {
            int depth = runtime.ordinaryHandoffQueue.Count + runtime.recoveryHandoffQueue.Count;
            long ordTicks = runtime.ordinaryHandoffQueue.TryPeek(out var ordHead) ? ordHead.EnqueuedTicks : 0;
            long recTicks = runtime.recoveryHandoffQueue.TryPeek(out var recHead) ? recHead.EnqueuedTicks : 0;
            return (depth, ordTicks, recTicks);
        }
    }

    private static (string Tenant, string WorkflowName, int WorkflowVersion, string Scope) ExtractFusedHandoffRunKey(
        PendingFusedStepHandoff next) =>
        (next.CurrentGrant.Tenant, next.Run.WorkflowName, next.Run.WorkflowVersion, next.Run.Scope);

    private async Task DrainFusedStepHandoffsAsync()
    {
        var batch = new List<PendingFusedStepHandoff>(MaxGroupCommitBatchSize);
        var deferredOrd = new List<PendingFusedStepHandoff>();
        var deferredRec = new List<PendingFusedStepHandoff>();
        var seenKeys = new HashSet<(string, string, int, string)>();
        while (true)
        {
            if (!this.IsActiveAndQueuedBelowRoundMinimum())
            {
                await this.PaceAdaptiveLaneAsync(
                    Volatile.Read(ref this.lastHandoffBatchCount),
                    SampleHandoffLane);
            }

            await this.PaceHandoffRoundCouplingAsync();

            if (!this.TryDequeueFusedHandoffBatch(batch, deferredOrd, deferredRec, seenKeys, out bool shouldExit))
            {
                if (shouldExit)
                {
                    return;
                }

                continue;
            }

            Volatile.Write(ref this.lastHandoffBatchCount, batch.Count);
            var attempts = new (PendingFusedStepHandoff Item, int Attempt)[batch.Count];
            for (int i = 0; i < batch.Count; i++)
            {
                attempts[i] = (batch[i], batch[i].BusyAttempts);
            }

            int roundMinimum = this.EffectiveRoundCouplingMinimumStarts;
            var round = roundMinimum > 0 && batch.Count >= roundMinimum
                ? new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously)
                : null;
            Volatile.Write(ref this.handoffRound, round);
            await this.FlushFusedHandoffRoundSafeAsync(batch, attempts, round);
        }
    }

    private async Task PaceHandoffRoundCouplingAsync()
    {
        if (this.IsActiveAndQueuedBelowRoundCoupling())
        {
            return;
        }

        Task? roundTask = Volatile.Read(ref this.slotRound)?.Task;
        if (roundTask is not { IsCompleted: false } || !this.HasQueuedHandoffs())
        {
            return;
        }

        using var roundDelayCts = new CancellationTokenSource();
        Task completedRound = await Task.WhenAny(roundTask, Task.Delay(LaneRoundCapMilliseconds, roundDelayCts.Token));
        if (ReferenceEquals(completedRound, roundTask))
        {
            await roundDelayCts.CancelAsync();
        }

        if (!this.IsActiveAndQueuedBelowRoundMinimum() && this.HasQueuedHandoffs())
        {
            await this.PaceAdaptiveLaneAsync(
                Volatile.Read(ref this.lastHandoffBatchCount),
                SampleHandoffLane);
        }
    }

    private bool TryDequeueFusedHandoffBatch(
        List<PendingFusedStepHandoff> batch,
        List<PendingFusedStepHandoff> deferredOrd,
        List<PendingFusedStepHandoff> deferredRec,
        HashSet<(string Tenant, string Name, int Version, string Scope)> seenKeys,
        out bool shouldExit)
    {
        batch.Clear();
        deferredOrd.Clear();
        deferredRec.Clear();
        seenKeys.Clear();
        lock (this.fusedHandoffGate)
        {
            _ = SelectDualClassBatch(
                this.ordinaryHandoffQueue,
                this.recoveryHandoffQueue,
                batch,
                deferredOrd,
                deferredRec,
                seenKeys,
                ExtractFusedHandoffRunKey);

            Interlocked.Add(ref this.laneDepth, -batch.Count);
            if (batch.Count > 0)
            {
                shouldExit = false;
                return true;
            }

            shouldExit = this.ordinaryHandoffQueue.Count == 0 && this.recoveryHandoffQueue.Count == 0;
            if (shouldExit)
            {
                this.fusedHandoffActive = false;
            }

            return false;
        }
    }

    private async Task FlushFusedHandoffRoundSafeAsync(
        List<PendingFusedStepHandoff> batch,
        (PendingFusedStepHandoff Item, int Attempt)[] attempts,
        TaskCompletionSource<bool>? round)
    {
        using var roundScope = new RoundCompletionScope(round);
        try
        {
            if (!await this.TryFlushCompactStepHandoffBatchAsync(batch))
            {
                await this.FlushFusedStepHandoffBatchAsync(batch);
            }
        }
        catch (Exception error)
        {
            FaultUnretriedFusedHandoffs(attempts, error);
        }
    }

    private static void FaultUnretriedFusedHandoffs(
        (PendingFusedStepHandoff Item, int Attempt)[] attempts,
        Exception error)
    {
        for (int i = 0; i < attempts.Length; i++)
        {
            var (item, attempt) = attempts[i];
            if (!item.BusyPending && item.BusyAttempts == attempt)
            {
                item.Tcs.TrySetException(error);
            }
        }
    }

    private async Task<bool> TryFlushCompactStepHandoffBatchAsync(List<PendingFusedStepHandoff> batch)
    {
        if (!this.CanUseCompactStepHandoff(batch))
        {
            return false;
        }

        using var slotLease = this.RentCompactHandoffSlot(batch.Count);
        CompactHandoffBuffers.Slot slot = slotLease.Slot;
        var (allApplied, rotatedAt) = await this.ExecuteCompactStepHandoffSqlAsync(batch, slot);
        if (!allApplied)
        {
            return false;
        }

        this.CompleteCompactHandoffBatch(batch, slot, rotatedAt);
        return true;
    }

    private bool CanUseCompactStepHandoff(List<PendingFusedStepHandoff> batch)
    {
        if (!this.LanesSkipHeldRuns || batch.Count == 0)
        {
            return false;
        }

        for (int i = 0; i < batch.Count; i++)
        {
            PendingFusedStepHandoff item = batch[i];
            if (!item.CurrentGrant.KernelLease || item.Continuation.SideRecords is { Count: > 0 })
            {
                return false;
            }
        }

        return true;
    }

    private async ValueTask<(bool AllApplied, DateTimeOffset RotatedAt)> ExecuteCompactStepHandoffSqlAsync(
        List<PendingFusedStepHandoff> batch,
        CompactHandoffBuffers.Slot slot)
    {
        var (connection, rented) = await this.OpenWorkflowBatchConnectionAsync();
        bool connectionReturned = false;
        try
        {
            HashSet<string>? targetBuckets = this.CollectFusedHandoffTargetBuckets(batch);
            await using var call = await this.EnterFenceAsync(CancellationToken.None, targetBuckets);
            await using var cmd = new NpgsqlCommand(HandOffLeaseCompactCallSql, connection);
            this.PopulateCompactHandoffParameters(batch, slot, cmd.Parameters);
            var (allApplied, rotatedAt) = await this.ReadCompactStepHandoffRowAsync(call, cmd);
            connectionReturned = true;
            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: false);
            return (allApplied, rotatedAt);
        }
        catch (Exception)
        {
            if (!connectionReturned)
            {
                await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: true);
            }

            throw;
        }
    }

    private HashSet<string>? CollectFusedHandoffTargetBuckets(List<PendingFusedStepHandoff> batch)
    {
        if (!this.IsBucketFencingActive)
        {
            return null;
        }

        var targetBuckets = new HashSet<string>(batch.Count, StringComparer.Ordinal);
        for (int i = 0; i < batch.Count; i++)
        {
            targetBuckets.Add(this.BucketIdFor(batch[i].CurrentGrant.Tenant, batch[i].Run.Scope));
        }

        return targetBuckets;
    }

    private async ValueTask<(bool AllApplied, DateTimeOffset RotatedAt)> ReadCompactStepHandoffRowAsync(
        FencedCall call,
        NpgsqlCommand cmd)
    {
        await using var fenced = await call.ReadFunctionAsync(cmd, CancellationToken.None);
        var reader = fenced.Reader;
        if (!await reader.ReadAsync(CancellationToken.None))
        {
            return (false, default);
        }

        var row = PgRowReader.Over(reader);
        if (!row.Boolean(0))
        {
            return (false, default);
        }

        DateTimeOffset rotatedAt = row.DateTimeOffset(1);
        this.ObserveDatabaseTime(rotatedAt);
        return (true, rotatedAt);
    }

    /// <summary>
    /// Sends a hand-off again, alone, after another session held its run. The hand-off keeps its decision and its
    /// state, and its waiter gets a result only when the store applies it or finds its claim stale.
    /// </summary>
    private void RetryBusyHandoff(PendingFusedStepHandoff item)
    {
        item.BusyPending = true;
        item.BusyAttempts++;
        Interlocked.Increment(ref this.busyRetryCount);
        this.TrackDetached(this.RetryBusyHandoffCoreAsync(item));
    }

    private async Task RetryBusyHandoffCoreAsync(PendingFusedStepHandoff item)
    {
        if (!await this.AwaitBusyRetryAsync(item.BusyAttempts))
        {
            item.BusyPending = false;
            item.Tcs.TrySetCanceled(this.LifetimeToken);
            return;
        }

        try
        {
            await this.FlushFusedStepHandoffBatchAsync([item]);
        }
        catch (Exception error)
        {
            if (!item.BusyPending)
            {
                item.Tcs.TrySetException(error);
            }
        }
    }

    private sealed class FusedStepHandoffFlushState(int count)
    {
        internal readonly int Count = count;
        internal readonly int[] Ords = new int[count];
        internal readonly string[] Tenants = new string[count];
        internal readonly string[] WfNames = new string[count];
        internal readonly int[] WfVers = new int[count];
        internal readonly string[] Scopes = new string[count];
        internal readonly long[] ExpectedGens = new long[count];
        internal readonly int[] ExpectedRevs = new int[count];
        internal readonly Guid[] InvocationIds = new Guid[count];
        internal readonly Guid[] CarrierWorkIds = new Guid[count];
        internal readonly Guid[] PrevLeaseIds = new Guid[count];
        internal readonly string[] NextNodes = new string[count];
        internal readonly string[] StateJsons = new string[count];
        internal readonly string[] LoopsJsons = new string[count];
        internal readonly string[] NextEffectScopes = new string[count];
        internal readonly string[] StagedJsons = new string[count];
        internal readonly Guid[] NextLeaseIds = new Guid[count];
        internal readonly TPayload[] NextPayloadObjects = new TPayload[count];
        internal readonly DateTimeOffset?[] RotatedTimes = new DateTimeOffset?[count];
        internal readonly bool[] AsCarrier = new bool[count];
        internal readonly bool[] Busy = new bool[count];
        internal DateTimeOffset?[]? NextDeadlines;
        internal KernelSideArrays? SideRecords;
        internal List<int>? CarrierRows;
        internal List<int>? KernelRows;
        internal int AppliedCount;
        internal bool Succeeded;
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct FusedHandoffWaiterCompletionScope(
        WorkflowKernel<TPayload, TSnapshot> owner,
        List<PendingFusedStepHandoff> batch,
        FusedStepHandoffFlushState state) : IDisposable
    {
        internal void MarkSucceeded() => state.Succeeded = true;

        public void Dispose() => owner.CompleteRotatedHandoffWaiters(batch, state, completeUnappliedAsNull: state.Succeeded);
    }

    /// <summary>Commits one step-lane flush: every hand-off of the batch (#533 DR-5, DR-10).</summary>
    /// <remarks>
    /// The batch is sorted by run key, as in the slot lane, so hosts lock the same runs in one order. Hand-offs of
    /// kernel leases are one call of <see cref="HandOffLeaseCallSql"/>. Hand-offs of carrier leases are one call of
    /// <see cref="HandOffCallSql"/>, which also takes each kernel hand-off that was not applied: an effect permit
    /// gives a run a carrier lease with the same ids, and another host can answer the permit, so only the store knows
    /// the form. A hand-off that the carrier call applies makes the next grant a carrier grant.
    /// The kernel call does not wait for a run that another session holds. Such a hand-off is busy: it is not sent to
    /// the carrier call and its waiter gets no result. The lane sends it again alone
    /// (<see cref="RetryBusyHandoff"/>), so one held run does not delay the other hand-offs of the batch.
    /// The side records of a hand-off (<see cref="Transition.SideRecords"/>) go with the call that applies it, so they
    /// commit with the outcome. A flush that has no record sends the call without the side arrays.
    /// The current worker receives the payload through FusedNextStepGrant. A cache entry would
    /// outlive that worker and could shadow a later dispatch of the same invocation.
    /// </remarks>
    private async Task FlushFusedStepHandoffBatchAsync(List<PendingFusedStepHandoff> batch)
    {
        int count = batch.Count;
        if (count > 1)
        {
            batch.Sort(CompareFusedHandoffItems);
        }

        var state = this.BuildFusedStepHandoffFlushState(batch, count);
        using var completionScope = new FusedHandoffWaiterCompletionScope(this, batch, state);
        var (connection, rented) = await this.OpenWorkflowBatchConnectionAsync();
        try
        {
            await this.DispatchFusedStepHandoffSlicesAsync(connection, batch, state, count);
            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: false);
            completionScope.MarkSucceeded();
        }
        catch (Exception)
        {
            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: true);
            throw;
        }
    }

    private async Task DispatchFusedStepHandoffSlicesAsync(
        NpgsqlConnection connection,
        List<PendingFusedStepHandoff> batch,
        FusedStepHandoffFlushState state,
        int count)
    {
        int expectedKernelCount = state.KernelRows?.Count ?? count;
        if (expectedKernelCount > 0)
        {
            await this.SendFusedStepHandoffSliceAsync(connection, state, kernel: true, state.KernelRows);
            if (state.AppliedCount < expectedKernelCount)
            {
                this.PromoteUnappliedKernelRowsToCarrier(batch, state);
            }
        }

        if (state.CarrierRows is { Count: > 0 })
        {
            await this.SendFusedStepHandoffSliceAsync(connection, state, kernel: false, state.CarrierRows);
        }
    }

    private DateTimeOffset? ParseCarrierDeadline(string? deadlineUtc)
    {
        if (DateTimeOffset.TryParse(deadlineUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsedDeadline))
        {
            return parsedDeadline;
        }

        return this.CarrierDeadlineFromHostClock?.GetUtcNow().AddHours(1);
    }

    private FusedStepHandoffFlushState BuildFusedStepHandoffFlushState(List<PendingFusedStepHandoff> batch, int count)
    {
        var state = new FusedStepHandoffFlushState(count);
        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
            entry.BusyPending = false;
            if (entry.Continuation.SideRecords is { Count: > 0 } entrySideRecords)
            {
                (state.SideRecords ??= new KernelSideArrays()).Add(i, entrySideRecords);
            }

            this.ClassifyFusedStepHandoffRow(state, entry, i);
            string nextNode = entry.Continuation.NextNode
                ?? throw new InvalidOperationException("Fused step handoff continuation requires a next node.");
            int expectedRev = entry.Continuation.ExpectedRunRevision;
            Guid carrierInvId = entry.CurrentGrant.InvocationId;
            Guid nextEffectId = FastUuidV7.CreateWithHex(out string nextEffectScope);

            state.Ords[i] = i;
            state.Tenants[i] = entry.CurrentGrant.Tenant;
            state.WfNames[i] = entry.Run.WorkflowName;
            state.WfVers[i] = entry.Run.WorkflowVersion;
            state.Scopes[i] = entry.Run.Scope;
            state.ExpectedGens[i] = entry.Run.Generation;
            state.ExpectedRevs[i] = expectedRev;
            state.InvocationIds[i] = carrierInvId;
            state.CarrierWorkIds[i] = entry.CurrentGrant.WorkId;
            state.PrevLeaseIds[i] = entry.CurrentLease.LeaseId;
            state.NextNodes[i] = nextNode;
            state.StateJsons[i] = entry.Continuation.StateJson;
            state.LoopsJsons[i] = entry.Continuation.LoopsJson;
            state.NextEffectScopes[i] = nextEffectScope;
            state.StagedJsons[i] = entry.Continuation.StagedJson;
            state.NextLeaseIds[i] = Guid.CreateVersion7();
            state.NextPayloadObjects[i] = entry.Continuation.CreatePayload(
                entry.Run,
                expectedRev + 1,
                carrierInvId,
                nextEffectId,
                nextEffectScope);
        }

        return state;
    }

    private void ClassifyFusedStepHandoffRow(
        FusedStepHandoffFlushState state,
        PendingFusedStepHandoff entry,
        int index)
    {
        if (entry.CurrentGrant.KernelLease)
        {
            state.KernelRows?.Add(index);
            return;
        }

        var deadlines = EnsureCarrierTrackingInitialized(state, index);
        state.CarrierRows?.Add(index);
        state.AsCarrier[index] = true;
        deadlines[index] = this.ParseCarrierDeadline(entry.Continuation.DeadlineUtc);
    }

    private static DateTimeOffset?[] EnsureCarrierTrackingInitialized(FusedStepHandoffFlushState state, int currentIndex)
    {
        if (state.NextDeadlines is { } existing)
        {
            return existing;
        }

        state.CarrierRows = new List<int>(state.Count);
        state.KernelRows = new List<int>(state.Count);
        var deadlines = new DateTimeOffset?[state.Count];
        state.NextDeadlines = deadlines;
        for (int earlier = 0; earlier < currentIndex; earlier++)
        {
            state.KernelRows.Add(earlier);
        }

        return deadlines;
    }

    private void PromoteUnappliedKernelRowsToCarrier(
        List<PendingFusedStepHandoff> batch,
        FusedStepHandoffFlushState state)
    {
        var deadlines = state.NextDeadlines ??= new DateTimeOffset?[state.Count];
        for (int i = 0; i < state.Count; i++)
        {
            if (state.RotatedTimes[i] is not null || state.AsCarrier[i] || state.Busy[i])
            {
                continue;
            }

            (state.CarrierRows ??= []).Add(i);
            state.AsCarrier[i] = true;
            deadlines[i] = this.ParseCarrierDeadline(batch[i].Continuation.DeadlineUtc);
        }

        state.CarrierRows?.Sort();
    }

    private void CompleteRotatedHandoffWaiters(
        List<PendingFusedStepHandoff> batch,
        FusedStepHandoffFlushState state,
        bool completeUnappliedAsNull)
    {
        if (state.AppliedCount > 0)
        {
            this.WorkerPool.RecordFusedCompletions(state.AppliedCount);
            state.AppliedCount = 0;
        }

        for (int i = 0; i < state.Count; i++)
        {
            var entry = batch[i];
            if (state.RotatedTimes[i] is { } rotatedAt)
            {
                state.RotatedTimes[i] = null;
                var nextLease = new AllocationLease(
                    state.CarrierWorkIds[i],
                    state.NextLeaseIds[i],
                    rotatedAt + this.StepLeaseDuration,
                    entry.CurrentLease.Payload);
                var nextGrant = new AllocatedWorkGrant(
                    state.Tenants[i],
                    entry.CurrentGrant.InvocationId,
                    state.CarrierWorkIds[i],
                    rotatedAt,
                    nextLease)
                {
                    DirectSingleSlotRunToken = entry.CurrentGrant.DirectSingleSlotRunToken,
                    KernelLease = !state.AsCarrier[i],
                };
                entry.Tcs.TrySetResult(new FusedNextStepGrant(nextGrant, nextLease, state.NextPayloadObjects[i]));
            }
            else if (state.Busy[i])
            {
                state.Busy[i] = false;
                this.RetryBusyHandoff(entry);
            }
            else if (completeUnappliedAsNull)
            {
                this.RecordNonFusedCheckpointWrite();
                entry.Tcs.TrySetResult(null);
            }
        }
    }

    private async Task SendFusedStepHandoffSliceAsync(
        NpgsqlConnection connection,
        FusedStepHandoffFlushState state,
        bool kernel,
        List<int>? rows)
    {
        string[] batchTenants = rows is null ? state.Tenants : Pick(state.Tenants, rows);
        string[] batchScopes = rows is null ? state.Scopes : Pick(state.Scopes, rows);
        await using var cmd = new NpgsqlCommand { Connection = connection };
        bool withSideRecords = this.PopulateFusedStepHandoffCommandParameters(cmd, state, kernel, rows, batchTenants, batchScopes);
        await using var call = await this.EnterFenceAsync(CancellationToken.None, batchTenants, batchScopes);
        if (kernel)
        {
            await this.ExecuteKernelStepHandoffCommandAsync(call, cmd, state, withSideRecords);
            return;
        }

        await this.ExecuteCarrierStepHandoffCommandAsync(connection, call, cmd, state, rows, withSideRecords);
    }

    private bool PopulateFusedStepHandoffCommandParameters(
        NpgsqlCommand cmd,
        FusedStepHandoffFlushState state,
        bool kernel,
        List<int>? rows,
        string[] batchTenants,
        string[] batchScopes)
    {
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = rows is null ? state.Ords : [.. rows] });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = batchTenants });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? state.WfNames : Pick(state.WfNames, rows) });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = rows is null ? state.WfVers : Pick(state.WfVers, rows) });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = batchScopes });
        cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = rows is null ? state.ExpectedGens : Pick(state.ExpectedGens, rows) });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = rows is null ? state.ExpectedRevs : Pick(state.ExpectedRevs, rows) });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = rows is null ? state.CarrierWorkIds : Pick(state.CarrierWorkIds, rows) });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = rows is null ? state.PrevLeaseIds : Pick(state.PrevLeaseIds, rows) });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? state.NextNodes : Pick(state.NextNodes, rows) });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? state.StateJsons : Pick(state.StateJsons, rows) });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? state.LoopsJsons : Pick(state.LoopsJsons, rows) });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? state.NextEffectScopes : Pick(state.NextEffectScopes, rows) });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? state.StagedJsons : Pick(state.StagedJsons, rows) });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = rows is null ? state.NextLeaseIds : Pick(state.NextLeaseIds, rows) });
        if (!kernel)
        {
            var deadlines = state.NextDeadlines
                ?? throw new InvalidOperationException("Carrier step handoff slice requires initialized carrier deadlines.");
            cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, Value = rows is null ? deadlines : Pick(deadlines, rows) });
        }

        cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = this.StepLeaseDuration });
        if (kernel)
        {
            cmd.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = !this.PrefixGenerationScope });
        }
        else
        {
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = rows is null ? state.InvocationIds : Pick(state.InvocationIds, rows) });
        }

        return state.SideRecords is not null && state.SideRecords.TryAddParameters(cmd.Parameters, rows);
    }

    private async Task ExecuteKernelStepHandoffCommandAsync(
        FencedCall call,
        NpgsqlCommand cmd,
        FusedStepHandoffFlushState state,
        bool withSideRecords)
    {
        cmd.CommandText = withSideRecords ? HandOffLeaseWithSideRecordsCallSql : HandOffLeaseCallSql;
        await using var fenced = await call.ReadFunctionAsync(cmd, CancellationToken.None);
        var reader = fenced.Reader;
        while (await reader.ReadAsync(CancellationToken.None))
        {
            var row = PgRowReader.Over(reader);
            int ord = row.Int32(0);
            short code = row.Int16(1);
            if (code == ResultApplied)
            {
                DateTimeOffset rotatedAt = row.DateTimeOffset(2);
                state.RotatedTimes[ord] = rotatedAt;
                this.ObserveDatabaseTime(rotatedAt);
                state.AppliedCount++;
            }
            else if (code == ResultBusy)
            {
                state.Busy[ord] = true;
            }
        }
    }

    private async Task ExecuteCarrierStepHandoffCommandAsync(
        NpgsqlConnection connection,
        FencedCall call,
        NpgsqlCommand cmd,
        FusedStepHandoffFlushState state,
        List<int>? rows,
        bool withSideRecords)
    {
        cmd.CommandText = withSideRecords ? HandOffWithSideRecordsCallSql : HandOffCallSql;
        var (tx, held) = await LockCarriersAsync(cmd, HandOffInvocationsIndex, this.LanesSkipHeldRuns);
        await using var carrierTransaction = tx;
        if (held.Count > 0)
        {
            await tx.RollbackAsync();
            await call.NoMutationAsync();
            var free = PartitionHeldCarrierRows(state, rows, held);
            if (free.Count > 0)
            {
                await this.SendFusedStepHandoffSliceAsync(connection, state, kernel: false, free);
            }

            return;
        }

        var stagedRotations = new List<(int Ord, DateTimeOffset RotatedAt)>(rows?.Count ?? state.Count);
        await this.ReadCarrierStepHandoffRowsAsync(call, cmd, stagedRotations);
        await tx.CommitAsync();
        await call.CommittedAsync();
        for (int r = 0; r < stagedRotations.Count; r++)
        {
            var (ord, rotatedAt) = stagedRotations[r];
            state.RotatedTimes[ord] = rotatedAt;
            state.AppliedCount++;
        }
    }

    private static List<int> PartitionHeldCarrierRows(
        FusedStepHandoffFlushState state,
        List<int>? rows,
        List<int> held)
    {
        List<int> free = [];
        IReadOnlyList<int> candidates = rows ?? (IReadOnlyList<int>)state.Ords;
        for (int i = 0; i < candidates.Count; i++)
        {
            int ord = candidates[i];
            if (held.Contains(ord))
            {
                state.Busy[ord] = true;
            }
            else
            {
                free.Add(ord);
            }
        }

        return free;
    }

    private async ValueTask ReadCarrierStepHandoffRowsAsync(
        FencedCall call,
        NpgsqlCommand cmd,
        List<(int Ord, DateTimeOffset RotatedAt)> stagedRotations)
    {
        await using var fenced = await call.ReadFunctionAsync(cmd, CancellationToken.None);
        var reader = fenced.Reader;
        while (await reader.ReadAsync(CancellationToken.None))
        {
            var row = PgRowReader.Over(reader);
            int ord = row.Int32(0);
            DateTimeOffset rotatedAt = row.DateTimeOffset(1);
            this.ObserveDatabaseTime(rotatedAt);
            stagedRotations.Add((ord, rotatedAt));
        }
    }

    /// <summary>
    /// Commits a step whose successor runs in another pool, or that must leave its pool place (a step that ran more
    /// than one attempt). The steps that wait together go to the store as one call of
    /// <see cref="HandOffCrossPoolCallSql"/>: one exchange.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The call frees the place of the source pool. When <paramref name="target"/> holds a reserved place and the target
    /// pool has room, the successor gets its lease in the same commit and the result is
    /// <see cref="CrossPoolHandoffOutcome.Admitted"/>. If not, the successor gets a queue row in the target pool. The
    /// caller owns the reserved place: it keeps the place only for an admitted successor.
    /// </para>
    /// <para>
    /// The carrier route of DR-8. A step whose grant is not a kernel lease holds a carrier lease on an allocator intent
    /// row: its expected claim is <see cref="HandOffSource.Carrier"/>, and the call completes that intent in place of the
    /// slot release. A target with <see cref="CrossPoolTarget.Carrier"/> gets the allocator intent row of its successor
    /// in the same commit, and the result is <see cref="CrossPoolHandoffOutcome.Carried"/>: never a queue row and never a
    /// kernel lease. The target can be the source pool: a same-pool successor that needs a carrier also takes this call.
    /// </para>
    /// </remarks>
    internal Task<CrossPoolHandoffOutcome> EnqueueCrossPoolHandoffAsync(
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        Run run,
        Transition continuation,
        CrossPoolTarget target,
        object? directRunToken,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(currentGrant);
        ArgumentNullException.ThrowIfNull(currentLease);
        HandOffSource source = currentGrant.KernelLease
            ? HandOffSource.Kernel(new StepLeaseClaim(WorkId.From(currentGrant.WorkId), LeaseId.From(currentLease.LeaseId)))
            : HandOffSource.Carrier(new CarrierLeaseClaim(CarrierWorkId.From(currentGrant.WorkId), LeaseId.From(currentLease.LeaseId)));
        return this.EnqueueCrossPoolHandoffAsync(currentGrant, source, run, continuation, target, directRunToken, cancellationToken);
    }

    /// <summary>
    /// Commits a step whose successor runs in another pool or needs a carrier, under the typed expected claim
    /// <paramref name="source"/>: a kernel lease or a carrier lease (U-10, U-13). See the overload that takes a grant.
    /// </summary>
    /// <remarks>
    /// A carrier intent must name the tenant, the generation and the pool of the item, it must be bound to the pending
    /// limits and the dispatch policy of the target, and its invocation must be the prepared invocation of
    /// <paramref name="continuation"/>, which the staged dispatch of the successor names. A disagreement is a defect of
    /// the caller and throws before anything is sent.
    /// </remarks>
    internal Task<CrossPoolHandoffOutcome> EnqueueCrossPoolHandoffAsync(
        AllocatedWorkGrant currentGrant,
        HandOffSource source,
        Run run,
        Transition continuation,
        CrossPoolTarget target,
        object? directRunToken,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(currentGrant);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentException.ThrowIfNullOrEmpty(target.Pool);
        ArgumentNullException.ThrowIfNull(continuation);
        if (target.Carrier is { } carrier &&
            (carrier.Request.Tenant != currentGrant.Tenant ||
             carrier.Request.Generation != run.Generation ||
             carrier.Request.Pool != target.Pool ||
             carrier.Request.InvocationId == Guid.Empty ||
             carrier.Pending != target.PendingLimits ||
             !carrier.Limits.Equals(target.AllocationLimits)))
        {
            throw new ArgumentException("The carrier intent must name the tenant, the generation and the pool of the step, and the limits of its target.", nameof(target));
        }

        if (target.Carrier is { } bound && continuation.PreparedInvocationId != bound.Request.InvocationId)
        {
            throw new ArgumentException("The carrier intent must carry the prepared invocation of the transition.", nameof(target));
        }

        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled<CrossPoolHandoffOutcome>(cancellationToken);
        }

        long nowTicks = Stopwatch.GetTimestamp();
        var tcs = new TaskCompletionSource<CrossPoolHandoffOutcome>(TaskCreationOptions.RunContinuationsAsynchronously);
        var item = new PendingCrossPoolHandoff(currentGrant, source, run, continuation, target, directRunToken, tcs, nowTicks);
        bool isRecovery = currentGrant.RecoveredAttempt > 0;
        bool leader = false;
        Interlocked.Increment(ref this.laneDepth);
        lock (this.crossPoolGate)
        {
            if (isRecovery)
            {
                this.recoveryCrossPoolQueue.Enqueue(item);
            }
            else
            {
                this.ordinaryCrossPoolQueue.Enqueue(item);
            }

            if (!this.crossPoolActive)
            {
                this.crossPoolActive = true;
                leader = true;
            }
        }

        if (leader)
        {
            this.TrackDetached(this.DrainCrossPoolHandoffsAsync());
        }

        return tcs.Task;
    }

    private static (int Depth, long OrdTicks, long RecTicks) SampleCrossPoolLane(
        WorkflowKernel<TPayload, TSnapshot> runtime)
    {
        lock (runtime.crossPoolGate)
        {
            int depth = runtime.ordinaryCrossPoolQueue.Count + runtime.recoveryCrossPoolQueue.Count;
            long ordTicks = runtime.ordinaryCrossPoolQueue.TryPeek(out var ordHead) ? ordHead.EnqueuedTicks : 0;
            long recTicks = runtime.recoveryCrossPoolQueue.TryPeek(out var recHead) ? recHead.EnqueuedTicks : 0;
            return (depth, ordTicks, recTicks);
        }
    }

    private static (string Tenant, string WorkflowName, int WorkflowVersion, string Scope) ExtractCrossPoolRunKey(
        PendingCrossPoolHandoff next) =>
        (next.CurrentGrant.Tenant, next.Run.WorkflowName, next.Run.WorkflowVersion, next.Run.Scope);

    private async Task DrainCrossPoolHandoffsAsync()
    {
        var batch = new List<PendingCrossPoolHandoff>(MaxGroupCommitBatchSize);
        var deferredOrd = new List<PendingCrossPoolHandoff>();
        var deferredRec = new List<PendingCrossPoolHandoff>();
        var seenKeys = new HashSet<(string, string, int, string)>();
        while (true)
        {
            if (!this.IsActiveAndQueuedBelowRoundMinimum())
            {
                await this.PaceAdaptiveLaneAsync(
                    Volatile.Read(ref this.lastCrossPoolBatchCount),
                    SampleCrossPoolLane);
            }

            if (!this.TryDequeueCrossPoolBatch(batch, deferredOrd, deferredRec, seenKeys, out bool shouldExit))
            {
                if (shouldExit)
                {
                    return;
                }

                continue;
            }

            Volatile.Write(ref this.lastCrossPoolBatchCount, batch.Count);
            var attempts = new (PendingCrossPoolHandoff Item, int Attempt)[batch.Count];
            for (int i = 0; i < batch.Count; i++)
            {
                attempts[i] = (batch[i], batch[i].BusyAttempts);
            }

            await this.FlushCrossPoolHandoffBatchSafeAsync(batch, attempts);
        }
    }

    private bool TryDequeueCrossPoolBatch(
        List<PendingCrossPoolHandoff> batch,
        List<PendingCrossPoolHandoff> deferredOrd,
        List<PendingCrossPoolHandoff> deferredRec,
        HashSet<(string Tenant, string Name, int Version, string Scope)> seenKeys,
        out bool shouldExit)
    {
        batch.Clear();
        deferredOrd.Clear();
        deferredRec.Clear();
        seenKeys.Clear();
        lock (this.crossPoolGate)
        {
            _ = SelectDualClassBatch(
                this.ordinaryCrossPoolQueue,
                this.recoveryCrossPoolQueue,
                batch,
                deferredOrd,
                deferredRec,
                seenKeys,
                ExtractCrossPoolRunKey);

            Interlocked.Add(ref this.laneDepth, -batch.Count);
            if (batch.Count > 0)
            {
                shouldExit = false;
                return true;
            }

            shouldExit = this.ordinaryCrossPoolQueue.Count == 0 && this.recoveryCrossPoolQueue.Count == 0;
            if (shouldExit)
            {
                this.crossPoolActive = false;
            }

            return false;
        }
    }

    private async Task FlushCrossPoolHandoffBatchSafeAsync(
        List<PendingCrossPoolHandoff> batch,
        (PendingCrossPoolHandoff Item, int Attempt)[] attempts)
    {
        try
        {
            await this.FlushCrossPoolHandoffBatchAsync(batch);
        }
        catch (Exception error)
        {
            FaultUnretriedCrossPoolHandoffs(attempts, error);
        }
    }

    private static void FaultUnretriedCrossPoolHandoffs(
        (PendingCrossPoolHandoff Item, int Attempt)[] attempts,
        Exception error)
    {
        for (int i = 0; i < attempts.Length; i++)
        {
            var (item, attempt) = attempts[i];
            if (!item.BusyPending && item.BusyAttempts == attempt)
            {
                item.Tcs.TrySetException(error);
            }
        }
    }

    /// <summary>Sends a cross-pool step again, alone, after another session held its run.</summary>
    private void RetryBusyCrossPoolHandoff(PendingCrossPoolHandoff item)
    {
        item.BusyPending = true;
        item.BusyAttempts++;
        Interlocked.Increment(ref this.busyRetryCount);
        this.TrackDetached(this.RetryBusyCrossPoolHandoffCoreAsync(item));
    }

    private async Task RetryBusyCrossPoolHandoffCoreAsync(PendingCrossPoolHandoff item)
    {
        if (!await this.AwaitBusyRetryAsync(item.BusyAttempts))
        {
            item.BusyPending = false;
            item.Tcs.TrySetCanceled(this.LifetimeToken);
            return;
        }

        try
        {
            await this.FlushCrossPoolHandoffBatchAsync([item]);
        }
        catch (Exception error)
        {
            if (!item.BusyPending)
            {
                item.Tcs.TrySetException(error);
            }
        }
    }

    private sealed class CrossPoolHandoffFlushState(int count)
    {
        internal readonly int Count = count;
        internal readonly int[] Ords = new int[count];
        internal readonly string[] Tenants = new string[count];
        internal readonly string[] WfNames = new string[count];
        internal readonly int[] WfVers = new int[count];
        internal readonly string[] Scopes = new string[count];
        internal readonly long[] ExpectedGens = new long[count];
        internal readonly int[] ExpectedRevs = new int[count];
        internal readonly Guid[] WorkIds = new Guid[count];
        internal readonly Guid[] PrevLeaseIds = new Guid[count];
        internal readonly string[] NextNodes = new string[count];
        internal readonly string[] StateJsons = new string[count];
        internal readonly string[] LoopsJsons = new string[count];
        internal readonly Guid[] NextEffectIds = new Guid[count];
        internal readonly string[] NextEffectScopes = new string[count];
        internal readonly string[] StagedJsons = new string[count];
        internal readonly string[] SourcePools = new string[count];
        internal readonly string[] TargetPools = new string[count];
        internal readonly bool[] Reserved = new bool[count];
        internal readonly Guid[] NextWorkIds = new Guid[count];
        internal readonly Guid[] NextLeaseIds = new Guid[count];
        internal readonly Guid[] NextInvocationIds = new Guid[count];
        internal readonly int[] WorkflowCapacities = new int[count];
        internal readonly int[] TenantCapacities = new int[count];
        internal readonly int[] PoolLimits = new int[count];
        internal readonly int[] TenantLimits = new int[count];
        internal readonly CrossPoolHandoffOutcome?[] Outcomes = new CrossPoolHandoffOutcome?[count];
        internal readonly bool[] Busy = new bool[count];
        internal readonly bool[] Retried = new bool[count];
        internal readonly bool[] SourceCarriers = new bool[count];
        internal readonly string?[] Carriers = new string?[count];
        internal bool AnyCarrier;
        internal KernelSideArrays? SideRecords;
    }

    /// <summary>Commits one cross-pool flush with one statement and no transaction statement around it.</summary>
    /// <remarks>
    /// The function locks the runs first and skips a run that another session holds, then the slot rows, then the pool
    /// rows of the batch in name order. A busy step gets no result here: the lane sends it again alone. The side
    /// records of a step commit with it. When the call fails, no step of the flush has a result: each waiter gets the
    /// error, because a row that was read before the failure does not prove a commit.
    /// </remarks>
    private async Task FlushCrossPoolHandoffBatchAsync(List<PendingCrossPoolHandoff> batch)
    {
        int count = batch.Count;
        if (count > 1)
        {
            batch.Sort(CompareCrossPoolHandoffItems);
        }

        var state = this.BuildCrossPoolHandoffFlushState(batch, count);
        var (connection, rented) = await this.OpenWorkflowBatchConnectionAsync();
        try
        {
            await using var cmd = this.CreateCrossPoolHandoffCommand(connection, state);
            await using var call = await this.EnterFenceAsync(CancellationToken.None, state.Tenants, state.Scopes);
            await this.ReadCrossPoolHandoffRowsAsync(call, cmd, batch, state);
            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: false);
        }
        catch (Exception)
        {
            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: true);
            throw;
        }

        this.CompleteCrossPoolHandoffWaiters(batch, state);
    }

    private CrossPoolHandoffFlushState BuildCrossPoolHandoffFlushState(List<PendingCrossPoolHandoff> batch, int count)
    {
        var state = new CrossPoolHandoffFlushState(count);
        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
            entry.BusyPending = false;
            if (entry.Continuation.SideRecords is { Count: > 0 } entrySideRecords)
            {
                (state.SideRecords ??= new KernelSideArrays()).Add(i, entrySideRecords);
            }

            state.Ords[i] = i;
            state.Tenants[i] = entry.CurrentGrant.Tenant;
            state.WfNames[i] = entry.Run.WorkflowName;
            state.WfVers[i] = entry.Run.WorkflowVersion;
            state.Scopes[i] = entry.Run.Scope;
            state.ExpectedGens[i] = entry.Run.Generation;
            state.ExpectedRevs[i] = entry.Continuation.ExpectedRunRevision;
            (state.WorkIds[i], state.PrevLeaseIds[i], state.SourceCarriers[i]) = entry.Source.Match(
                static kernel => (kernel.Work.Value, kernel.Lease.Value, false),
                static carrier => (carrier.Work.Value, carrier.Lease.Value, true));
            state.AnyCarrier |= state.SourceCarriers[i];
            state.NextNodes[i] = entry.Continuation.NextNode
                ?? throw new InvalidOperationException("Cross-pool handoff continuation requires a next node.");
            state.StateJsons[i] = entry.Continuation.StateJson;
            state.LoopsJsons[i] = entry.Continuation.LoopsJson;
            state.NextEffectIds[i] = Guid.CreateVersion7();
            state.NextEffectScopes[i] = state.NextEffectIds[i].ToString("N");
            state.StagedJsons[i] = entry.Continuation.StagedJson;
            state.SourcePools[i] = this.DefaultPool;
            state.TargetPools[i] = entry.Target.Pool;
            state.Reserved[i] = entry.Target.Reserved;
            state.NextWorkIds[i] = Guid.CreateVersion7();
            state.NextLeaseIds[i] = Guid.CreateVersion7();
            state.NextInvocationIds[i] = entry.Continuation.PreparedInvocationId ?? Guid.CreateVersion7();
            state.Carriers[i] = entry.Target.Carrier?.Json;
            state.AnyCarrier |= state.Carriers[i] is not null;
            state.WorkflowCapacities[i] = entry.Target.PendingLimits.Pool;
            state.TenantCapacities[i] = entry.Target.PendingLimits.PerTenant;
            state.PoolLimits[i] = entry.Target.AllocationLimits.Pool;
            state.TenantLimits[i] = entry.Target.AllocationLimits.PerTenant;
        }

        return state;
    }

    private NpgsqlCommand CreateCrossPoolHandoffCommand(NpgsqlConnection connection, CrossPoolHandoffFlushState state)
    {
        var cmd = new NpgsqlCommand { Connection = connection };
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = state.Ords });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = state.Tenants });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = state.WfNames });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = state.WfVers });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = state.Scopes });
        cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = state.ExpectedGens });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = state.ExpectedRevs });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = state.WorkIds });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = state.PrevLeaseIds });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = state.NextNodes });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = state.StateJsons });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = state.LoopsJsons });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = state.NextEffectScopes });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = state.StagedJsons });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = state.SourcePools });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = state.TargetPools });
        cmd.Parameters.Add(new NpgsqlParameter<bool[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Boolean, TypedValue = state.Reserved });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = state.NextWorkIds });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = state.NextLeaseIds });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = state.NextInvocationIds });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = state.WorkflowCapacities });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = state.TenantCapacities });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = state.PoolLimits });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = state.TenantLimits });
        cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = this.StepLeaseDuration });
        cmd.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = true });
        bool withSideRecords = state.SideRecords is not null && state.SideRecords.TryAddParameters(cmd.Parameters, included: null);
        if (state.AnyCarrier)
        {
            cmd.Parameters.Add(new NpgsqlParameter<bool[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Boolean, TypedValue = state.SourceCarriers });
            cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Jsonb, Value = state.Carriers });
            cmd.CommandText = HandOffCrossPoolCarrierCallSql(withSideRecords);
        }
        else
        {
            cmd.CommandText = withSideRecords ? HandOffCrossPoolWithSideRecordsCallSql : HandOffCrossPoolCallSql;
        }

        return cmd;
    }

    private async ValueTask ReadCrossPoolHandoffRowsAsync(
        FencedCall call,
        NpgsqlCommand cmd,
        List<PendingCrossPoolHandoff> batch,
        CrossPoolHandoffFlushState state)
    {
        await using var fenced = await call.ReadFunctionAsync(cmd, CancellationToken.None);
        var reader = fenced.Reader;
        while (await reader.ReadAsync(CancellationToken.None))
        {
            var row = PgRowReader.Over(reader);
            int ord = row.Int32(0);
            short code = row.Int16(1);
            if (code == ResultBusy)
            {
                state.Busy[ord] = true;
                continue;
            }

            if (code == ResultCarrierPoolMismatch || code == ResultCarrierPendingOverloaded)
            {
                state.Outcomes[ord] = CrossPoolHandoffOutcome.Refused(
                    code == ResultCarrierPoolMismatch ? CarrierRefusal.PoolMismatch : CarrierRefusal.PendingOverloaded);
                continue;
            }

            if (code != ResultApplied)
            {
                state.Outcomes[ord] = CrossPoolHandoffOutcome.NotApplied;
                continue;
            }

            var entry = batch[ord];
            if (row.Boolean(5))
            {
                this.ObserveDatabaseTime(row.DateTimeOffset(3));
                state.Outcomes[ord] = CrossPoolHandoffOutcome.Carried(InvocationId.From(state.NextInvocationIds[ord]));
                continue;
            }

            bool admitted = row.Boolean(2);
            if (!admitted || !entry.Target.Reserved || row.IsNull(4))
            {
                state.Outcomes[ord] = CrossPoolHandoffOutcome.Queued;
                continue;
            }

            DateTimeOffset committedAt = row.DateTimeOffset(3);
            this.ObserveDatabaseTime(committedAt);
            DateTimeOffset expiresAt = row.DateTimeOffset(4);
            var nextPayload = entry.Continuation.CreatePayload(
                entry.Run,
                state.ExpectedRevs[ord] + 1,
                state.NextInvocationIds[ord],
                state.NextEffectIds[ord],
                state.NextEffectScopes[ord]);
            var nextLease = new AllocationLease(
                state.NextWorkIds[ord],
                state.NextLeaseIds[ord],
                expiresAt,
                this.GetCachedCarrierStubPayload(state.WfNames[ord], state.WfVers[ord]));
            var nextGrant = new AllocatedWorkGrant(state.Tenants[ord], state.NextInvocationIds[ord], state.NextWorkIds[ord], committedAt, nextLease)
            {
                DirectSingleSlotRunToken = entry.DirectRunToken,
                ResidentPayload = nextPayload,
                KernelLease = true,
            };
            state.Outcomes[ord] = CrossPoolHandoffOutcome.Admitted(new FusedNextStepGrant(nextGrant, nextLease, nextPayload));
        }
    }

    private void CompleteCrossPoolHandoffWaiters(List<PendingCrossPoolHandoff> batch, CrossPoolHandoffFlushState state)
    {
        for (int i = 0; i < state.Count; i++)
        {
            if (state.Outcomes[i] is { } outcome)
            {
                batch[i].Tcs.TrySetResult(outcome);
            }
            else if (state.Busy[i])
            {
                state.Busy[i] = false;
                state.Retried[i] = true;
                this.RetryBusyCrossPoolHandoff(batch[i]);
            }
        }

        for (int i = 0; i < state.Count; i++)
        {
            if (!state.Retried[i])
            {
                batch[i].Tcs.TrySetResult(CrossPoolHandoffOutcome.NotApplied);
            }
        }
    }
}
