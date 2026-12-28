// =============================================================================
// <copyright file="WorkflowKernel.Handoffs.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Globalization;
using Bifrost.Durable.Allocation;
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

    private CompactHandoffBuffers.Slot PopulateCompactHandoffParameters(
        List<PendingFusedStepHandoff> batch,
        NpgsqlParameterCollection parameters)
    {
        int count = batch.Count;
        if (count > 1)
        {
            batch.Sort(static (a, b) => CompareRunKeys(
                a.CurrentGrant.Tenant,
                a.Run.WorkflowName,
                a.Run.WorkflowVersion,
                a.Run.Scope,
                b.CurrentGrant.Tenant,
                b.Run.WorkflowName,
                b.Run.WorkflowVersion,
                b.Run.Scope));
        }

        CompactHandoffBuffers.Slot slot = this.compactHandoffBuffers.Rent(count);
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
        return slot;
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
                entry.CurrentGrant.AdmittedAt,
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

            if (!this.IsActiveAndQueuedBelowRoundCoupling())
            {
                Task? roundTask = Volatile.Read(ref this.slotRound)?.Task;
                if (roundTask is { IsCompleted: false } && this.HasQueuedHandoffs())
                {
                    using (var roundDelayCts = new CancellationTokenSource())
                    {
                        Task completedRound = await Task.WhenAny(roundTask, Task.Delay(LaneRoundCapMilliseconds, roundDelayCts.Token));
                        if (ReferenceEquals(completedRound, roundTask))
                        {
                            await roundDelayCts.CancelAsync();
                        }
                    }

                    if (!this.IsActiveAndQueuedBelowRoundMinimum() && this.HasQueuedHandoffs())
                    {
                        await this.PaceAdaptiveLaneAsync(
                            Volatile.Read(ref this.lastHandoffBatchCount),
                            SampleHandoffLane);
                    }
                }
            }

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
                    static next => (
                        next.CurrentGrant.Tenant,
                        next.Run.WorkflowName,
                        next.Run.WorkflowVersion,
                        next.Run.Scope));

                Interlocked.Add(ref this.laneDepth, -batch.Count);
                if (batch.Count == 0)
                {
                    if (this.ordinaryHandoffQueue.Count == 0 && this.recoveryHandoffQueue.Count == 0)
                    {
                        this.fusedHandoffActive = false;
                        return;
                    }

                    continue;
                }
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
            try
            {
                if (!await this.TryFlushCompactStepHandoffBatchAsync(batch))
                {
                    await this.FlushFusedStepHandoffBatchAsync(batch);
                }
            }
            catch (Exception error)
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
            finally
            {
                round?.TrySetResult(true);
            }
        }
    }

    private async Task<bool> TryFlushCompactStepHandoffBatchAsync(List<PendingFusedStepHandoff> batch)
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

        var (connection, rented) = await this.OpenWorkflowBatchConnectionAsync();
        bool connectionReturned = false;
        CompactHandoffBuffers.Slot? slot = null;
        bool allApplied = false;
        DateTimeOffset rotatedAt = default;
        try
        {
            try
            {
                HashSet<string>? targetBuckets = null;
                if (this.IsBucketFencingActive)
                {
                    targetBuckets = new HashSet<string>(batch.Count, StringComparer.Ordinal);
                    for (int i = 0; i < batch.Count; i++)
                    {
                        targetBuckets.Add(this.BucketIdFor(batch[i].CurrentGrant.Tenant, batch[i].Run.Scope));
                    }
                }

                await using var call = await this.EnterFenceAsync(CancellationToken.None, targetBuckets);
                await using var cmd = new NpgsqlCommand(HandOffLeaseCompactCallSql, connection);
                slot = this.PopulateCompactHandoffParameters(batch, cmd.Parameters);
                await using (var fenced = await call.ReadFunctionAsync(cmd, CancellationToken.None))
                {
                    var reader = fenced.Reader;
                    if (await reader.ReadAsync(CancellationToken.None))
                    {
                        allApplied = reader.GetBoolean(0);
                        if (allApplied)
                        {
                            rotatedAt = await reader.GetFieldValueAsync<DateTimeOffset>(1, CancellationToken.None);
                            this.ObserveDatabaseTime(rotatedAt);
                        }
                    }
                }

                connectionReturned = true;
                await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: false);
            }
            catch (Exception)
            {
                if (!connectionReturned)
                {
                    connectionReturned = true;
                    await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: true);
                }

                throw;
            }

            if (!allApplied || slot is not { } completedSlot)
            {
                return false;
            }

            this.CompleteCompactHandoffBatch(batch, completedSlot, rotatedAt);
            return true;
        }
        finally
        {
            if (slot is { } rentedSlot)
            {
                this.compactHandoffBuffers.Return(rentedSlot, batch.Count);
            }
        }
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
        this.TrackDetached(RetryAsync());

        async Task RetryAsync()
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
            batch.Sort(static (a, b) => CompareRunKeys(
                a.CurrentGrant.Tenant,
                a.Run.WorkflowName,
                a.Run.WorkflowVersion,
                a.Run.Scope,
                b.CurrentGrant.Tenant,
                b.Run.WorkflowName,
                b.Run.WorkflowVersion,
                b.Run.Scope));
        }

        var ords = new int[count];
        var tenants = new string[count];
        var wfNames = new string[count];
        var wfVers = new int[count];
        var scopes = new string[count];
        var expectedGens = new long[count];
        var expectedRevs = new int[count];
        var invocationIds = new Guid[count];
        var carrierWorkIds = new Guid[count];
        var prevLeaseIds = new Guid[count];
        var nextNodes = new string[count];
        var stateJsons = new string[count];
        var loopsJsons = new string[count];
        var nextEffectScopes = new string[count];
        var stagedJsons = new string[count];
        var nextLeaseIds = new Guid[count];
        DateTimeOffset?[]? nextDeadlines = null;
        var nextPayloadObjects = new TPayload[count];
        var rotatedTimes = new DateTimeOffset?[count];
        var asCarrier = new bool[count];
        var busy = new bool[count];
        KernelSideArrays? sideRecords = null;
        List<int>? carrierRows = null;
        List<int>? kernelRows = null;
        TimeProvider? hostDeadlineClock = this.CarrierDeadlineFromHostClock;

        DateTimeOffset? ParseCarrierDeadline(int index) =>
            DateTimeOffset.TryParse(batch[index].Continuation.DeadlineUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsedDeadline)
                ? parsedDeadline
                : hostDeadlineClock?.GetUtcNow().AddHours(1);

        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
            entry.BusyPending = false;
            if (entry.Continuation.SideRecords is { Count: > 0 } entrySideRecords)
            {
                (sideRecords ??= new KernelSideArrays()).Add(i, entrySideRecords);
            }

            if (entry.CurrentGrant.KernelLease)
            {
                kernelRows?.Add(i);
            }
            else
            {
                if (carrierRows is null)
                {
                    carrierRows = new List<int>(count);
                    kernelRows = new List<int>(count);
                    nextDeadlines = new DateTimeOffset?[count];
                    for (int earlier = 0; earlier < i; earlier++)
                    {
                        kernelRows.Add(earlier);
                    }
                }

                carrierRows.Add(i);
                asCarrier[i] = true;
                nextDeadlines![i] = ParseCarrierDeadline(i);
            }

            string nextNode = entry.Continuation.NextNode!;
            string wfName = entry.Run.WorkflowName;
            int wfVer = entry.Run.WorkflowVersion;
            string scope = entry.Run.Scope;
            long gen = entry.Run.Generation;
            int expectedRev = entry.Continuation.ExpectedRunRevision;
            Guid carrierInvId = entry.CurrentGrant.InvocationId;
            Guid carrierWorkId = entry.CurrentGrant.WorkId;
            Guid nextEffectId = FastUuidV7.CreateWithHex(out string nextEffectScope);
            var hydratedNextPayload = entry.Continuation.CreatePayload(entry.Run, expectedRev + 1, carrierInvId, nextEffectId, nextEffectScope);

            ords[i] = i;
            tenants[i] = entry.CurrentGrant.Tenant;
            wfNames[i] = wfName;
            wfVers[i] = wfVer;
            scopes[i] = scope;
            expectedGens[i] = gen;
            expectedRevs[i] = expectedRev;
            invocationIds[i] = carrierInvId;
            carrierWorkIds[i] = carrierWorkId;
            prevLeaseIds[i] = entry.CurrentLease.LeaseId;
            nextNodes[i] = nextNode;
            stateJsons[i] = entry.Continuation.StateJson;
            loopsJsons[i] = entry.Continuation.LoopsJson;
            nextEffectScopes[i] = nextEffectScope;
            stagedJsons[i] = entry.Continuation.StagedJson;
            nextLeaseIds[i] = Guid.CreateVersion7();
            nextPayloadObjects[i] = hydratedNextPayload;
        }

        int appliedCount = 0;

        void CompleteRotatedWaiters(bool completeUnappliedAsNull)
        {
            if (appliedCount > 0)
            {
                this.WorkerPool.RecordFusedCompletions(appliedCount);
                appliedCount = 0;
            }

            for (int i = 0; i < count; i++)
            {
                var entry = batch[i];
                if (rotatedTimes[i] is { } rotatedAt)
                {
                    rotatedTimes[i] = null;
                    var nextLease = new AllocationLease(
                        carrierWorkIds[i],
                        nextLeaseIds[i],
                        rotatedAt + this.StepLeaseDuration,
                        entry.CurrentLease.Payload);
                    var nextGrant = new AllocatedWorkGrant(
                        tenants[i],
                        entry.CurrentGrant.InvocationId,
                        carrierWorkIds[i],
                        entry.CurrentGrant.AdmittedAt,
                        nextLease)
                    {
                        DirectSingleSlotRunToken = entry.CurrentGrant.DirectSingleSlotRunToken,
                        KernelLease = !asCarrier[i],
                    };
                    entry.Tcs.TrySetResult(new FusedNextStepGrant(nextGrant, nextLease, nextPayloadObjects[i]));
                }
                else if (busy[i])
                {
                    busy[i] = false;
                    this.RetryBusyHandoff(entry);
                }
                else if (completeUnappliedAsNull)
                {
                    this.RecordNonFusedCheckpointWrite();
                    entry.Tcs.TrySetResult(null);
                }
            }
        }

        var (connection, rented) = await this.OpenWorkflowBatchConnectionAsync();
        try
        {
            async Task SendAsync(bool kernel, List<int>? rows)
            {
                string[] batchTenants = rows is null ? tenants : Pick(tenants, rows);
                string[] batchScopes = rows is null ? scopes : Pick(scopes, rows);
                await using var cmd = new NpgsqlCommand { Connection = connection };
                cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = rows is null ? ords : [.. rows] });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = batchTenants });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? wfNames : Pick(wfNames, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = rows is null ? wfVers : Pick(wfVers, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = batchScopes });
                cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = rows is null ? expectedGens : Pick(expectedGens, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = rows is null ? expectedRevs : Pick(expectedRevs, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = rows is null ? carrierWorkIds : Pick(carrierWorkIds, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = rows is null ? prevLeaseIds : Pick(prevLeaseIds, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? nextNodes : Pick(nextNodes, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? stateJsons : Pick(stateJsons, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? loopsJsons : Pick(loopsJsons, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? nextEffectScopes : Pick(nextEffectScopes, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? stagedJsons : Pick(stagedJsons, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = rows is null ? nextLeaseIds : Pick(nextLeaseIds, rows) });
                if (!kernel)
                {
                    cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, Value = rows is null ? nextDeadlines! : Pick(nextDeadlines!, rows) });
                }

                cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = this.StepLeaseDuration });
                if (kernel)
                {
                    cmd.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = !this.PrefixGenerationScope });
                }
                else
                {
                    cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = rows is null ? invocationIds : Pick(invocationIds, rows) });
                }

                bool withSideRecords = sideRecords is not null && sideRecords.TryAddParameters(cmd.Parameters, rows);
                await using var call = await this.EnterFenceAsync(CancellationToken.None, batchTenants, batchScopes);
                if (kernel)
                {
                    cmd.CommandText = withSideRecords ? HandOffLeaseWithSideRecordsCallSql : HandOffLeaseCallSql;
                    await using var fenced = await call.ReadFunctionAsync(cmd, CancellationToken.None);
                    var reader = fenced.Reader;
                    while (await reader.ReadAsync(CancellationToken.None))
                    {
                        int ord = reader.GetInt32(0);
                        short code = reader.GetInt16(1);
                        if (code == ResultApplied)
                        {
                            rotatedTimes[ord] = await reader.GetFieldValueAsync<DateTimeOffset>(2, CancellationToken.None);
                            this.ObserveDatabaseTime(rotatedTimes[ord]!.Value);
                            appliedCount++;
                        }
                        else if (code == ResultBusy)
                        {
                            busy[ord] = true;
                        }
                    }
                }
                else
                {
                    cmd.CommandText = withSideRecords ? HandOffWithSideRecordsCallSql : HandOffCallSql;
                    var (tx, held) = await LockCarriersAsync(cmd, HandOffInvocationsIndex, this.LanesSkipHeldRuns);
                    await using var carrierTransaction = tx;
                    if (held.Count > 0)
                    {
                        await tx.RollbackAsync();
                        await call.NoMutationAsync();
                        List<int> free = [];
                        foreach (int ord in rows ?? [.. ords])
                        {
                            if (held.Contains(ord))
                            {
                                busy[ord] = true;
                            }
                            else
                            {
                                free.Add(ord);
                            }
                        }

                        if (free.Count > 0)
                        {
                            await SendAsync(kernel: false, free);
                        }

                        return;
                    }

                    var stagedRotations = new List<(int Ord, DateTimeOffset RotatedAt)>(rows?.Count ?? count);
                    await using (var fenced = await call.ReadFunctionAsync(cmd, CancellationToken.None))
                    {
                        var reader = fenced.Reader;
                        while (await reader.ReadAsync(CancellationToken.None))
                        {
                            int ord = reader.GetInt32(0);
                            DateTimeOffset rotatedAt = await reader.GetFieldValueAsync<DateTimeOffset>(1, CancellationToken.None);
                            this.ObserveDatabaseTime(rotatedAt);
                            stagedRotations.Add((ord, rotatedAt));
                        }
                    }

                    await tx.CommitAsync();
                    await call.CommittedAsync();
                    for (int r = 0; r < stagedRotations.Count; r++)
                    {
                        var (ord, rotatedAt) = stagedRotations[r];
                        rotatedTimes[ord] = rotatedAt;
                        appliedCount++;
                    }
                }
            }

            bool allKernel = kernelRows is null;
            int expectedKernelCount = allKernel ? count : kernelRows!.Count;
            if (expectedKernelCount > 0)
            {
                await SendAsync(kernel: true, kernelRows);

                if (appliedCount < expectedKernelCount)
                {
                    nextDeadlines ??= new DateTimeOffset?[count];
                    for (int i = 0; i < count; i++)
                    {
                        if (rotatedTimes[i] is null && !asCarrier[i] && !busy[i])
                        {
                            (carrierRows ??= []).Add(i);
                            asCarrier[i] = true;
                            nextDeadlines[i] = ParseCarrierDeadline(i);
                        }
                    }

                    carrierRows?.Sort();
                }
            }

            if (carrierRows is { Count: > 0 })
            {
                await SendAsync(kernel: false, carrierRows);
            }

            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: false);
        }
        catch (Exception)
        {
            try
            {
                await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: true);
            }
            finally
            {
                CompleteRotatedWaiters(completeUnappliedAsNull: false);
            }

            throw;
        }

        CompleteRotatedWaiters(completeUnappliedAsNull: true);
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
                    static runtime =>
                    {
                        lock (runtime.crossPoolGate)
                        {
                            int depth = runtime.ordinaryCrossPoolQueue.Count + runtime.recoveryCrossPoolQueue.Count;
                            long ordTicks = runtime.ordinaryCrossPoolQueue.TryPeek(out var ordHead) ? ordHead.EnqueuedTicks : 0;
                            long recTicks = runtime.recoveryCrossPoolQueue.TryPeek(out var recHead) ? recHead.EnqueuedTicks : 0;
                            return (depth, ordTicks, recTicks);
                        }
                    });
            }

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
                    static next => (next.CurrentGrant.Tenant, next.Run.WorkflowName, next.Run.WorkflowVersion, next.Run.Scope));

                Interlocked.Add(ref this.laneDepth, -batch.Count);
                if (batch.Count == 0)
                {
                    if (this.ordinaryCrossPoolQueue.Count == 0 && this.recoveryCrossPoolQueue.Count == 0)
                    {
                        this.crossPoolActive = false;
                        return;
                    }

                    continue;
                }
            }

            Volatile.Write(ref this.lastCrossPoolBatchCount, batch.Count);
            var attempts = new (PendingCrossPoolHandoff Item, int Attempt)[batch.Count];
            for (int i = 0; i < batch.Count; i++)
            {
                attempts[i] = (batch[i], batch[i].BusyAttempts);
            }

            try
            {
                await this.FlushCrossPoolHandoffBatchAsync(batch);
            }
            catch (Exception error)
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
        }
    }

    /// <summary>Sends a cross-pool step again, alone, after another session held its run.</summary>
    private void RetryBusyCrossPoolHandoff(PendingCrossPoolHandoff item)
    {
        item.BusyPending = true;
        item.BusyAttempts++;
        Interlocked.Increment(ref this.busyRetryCount);
        this.TrackDetached(RetryAsync());

        async Task RetryAsync()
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
            batch.Sort(static (a, b) => CompareRunKeys(
                a.CurrentGrant.Tenant,
                a.Run.WorkflowName,
                a.Run.WorkflowVersion,
                a.Run.Scope,
                b.CurrentGrant.Tenant,
                b.Run.WorkflowName,
                b.Run.WorkflowVersion,
                b.Run.Scope));
        }

        var ords = new int[count];
        var tenants = new string[count];
        var wfNames = new string[count];
        var wfVers = new int[count];
        var scopes = new string[count];
        var expectedGens = new long[count];
        var expectedRevs = new int[count];
        var workIds = new Guid[count];
        var prevLeaseIds = new Guid[count];
        var nextNodes = new string[count];
        var stateJsons = new string[count];
        var loopsJsons = new string[count];
        var nextEffectIds = new Guid[count];
        var nextEffectScopes = new string[count];
        var stagedJsons = new string[count];
        var sourcePools = new string[count];
        var targetPools = new string[count];
        var reserved = new bool[count];
        var nextWorkIds = new Guid[count];
        var nextLeaseIds = new Guid[count];
        var nextInvocationIds = new Guid[count];
        var workflowCapacities = new int[count];
        var tenantCapacities = new int[count];
        var poolLimits = new int[count];
        var tenantLimits = new int[count];
        var outcomes = new CrossPoolHandoffOutcome?[count];
        var busy = new bool[count];
        var retried = new bool[count];
        var sourceCarriers = new bool[count];
        var carriers = new string?[count];
        bool anyCarrier = false;
        KernelSideArrays? sideRecords = null;

        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
            entry.BusyPending = false;
            if (entry.Continuation.SideRecords is { Count: > 0 } entrySideRecords)
            {
                (sideRecords ??= new KernelSideArrays()).Add(i, entrySideRecords);
            }

            ords[i] = i;
            tenants[i] = entry.CurrentGrant.Tenant;
            wfNames[i] = entry.Run.WorkflowName;
            wfVers[i] = entry.Run.WorkflowVersion;
            scopes[i] = entry.Run.Scope;
            expectedGens[i] = entry.Run.Generation;
            expectedRevs[i] = entry.Continuation.ExpectedRunRevision;
            (workIds[i], prevLeaseIds[i], sourceCarriers[i]) = entry.Source.Match(
                static kernel => (kernel.Work.Value, kernel.Lease.Value, false),
                static carrier => (carrier.Work.Value, carrier.Lease.Value, true));
            anyCarrier |= sourceCarriers[i];
            nextNodes[i] = entry.Continuation.NextNode!;
            stateJsons[i] = entry.Continuation.StateJson;
            loopsJsons[i] = entry.Continuation.LoopsJson;
            nextEffectIds[i] = Guid.CreateVersion7();
            nextEffectScopes[i] = nextEffectIds[i].ToString("N");
            stagedJsons[i] = entry.Continuation.StagedJson;
            sourcePools[i] = this.DefaultPool;
            targetPools[i] = entry.Target.Pool;
            reserved[i] = entry.Target.Reserved;
            nextWorkIds[i] = Guid.CreateVersion7();
            nextLeaseIds[i] = Guid.CreateVersion7();
            nextInvocationIds[i] = entry.Continuation.PreparedInvocationId ?? Guid.CreateVersion7();
            carriers[i] = entry.Target.Carrier?.Json;
            anyCarrier |= carriers[i] is not null;
            workflowCapacities[i] = entry.Target.PendingLimits.Pool;
            tenantCapacities[i] = entry.Target.PendingLimits.PerTenant;
            poolLimits[i] = entry.Target.AllocationLimits.Pool;
            tenantLimits[i] = entry.Target.AllocationLimits.PerTenant;
        }

        void Complete()
        {
            for (int i = 0; i < count; i++)
            {
                if (outcomes[i] is { } outcome)
                {
                    batch[i].Tcs.TrySetResult(outcome);
                }
                else if (busy[i])
                {
                    busy[i] = false;
                    retried[i] = true;
                    this.RetryBusyCrossPoolHandoff(batch[i]);
                }
            }
        }

        var (connection, rented) = await this.OpenWorkflowBatchConnectionAsync();
        try
        {
            await using var cmd = new NpgsqlCommand { Connection = connection };
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ords });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = wfNames });
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = wfVers });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
            cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = expectedGens });
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = expectedRevs });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = workIds });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = prevLeaseIds });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = nextNodes });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = stateJsons });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = loopsJsons });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = nextEffectScopes });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = stagedJsons });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = sourcePools });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = targetPools });
            cmd.Parameters.Add(new NpgsqlParameter<bool[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Boolean, TypedValue = reserved });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = nextWorkIds });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = nextLeaseIds });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = nextInvocationIds });
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = workflowCapacities });
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = tenantCapacities });
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = poolLimits });
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = tenantLimits });
            cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = this.StepLeaseDuration });
            cmd.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = true });
            bool withSideRecords = sideRecords is not null && sideRecords.TryAddParameters(cmd.Parameters, included: null);
            if (anyCarrier)
            {
                cmd.Parameters.Add(new NpgsqlParameter<bool[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Boolean, TypedValue = sourceCarriers });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Jsonb, Value = carriers });
                cmd.CommandText = HandOffCrossPoolCarrierCallSql(withSideRecords);
            }
            else
            {
                cmd.CommandText = withSideRecords ? HandOffCrossPoolWithSideRecordsCallSql : HandOffCrossPoolCallSql;
            }

            await using var call = await this.EnterFenceAsync(CancellationToken.None, tenants, scopes);
            await using (var fenced = await call.ReadFunctionAsync(cmd, CancellationToken.None))
            {
                var reader = fenced.Reader;
                while (await reader.ReadAsync(CancellationToken.None))
                {
                    int ord = reader.GetInt32(0);
                    short code = reader.GetInt16(1);
                    if (code == ResultBusy)
                    {
                        busy[ord] = true;
                        continue;
                    }

                    if (code == ResultCarrierPoolMismatch || code == ResultCarrierPendingOverloaded)
                    {
                        outcomes[ord] = CrossPoolHandoffOutcome.Refused(
                            code == ResultCarrierPoolMismatch ? CarrierRefusal.PoolMismatch : CarrierRefusal.PendingOverloaded);
                        continue;
                    }

                    if (code != ResultApplied)
                    {
                        outcomes[ord] = CrossPoolHandoffOutcome.NotApplied;
                        continue;
                    }

                    var entry = batch[ord];
                    if (reader.GetBoolean(5))
                    {
                        this.ObserveDatabaseTime(await reader.GetFieldValueAsync<DateTimeOffset>(3, CancellationToken.None));
                        outcomes[ord] = CrossPoolHandoffOutcome.Carried(InvocationId.From(nextInvocationIds[ord]));
                        continue;
                    }

                    bool admitted = reader.GetBoolean(2);
                    if (!admitted || !entry.Target.Reserved || await reader.IsDBNullAsync(4, CancellationToken.None))
                    {
                        outcomes[ord] = CrossPoolHandoffOutcome.Queued;
                        continue;
                    }

                    DateTimeOffset committedAt = await reader.GetFieldValueAsync<DateTimeOffset>(3, CancellationToken.None);
                    this.ObserveDatabaseTime(committedAt);
                    DateTimeOffset expiresAt = await reader.GetFieldValueAsync<DateTimeOffset>(4, CancellationToken.None);
                    var nextPayload = entry.Continuation.CreatePayload(
                        entry.Run,
                        expectedRevs[ord] + 1,
                        nextInvocationIds[ord],
                        nextEffectIds[ord],
                        nextEffectScopes[ord]);
                    var nextLease = new AllocationLease(
                        nextWorkIds[ord],
                        nextLeaseIds[ord],
                        expiresAt,
                        this.GetCachedCarrierStubPayload(wfNames[ord], wfVers[ord]));
                    var nextGrant = new AllocatedWorkGrant(tenants[ord], nextInvocationIds[ord], nextWorkIds[ord], committedAt, nextLease)
                    {
                        DirectSingleSlotRunToken = entry.DirectRunToken,
                        ResidentPayload = nextPayload,
                        KernelLease = true,
                    };
                    outcomes[ord] = CrossPoolHandoffOutcome.Admitted(new FusedNextStepGrant(nextGrant, nextLease, nextPayload));
                }
            }

            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: false);
        }
        catch (Exception)
        {
            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: true);
            throw;
        }

        Complete();
        for (int i = 0; i < count; i++)
        {
            if (!retried[i])
            {
                batch[i].Tcs.TrySetResult(CrossPoolHandoffOutcome.NotApplied);
            }
        }
    }
}
