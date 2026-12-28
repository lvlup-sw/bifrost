// =============================================================================
// <copyright file="WorkflowKernel.Continuations.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using Bifrost.Durable.Allocation;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

internal abstract partial class WorkflowKernel<TPayload, TSnapshot> : WorkflowKernel
    where TPayload : class
    where TSnapshot : class
{
    /// <summary>
    /// Locks the runs of the continuations that carry a step lease, in key order and with <c>SKIP LOCKED</c>, and then
    /// shares the intent rows of their carriers. A held run is not taken here, so the item is busy.
    /// </summary>
    private const string ContinuationRunLockSql = """
        WITH requested AS MATERIALIZED (
            SELECT tenant COLLATE "C" AS tenant,
                   name COLLATE "C" AS name,
                   version,
                   scope COLLATE "C" AS scope,
                   work_id
            FROM unnest($1::text[], $2::text[], $3::int[], $4::text[], $5::uuid[])
                AS q(tenant, name, version, scope, work_id)
            ORDER BY tenant COLLATE "C", name COLLATE "C", version, scope COLLATE "C"
        ),
        locked AS MATERIALIZED (
            SELECT r.tenant, r.work_id
            FROM requested AS r
            CROSS JOIN LATERAL (
                SELECT 1
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = r.tenant
                  AND wr.workflow_name = r.name
                  AND wr.workflow_version = r.version
                  AND wr.scope >= r.scope
                  AND wr.scope <= r.scope
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                LIMIT 1
                FOR NO KEY UPDATE OF wr SKIP LOCKED
            ) AS held
        )
        SELECT 1 FROM locked AS l
        JOIN bifrost_allocation.intent AS i ON i.tenant = l.tenant AND i.work_id = l.work_id
        WHERE l.work_id IS NOT NULL
        ORDER BY i.tenant COLLATE "C", i.invocation_id
        FOR SHARE OF i
        """;

    internal Task<bool> EnqueueContinuationCasCommitAsync(
        string tenant,
        Run run,
        int expectedRevision,
        Transition continuation,
        Guid? requiredWorkId,
        Guid? requiredLeaseId,
        CancellationToken cancellationToken,
        bool isRecovery = false)
    {
        long nowTicks = Stopwatch.GetTimestamp();
        var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var item = new PendingContinuationCas(
            tenant,
            run,
            expectedRevision,
            requiredWorkId,
            requiredLeaseId,
            continuation,
            tcs,
            nowTicks);
        bool leader = false;
        Interlocked.Increment(ref this.laneDepth);
        lock (this.continuationGate)
        {
            if (isRecovery)
            {
                this.recoveryContinuationQueue.Enqueue(item);
            }
            else
            {
                this.ordinaryContinuationQueue.Enqueue(item);
            }

            if (!this.continuationActive)
            {
                this.continuationActive = true;
                leader = true;
            }
        }

        if (leader)
        {
            this.TrackDetached(this.DrainContinuationCommitsAsync());
        }

        return tcs.Task.WaitAsync(cancellationToken);
    }

    private async Task DrainContinuationCommitsAsync()
    {
        var batch = new List<PendingContinuationCas>(MaxGroupCommitBatchSize);
        var deferredOrd = new List<PendingContinuationCas>();
        var deferredRec = new List<PendingContinuationCas>();
        var seenKeys = new HashSet<(string, string, int, string)>();
        while (true)
        {
            if (!this.IsActiveAndQueuedBelowRoundMinimum())
            {
                await this.PaceAdaptiveLaneAsync(
                    Volatile.Read(ref this.lastContinuationBatchCount),
                    static runtime =>
                    {
                        lock (runtime.continuationGate)
                        {
                            int depth = runtime.ordinaryContinuationQueue.Count + runtime.recoveryContinuationQueue.Count;
                            long ordTicks = runtime.ordinaryContinuationQueue.TryPeek(out var ordHead) ? ordHead.EnqueuedTicks : 0;
                            long recTicks = runtime.recoveryContinuationQueue.TryPeek(out var recHead) ? recHead.EnqueuedTicks : 0;
                            return (depth, ordTicks, recTicks);
                        }
                    });
            }

            batch.Clear();
            deferredOrd.Clear();
            deferredRec.Clear();
            seenKeys.Clear();
            lock (this.continuationGate)
            {
                _ = SelectDualClassBatch(
                    this.ordinaryContinuationQueue,
                    this.recoveryContinuationQueue,
                    batch,
                    deferredOrd,
                    deferredRec,
                    seenKeys,
                    static next => (next.Tenant, next.Run.WorkflowName, next.Run.WorkflowVersion, next.Run.Scope));

                Interlocked.Add(ref this.laneDepth, -batch.Count);
                if (batch.Count == 0)
                {
                    if (this.ordinaryContinuationQueue.Count == 0 && this.recoveryContinuationQueue.Count == 0)
                    {
                        this.continuationActive = false;
                        return;
                    }

                    continue;
                }
            }

            Volatile.Write(ref this.lastContinuationBatchCount, batch.Count);
            var attempts = new (PendingContinuationCas Item, int Attempt)[batch.Count];
            for (int i = 0; i < batch.Count; i++)
            {
                attempts[i] = (batch[i], batch[i].BusyAttempts);
            }

            try
            {
                await this.FlushContinuationBatchAsync(batch);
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

    /// <summary>
    /// Sends a continuation again, alone, after another session held its run. The continuation keeps its decision and
    /// its state, and its waiter gets a result only when the store applies it or finds its claim stale.
    /// </summary>
    private void RetryBusyContinuation(PendingContinuationCas item)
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
                await this.FlushContinuationBatchAsync([item]);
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

    private ContinuationBatchBuffers? cachedContinuationBuffers;

    /// <summary>
    /// Commits one continuation-lane flush. The call takes no run that another session holds: such an item is busy, gets
    /// no result here, and is sent again alone (<see cref="RetryBusyContinuation"/>), so one held run does not delay the
    /// other items of the batch.
    /// </summary>
    private async Task FlushContinuationBatchAsync(List<PendingContinuationCas> batch)
    {
        int count = batch.Count;
        ContinuationBatchBuffers? rentedBuffers = Interlocked.Exchange(ref this.cachedContinuationBuffers, null);
        if (rentedBuffers is null || rentedBuffers.Capacity < count)
        {
            rentedBuffers = new ContinuationBatchBuffers(Math.Max(count, MaxGroupCommitBatchSize));
        }

        ContinuationBatchBuffers buffers = rentedBuffers;
        buffers.ResetFlags(count);
        bool hasLeaseFence = false;

        try
        {
            for (int i = 0; i < count; i++)
            {
                var entry = batch[i];
                entry.BusyPending = false;
                buffers.RequiredWorkIds[i] = entry.RequiredWorkId;
                buffers.RequiredLeaseIds[i] = entry.RequiredLeaseId;
                if (entry.RequiredWorkId.HasValue)
                {
                    hasLeaseFence = true;
                }

                buffers.Tenants[i] = entry.Tenant;
                buffers.WfNames[i] = entry.Run.WorkflowName;
                buffers.WfVers[i] = entry.Run.WorkflowVersion;
                buffers.Scopes[i] = entry.Run.Scope;
                buffers.ExpectedGens[i] = entry.Run.Generation;
                buffers.ExpectedRevs[i] = entry.ExpectedRevision;
                buffers.NextRevs[i] = entry.ExpectedRevision + 1;
                buffers.StatusTexts[i] = entry.Continuation.Status;
                buffers.NextNodes[i] = entry.Continuation.NextNode ?? string.Empty;
                buffers.StateJsons[i] = entry.Continuation.StateJson;
                buffers.LoopsJsons[i] = entry.Continuation.LoopsJson;
                buffers.NextEffectScopes[i] = FastUuidV7.CreateHex();
                buffers.StagedJsons[i] = entry.Continuation.HasDispatch ? entry.Continuation.StagedJson : string.Empty;
            }

            var tenantSeg = new ArraySegment<string>(buffers.Tenants, 0, count);
            var wfNameSeg = new ArraySegment<string>(buffers.WfNames, 0, count);
            var wfVerSeg = new ArraySegment<int>(buffers.WfVers, 0, count);
            var scopeSeg = new ArraySegment<string>(buffers.Scopes, 0, count);
            var reqWorkSeg = new ArraySegment<Guid?>(buffers.RequiredWorkIds, 0, count);

            var (connection, rented) = await this.OpenWorkflowBatchConnectionAsync();
            try
            {
                await using var call = await this.EnterFenceAsync(CancellationToken.None, tenantSeg, scopeSeg);
                await using var tx = hasLeaseFence
                    ? await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted)
                    : null;
                if (tx is not null)
                {
                    await using var lockCmd = new PlannerPinnedCommand(
                        this.LanesSkipHeldRuns ? ContinuationRunLockSql : ContinuationRunLockSql.Replace(" SKIP LOCKED", string.Empty, StringComparison.Ordinal),
                        connection,
                        tx);
                    lockCmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenantSeg });
                    lockCmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = wfNameSeg });
                    lockCmd.Parameters.Add(new NpgsqlParameter<ArraySegment<int>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = wfVerSeg });
                    lockCmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopeSeg });
                    lockCmd.Parameters.Add(new NpgsqlParameter<ArraySegment<Guid?>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = reqWorkSeg });
                    await lockCmd.ExecuteNonQueryAsync(CancellationToken.None);
                }

                await using (var cmd = new NpgsqlCommand(this.LanesSkipHeldRuns ? BatchUpdateContinuationsUnnestSql : WaitingContinuationsSql, connection, tx))
                {
                    cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<int>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = new ArraySegment<int>(buffers.Ords, 0, count) });
                    cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenantSeg });
                    cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = wfNameSeg });
                    cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<int>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = wfVerSeg });
                    cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopeSeg });
                    cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<long>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = new ArraySegment<long>(buffers.ExpectedGens, 0, count) });
                    cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<int>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = new ArraySegment<int>(buffers.ExpectedRevs, 0, count) });
                    cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<int>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = new ArraySegment<int>(buffers.NextRevs, 0, count) });
                    cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = new ArraySegment<string>(buffers.StatusTexts, 0, count) });
                    cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = new ArraySegment<string>(buffers.NextNodes, 0, count) });
                    cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = new ArraySegment<string>(buffers.StateJsons, 0, count) });
                    cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = new ArraySegment<string>(buffers.LoopsJsons, 0, count) });
                    cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = new ArraySegment<string>(buffers.NextEffectScopes, 0, count) });
                    cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = new ArraySegment<string>(buffers.StagedJsons, 0, count) });
                    cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<Guid?>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = reqWorkSeg });
                    cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<Guid?>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = new ArraySegment<Guid?>(buffers.RequiredLeaseIds, 0, count) });

                    await using var fenced = await call.ReadPinnedStatementAsync(cmd, CancellationToken.None);
                    var reader = fenced.Reader;
                    while (await reader.ReadAsync(CancellationToken.None))
                    {
                        int ord = reader.GetInt32(0);
                        if (reader.GetInt16(1) == ResultBusy)
                        {
                            buffers.Busy[ord] = true;
                        }
                        else
                        {
                            buffers.Applied[ord] = true;
                        }
                    }
                }

                if (tx is not null)
                {
                    await tx.CommitAsync();
                    await call.CommittedAsync();
                }

                await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: false);
            }
            catch (Exception)
            {
                await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: true);
                throw;
            }

            for (int i = 0; i < count; i++)
            {
                if (buffers.Busy[i])
                {
                    this.RetryBusyContinuation(batch[i]);
                }
            }

            var dispatches = new List<AllocationRequest>(count);
            try
            {
                for (int i = 0; i < count; i++)
                {
                    if (!buffers.Applied[i])
                    {
                        continue;
                    }

                    var entry = batch[i];
                    if (entry.Continuation.HasDispatch && entry.Continuation.NextNode is not null)
                    {
                        dispatches.Add(entry.Continuation.BuildAllocation(entry.Tenant, entry.Run, entry.ExpectedRevision + 1, buffers.NextEffectScopes[i]));
                    }
                }

                if (dispatches.Count > 0)
                {
                    await this.WorkerPool.StartAndClaimOverflowAsync(dispatches, this.PendingLimits, CancellationToken.None);
                }
            }
            catch (Exception)
            {
                for (int i = 0; i < dispatches.Count; i++)
                {
                    this.EvictResidentGrantPayload(dispatches[i].InvocationId);
                }

                throw;
            }

            for (int i = 0; i < count; i++)
            {
                var entry = batch[i];
                if (buffers.Busy[i])
                {
                    continue;
                }

                bool wasApplied = buffers.Applied[i];
                if (wasApplied && !entry.Continuation.HasDispatch)
                {
                    if (entry.Continuation.IsSettled)
                    {
                        this.PulseAttachWaiters(entry.Tenant, entry.Run.WorkflowName, entry.Run.WorkflowVersion, entry.Run.Scope);
                    }
                    else if (buffers.StatusTexts[i] == "Waiting")
                    {
                        _ = await this.DrainBufferedSignalsAsync(
                            entry.Tenant,
                            entry.Run.WorkflowName,
                            entry.Run.WorkflowVersion,
                            entry.Run.Scope,
                            CancellationToken.None);
                    }
                }

                entry.Tcs.TrySetResult(wasApplied);
            }
        }
        finally
        {
            buffers.ClearReferences(count);
            if (buffers.Capacity == MaxGroupCommitBatchSize)
            {
                Interlocked.CompareExchange(ref this.cachedContinuationBuffers, buffers, null);
            }
        }
    }

    private sealed class ContinuationBatchBuffers
    {
        internal readonly int Capacity;
        internal readonly int[] Ords;
        internal readonly string[] Tenants;
        internal readonly string[] WfNames;
        internal readonly int[] WfVers;
        internal readonly string[] Scopes;
        internal readonly long[] ExpectedGens;
        internal readonly int[] ExpectedRevs;
        internal readonly int[] NextRevs;
        internal readonly string[] StatusTexts;
        internal readonly string[] NextNodes;
        internal readonly string[] StateJsons;
        internal readonly string[] LoopsJsons;
        internal readonly string[] NextEffectScopes;
        internal readonly string[] StagedJsons;
        internal readonly Guid?[] RequiredWorkIds;
        internal readonly Guid?[] RequiredLeaseIds;
        internal readonly bool[] Applied;
        internal readonly bool[] Busy;

        internal ContinuationBatchBuffers(int capacity)
        {
            this.Capacity = capacity;
            this.Ords = new int[capacity];
            this.Tenants = new string[capacity];
            this.WfNames = new string[capacity];
            this.WfVers = new int[capacity];
            this.Scopes = new string[capacity];
            this.ExpectedGens = new long[capacity];
            this.ExpectedRevs = new int[capacity];
            this.NextRevs = new int[capacity];
            this.StatusTexts = new string[capacity];
            this.NextNodes = new string[capacity];
            this.StateJsons = new string[capacity];
            this.LoopsJsons = new string[capacity];
            this.NextEffectScopes = new string[capacity];
            this.StagedJsons = new string[capacity];
            this.RequiredWorkIds = new Guid?[capacity];
            this.RequiredLeaseIds = new Guid?[capacity];
            this.Applied = new bool[capacity];
            this.Busy = new bool[capacity];
            for (int i = 0; i < capacity; i++)
            {
                this.Ords[i] = i;
            }
        }

        internal void ResetFlags(int count)
        {
            this.Applied.AsSpan(0, count).Clear();
            this.Busy.AsSpan(0, count).Clear();
        }

        internal void ClearReferences(int count)
        {
            int len = Math.Min(count, this.Capacity);
            if (len <= 0)
            {
                return;
            }

            this.Tenants.AsSpan(0, len).Clear();
            this.WfNames.AsSpan(0, len).Clear();
            this.Scopes.AsSpan(0, len).Clear();
            this.StatusTexts.AsSpan(0, len).Clear();
            this.NextNodes.AsSpan(0, len).Clear();
            this.StateJsons.AsSpan(0, len).Clear();
            this.LoopsJsons.AsSpan(0, len).Clear();
            this.NextEffectScopes.AsSpan(0, len).Clear();
            this.StagedJsons.AsSpan(0, len).Clear();
            this.RequiredWorkIds.AsSpan(0, len).Clear();
            this.RequiredLeaseIds.AsSpan(0, len).Clear();
        }
    }
}
