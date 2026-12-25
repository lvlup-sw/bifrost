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
        WITH locked AS MATERIALIZED (
            SELECT q.tenant COLLATE "C" AS tenant, q.work_id
            FROM unnest($1::text[], $2::text[], $3::int[], $4::text[], $5::uuid[])
                AS q(tenant, name, version, scope, work_id)
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = q.tenant COLLATE "C"
             AND wr.workflow_name = q.name COLLATE "C"
             AND wr.workflow_version = q.version
             AND wr.scope = q.scope COLLATE "C"
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            FOR NO KEY UPDATE OF wr SKIP LOCKED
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

    /// <summary>
    /// Commits one continuation-lane flush. The call takes no run that another session holds: such an item is busy, gets
    /// no result here, and is sent again alone (<see cref="RetryBusyContinuation"/>), so one held run does not delay the
    /// other items of the batch.
    /// </summary>
    private async Task FlushContinuationBatchAsync(List<PendingContinuationCas> batch)
    {
        int count = batch.Count;
        var ords = new int[count];
        var tenants = new string[count];
        var wfNames = new string[count];
        var wfVers = new int[count];
        var scopes = new string[count];
        var expectedGens = new long[count];
        var expectedRevs = new int[count];
        var nextRevs = new int[count];
        var statusTexts = new string[count];
        var nextNodes = new string[count];
        var stateJsons = new string[count];
        var loopsJsons = new string[count];
        var nextEffectScopes = new string[count];
        var stagedJsons = new string[count];
        var requiredWorkIds = new Guid?[count];
        var requiredLeaseIds = new Guid?[count];
        var applied = new bool[count];
        var busy = new bool[count];
        bool hasLeaseFence = false;

        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
            entry.BusyPending = false;
            ords[i] = i;
            requiredWorkIds[i] = entry.RequiredWorkId;
            requiredLeaseIds[i] = entry.RequiredLeaseId;
            if (entry.RequiredWorkId.HasValue)
            {
                hasLeaseFence = true;
            }

            tenants[i] = entry.Tenant;
            wfNames[i] = entry.Run.WorkflowName;
            wfVers[i] = entry.Run.WorkflowVersion;
            scopes[i] = entry.Run.Scope;
            expectedGens[i] = entry.Run.Generation;
            expectedRevs[i] = entry.ExpectedRevision;
            nextRevs[i] = entry.ExpectedRevision + 1;
            statusTexts[i] = entry.Continuation.Status;
            nextNodes[i] = entry.Continuation.NextNode ?? string.Empty;
            stateJsons[i] = entry.Continuation.StateJson;
            loopsJsons[i] = entry.Continuation.LoopsJson;
            string effectScope = Guid.CreateVersion7().ToString("N");
            nextEffectScopes[i] = effectScope;
            stagedJsons[i] = entry.Continuation.HasDispatch ? entry.Continuation.StagedJson : string.Empty;
        }

        var (connection, rented) = await this.OpenWorkflowBatchConnectionAsync();
        try
        {
            await using var call = await this.EnterFenceAsync(CancellationToken.None, tenants, scopes);
            await using var tx = hasLeaseFence
                ? await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted)
                : null;
            if (tx is not null)
            {
                await using var lockCmd = new PlannerPinnedCommand(
                    this.LanesSkipHeldRuns ? ContinuationRunLockSql : ContinuationRunLockSql.Replace(" SKIP LOCKED", string.Empty, StringComparison.Ordinal),
                    connection,
                    tx);
                lockCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
                lockCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = wfNames });
                lockCmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = wfVers });
                lockCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
                lockCmd.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Uuid, requiredWorkIds);
                await lockCmd.ExecuteNonQueryAsync(CancellationToken.None);
            }

            await using (var cmd = new NpgsqlCommand(this.LanesSkipHeldRuns ? BatchUpdateContinuationsUnnestSql : WaitingContinuationsSql, connection, tx))
            {
                cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ords });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = wfNames });
                cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = wfVers });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
                cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = expectedGens });
                cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = expectedRevs });
                cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = nextRevs });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = statusTexts });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = nextNodes });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = stateJsons });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = loopsJsons });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = nextEffectScopes });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = stagedJsons });
                cmd.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Uuid, requiredWorkIds);
                cmd.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Uuid, requiredLeaseIds);

                await using var fenced = await call.ReadPinnedStatementAsync(cmd, CancellationToken.None);
                var reader = fenced.Reader;
                while (await reader.ReadAsync(CancellationToken.None))
                {
                    int ord = reader.GetInt32(0);
                    if (reader.GetInt16(1) == ResultBusy)
                    {
                        busy[ord] = true;
                    }
                    else
                    {
                        applied[ord] = true;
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
            if (busy[i])
            {
                this.RetryBusyContinuation(batch[i]);
            }
        }

        var dispatches = new List<AllocationRequest>(count);
        try
        {
            for (int i = 0; i < count; i++)
            {
                if (!applied[i])
                {
                    continue;
                }

                var entry = batch[i];
                if (entry.Continuation.HasDispatch && entry.Continuation.NextNode is not null)
                {
                    dispatches.Add(entry.Continuation.BuildAllocation(entry.Tenant, entry.Run, entry.ExpectedRevision + 1, nextEffectScopes[i]));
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
            if (busy[i])
            {
                continue;
            }

            if (applied[i] && !entry.Continuation.HasDispatch)
            {
                if (entry.Continuation.IsSettled)
                {
                    this.PulseAttachWaiters(entry.Tenant, entry.Run.WorkflowName, entry.Run.WorkflowVersion, entry.Run.Scope);
                }
                else if (statusTexts[i] == "Waiting")
                {
                    _ = await this.DrainBufferedSignalsAsync(
                        entry.Tenant,
                        entry.Run.WorkflowName,
                        entry.Run.WorkflowVersion,
                        entry.Run.Scope,
                        CancellationToken.None);
                }
            }

            entry.Tcs.TrySetResult(applied[i]);
        }
    }
}
