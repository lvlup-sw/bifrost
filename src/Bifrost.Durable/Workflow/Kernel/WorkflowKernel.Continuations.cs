// =============================================================================
// <copyright file="WorkflowKernel.Continuations.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

internal abstract partial class WorkflowKernel<TPayload, TSnapshot> : WorkflowKernel
    where TPayload : class
    where TSnapshot : class
{
    internal Task<bool> EnqueueContinuationCasCommitAsync(
        string tenant,
        Run run,
        int expectedRevision,
        Transition continuation,
        Guid? requiredWorkId,
        Guid? requiredLeaseId,
        CancellationToken cancellationToken)
    {
        var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var item = new PendingContinuationCas(
            tenant,
            run,
            expectedRevision,
            requiredWorkId,
            requiredLeaseId,
            continuation,
            tcs);
        bool leader = false;
        lock (this.continuationGate)
        {
            this.continuationQueue.Enqueue(item);
            if (!this.continuationActive)
            {
                this.continuationActive = true;
                leader = true;
            }
        }

        if (leader)
        {
            _ = this.DrainContinuationCommitsAsync();
        }

        return tcs.Task.WaitAsync(cancellationToken);
    }

    private async Task DrainContinuationCommitsAsync()
    {
        var batch = new List<PendingContinuationCas>(MaxGroupCommitBatchSize);
        var deferred = new List<PendingContinuationCas>();
        var seenKeys = new HashSet<(string, string, int, string)>();
        while (true)
        {
            batch.Clear();
            deferred.Clear();
            seenKeys.Clear();
            lock (this.continuationGate)
            {
                while (batch.Count < MaxGroupCommitBatchSize && this.continuationQueue.TryDequeue(out var next))
                {
                    var key = (next.Tenant, next.Run.WorkflowName, next.Run.WorkflowVersion, next.Run.Scope);
                    if (seenKeys.Add(key))
                    {
                        batch.Add(next);
                    }
                    else
                    {
                        deferred.Add(next);
                    }
                }

                for (int i = 0; i < deferred.Count; i++)
                {
                    this.continuationQueue.Enqueue(deferred[i]);
                }

                if (batch.Count == 0)
                {
                    this.continuationActive = false;
                    return;
                }
            }

            if (batch.Count < 8)
            {
                await Task.Yield();
                lock (this.continuationGate)
                {
                    deferred.Clear();
                    while (batch.Count < MaxGroupCommitBatchSize && this.continuationQueue.TryDequeue(out var next))
                    {
                        var key = (next.Tenant, next.Run.WorkflowName, next.Run.WorkflowVersion, next.Run.Scope);
                        if (seenKeys.Add(key))
                        {
                            batch.Add(next);
                        }
                        else
                        {
                            deferred.Add(next);
                        }
                    }

                    for (int i = 0; i < deferred.Count; i++)
                    {
                        this.continuationQueue.Enqueue(deferred[i]);
                    }
                }
            }

            try
            {
                await this.FlushContinuationBatchAsync(batch);
            }
            catch (Exception error)
            {
                for (int i = 0; i < batch.Count; i++)
                {
                    batch[i].Tcs.TrySetException(error);
                }
            }
        }
    }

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
        bool hasLeaseFence = false;

        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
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
            await using var tx = hasLeaseFence
                ? await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted)
                : null;
            if (tx is not null)
            {
                await using var lockCmd = new PlannerPinnedCommand(
                    """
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
                        FOR NO KEY UPDATE OF wr
                    )
                    SELECT 1 FROM locked AS l
                    JOIN bifrost_allocation.intent AS i ON i.tenant = l.tenant AND i.work_id = l.work_id
                    WHERE l.work_id IS NOT NULL
                    ORDER BY i.tenant COLLATE "C", i.invocation_id
                    FOR SHARE OF i
                    """,
                    connection,
                    tx);
                lockCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
                lockCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = wfNames });
                lockCmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = wfVers });
                lockCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
                lockCmd.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Uuid, requiredWorkIds);
                await lockCmd.ExecuteNonQueryAsync(CancellationToken.None);
            }

            await using (var cmd = new PlannerPinnedCommand(BatchUpdateContinuationsUnnestSql, connection, tx))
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

                await using var reader = await cmd.ExecuteReaderAsync(CancellationToken.None);
                while (await reader.ReadAsync(CancellationToken.None))
                {
                    applied[reader.GetInt32(0)] = true;
                }
            }

            if (tx is not null)
            {
                await tx.CommitAsync();
            }

            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: false);
        }
        catch (Exception)
        {
            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: true);
            throw;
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
