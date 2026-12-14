// =============================================================================
// <copyright file="ServerWorkflowRuntime.GroupCommit.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

/// <summary>
/// Set-based <c>UNNEST</c> leader-follower group-commit batchers and <c>W3</c> fused outcome-to-continuation
/// slot handoff for <see cref="ServerWorkflowRuntime"/>.
/// </summary>
public sealed partial class ServerWorkflowRuntime
{
    private const int MaxGroupCommitBatchSize = 128;

    private const string BatchInsertWorkflowRunsUnnestSql = """
        WITH input AS (
            SELECT ord, tenant, wf_name, wf_ver, scope,
                   ('wf:' || wf_name || '@' || wf_ver::text || ':' || scope) AS alloc_scope,
                   run_id, dep_id, digest, status,
                   next_node, state_json, loops_json, visited_json, op_key, effect_scope, staged_json
            FROM unnest(
                $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::uuid[],
                $7::text[], $8::text[], $9::text[], $10::text[], $11::text[], $12::text[],
                $13::text[], $14::text[], $15::text[], $16::text[])
                AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                     next_node, state_json, loops_json, visited_json, op_key, effect_scope, staged_json)
        ),
        gen AS (
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            SELECT d.tenant, d.alloc_scope, 1
            FROM (SELECT DISTINCT tenant, alloc_scope FROM input) AS d
            ORDER BY d.tenant COLLATE "C", d.alloc_scope COLLATE "C"
            ON CONFLICT (tenant, scope) DO NOTHING
        ),
        inserted AS MATERIALIZED (
            INSERT INTO bifrost_server.workflow_run (
                tenant, workflow_name, workflow_version, scope, run_id,
                deployment_id, graph_digest, generation, revision, status, current_node,
                state_envelope, loop_iterations, visited_nodes, operation_key, started_at, updated_at
            )
            SELECT tenant, wf_name, wf_ver, scope, run_id,
                   dep_id, digest, 1, 1, status, NULLIF(next_node, ''),
                   state_json::jsonb, loops_json::jsonb, visited_json::jsonb, NULLIF(op_key, ''),
                   clock_timestamp(), clock_timestamp()
            FROM input
            ORDER BY tenant COLLATE "C", wf_name COLLATE "C", wf_ver, scope COLLATE "C"
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
            RETURNING tenant, workflow_name, workflow_version, scope, started_at
        ),
        ckpt AS (
            INSERT INTO bifrost_server.workflow_checkpoint
                (tenant, workflow_name, workflow_version, scope, generation, revision, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch)
            SELECT inp.tenant, inp.wf_name, inp.wf_ver, inp.scope, 1, 1, inp.next_node, inp.effect_scope,
                   inp.state_json::jsonb, inp.loops_json::jsonb, NULLIF(inp.staged_json, '')::jsonb
            FROM input AS inp
            JOIN inserted AS ins
              ON ins.tenant = inp.tenant
             AND ins.workflow_name = inp.wf_name
             AND ins.workflow_version = inp.wf_ver
             AND ins.scope = inp.scope
            WHERE inp.next_node <> ''
            ON CONFLICT (tenant, workflow_name, workflow_version, scope, revision) DO NOTHING
        )
        SELECT inp.ord, ins.started_at
        FROM input AS inp
        LEFT JOIN inserted AS ins
          ON ins.tenant = inp.tenant
         AND ins.workflow_name = inp.wf_name
         AND ins.workflow_version = inp.wf_ver
         AND ins.scope = inp.scope
        ORDER BY inp.ord
        """;

    private const string BatchUpdateContinuationsUnnestSql = """
        WITH input AS (
            SELECT ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, next_rev,
                   status, next_node, state_json, loops_json, effect_scope, staged_json, req_work_id, req_lease_id
            FROM unnest(
                $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[], $8::int[],
                $9::text[], $10::text[], $11::text[], $12::text[], $13::text[], $14::text[], $15::uuid[], $16::uuid[])
                AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, next_rev,
                     status, next_node, state_json, loops_json, effect_scope, staged_json, req_work_id, req_lease_id)
        ),
        updated AS MATERIALIZED (
            UPDATE bifrost_server.workflow_run AS wr
            SET revision = inp.next_rev,
                status = inp.status,
                current_node = NULLIF(inp.next_node, ''),
                state_envelope = inp.state_json::jsonb,
                loop_iterations = inp.loops_json::jsonb,
                visited_nodes = CASE
                    WHEN inp.next_node = '' THEN wr.visited_nodes
                    ELSE wr.visited_nodes || to_jsonb(ARRAY[inp.next_node]::text[])
                END,
                updated_at = clock_timestamp()
            FROM input AS inp
            WHERE wr.tenant = inp.tenant
              AND wr.workflow_name = inp.wf_name
              AND wr.workflow_version = inp.wf_ver
              AND wr.scope = inp.scope
              AND wr.generation = inp.expected_gen
              AND wr.revision = inp.expected_rev
              AND wr.status IN ('Running', 'Waiting')
              AND (inp.req_work_id IS NULL OR EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.intent AS ai
                  WHERE ai.tenant = inp.tenant
                    AND ai.work_id = inp.req_work_id
                    AND ai.lease_id = inp.req_lease_id
                    AND ai.outcome_kind IS NULL
                    AND ai.lease_expires_at > clock_timestamp()
              ))
            RETURNING inp.ord
        ),
        ckpt AS (
            INSERT INTO bifrost_server.workflow_checkpoint
                (tenant, workflow_name, workflow_version, scope, generation, revision, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch)
            SELECT inp.tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.expected_gen, inp.next_rev,
                   inp.next_node, inp.effect_scope, inp.state_json::jsonb, inp.loops_json::jsonb, NULLIF(inp.staged_json, '')::jsonb
            FROM input AS inp
            JOIN updated AS upd ON upd.ord = inp.ord
            WHERE inp.next_node <> ''
            ON CONFLICT (tenant, workflow_name, workflow_version, scope, revision) DO UPDATE
            SET generation = EXCLUDED.generation,
                node_key = EXCLUDED.node_key,
                effect_scope = EXCLUDED.effect_scope,
                state_envelope = EXCLUDED.state_envelope,
                loop_iterations = EXCLUDED.loop_iterations,
                staged_dispatch = EXCLUDED.staged_dispatch
        )
        SELECT upd.ord FROM updated AS upd
        """;

    private const string BatchFusedStepHandoffUnnestSql = """
        WITH timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        ),
        input AS (
            SELECT ord, tenant, wf_name, wf_ver, scope,
                   ('wf:' || wf_name || '@' || wf_ver::text || ':' || scope) AS alloc_scope,
                   expected_gen, expected_rev,
                   prev_work_id, prev_lease_id, prev_result_ref,
                   next_node, state_json, loops_json, next_effect_scope, staged_json,
                   next_inv_id, next_work_id, next_lease_id, next_op_key, next_fp, next_payload, next_deadline
            FROM unnest(
                $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[],
                $8::uuid[], $9::uuid[], $10::text[],
                $11::text[], $12::text[], $13::text[], $14::text[], $15::text[],
                $16::uuid[], $17::uuid[], $18::uuid[], $19::text[], $20::bytea[], $21::text[], $22::timestamptz[])
                AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
                     prev_work_id, prev_lease_id, prev_result_ref,
                     next_node, state_json, loops_json, next_effect_scope, staged_json,
                     next_inv_id, next_work_id, next_lease_id, next_op_key, next_fp, next_payload, next_deadline)
        ),
        gen_check AS MATERIALIZED (
            SELECT g.tenant, g.scope, g.generation
            FROM bifrost_allocation.generation AS g
            JOIN (SELECT DISTINCT tenant, alloc_scope FROM input) AS dg
              ON g.tenant = dg.tenant AND g.scope = dg.alloc_scope
            ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
            FOR SHARE OF g
        ),
        eligible AS MATERIALIZED (
            SELECT inp.ord
            FROM input AS inp
            CROSS JOIN timing AS t
            JOIN gen_check AS gc
              ON gc.tenant = inp.tenant AND gc.scope = inp.alloc_scope AND gc.generation = inp.expected_gen
            JOIN bifrost_allocation.intent AS pi
              ON pi.tenant = inp.tenant
             AND pi.work_id = inp.prev_work_id
             AND pi.outcome_kind IS NULL
             AND pi.lease_id = inp.prev_lease_id
             AND pi.lease_expires_at > t.now
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = inp.tenant
             AND wr.workflow_name = inp.wf_name
             AND wr.workflow_version = inp.wf_ver
             AND wr.scope = inp.scope
             AND wr.generation = inp.expected_gen
             AND wr.revision = inp.expected_rev
             AND wr.status IN ('Running', 'Waiting')
            WHERE inp.next_deadline > t.now
              AND NOT EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.intent AS ei
                  WHERE ei.tenant = inp.tenant
                    AND ei.pool = $23
                    AND ei.scope = inp.alloc_scope
                    AND ei.operation_key = inp.next_op_key)
            FOR NO KEY UPDATE OF wr, pi
        ),
        leased_next AS MATERIALIZED (
            INSERT INTO bifrost_allocation.intent (
                tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                deadline, work_id, admitted_at, lease_id, lease_expires_at, ever_leased, fast_claim, fast_lease_id)
            SELECT inp.tenant, inp.next_inv_id, inp.alloc_scope, inp.expected_gen, $23, inp.next_op_key, inp.next_fp, inp.next_payload,
                   inp.next_deadline, inp.next_work_id, t.now, inp.next_lease_id, t.now + $24, TRUE, TRUE, inp.next_lease_id
            FROM input AS inp
            JOIN eligible AS el ON el.ord = inp.ord
            CROSS JOIN timing AS t
            ON CONFLICT DO NOTHING
            RETURNING invocation_id, admitted_at
        ),
        updated_runs AS MATERIALIZED (
            UPDATE bifrost_server.workflow_run AS wr
            SET revision = inp.expected_rev + 1,
                status = 'Running',
                current_node = inp.next_node,
                state_envelope = inp.state_json::jsonb,
                loop_iterations = inp.loops_json::jsonb,
                visited_nodes = wr.visited_nodes || to_jsonb(ARRAY[inp.next_node]::text[]),
                updated_at = t.now
            FROM input AS inp
            JOIN leased_next AS ln ON ln.invocation_id = inp.next_inv_id
            CROSS JOIN timing AS t
            WHERE wr.tenant = inp.tenant
              AND wr.workflow_name = inp.wf_name
              AND wr.workflow_version = inp.wf_ver
              AND wr.scope = inp.scope
              AND wr.generation = inp.expected_gen
              AND wr.revision = inp.expected_rev
            RETURNING inp.ord
        ),
        completed_prev AS MATERIALIZED (
            UPDATE bifrost_allocation.intent AS i
            SET external_recheck_at = NULL,
                outcome_kind = 1,
                revision = i.revision + 1,
                lease_id = NULL,
                lease_expires_at = NULL,
                completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN t.now ELSE i.completed_at END,
                result_reference = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN NULLIF(inp.prev_result_ref, '') ELSE i.result_reference END,
                outcome_reason = NULL
            FROM input AS inp
            JOIN updated_runs AS ur ON ur.ord = inp.ord
            CROSS JOIN timing AS t
            WHERE i.tenant = inp.tenant
              AND i.work_id = inp.prev_work_id
              AND i.outcome_kind IS NULL
              AND i.lease_id = inp.prev_lease_id
            RETURNING inp.ord, i.tenant, i.work_id, i.revision, inp.prev_lease_id AS lid, inp.prev_result_ref AS res, i.fast_claim, i.fast_lease_id
        ),
        prev_outcomes AS (
            INSERT INTO bifrost_allocation.outcome
                (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
            SELECT cp.tenant, cp.work_id, cp.revision, 1, NULLIF(cp.res, ''), NULL, cp.lid, t.now
            FROM completed_prev AS cp
            CROSS JOIN timing AS t
            WHERE NOT (cp.fast_claim AND cp.fast_lease_id IS NOT NULL AND cp.revision = 1)
        ),
        ckpts AS (
            INSERT INTO bifrost_server.workflow_checkpoint
                (tenant, workflow_name, workflow_version, scope, generation, revision, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch)
            SELECT inp.tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.expected_gen, inp.expected_rev + 1,
                   inp.next_node, inp.next_effect_scope, inp.state_json::jsonb, inp.loops_json::jsonb, inp.staged_json::jsonb
            FROM input AS inp
            JOIN completed_prev AS cp ON cp.ord = inp.ord
            ON CONFLICT (tenant, workflow_name, workflow_version, scope, revision) DO UPDATE
            SET generation = EXCLUDED.generation,
                node_key = EXCLUDED.node_key,
                effect_scope = EXCLUDED.effect_scope,
                state_envelope = EXCLUDED.state_envelope,
                loop_iterations = EXCLUDED.loop_iterations,
                staged_dispatch = EXCLUDED.staged_dispatch
        )
        SELECT inp.ord, ln.admitted_at
        FROM input AS inp
        JOIN leased_next AS ln ON ln.invocation_id = inp.next_inv_id
        JOIN completed_prev AS cp ON cp.ord = inp.ord
        ORDER BY inp.ord
        """;

    private readonly ConcurrentDictionary<(string Tenant, string Scope), byte> ensuredGenerationScopes = new();
    private readonly ConcurrentDictionary<string, byte> knownStartedRuns = new(StringComparer.Ordinal);

    private readonly Lock jobAdmissionGate = new();
    private readonly Queue<PendingJobAdmission> jobAdmissionQueue = new();
    private bool jobAdmissionActive;
    private long jobWindowStartTicks;
    private int jobWindowCount;
    private int previousJobWindowCount;

    private readonly Lock workflowStartGate = new();
    private readonly Queue<PendingWorkflowStart> workflowStartQueue = new();
    private bool workflowStartActive;

    private readonly Lock continuationGate = new();
    private readonly Queue<PendingContinuationCas> continuationQueue = new();
    private bool continuationActive;

    private readonly Lock fusedHandoffGate = new();
    private readonly Queue<PendingFusedStepHandoff> fusedHandoffQueue = new();
    private bool fusedHandoffActive;

    private int directSessionWarmed;

    private string SharedStandaloneJobScope => $"jobs:{this.options.DefaultPool}";

    private async ValueTask EnsureScopeCachedAsync(string tenant, string scope, CancellationToken cancellationToken)
    {
        if (!this.ensuredGenerationScopes.ContainsKey((tenant, scope)))
        {
            await this.EnsureGenerationScopesAsync(tenant, [scope], cancellationToken);
            this.ensuredGenerationScopes.TryAdd((tenant, scope), 1);
        }

        if (this.directClaimSession is not null && Interlocked.Exchange(ref this.directSessionWarmed, 1) == 0)
        {
            await this.directClaimSession.WarmAsync(cancellationToken);
        }
    }

    private async Task<(IntentStatus Status, Action? DeferredDispatch)> EnqueueStandaloneJobAdmissionAsync(
        string tenant,
        string scope,
        AllocationRequest allocation,
        byte[] payloadUtf8,
        bool deferLocalWorkerDispatch,
        CancellationToken cancellationToken)
    {
        long nowTicks = Stopwatch.GetTimestamp();
        TaskCompletionSource<IntentStatus>? followerTcs = null;
        bool leader = false;
        bool sparseDirect = false;
        lock (this.jobAdmissionGate)
        {
            var elapsedWindow = this.jobWindowStartTicks == 0
                ? TimeSpan.MaxValue
                : Stopwatch.GetElapsedTime(this.jobWindowStartTicks, nowTicks);
            if (elapsedWindow > TimeSpan.FromMilliseconds(50))
            {
                this.previousJobWindowCount = 0;
                this.jobWindowStartTicks = nowTicks;
                this.jobWindowCount = 1;
            }
            else if (elapsedWindow > TimeSpan.FromMilliseconds(25))
            {
                this.previousJobWindowCount = this.jobWindowCount;
                this.jobWindowStartTicks = nowTicks;
                this.jobWindowCount = 1;
            }
            else
            {
                this.jobWindowCount++;
            }

            if ((this.previousJobWindowCount + this.jobWindowCount) <= 6 &&
                !this.jobAdmissionActive &&
                this.jobAdmissionQueue.Count == 0 &&
                this.directClaimSession is not null &&
                string.IsNullOrEmpty(allocation.FairnessKey) &&
                allocation.FirstGrantAfter is null)
            {
                sparseDirect = true;
            }
            else if (!this.jobAdmissionActive)
            {
                this.jobAdmissionActive = true;
                leader = true;
            }
            else
            {
                followerTcs = new TaskCompletionSource<IntentStatus>(TaskCreationOptions.RunContinuationsAsynchronously);
                this.jobAdmissionQueue.Enqueue(new PendingJobAdmission(tenant, scope, allocation, followerTcs));
            }
        }

        if (sparseDirect)
        {
            if (!this.ensuredGenerationScopes.ContainsKey((tenant, scope)) || Volatile.Read(ref this.directSessionWarmed) == 0)
            {
                await this.EnsureScopeCachedAsync(tenant, scope, cancellationToken);
            }

            if (this.dispatcher.TryReserveSingleDirectSlot(out var runToken))
            {
                bool handedOff = false;
                try
                {
                    var workId = Guid.CreateVersion7();
                    var leaseId = Guid.CreateVersion7();
                    byte[] fp = SHA256.HashData(payloadUtf8);
                    DateTimeOffset? admittedAt = await this.directClaimSession!.TryClaimSingleFifoAsync(
                        this.options.DefaultPool,
                        allocation,
                        fp,
                        workId,
                        leaseId,
                        this.pendingLimits,
                        this.allocationLimits.Pool,
                        this.options.StepLeaseDuration,
                        cancellationToken);
                    if (admittedAt is { } admitted)
                    {
                        var lease = new AllocationLease(
                            workId,
                            leaseId,
                            admitted + this.options.StepLeaseDuration,
                            allocation.Payload);
                        var grant = new AllocatedWorkGrant(
                            allocation.Tenant,
                            allocation.InvocationId,
                            workId,
                            admitted,
                            lease);
                        if (deferLocalWorkerDispatch)
                        {
                            var capturedToken = runToken!;
                            handedOff = true;
                            return (IntentStatus.Recorded, () =>
                            {
                                if (!this.dispatcher.TryDispatchReservedDirectGrant(capturedToken, grant))
                                {
                                    this.dispatcher.ReleaseReservedDirectSlot(capturedToken);
                                }
                            });
                        }

                        if (this.dispatcher.TryDispatchReservedDirectGrant(runToken!, grant))
                        {
                            handedOff = true;
                            return (IntentStatus.Recorded, null);
                        }
                    }
                }
                finally
                {
                    if (!handedOff)
                    {
                        this.dispatcher.ReleaseReservedDirectSlot(runToken!);
                    }
                }
            }

            var (_, sparseOutcomes) = await this.dispatcher.StartAndClaimWithOutcomesAsync([allocation], this.pendingLimits, cancellationToken);
            return (sparseOutcomes.Count > 0 ? sparseOutcomes[0] : IntentStatus.Recorded, null);
        }

        if (!leader)
        {
            var followerStatus = await followerTcs!.Task.WaitAsync(cancellationToken);
            return (followerStatus, null);
        }

        try
        {
            if (!this.ensuredGenerationScopes.ContainsKey((tenant, scope)) || Volatile.Read(ref this.directSessionWarmed) == 0)
            {
                await this.EnsureScopeCachedAsync(tenant, scope, cancellationToken);
            }

            List<PendingJobAdmission>? followers = null;
            lock (this.jobAdmissionGate)
            {
                while ((followers?.Count ?? 0) < MaxGroupCommitBatchSize - 1 &&
                       this.jobAdmissionQueue.TryDequeue(out var next))
                {
                    (followers ??= new List<PendingJobAdmission>(32)).Add(next);
                }
            }

            if ((followers?.Count ?? 0) < 15)
            {
                await Task.Yield();
                lock (this.jobAdmissionGate)
                {
                    while ((followers?.Count ?? 0) < MaxGroupCommitBatchSize - 1 &&
                           this.jobAdmissionQueue.TryDequeue(out var next))
                    {
                        (followers ??= new List<PendingJobAdmission>(32)).Add(next);
                    }
                }
            }

            if (followers is null)
            {
                var (_, singleOutcomes) = await this.dispatcher.StartAndClaimWithOutcomesAsync([allocation], this.pendingLimits, cancellationToken);
                return (singleOutcomes.Count > 0 ? singleOutcomes[0] : IntentStatus.Recorded, null);
            }
            else
            {
                var allocations = new AllocationRequest[1 + followers.Count];
                allocations[0] = allocation;
                try
                {
                    for (int i = 0; i < followers.Count; i++)
                    {
                        var entry = followers[i];
                        if (!this.ensuredGenerationScopes.ContainsKey((entry.Tenant, entry.Scope)))
                        {
                            await this.EnsureScopeCachedAsync(entry.Tenant, entry.Scope, CancellationToken.None);
                        }

                        allocations[1 + i] = entry.Allocation;
                    }

                    var (_, groupOutcomes) = await this.dispatcher.StartAndClaimWithOutcomesAsync(allocations, this.pendingLimits, CancellationToken.None);
                    for (int i = 0; i < followers.Count; i++)
                    {
                        IntentStatus status = (1 + i) < groupOutcomes.Count ? groupOutcomes[1 + i] : IntentStatus.Recorded;
                        followers[i].Tcs.TrySetResult(status);
                    }

                    return (groupOutcomes.Count > 0 ? groupOutcomes[0] : IntentStatus.Recorded, null);
                }
                catch (Exception error)
                {
                    for (int i = 0; i < followers.Count; i++)
                    {
                        followers[i].Tcs.TrySetException(error);
                    }

                    throw;
                }
            }
        }
        finally
        {
            bool moreFollowers = false;
            lock (this.jobAdmissionGate)
            {
                if (this.jobAdmissionQueue.Count > 0)
                {
                    moreFollowers = true;
                }
                else
                {
                    this.jobAdmissionActive = false;
                }
            }

            if (moreFollowers)
            {
                _ = this.DrainJobAdmissionsAsync();
            }
        }
    }

    private async Task DrainJobAdmissionsAsync()
    {
        var batch = new List<PendingJobAdmission>(MaxGroupCommitBatchSize);
        while (true)
        {
            batch.Clear();
            lock (this.jobAdmissionGate)
            {
                while (batch.Count < MaxGroupCommitBatchSize && this.jobAdmissionQueue.TryDequeue(out var next))
                {
                    batch.Add(next);
                }

                if (batch.Count == 0)
                {
                    this.jobAdmissionActive = false;
                    return;
                }
            }

            if (batch.Count < 16)
            {
                await Task.Yield();
                lock (this.jobAdmissionGate)
                {
                    while (batch.Count < MaxGroupCommitBatchSize && this.jobAdmissionQueue.TryDequeue(out var next))
                    {
                        batch.Add(next);
                    }
                }
            }

            try
            {
                for (int i = 0; i < batch.Count; i++)
                {
                    var entry = batch[i];
                    if (!this.ensuredGenerationScopes.ContainsKey((entry.Tenant, entry.Scope)))
                    {
                        await this.EnsureScopeCachedAsync(entry.Tenant, entry.Scope, CancellationToken.None);
                    }
                }

                var allocations = new AllocationRequest[batch.Count];
                for (int i = 0; i < batch.Count; i++)
                {
                    allocations[i] = batch[i].Allocation;
                }

                var (_, outcomes) = await this.dispatcher.StartAndClaimWithOutcomesAsync(allocations, this.pendingLimits, CancellationToken.None);
                for (int i = 0; i < batch.Count; i++)
                {
                    batch[i].Tcs.TrySetResult(i < outcomes.Count ? outcomes[i] : IntentStatus.Recorded);
                }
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

    private Task<ServerWorkflowSnapshot> EnqueueNewWorkflowRunCommitAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string? operationKey,
        RegisteredWorkflowBinding binding,
        SpeculativeContinuationV1 continuation,
        CancellationToken cancellationToken)
    {
        var tcs = new TaskCompletionSource<ServerWorkflowSnapshot>(TaskCreationOptions.RunContinuationsAsynchronously);
        var item = new PendingWorkflowStart(
            tenant,
            workflowName,
            workflowVersion,
            scope,
            operationKey,
            binding,
            continuation,
            tcs);
        bool leader = false;
        lock (this.workflowStartGate)
        {
            this.workflowStartQueue.Enqueue(item);
            if (!this.workflowStartActive)
            {
                this.workflowStartActive = true;
                leader = true;
            }
        }

        if (leader)
        {
            _ = this.DrainWorkflowStartCommitsAsync();
        }

        return tcs.Task.WaitAsync(cancellationToken);
    }

    private async Task DrainWorkflowStartCommitsAsync()
    {
        var batch = new List<PendingWorkflowStart>(MaxGroupCommitBatchSize);
        var deferred = new List<PendingWorkflowStart>();
        var seenKeys = new HashSet<(string, string, int, string)>();
        while (true)
        {
            batch.Clear();
            deferred.Clear();
            seenKeys.Clear();
            lock (this.workflowStartGate)
            {
                while (batch.Count < MaxGroupCommitBatchSize && this.workflowStartQueue.TryDequeue(out var next))
                {
                    var key = (next.Tenant, next.WorkflowName, next.WorkflowVersion, next.Scope);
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
                    this.workflowStartQueue.Enqueue(deferred[i]);
                }

                if (batch.Count == 0)
                {
                    this.workflowStartActive = false;
                    return;
                }
            }

            if (batch.Count < 8)
            {
                await Task.Yield();
                lock (this.workflowStartGate)
                {
                    deferred.Clear();
                    while (batch.Count < MaxGroupCommitBatchSize && this.workflowStartQueue.TryDequeue(out var next))
                    {
                        var key = (next.Tenant, next.WorkflowName, next.WorkflowVersion, next.Scope);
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
                        this.workflowStartQueue.Enqueue(deferred[i]);
                    }
                }
            }

            try
            {
                await this.FlushWorkflowStartBatchAsync(batch);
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

    private async Task FlushWorkflowStartBatchAsync(List<PendingWorkflowStart> batch)
    {
        int count = batch.Count;
        var ords = new int[count];
        var tenants = new string[count];
        var wfNames = new string[count];
        var wfVers = new int[count];
        var scopes = new string[count];
        var runIds = new Guid[count];
        var depIds = new string[count];
        var digests = new string[count];
        var statuses = new ServerWorkflowRunStatus[count];
        var statusTexts = new string[count];
        var nextNodes = new string[count];
        var stateJsons = new string[count];
        var loopsJsons = new string[count];
        var visitedJsons = new string[count];
        var opKeys = new string[count];
        var effectScopes = new string[count];
        var stagedJsons = new string[count];
        var startedTimes = new DateTimeOffset?[count];

        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
            ords[i] = i;
            tenants[i] = entry.Tenant;
            wfNames[i] = entry.WorkflowName;
            wfVers[i] = entry.WorkflowVersion;
            scopes[i] = entry.Scope;
            runIds[i] = Guid.CreateVersion7();
            depIds[i] = entry.Binding.DeploymentId;
            digests[i] = entry.Binding.GraphDigest;
            statuses[i] = DetermineStatusFromContinuation(entry.Continuation);
            statusTexts[i] = statuses[i].ToString();
            nextNodes[i] = entry.Continuation.NextNode ?? string.Empty;
            stateJsons[i] = JsonSerializer.Serialize(entry.Continuation.NextState, WireOptions);
            loopsJsons[i] = JsonSerializer.Serialize(entry.Continuation.LoopIterations, WireOptions);
            string[] visited = entry.Continuation.NextNode is not null ? [entry.Continuation.NextNode] : [];
            visitedJsons[i] = JsonSerializer.Serialize(visited, WireOptions);
            opKeys[i] = entry.OperationKey ?? string.Empty;
            effectScopes[i] = Guid.CreateVersion7().ToString("N");
            stagedJsons[i] = entry.Continuation.NextDispatch is not null
                ? JsonSerializer.Serialize(entry.Continuation.NextDispatch, WireOptions)
                : string.Empty;
        }

        await using (var connection = await this.dataSource.OpenConnectionAsync(CancellationToken.None))
        await using (var cmd = new NpgsqlCommand(BatchInsertWorkflowRunsUnnestSql, connection))
        {
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ords });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = wfNames });
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = wfVers });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = runIds });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = depIds });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = digests });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = statusTexts });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = nextNodes });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = stateJsons });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = loopsJsons });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = visitedJsons });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = opKeys });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = effectScopes });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = stagedJsons });

            await using var reader = await cmd.ExecuteReaderAsync(CancellationToken.None);
            while (await reader.ReadAsync(CancellationToken.None))
            {
                int ord = reader.GetInt32(0);
                if (!await reader.IsDBNullAsync(1, CancellationToken.None))
                {
                    startedTimes[ord] = await reader.GetFieldValueAsync<DateTimeOffset>(1, CancellationToken.None);
                }
            }
        }

        var dispatches = new List<AllocationRequest>(count);
        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
            this.knownStartedRuns.TryAdd(FormatRunWaiterKey(entry.Tenant, entry.WorkflowName, entry.WorkflowVersion, entry.Scope), 1);
            if (startedTimes[i].HasValue)
            {
                string allocatorScope = FormatWorkflowAllocatorScope(entry.WorkflowName, entry.WorkflowVersion, entry.Scope);
                this.ensuredGenerationScopes.TryAdd((entry.Tenant, allocatorScope), 1);
                if (entry.Continuation.NextDispatch is { } nextDispatch && entry.Continuation.NextNode is not null)
                {
                    dispatches.Add(this.BuildWorkflowStepAllocation(
                        entry.Tenant,
                        entry.WorkflowName,
                        entry.WorkflowVersion,
                        entry.Scope,
                        entry.Binding.DeploymentId,
                        entry.Binding.GraphDigest,
                        generation: 1,
                        expectedRunRevision: 1,
                        entry.Continuation.NextNode,
                        effectScopes[i],
                        entry.Continuation.NextState,
                        entry.Continuation.LoopIterations,
                        nextDispatch,
                        hydratePriorMemos: false));
                }
            }
        }

        if (dispatches.Count > 0)
        {
            await this.dispatcher.StartAndClaimAsync(dispatches, this.pendingLimits, CancellationToken.None);
        }

        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
            if (startedTimes[i] is { } startedAt)
            {
                if (entry.Continuation.NextDispatch is null && IsSettledForAttach(statuses[i]))
                {
                    this.PulseAttachWaiters(entry.Tenant, entry.WorkflowName, entry.WorkflowVersion, entry.Scope);
                }

                entry.Tcs.TrySetResult(new ServerWorkflowSnapshot
                {
                    RunId = runIds[i],
                    Tenant = entry.Tenant,
                    WorkflowName = entry.WorkflowName,
                    WorkflowVersion = entry.WorkflowVersion,
                    Scope = entry.Scope,
                    DeploymentId = entry.Binding.DeploymentId,
                    GraphDigest = entry.Binding.GraphDigest,
                    Generation = 1,
                    Revision = 1,
                    Status = statuses[i],
                    CurrentNode = entry.Continuation.NextNode,
                    State = entry.Continuation.NextState,
                    StartedAtUtc = startedAt,
                    UpdatedAtUtc = startedAt,
                });
            }
            else
            {
                var existing = await this.QueryWorkflowStateAsync(
                    entry.Tenant,
                    entry.WorkflowName,
                    entry.WorkflowVersion,
                    entry.Scope,
                    CancellationToken.None);
                entry.Tcs.TrySetResult(existing!);
            }
        }
    }

    private Task<FusedNextStepGrant?> EnqueueFusedStepHandoffAsync(
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        DispatchedGrantPayload currentPayload,
        string previousResultReference,
        SpeculativeContinuationV1 continuation,
        CancellationToken cancellationToken)
    {
        this.ValidateStateEnvelope(continuation.NextState);
        var tcs = new TaskCompletionSource<FusedNextStepGrant?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var item = new PendingFusedStepHandoff(
            currentGrant,
            currentLease,
            currentPayload,
            previousResultReference,
            continuation,
            tcs);
        bool leader = false;
        lock (this.fusedHandoffGate)
        {
            this.fusedHandoffQueue.Enqueue(item);
            if (!this.fusedHandoffActive)
            {
                this.fusedHandoffActive = true;
                leader = true;
            }
        }

        if (leader)
        {
            _ = this.DrainFusedStepHandoffsAsync();
        }

        return tcs.Task.WaitAsync(cancellationToken);
    }

    private async Task DrainFusedStepHandoffsAsync()
    {
        var batch = new List<PendingFusedStepHandoff>(MaxGroupCommitBatchSize);
        var deferred = new List<PendingFusedStepHandoff>();
        var seenKeys = new HashSet<(string, string, int, string)>();
        while (true)
        {
            batch.Clear();
            deferred.Clear();
            seenKeys.Clear();
            lock (this.fusedHandoffGate)
            {
                while (batch.Count < MaxGroupCommitBatchSize && this.fusedHandoffQueue.TryDequeue(out var next))
                {
                    var key = (
                        next.CurrentGrant.Tenant,
                        next.CurrentPayload.WorkflowName!,
                        next.CurrentPayload.WorkflowVersion,
                        next.CurrentPayload.WorkflowScope!);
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
                    this.fusedHandoffQueue.Enqueue(deferred[i]);
                }

                if (batch.Count == 0)
                {
                    this.fusedHandoffActive = false;
                    return;
                }
            }

            if (batch.Count < 8)
            {
                await Task.Yield();
                lock (this.fusedHandoffGate)
                {
                    deferred.Clear();
                    while (batch.Count < MaxGroupCommitBatchSize && this.fusedHandoffQueue.TryDequeue(out var next))
                    {
                        var key = (
                            next.CurrentGrant.Tenant,
                            next.CurrentPayload.WorkflowName!,
                            next.CurrentPayload.WorkflowVersion,
                            next.CurrentPayload.WorkflowScope!);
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
                        this.fusedHandoffQueue.Enqueue(deferred[i]);
                    }
                }
            }

            try
            {
                await this.FlushFusedStepHandoffBatchAsync(batch);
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

    private async Task FlushFusedStepHandoffBatchAsync(List<PendingFusedStepHandoff> batch)
    {
        int count = batch.Count;
        var ords = new int[count];
        var tenants = new string[count];
        var wfNames = new string[count];
        var wfVers = new int[count];
        var scopes = new string[count];
        var expectedGens = new long[count];
        var expectedRevs = new int[count];
        var prevWorkIds = new Guid[count];
        var prevLeaseIds = new Guid[count];
        var prevResults = new string[count];
        var nextNodes = new string[count];
        var stateJsons = new string[count];
        var loopsJsons = new string[count];
        var nextEffectScopes = new string[count];
        var stagedJsons = new string[count];
        var nextInvIds = new Guid[count];
        var nextWorkIds = new Guid[count];
        var nextLeaseIds = new Guid[count];
        var nextOpKeys = new string[count];
        var nextFps = new byte[count][];
        var nextPayloads = new string[count];
        var nextDeadlines = new DateTimeOffset[count];
        var nextPayloadObjects = new DispatchedGrantPayload[count];
        var admittedTimes = new DateTimeOffset?[count];

        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
            var staged = entry.Continuation.NextDispatch!;
            string nextNode = entry.Continuation.NextNode!;
            string deploymentId = entry.CurrentPayload.DeploymentId ?? "default";
            string graphDigest = entry.CurrentPayload.GraphDigest;
            string wfName = entry.CurrentPayload.WorkflowName!;
            int wfVer = entry.CurrentPayload.WorkflowVersion;
            string scope = entry.CurrentPayload.WorkflowScope!;
            long gen = entry.CurrentPayload.Generation;
            int expectedRev = entry.Continuation.ExpectedRunRevision;
            string nextEffectScope = Guid.CreateVersion7().ToString("N");

            var nextPayloadObj = new DispatchedGrantPayload
            {
                Kind = "workflow-step",
                DeploymentId = deploymentId,
                GraphDigest = graphDigest,
                WorkflowName = wfName,
                WorkflowVersion = wfVer,
                WorkflowScope = scope,
                Generation = gen,
                JobName = staged.JobName,
                JobVersion = staged.JobVersion,
                OperationKey = staged.OperationKey,
                RequestSchemaId = staged.RequestSchemaId,
                EffectScope = nextEffectScope,
                HydratePriorMemos = false,
                Input = ToJsonElement(staged.Request),
                ContinuationContext = new StepContinuationContextV1
                {
                    WorkflowName = wfName,
                    WorkflowVersion = wfVer,
                    Scope = scope,
                    DeploymentId = deploymentId,
                    GraphDigest = graphDigest,
                    CurrentNode = nextNode,
                    ExpectedRunRevision = expectedRev + 1,
                    CurrentState = entry.Continuation.NextState,
                    LoopIterations = entry.Continuation.LoopIterations,
                },
            };

            byte[] nextPayloadUtf8 = JsonSerializer.SerializeToUtf8Bytes(nextPayloadObj, WireOptions);
            string nextPayloadText = Encoding.UTF8.GetString(nextPayloadUtf8);
            DateTimeOffset deadline = DateTimeOffset.TryParse(staged.DeadlineUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsedDeadline)
                ? parsedDeadline
                : DateTimeOffset.UtcNow.AddHours(1);

            ords[i] = i;
            tenants[i] = entry.CurrentGrant.Tenant;
            wfNames[i] = wfName;
            wfVers[i] = wfVer;
            scopes[i] = scope;
            expectedGens[i] = gen;
            expectedRevs[i] = expectedRev;
            prevWorkIds[i] = entry.CurrentGrant.WorkId;
            prevLeaseIds[i] = entry.CurrentLease.LeaseId;
            prevResults[i] = entry.PreviousResultReference;
            nextNodes[i] = nextNode;
            stateJsons[i] = JsonSerializer.Serialize(entry.Continuation.NextState, WireOptions);
            loopsJsons[i] = JsonSerializer.Serialize(entry.Continuation.LoopIterations, WireOptions);
            nextEffectScopes[i] = nextEffectScope;
            stagedJsons[i] = JsonSerializer.Serialize(staged, WireOptions);
            nextInvIds[i] = Guid.CreateVersion7();
            nextWorkIds[i] = Guid.CreateVersion7();
            nextLeaseIds[i] = Guid.CreateVersion7();
            nextOpKeys[i] = gen > 1
                ? string.Create(CultureInfo.InvariantCulture, $"{staged.OperationKey}:g{gen}")
                : staged.OperationKey;
            nextFps[i] = SHA256.HashData(nextPayloadUtf8);
            nextPayloads[i] = nextPayloadText;
            nextDeadlines[i] = deadline;
            nextPayloadObjects[i] = nextPayloadObj;
        }

        int appliedCount = 0;
        await using (var connection = await this.dataSource.OpenConnectionAsync(CancellationToken.None))
        await using (var cmd = new NpgsqlCommand(BatchFusedStepHandoffUnnestSql, connection))
        {
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ords });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = wfNames });
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = wfVers });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
            cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = expectedGens });
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = expectedRevs });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = prevWorkIds });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = prevLeaseIds });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = prevResults });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = nextNodes });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = stateJsons });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = loopsJsons });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = nextEffectScopes });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = stagedJsons });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = nextInvIds });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = nextWorkIds });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = nextLeaseIds });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = nextOpKeys });
            cmd.Parameters.Add(new NpgsqlParameter<byte[][]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, TypedValue = nextFps });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = nextPayloads });
            cmd.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, TypedValue = nextDeadlines });
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = this.options.DefaultPool });
            cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = this.options.StepLeaseDuration });

            await using var reader = await cmd.ExecuteReaderAsync(CancellationToken.None);
            while (await reader.ReadAsync(CancellationToken.None))
            {
                int ord = reader.GetInt32(0);
                admittedTimes[ord] = await reader.GetFieldValueAsync<DateTimeOffset>(1, CancellationToken.None);
                appliedCount++;
            }
        }

        if (appliedCount > 0)
        {
            this.dispatcher.RecordFusedCompletions(appliedCount);
        }

        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
            if (admittedTimes[i] is { } admittedAt)
            {
                var nextLease = new AllocationLease(
                    nextWorkIds[i],
                    nextLeaseIds[i],
                    admittedAt + this.options.StepLeaseDuration,
                    nextPayloads[i]);
                var nextGrant = new AllocatedWorkGrant(
                    tenants[i],
                    nextInvIds[i],
                    nextWorkIds[i],
                    admittedAt,
                    nextLease);
                entry.Tcs.TrySetResult(new FusedNextStepGrant(nextGrant, nextLease, nextPayloadObjects[i]));
            }
            else
            {
                entry.Tcs.TrySetResult(null);
            }
        }
    }

    private Task<bool> EnqueueContinuationCasCommitAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string deploymentId,
        string graphDigest,
        long expectedGeneration,
        int expectedRevision,
        SpeculativeContinuationV1 continuation,
        Guid? requiredWorkId,
        Guid? requiredLeaseId,
        CancellationToken cancellationToken)
    {
        this.ValidateStateEnvelope(continuation.NextState);
        var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var item = new PendingContinuationCas(
            tenant,
            workflowName,
            workflowVersion,
            scope,
            deploymentId,
            graphDigest,
            expectedGeneration,
            expectedRevision,
            continuation,
            requiredWorkId,
            requiredLeaseId,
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
                    var key = (next.Tenant, next.WorkflowName, next.WorkflowVersion, next.Scope);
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
                        var key = (next.Tenant, next.WorkflowName, next.WorkflowVersion, next.Scope);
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
        var nextStatuses = new ServerWorkflowRunStatus[count];
        var statusTexts = new string[count];
        var nextNodes = new string[count];
        var stateJsons = new string[count];
        var loopsJsons = new string[count];
        var nextEffectScopes = new string[count];
        var stagedJsons = new string[count];
        var reqWorkIds = new Guid?[count];
        var reqLeaseIds = new Guid?[count];
        var applied = new bool[count];

        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
            ords[i] = i;
            tenants[i] = entry.Tenant;
            wfNames[i] = entry.WorkflowName;
            wfVers[i] = entry.WorkflowVersion;
            scopes[i] = entry.Scope;
            expectedGens[i] = entry.ExpectedGeneration;
            expectedRevs[i] = entry.ExpectedRevision;
            nextRevs[i] = entry.ExpectedRevision + 1;
            nextStatuses[i] = DetermineStatusFromContinuation(entry.Continuation);
            statusTexts[i] = nextStatuses[i].ToString();
            nextNodes[i] = entry.Continuation.NextNode ?? string.Empty;
            stateJsons[i] = JsonSerializer.Serialize(entry.Continuation.NextState, WireOptions);
            loopsJsons[i] = JsonSerializer.Serialize(entry.Continuation.LoopIterations, WireOptions);
            nextEffectScopes[i] = Guid.CreateVersion7().ToString("N");
            stagedJsons[i] = entry.Continuation.NextDispatch is not null
                ? JsonSerializer.Serialize(entry.Continuation.NextDispatch, WireOptions)
                : string.Empty;
            reqWorkIds[i] = entry.RequiredWorkId;
            reqLeaseIds[i] = entry.RequiredLeaseId;
        }

        await using (var connection = await this.dataSource.OpenConnectionAsync(CancellationToken.None))
        await using (var cmd = new NpgsqlCommand(BatchUpdateContinuationsUnnestSql, connection))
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
            cmd.Parameters.Add(new NpgsqlParameter<Guid?[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = reqWorkIds });
            cmd.Parameters.Add(new NpgsqlParameter<Guid?[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = reqLeaseIds });

            await using var reader = await cmd.ExecuteReaderAsync(CancellationToken.None);
            while (await reader.ReadAsync(CancellationToken.None))
            {
                applied[reader.GetInt32(0)] = true;
            }
        }

        var dispatches = new List<AllocationRequest>(count);
        for (int i = 0; i < count; i++)
        {
            if (!applied[i])
            {
                continue;
            }

            var entry = batch[i];
            if (entry.Continuation.NextDispatch is { } nextDispatch && entry.Continuation.NextNode is not null)
            {
                dispatches.Add(this.BuildWorkflowStepAllocation(
                    entry.Tenant,
                    entry.WorkflowName,
                    entry.WorkflowVersion,
                    entry.Scope,
                    entry.DeploymentId,
                    entry.GraphDigest,
                    entry.ExpectedGeneration,
                    entry.ExpectedRevision + 1,
                    entry.Continuation.NextNode,
                    nextEffectScopes[i],
                    entry.Continuation.NextState,
                    entry.Continuation.LoopIterations,
                    nextDispatch,
                    hydratePriorMemos: false));
            }
        }

        if (dispatches.Count > 0)
        {
            await this.dispatcher.StartAndClaimAsync(dispatches, this.pendingLimits, CancellationToken.None);
        }

        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
            if (applied[i] && entry.Continuation.NextDispatch is null)
            {
                if (IsSettledForAttach(nextStatuses[i]))
                {
                    this.PulseAttachWaiters(entry.Tenant, entry.WorkflowName, entry.WorkflowVersion, entry.Scope);
                }
                else if (nextStatuses[i] == ServerWorkflowRunStatus.Waiting)
                {
                    _ = await this.DrainBufferedSignalsAsync(
                        entry.Tenant,
                        entry.WorkflowName,
                        entry.WorkflowVersion,
                        entry.Scope,
                        CancellationToken.None);
                }
            }

            entry.Tcs.TrySetResult(applied[i]);
        }
    }

    private AllocationRequest BuildWorkflowStepAllocation(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string deploymentId,
        string graphDigest,
        long generation,
        int expectedRunRevision,
        string currentNode,
        string effectScope,
        StateEnvelopeV1 currentState,
        IReadOnlyDictionary<string, int> loopIterations,
        StagedDispatchIntentV1 staged,
        bool hydratePriorMemos)
    {
        Guid invocationId = Guid.CreateVersion7();
        DateTimeOffset deadline = DateTimeOffset.TryParse(staged.DeadlineUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsedDeadline)
            ? parsedDeadline
            : DateTimeOffset.UtcNow.AddHours(1);

        var grantPayload = new DispatchedGrantPayload
        {
            Kind = "workflow-step",
            DeploymentId = deploymentId,
            GraphDigest = graphDigest,
            WorkflowName = workflowName,
            WorkflowVersion = workflowVersion,
            WorkflowScope = scope,
            Generation = generation,
            JobName = staged.JobName,
            JobVersion = staged.JobVersion,
            OperationKey = staged.OperationKey,
            RequestSchemaId = staged.RequestSchemaId,
            EffectScope = effectScope,
            HydratePriorMemos = hydratePriorMemos,
            Input = ToJsonElement(staged.Request),
            ContinuationContext = new StepContinuationContextV1
            {
                WorkflowName = workflowName,
                WorkflowVersion = workflowVersion,
                Scope = scope,
                DeploymentId = deploymentId,
                GraphDigest = graphDigest,
                CurrentNode = currentNode,
                ExpectedRunRevision = expectedRunRevision,
                CurrentState = currentState,
                LoopIterations = loopIterations,
            },
        };

        string allocatorOperationKey = generation > 1
            ? string.Create(CultureInfo.InvariantCulture, $"{staged.OperationKey}:g{generation}")
            : staged.OperationKey;
        string allocatorScope = FormatWorkflowAllocatorScope(workflowName, workflowVersion, scope);

        return new AllocationRequest(
            Tenant: tenant,
            Scope: allocatorScope,
            Generation: generation,
            InvocationId: invocationId,
            Pool: this.options.DefaultPool,
            OperationKey: allocatorOperationKey,
            Payload: JsonSerializer.Serialize(grantPayload, WireOptions),
            Deadline: deadline)
        {
            FairnessKey = staged.FairnessKey,
        };
    }

    private sealed record PendingJobAdmission(
        string Tenant,
        string Scope,
        AllocationRequest Allocation,
        TaskCompletionSource<IntentStatus> Tcs);

    private sealed record PendingWorkflowStart(
        string Tenant,
        string WorkflowName,
        int WorkflowVersion,
        string Scope,
        string? OperationKey,
        RegisteredWorkflowBinding Binding,
        SpeculativeContinuationV1 Continuation,
        TaskCompletionSource<ServerWorkflowSnapshot> Tcs);

    private sealed record PendingFusedStepHandoff(
        AllocatedWorkGrant CurrentGrant,
        AllocationLease CurrentLease,
        DispatchedGrantPayload CurrentPayload,
        string PreviousResultReference,
        SpeculativeContinuationV1 Continuation,
        TaskCompletionSource<FusedNextStepGrant?> Tcs);

    private sealed record FusedNextStepGrant(
        AllocatedWorkGrant NextGrant,
        AllocationLease NextLease,
        DispatchedGrantPayload NextPayload);

    private sealed record PendingContinuationCas(
        string Tenant,
        string WorkflowName,
        int WorkflowVersion,
        string Scope,
        string DeploymentId,
        string GraphDigest,
        long ExpectedGeneration,
        int ExpectedRevision,
        SpeculativeContinuationV1 Continuation,
        Guid? RequiredWorkId,
        Guid? RequiredLeaseId,
        TaskCompletionSource<bool> Tcs);
}

internal sealed class ServerDirectClaimSession : IAsyncDisposable
{
    private const string TryClaimSingleFifoSql = """
        WITH pool_ok AS MATERIALIZED (
            SELECT p.pool
            FROM bifrost_allocation.pool AS p
            WHERE p.pool = $1::text
              AND p.workflow_capacity = $9::integer
              AND p.workflow_tenant_capacity = $10::integer
              AND COALESCE(p.virtual_policy, '') = 'fifo:1'
              AND p.relaxed_version = 0
              AND coalesce(p.fairness_pending, 0) = 0
              AND coalesce(p.fairness_concurrency, 0) = 0
              AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $1::text)
              AND (SELECT count(*)::int FROM (SELECT 1 FROM bifrost_allocation.open_work AS oi WHERE oi.pool = $1::text LIMIT $11::integer) AS po) < $11::integer
            FOR NO KEY UPDATE OF p
        ),
        gen_ok AS MATERIALIZED (
            SELECT g.generation
            FROM bifrost_allocation.generation AS g
            WHERE g.tenant = $2::text AND g.scope = $3::text AND g.generation = $4::bigint
            FOR SHARE OF g
        ),
        timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        )
        INSERT INTO bifrost_allocation.intent (
            tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
            deadline, work_id, admitted_at, lease_id, lease_expires_at, ever_leased, fast_claim, fast_lease_id)
        SELECT $2::text, $5::uuid, $3::text, $4::bigint, $1::text, $6::text, $7::bytea, $8::text,
               $12::timestamptz, $13::uuid, t.now, $14::uuid, t.now + $15::interval, TRUE, TRUE, $14::uuid
        FROM pool_ok
        CROSS JOIN gen_ok
        CROSS JOIN timing AS t
        WHERE t.now < $12::timestamptz
        ON CONFLICT DO NOTHING
        RETURNING admitted_at
        """;

    private const string CompleteSingleFifoSucceededSql = """
        /* complete_workflow_batch */
        WITH timing AS (SELECT clock_timestamp() AS now),
        upd AS MATERIALIZED (
            UPDATE bifrost_allocation.intent AS i
            SET external_recheck_at = NULL,
                outcome_kind = 1,
                revision = i.revision + 1,
                lease_id = NULL,
                lease_expires_at = NULL,
                completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN timing.now ELSE i.completed_at END,
                result_reference = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN NULLIF($4::text, '') ELSE i.result_reference END,
                outcome_reason = NULL
            FROM timing
            WHERE i.tenant = $1::text
              AND i.work_id = $2::uuid
              AND i.lease_id = $3::uuid
              AND i.outcome_kind IS NULL
              AND i.lease_expires_at > timing.now
              AND EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = i.tenant
                    AND g.scope = i.scope
                    AND g.generation = i.generation)
            RETURNING i.tenant, i.work_id, i.revision, i.fast_claim, i.fast_lease_id, timing.now
        ),
        written AS (
            INSERT INTO bifrost_allocation.outcome
                (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
            SELECT tenant, work_id, revision, 1, NULLIF($4::text, ''), NULL, $3::uuid, now
            FROM upd
            WHERE NOT (fast_claim AND fast_lease_id IS NOT NULL AND revision = 1)
        )
        SELECT count(*)::int FROM upd
        """;

    private readonly NpgsqlDataSource dataSource;
    private readonly ClaimLane[] claimLanes;
    private readonly CompleteLane[] completeLanes;
    private int claimCursor;
    private int completeCursor;

    public ServerDirectClaimSession(NpgsqlDataSource dataSource)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        this.dataSource = dataSource;
        int maxPoolSize = ResolveMaxPoolSize(dataSource);
        int retainedLanes = maxPoolSize < 16 ? 0 : Math.Clamp((maxPoolSize - 8) / 4, 1, 4);
        this.claimLanes = new ClaimLane[retainedLanes];
        this.completeLanes = new CompleteLane[retainedLanes];
        for (int i = 0; i < retainedLanes; i++)
        {
            this.claimLanes[i] = new ClaimLane(dataSource);
            this.completeLanes[i] = new CompleteLane(dataSource);
        }
    }

    public int RetainedLaneCount => this.claimLanes.Length;

    public async Task WarmAsync(CancellationToken cancellationToken)
    {
        for (int i = 0; i < this.claimLanes.Length; i++)
        {
            await this.claimLanes[i].WarmAsync(cancellationToken);
            await this.completeLanes[i].WarmAsync(cancellationToken);
        }
    }

    public ValueTask<DateTimeOffset?> TryClaimSingleFifoAsync(
        string pool,
        AllocationRequest request,
        byte[] fingerprint,
        Guid workId,
        Guid leaseId,
        WorkflowPendingLimits pendingLimits,
        int poolCap,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken)
    {
        int laneCount = this.claimLanes.Length;
        if (laneCount == 0)
        {
            return this.ExecuteEphemeralClaimAsync(
                pool,
                request,
                fingerprint,
                workId,
                leaseId,
                pendingLimits,
                poolCap,
                leaseDuration,
                cancellationToken);
        }

        uint start = (uint)Interlocked.Increment(ref this.claimCursor);
        for (uint offset = 0; offset < (uint)laneCount; offset++)
        {
            var lane = this.claimLanes[(int)((start + offset) % (uint)laneCount)];
            if (lane.TryEnter())
            {
                return lane.ExecuteEnteredAsync(
                    pool,
                    request,
                    fingerprint,
                    workId,
                    leaseId,
                    pendingLimits,
                    poolCap,
                    leaseDuration,
                    cancellationToken);
            }
        }

        return this.claimLanes[(int)(start % (uint)laneCount)].ExecuteQueuedAsync(
            pool,
            request,
            fingerprint,
            workId,
            leaseId,
            pendingLimits,
            poolCap,
            leaseDuration,
            cancellationToken);
    }

    public ValueTask<bool> TryCompleteSingleSucceededAsync(
        string tenant,
        Guid workId,
        Guid leaseId,
        string resultReference,
        CancellationToken cancellationToken)
    {
        int laneCount = this.completeLanes.Length;
        if (laneCount == 0)
        {
            return this.ExecuteEphemeralCompleteAsync(tenant, workId, leaseId, resultReference, cancellationToken);
        }

        uint start = (uint)Interlocked.Increment(ref this.completeCursor);
        for (uint offset = 0; offset < (uint)laneCount; offset++)
        {
            var lane = this.completeLanes[(int)((start + offset) % (uint)laneCount)];
            if (lane.TryEnter())
            {
                return lane.ExecuteEnteredAsync(tenant, workId, leaseId, resultReference, cancellationToken);
            }
        }

        return this.completeLanes[(int)(start % (uint)laneCount)].ExecuteQueuedAsync(
            tenant,
            workId,
            leaseId,
            resultReference,
            cancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        for (int i = 0; i < this.claimLanes.Length; i++)
        {
            await this.claimLanes[i].DisposeAsync();
            await this.completeLanes[i].DisposeAsync();
        }
    }

    private static int ResolveMaxPoolSize(NpgsqlDataSource source)
    {
        try
        {
            var builder = new NpgsqlConnectionStringBuilder(source.ConnectionString);
            return builder.Pooling ? builder.MaxPoolSize : 0;
        }
        catch (ArgumentException)
        {
            return 100;
        }
    }

    private async ValueTask<DateTimeOffset?> ExecuteEphemeralClaimAsync(
        string pool,
        AllocationRequest request,
        byte[] fingerprint,
        Guid workId,
        Guid leaseId,
        WorkflowPendingLimits pendingLimits,
        int poolCap,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken)
    {
        try
        {
            await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
            await using var cmd = new NpgsqlCommand(TryClaimSingleFifoSql, conn);
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = request.Tenant });
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = request.Scope });
            cmd.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint, TypedValue = request.Generation });
            cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = request.InvocationId });
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = request.OperationKey });
            cmd.Parameters.Add(new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlDbType.Bytea, TypedValue = fingerprint });
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = request.Payload });
            cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = pendingLimits.Pool });
            cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = pendingLimits.PerTenant });
            cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = poolCap });
            cmd.Parameters.Add(new NpgsqlParameter<DateTime> { NpgsqlDbType = NpgsqlDbType.TimestampTz, TypedValue = DateTime.SpecifyKind(request.Deadline.UtcDateTime, DateTimeKind.Utc) });
            cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = workId });
            cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = leaseId });
            cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = leaseDuration });

            object? scalar = await cmd.ExecuteScalarAsync(cancellationToken);
            return scalar switch
            {
                DateTimeOffset dto => dto,
                DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
                _ => null,
            };
        }
        catch (NpgsqlException)
        {
            return null;
        }
    }

    private async ValueTask<bool> ExecuteEphemeralCompleteAsync(
        string tenant,
        Guid workId,
        Guid leaseId,
        string resultReference,
        CancellationToken cancellationToken)
    {
        try
        {
            await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
            await using var cmd = new NpgsqlCommand(CompleteSingleFifoSucceededSql, conn);
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = tenant });
            cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = workId });
            cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = leaseId });
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = resultReference });
            object? scalar = await cmd.ExecuteScalarAsync(cancellationToken);
            return scalar is int applied && applied == 1;
        }
        catch (NpgsqlException)
        {
            return false;
        }
    }

    private sealed class ClaimLane(NpgsqlDataSource laneDataSource) : IAsyncDisposable
    {
        private readonly SemaphoreSlim gate = new(1, 1);
        private NpgsqlConnection? connection;
        private NpgsqlCommand? command;
        private NpgsqlParameter<string>? poolParam;
        private NpgsqlParameter<string>? tenantParam;
        private NpgsqlParameter<string>? scopeParam;
        private NpgsqlParameter<long>? genParam;
        private NpgsqlParameter<Guid>? invParam;
        private NpgsqlParameter<string>? opKeyParam;
        private NpgsqlParameter<byte[]>? fpParam;
        private NpgsqlParameter<string>? payloadParam;
        private NpgsqlParameter<int>? wfCapParam;
        private NpgsqlParameter<int>? wfTenantCapParam;
        private NpgsqlParameter<int>? poolCapParam;
        private NpgsqlParameter<DateTime>? deadlineParam;
        private NpgsqlParameter<Guid>? workIdParam;
        private NpgsqlParameter<Guid>? leaseIdParam;
        private NpgsqlParameter<TimeSpan>? leaseDurParam;

        public bool TryEnter() => this.gate.Wait(0);

        public async Task WarmAsync(CancellationToken cancellationToken)
        {
            await this.gate.WaitAsync(cancellationToken);
            try
            {
                if (this.connection is null || this.connection.State != ConnectionState.Open || this.command is null)
                {
                    await this.ResetAsync(cancellationToken);
                }
            }
            finally
            {
                this.gate.Release();
            }
        }

        public async ValueTask<DateTimeOffset?> ExecuteQueuedAsync(
            string pool,
            AllocationRequest request,
            byte[] fingerprint,
            Guid workId,
            Guid leaseId,
            WorkflowPendingLimits pendingLimits,
            int poolCap,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken)
        {
            await this.gate.WaitAsync(cancellationToken);
            return await this.ExecuteEnteredAsync(
                pool,
                request,
                fingerprint,
                workId,
                leaseId,
                pendingLimits,
                poolCap,
                leaseDuration,
                cancellationToken);
        }

        public async ValueTask<DateTimeOffset?> ExecuteEnteredAsync(
            string pool,
            AllocationRequest request,
            byte[] fingerprint,
            Guid workId,
            Guid leaseId,
            WorkflowPendingLimits pendingLimits,
            int poolCap,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken)
        {
            try
            {
                if (this.connection is null || this.connection.State != ConnectionState.Open || this.command is null)
                {
                    await this.ResetAsync(cancellationToken);
                }

                this.poolParam!.TypedValue = pool;
                this.tenantParam!.TypedValue = request.Tenant;
                this.scopeParam!.TypedValue = request.Scope;
                this.genParam!.TypedValue = request.Generation;
                this.invParam!.TypedValue = request.InvocationId;
                this.opKeyParam!.TypedValue = request.OperationKey;
                this.fpParam!.TypedValue = fingerprint;
                this.payloadParam!.TypedValue = request.Payload;
                this.wfCapParam!.TypedValue = pendingLimits.Pool;
                this.wfTenantCapParam!.TypedValue = pendingLimits.PerTenant;
                this.poolCapParam!.TypedValue = poolCap;
                this.deadlineParam!.TypedValue = DateTime.SpecifyKind(request.Deadline.UtcDateTime, DateTimeKind.Utc);
                this.workIdParam!.TypedValue = workId;
                this.leaseIdParam!.TypedValue = leaseId;
                this.leaseDurParam!.TypedValue = leaseDuration;

                object? scalar = await this.command!.ExecuteScalarAsync(cancellationToken);
                return scalar switch
                {
                    DateTimeOffset dto => dto,
                    DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
                    _ => null,
                };
            }
            catch (NpgsqlException)
            {
                await this.CloseQuietlyAsync();
                return null;
            }
            finally
            {
                this.gate.Release();
            }
        }

        public async ValueTask DisposeAsync()
        {
            await this.gate.WaitAsync();
            try
            {
                await this.CloseQuietlyAsync();
            }
            finally
            {
                this.gate.Release();
                this.gate.Dispose();
            }
        }

        private async Task ResetAsync(CancellationToken cancellationToken)
        {
            await this.CloseQuietlyAsync();
            var conn = await laneDataSource.OpenConnectionAsync(cancellationToken);
            var cmd = new NpgsqlCommand(TryClaimSingleFifoSql, conn);
            this.poolParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
            this.tenantParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
            this.scopeParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
            this.genParam = new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint, TypedValue = 1L };
            this.invParam = new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = Guid.Empty };
            this.opKeyParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
            this.fpParam = new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlDbType.Bytea, TypedValue = [] };
            this.payloadParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
            this.wfCapParam = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
            this.wfTenantCapParam = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
            this.poolCapParam = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
            this.deadlineParam = new NpgsqlParameter<DateTime> { NpgsqlDbType = NpgsqlDbType.TimestampTz, TypedValue = DateTime.UtcNow };
            this.workIdParam = new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = Guid.Empty };
            this.leaseIdParam = new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = Guid.Empty };
            this.leaseDurParam = new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = TimeSpan.FromMinutes(1) };

            cmd.Parameters.Add(this.poolParam);
            cmd.Parameters.Add(this.tenantParam);
            cmd.Parameters.Add(this.scopeParam);
            cmd.Parameters.Add(this.genParam);
            cmd.Parameters.Add(this.invParam);
            cmd.Parameters.Add(this.opKeyParam);
            cmd.Parameters.Add(this.fpParam);
            cmd.Parameters.Add(this.payloadParam);
            cmd.Parameters.Add(this.wfCapParam);
            cmd.Parameters.Add(this.wfTenantCapParam);
            cmd.Parameters.Add(this.poolCapParam);
            cmd.Parameters.Add(this.deadlineParam);
            cmd.Parameters.Add(this.workIdParam);
            cmd.Parameters.Add(this.leaseIdParam);
            cmd.Parameters.Add(this.leaseDurParam);

            try
            {
                await cmd.PrepareAsync(cancellationToken);
            }
            catch
            {
                await cmd.DisposeAsync();
                await conn.DisposeAsync();
                throw;
            }

            this.connection = conn;
            this.command = cmd;
        }

        private async Task CloseQuietlyAsync()
        {
            if (this.command is { } cmd)
            {
                this.command = null;
                await cmd.DisposeAsync();
            }

            if (this.connection is { } conn)
            {
                this.connection = null;
                await conn.DisposeAsync();
            }
        }
    }

    private sealed class CompleteLane(NpgsqlDataSource laneDataSource) : IAsyncDisposable
    {
        private readonly SemaphoreSlim gate = new(1, 1);
        private NpgsqlConnection? connection;
        private NpgsqlCommand? command;
        private NpgsqlParameter<string>? tenantParam;
        private NpgsqlParameter<Guid>? workIdParam;
        private NpgsqlParameter<Guid>? leaseIdParam;
        private NpgsqlParameter<string>? resultParam;

        public bool TryEnter() => this.gate.Wait(0);

        public async Task WarmAsync(CancellationToken cancellationToken)
        {
            await this.gate.WaitAsync(cancellationToken);
            try
            {
                if (this.connection is null || this.connection.State != ConnectionState.Open || this.command is null)
                {
                    await this.ResetAsync(cancellationToken);
                }
            }
            finally
            {
                this.gate.Release();
            }
        }

        public async ValueTask<bool> ExecuteQueuedAsync(
            string tenant,
            Guid workId,
            Guid leaseId,
            string resultReference,
            CancellationToken cancellationToken)
        {
            await this.gate.WaitAsync(cancellationToken);
            return await this.ExecuteEnteredAsync(tenant, workId, leaseId, resultReference, cancellationToken);
        }

        public async ValueTask<bool> ExecuteEnteredAsync(
            string tenant,
            Guid workId,
            Guid leaseId,
            string resultReference,
            CancellationToken cancellationToken)
        {
            try
            {
                if (this.connection is null || this.connection.State != ConnectionState.Open || this.command is null)
                {
                    await this.ResetAsync(cancellationToken);
                }

                this.tenantParam!.TypedValue = tenant;
                this.workIdParam!.TypedValue = workId;
                this.leaseIdParam!.TypedValue = leaseId;
                this.resultParam!.TypedValue = resultReference;

                object? scalar = await this.command!.ExecuteScalarAsync(cancellationToken);
                return scalar is int applied && applied == 1;
            }
            catch (NpgsqlException)
            {
                await this.CloseQuietlyAsync();
                return false;
            }
            finally
            {
                this.gate.Release();
            }
        }

        public async ValueTask DisposeAsync()
        {
            await this.gate.WaitAsync();
            try
            {
                await this.CloseQuietlyAsync();
            }
            finally
            {
                this.gate.Release();
                this.gate.Dispose();
            }
        }

        private async Task ResetAsync(CancellationToken cancellationToken)
        {
            await this.CloseQuietlyAsync();
            var conn = await laneDataSource.OpenConnectionAsync(cancellationToken);
            var cmd = new NpgsqlCommand(CompleteSingleFifoSucceededSql, conn);
            this.tenantParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
            this.workIdParam = new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = Guid.Empty };
            this.leaseIdParam = new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = Guid.Empty };
            this.resultParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
            cmd.Parameters.Add(this.tenantParam);
            cmd.Parameters.Add(this.workIdParam);
            cmd.Parameters.Add(this.leaseIdParam);
            cmd.Parameters.Add(this.resultParam);
            try
            {
                await cmd.PrepareAsync(cancellationToken);
            }
            catch
            {
                await cmd.DisposeAsync();
                await conn.DisposeAsync();
                throw;
            }

            this.connection = conn;
            this.command = cmd;
        }

        private async Task CloseQuietlyAsync()
        {
            if (this.command is { } cmd)
            {
                this.command = null;
                await cmd.DisposeAsync();
            }

            if (this.connection is { } conn)
            {
                this.connection = null;
                await conn.DisposeAsync();
            }
        }
    }
}
