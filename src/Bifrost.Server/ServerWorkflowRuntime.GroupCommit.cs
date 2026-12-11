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

    private const string BatchStartAndLeaseWorkflowRunsUnnestSql = """
        WITH timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        ),
        input AS (
            SELECT ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                   next_node, state_json, loops_json, visited_json, op_key, effect_scope, staged_json,
                   can_direct, step1_inv_id, step1_work_id, step1_lease_id, step1_op_key, step1_fp, step1_payload, step1_deadline
            FROM unnest(
                $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::uuid[],
                $7::text[], $8::text[], $9::text[], $10::text[], $11::text[], $12::text[],
                $13::text[], $14::text[], $15::text[], $16::text[],
                $17::bool[], $18::uuid[], $19::uuid[], $20::uuid[], $21::text[], $22::bytea[], $23::text[], $24::timestamptz[])
                AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                     next_node, state_json, loops_json, visited_json, op_key, effect_scope, staged_json,
                     can_direct, step1_inv_id, step1_work_id, step1_lease_id, step1_op_key, step1_fp, step1_payload, step1_deadline)
        ),
        gen AS (
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            SELECT d.tenant, d.alloc_scope, 1
            FROM (SELECT DISTINCT tenant, alloc_scope FROM input) AS d
            ORDER BY d.tenant COLLATE "C", d.alloc_scope COLLATE "C"
            ON CONFLICT (tenant, scope) DO NOTHING
        ),
        pool_ok AS MATERIALIZED (
            SELECT p.pool,
                   least($31::integer, greatest(0, $28::integer - (p.active_count + (
                       SELECT count(*)::int FROM (
                           SELECT 1 FROM bifrost_allocation.open_work AS oi
                           WHERE oi.pool = $25::text
                           LIMIT $28::integer
                       ) AS po
                   )))) AS room
            FROM bifrost_allocation.pool AS p
            WHERE $31::integer > 0
              AND p.pool = $25::text
              AND p.workflow_capacity = $26::integer
              AND p.workflow_tenant_capacity = $27::integer
              AND COALESCE(p.virtual_policy, '') = 'fifo:1'
              AND p.relaxed_version = 0
              AND coalesce(p.fairness_pending, 0) = 0
              AND coalesce(p.fairness_concurrency, 0) = 0
              AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $25::text)
            FOR NO KEY UPDATE OF p
        ),
        inserted AS MATERIALIZED (
            INSERT INTO bifrost_server.workflow_run (
                tenant, workflow_name, workflow_version, scope, run_id,
                deployment_id, graph_digest, generation, revision, status, current_node,
                state_envelope, loop_iterations, visited_nodes, operation_key,
                current_effect_scope, staged_dispatch, active_work_id, checkpoints,
                started_at, updated_at
            )
            SELECT inp.tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.run_id,
                   inp.dep_id, inp.digest, 1, 1, inp.status, NULLIF(inp.next_node, ''),
                   inp.state_json::jsonb, inp.loops_json::jsonb, inp.visited_json::jsonb, NULLIF(inp.op_key, ''),
                   CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                   NULLIF(inp.staged_json, '')::jsonb,
                   CASE WHEN inp.can_direct THEN inp.step1_work_id END,
                   CASE
                       WHEN inp.next_node = '' THEN '[]'::jsonb
                       ELSE jsonb_build_array(jsonb_build_object(
                           'r', 1,
                           'g', 1,
                           'n', inp.next_node,
                           'e', inp.effect_scope,
                           's', inp.state_json::jsonb,
                           'l', inp.loops_json::jsonb,
                           'd', NULLIF(inp.staged_json, '')::jsonb,
                           't', t.now))
                   END,
                   t.now, t.now
            FROM input AS inp
            CROSS JOIN timing AS t
            ORDER BY inp.tenant COLLATE "C", inp.wf_name COLLATE "C", inp.wf_ver, inp.scope COLLATE "C"
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
            RETURNING tenant, workflow_name, workflow_version, scope, started_at
        ),
        direct_candidates AS (
            SELECT inp.ord, inp.tenant, inp.scope, inp.step1_inv_id, inp.step1_work_id, inp.step1_lease_id,
                   inp.step1_op_key, inp.step1_fp, inp.step1_payload, inp.step1_deadline,
                   row_number() OVER (ORDER BY inp.ord) AS pool_rank,
                   row_number() OVER (PARTITION BY inp.tenant ORDER BY inp.ord) AS tenant_rank
            FROM input AS inp
            JOIN inserted AS ins
              ON ins.tenant = inp.tenant
             AND ins.workflow_name = inp.wf_name
             AND ins.workflow_version = inp.wf_ver
             AND ins.scope = inp.scope
            WHERE inp.can_direct
        ),
        tenant_open AS MATERIALIZED (
            SELECT dt.tenant,
                   CASE WHEN $29::integer >= $28::integer THEN 0 ELSE (
                       coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta WHERE pta.pool = $25::text AND pta.tenant = dt.tenant), 0)
                       + (SELECT count(*)::int FROM (
                           SELECT 1 FROM bifrost_allocation.open_work AS ti
                           WHERE ti.pool = $25::text AND ti.tenant = dt.tenant
                             AND (ti.supervisor_retry_at IS NULL OR ti.supervisor_retry_at <= clock_timestamp())
                           LIMIT $29::integer) AS trows)
                   ) END AS open_cnt
            FROM (SELECT DISTINCT tenant FROM direct_candidates) AS dt
        ),
        leased_step1 AS MATERIALIZED (
            INSERT INTO bifrost_allocation.intent (
                tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                deadline, work_id, admitted_at, lease_id, lease_expires_at, ever_leased, fast_claim, fast_lease_id)
            SELECT dc.tenant, dc.step1_inv_id, dc.scope, 1, $25::text, dc.step1_op_key, dc.step1_fp, dc.step1_payload,
                   dc.step1_deadline, dc.step1_work_id, t.now, dc.step1_lease_id, t.now + $30::interval, TRUE, TRUE, dc.step1_lease_id
            FROM direct_candidates AS dc
            CROSS JOIN pool_ok AS pok
            CROSS JOIN timing AS t
            JOIN tenant_open AS to_cnt ON to_cnt.tenant = dc.tenant
            WHERE dc.pool_rank <= pok.room
              AND (to_cnt.open_cnt + dc.tenant_rank) <= $29::integer
            ORDER BY dc.tenant COLLATE "C", dc.step1_inv_id
            ON CONFLICT DO NOTHING
            RETURNING invocation_id, admitted_at
        )
        SELECT inp.ord, ins.started_at, ls.admitted_at
        FROM input AS inp
        LEFT JOIN inserted AS ins
          ON ins.tenant = inp.tenant
         AND ins.workflow_name = inp.wf_name
         AND ins.workflow_version = inp.wf_ver
         AND ins.scope = inp.scope
        LEFT JOIN leased_step1 AS ls
          ON ls.invocation_id = inp.step1_inv_id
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
                current_effect_scope = CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                staged_dispatch = NULLIF(inp.staged_json, '')::jsonb,
                active_work_id = CASE WHEN inp.next_node = '' THEN NULL ELSE wr.active_work_id END,
                checkpoints = CASE
                    WHEN inp.next_node = '' THEN wr.checkpoints
                    ELSE wr.checkpoints || jsonb_build_array(jsonb_build_object(
                        'r', inp.next_rev,
                        'g', inp.expected_gen,
                        'n', inp.next_node,
                        'e', inp.effect_scope,
                        's', inp.state_json::jsonb,
                        'l', inp.loops_json::jsonb,
                        'd', NULLIF(inp.staged_json, '')::jsonb,
                        't', clock_timestamp()))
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
        )
        SELECT upd.ord FROM updated AS upd
        """;

    private const string BatchFusedStepHandoffUnnestSql = """
        WITH timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        ),
        input AS (
            SELECT ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
                   carrier_work_id, prev_lease_id,
                   next_node, state_json, loops_json, next_effect_scope, staged_json,
                   next_lease_id, next_deadline
            FROM unnest(
                $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[],
                $8::uuid[], $9::uuid[],
                $10::text[], $11::text[], $12::text[], $13::text[], $14::text[],
                $15::uuid[], $16::timestamptz[])
                AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
                     carrier_work_id, prev_lease_id,
                     next_node, state_json, loops_json, next_effect_scope, staged_json,
                     next_lease_id, next_deadline)
        ),
        locked_runs AS MATERIALIZED (
            SELECT inp.ord
            FROM bifrost_server.workflow_run AS wr
            JOIN input AS inp
              ON wr.tenant = inp.tenant
             AND wr.workflow_name = inp.wf_name
             AND wr.workflow_version = inp.wf_ver
             AND wr.scope = inp.scope
            WHERE wr.generation = inp.expected_gen
              AND wr.revision = inp.expected_rev
              AND wr.status IN ('Running', 'Waiting')
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            FOR NO KEY UPDATE OF wr
        ),
        rotated_intent AS MATERIALIZED (
            UPDATE bifrost_allocation.intent AS i
            SET lease_id = inp.next_lease_id,
                fast_lease_id = CASE WHEN i.fast_claim AND i.fast_lease_id IS NOT NULL THEN inp.next_lease_id ELSE i.fast_lease_id END,
                lease_expires_at = t.now + $17::interval,
                deadline = inp.next_deadline,
                external_recheck_at = NULL,
                first_grant_after = NULL
            FROM input AS inp
            JOIN locked_runs AS lr ON lr.ord = inp.ord
            CROSS JOIN timing AS t
            WHERE i.tenant = inp.tenant
              AND i.work_id = inp.carrier_work_id
              AND i.outcome_kind IS NULL
              AND i.lease_id = inp.prev_lease_id
              AND i.lease_expires_at > t.now
              AND EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = i.tenant
                    AND g.scope = i.scope
                    AND g.generation = inp.expected_gen)
            RETURNING inp.ord, t.now AS rotated_at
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
                current_effect_scope = inp.next_effect_scope,
                staged_dispatch = inp.staged_json::jsonb,
                active_work_id = inp.carrier_work_id,
                checkpoints = wr.checkpoints || jsonb_build_array(jsonb_build_object(
                    'r', inp.expected_rev + 1,
                    'g', inp.expected_gen,
                    'n', inp.next_node,
                    'e', inp.next_effect_scope,
                    's', inp.state_json::jsonb,
                    'l', inp.loops_json::jsonb,
                    'd', inp.staged_json::jsonb,
                    't', t.now)),
                updated_at = t.now
            FROM input AS inp
            JOIN rotated_intent AS ri ON ri.ord = inp.ord
            CROSS JOIN timing AS t
            WHERE wr.tenant = inp.tenant
              AND wr.workflow_name = inp.wf_name
              AND wr.workflow_version = inp.wf_ver
              AND wr.scope = inp.scope
              AND wr.generation = inp.expected_gen
              AND wr.revision = inp.expected_rev
              AND wr.status IN ('Running', 'Waiting')
            RETURNING inp.ord
        )
        SELECT ur.ord, ri.rotated_at
        FROM updated_runs AS ur
        JOIN rotated_intent AS ri ON ri.ord = ur.ord
        ORDER BY ur.ord
        """;

    private const string BatchFusedTerminalStepUnnestSql = """
        WITH timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        ),
        input AS (
            SELECT ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
                   carrier_work_id, prev_lease_id, prev_result_ref,
                   status, state_json, loops_json
            FROM unnest(
                $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[],
                $8::uuid[], $9::uuid[], $10::text[],
                $11::text[], $12::text[], $13::text[])
                AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
                     carrier_work_id, prev_lease_id, prev_result_ref,
                     status, state_json, loops_json)
        ),
        locked_runs AS MATERIALIZED (
            SELECT inp.ord
            FROM bifrost_server.workflow_run AS wr
            JOIN input AS inp
              ON wr.tenant = inp.tenant
             AND wr.workflow_name = inp.wf_name
             AND wr.workflow_version = inp.wf_ver
             AND wr.scope = inp.scope
            WHERE wr.generation = inp.expected_gen
              AND wr.revision = inp.expected_rev
              AND wr.status IN ('Running', 'Waiting')
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            FOR NO KEY UPDATE OF wr
        ),
        completed_intent AS MATERIALIZED (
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
            JOIN locked_runs AS lr ON lr.ord = inp.ord
            CROSS JOIN timing AS t
            WHERE i.tenant = inp.tenant
              AND i.work_id = inp.carrier_work_id
              AND i.outcome_kind IS NULL
              AND i.lease_id = inp.prev_lease_id
              AND i.lease_expires_at > t.now
              AND EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = i.tenant
                    AND g.scope = i.scope
                    AND g.generation = inp.expected_gen)
            RETURNING inp.ord, i.tenant, i.work_id, i.revision, inp.prev_lease_id AS lid, inp.prev_result_ref AS res, i.fast_claim, i.fast_lease_id
        ),
        fallback_outcomes AS (
            INSERT INTO bifrost_allocation.outcome
                (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
            SELECT ci.tenant, ci.work_id, ci.revision, 1, NULLIF(ci.res, ''), NULL, ci.lid, t.now
            FROM completed_intent AS ci
            CROSS JOIN timing AS t
            WHERE NOT (ci.fast_claim AND ci.fast_lease_id IS NOT NULL AND ci.revision = 1)
        ),
        updated_runs AS MATERIALIZED (
            UPDATE bifrost_server.workflow_run AS wr
            SET revision = inp.expected_rev + 1,
                status = inp.status,
                current_node = NULL,
                state_envelope = inp.state_json::jsonb,
                loop_iterations = inp.loops_json::jsonb,
                current_effect_scope = NULL,
                staged_dispatch = NULL,
                active_work_id = NULL,
                updated_at = t.now
            FROM input AS inp
            JOIN completed_intent AS ci ON ci.ord = inp.ord
            CROSS JOIN timing AS t
            WHERE wr.tenant = inp.tenant
              AND wr.workflow_name = inp.wf_name
              AND wr.workflow_version = inp.wf_ver
              AND wr.scope = inp.scope
              AND wr.generation = inp.expected_gen
              AND wr.revision = inp.expected_rev
              AND wr.status IN ('Running', 'Waiting')
            RETURNING inp.ord
        )
        SELECT ur.ord
        FROM updated_runs AS ur
        ORDER BY ur.ord
        """;

    private const int MaxWorkflowFlushWorkers = 2;

    private static readonly JsonElement EmptyObjectJsonElement = ParseEmptyObject();

    private readonly ConcurrentDictionary<(string Tenant, string Scope), byte> ensuredGenerationScopes = new();
    private readonly ConcurrentDictionary<string, byte> knownStartedRuns = new(StringComparer.Ordinal);

    private readonly ConcurrentQueue<PendingDirectJobClaim> directClaimQueue = new();
    private readonly ConcurrentQueue<PendingDirectJobComplete> directCompleteQueue = new();

    private readonly Lock workflowStartGate = new();
    private readonly Queue<PendingWorkflowStart> workflowStartQueue = new();
    private int workflowStartActiveWorkers;

    private readonly Lock continuationGate = new();
    private readonly Queue<PendingContinuationCas> continuationQueue = new();
    private bool continuationActive;

    private readonly Lock fusedHandoffGate = new();
    private readonly Queue<PendingFusedStepHandoff> fusedHandoffQueue = new();
    private int fusedHandoffActiveWorkers;

    private readonly Lock fusedTerminalGate = new();
    private readonly Queue<PendingFusedTerminalStep> fusedTerminalQueue = new();
    private int fusedTerminalActiveWorkers;

    private int directSessionWarmed;
    private int directUnifiedLaneActive;
    private long lastDirectLaneCommitTicks;

    private static JsonElement ParseEmptyObject()
    {
        using var doc = JsonDocument.Parse("{}");
        return doc.RootElement.Clone();
    }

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
        if (!this.ensuredGenerationScopes.ContainsKey((tenant, scope)) || Volatile.Read(ref this.directSessionWarmed) == 0)
        {
            await this.EnsureScopeCachedAsync(tenant, scope, cancellationToken);
        }

        if (this.directClaimSession is null ||
            !string.IsNullOrEmpty(allocation.FairnessKey) ||
            allocation.FirstGrantAfter is not null)
        {
            await this.dispatcher.StartAndClaimAsync([allocation], this.pendingLimits, cancellationToken);
            return null;
        }

        byte[] fingerprint = SHA256.HashData(payloadUtf8);
        var waiter = new PendingDirectJobClaim(
            allocation,
            fingerprint,
            deferLocalWorkerDispatch,
            new TaskCompletionSource<Action?>(TaskCreationOptions.RunContinuationsAsynchronously));
        this.directClaimQueue.Enqueue(waiter);
        this.EnsureDirectUnifiedLaneRunning();
        return await waiter.Tcs.Task.WaitAsync(cancellationToken);
    }

    internal async ValueTask AdmitDirectOrSpillBatchAsync(
        AllocationRequest[] allocations,
        byte[][] fingerprints,
        CancellationToken cancellationToken)
    {
        int total = allocations.Length;
        if (total == 0)
        {
            return;
        }

        if (this.directClaimSession is null)
        {
            await this.dispatcher.StartAndClaimAsync(allocations, this.pendingLimits, cancellationToken);
            return;
        }

        int maxDirectAttempt = Math.Min(ServerDirectClaimSession.MaxDirectLaneBatchSize, total);
        int reserved = this.dispatcher.TryReserveDirectSlots(maxDirectAttempt, out var runToken);
        bool[]? leasedFlags = null;
        int leasedCount = 0;

        if (reserved > 0)
        {
            leasedFlags = new bool[reserved];
            var workIds = new Guid[reserved];
            var leaseIds = new Guid[reserved];
            for (int i = 0; i < reserved; i++)
            {
                workIds[i] = Guid.CreateVersion7();
                leaseIds[i] = Guid.CreateVersion7();
            }

            try
            {
                DateTimeOffset?[] admittedAts = await this.directClaimSession.TryClaimBatchFifoAsync(
                    this.options.DefaultPool,
                    allocations.AsMemory(0, reserved),
                    fingerprints.AsMemory(0, reserved),
                    workIds,
                    leaseIds,
                    this.pendingLimits,
                    this.allocationLimits.Pool,
                    this.allocationLimits.PerTenant,
                    this.options.StepLeaseDuration,
                    cancellationToken);

                for (int i = 0; i < reserved; i++)
                {
                    if (admittedAts[i] is not { } admitted)
                    {
                        continue;
                    }

                    var req = allocations[i];
                    var lease = new AllocationLease(
                        workIds[i],
                        leaseIds[i],
                        admitted + this.options.StepLeaseDuration,
                        req.Payload);
                    var grant = new AllocatedWorkGrant(
                        req.Tenant,
                        req.InvocationId,
                        workIds[i],
                        admitted,
                        lease);
                    if (this.dispatcher.TryDispatchReservedDirectGrant(runToken!, grant))
                    {
                        leasedFlags[i] = true;
                        leasedCount++;
                    }
                    else
                    {
                        reserved--;
                    }
                }
            }
            finally
            {
                int unused = reserved - leasedCount;
                if (unused > 0)
                {
                    this.dispatcher.ReleaseReservedDirectSlots(runToken!, unused);
                }
            }
        }

        if (leasedCount == total)
        {
            return;
        }

        if (leasedCount == 0)
        {
            await this.dispatcher.StartAndClaimAsync(allocations, this.pendingLimits, cancellationToken);
            return;
        }

        var overflow = new AllocationRequest[total - leasedCount];
        int outIdx = 0;
        for (int i = 0; i < total; i++)
        {
            if (i < (leasedFlags?.Length ?? 0) && leasedFlags![i])
            {
                continue;
            }

            overflow[outIdx++] = allocations[i];
        }

        await this.dispatcher.StartAndClaimAsync(overflow, this.pendingLimits, cancellationToken);
    }

    internal async ValueTask<bool> CompleteDirectJobSucceededAsync(
        object directRunToken,
        string tenant,
        Guid workId,
        Guid leaseId,
        string resultReference,
        CancellationToken cancellationToken)
    {
        if (this.directClaimSession is null)
        {
            return false;
        }

        var waiter = new PendingDirectJobComplete(
            directRunToken,
            tenant,
            workId,
            leaseId,
            resultReference,
            new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously));
        this.directCompleteQueue.Enqueue(waiter);
        this.EnsureDirectUnifiedLaneRunning();
        return await waiter.Tcs.Task.WaitAsync(cancellationToken);
    }

    private void EnsureDirectUnifiedLaneRunning()
    {
        if (Interlocked.CompareExchange(ref this.directUnifiedLaneActive, 1, 0) == 0)
        {
            _ = this.DrainUnifiedDirectLaneAsync();
        }
    }

    private async Task DrainUnifiedDirectLaneAsync()
    {
        var completes = new List<PendingDirectJobComplete>(32);
        var claims = new List<PendingDirectJobClaim>(32);
        try
        {
            while (true)
            {
                completes.Clear();
                claims.Clear();

                long prevCommit = Volatile.Read(ref this.lastDirectLaneCommitTicks);
                bool highRate = prevCommit != 0 && Stopwatch.GetElapsedTime(prevCommit) < TimeSpan.FromMilliseconds(6);

                await Task.Yield();
                if (highRate && (this.directClaimQueue.Count + this.directCompleteQueue.Count) < 4)
                {
                    long coalesceStart = Stopwatch.GetTimestamp();
                    while ((this.directClaimQueue.Count + this.directCompleteQueue.Count) < 4 &&
                           Stopwatch.GetElapsedTime(coalesceStart) < TimeSpan.FromMicroseconds(200))
                    {
                        await Task.Yield();
                    }
                }

                while (completes.Count < ServerDirectClaimSession.MaxDirectLaneBatchSize &&
                       this.directCompleteQueue.TryDequeue(out var nextComplete))
                {
                    completes.Add(nextComplete);
                }

                while (claims.Count < ServerDirectClaimSession.MaxDirectLaneBatchSize &&
                       this.directClaimQueue.TryDequeue(out var nextClaim))
                {
                    claims.Add(nextClaim);
                }

                if (completes.Count == 0 && claims.Count == 0)
                {
                    Interlocked.Exchange(ref this.directUnifiedLaneActive, 0);
                    if ((!this.directClaimQueue.IsEmpty || !this.directCompleteQueue.IsEmpty) &&
                        Interlocked.CompareExchange(ref this.directUnifiedLaneActive, 1, 0) == 0)
                    {
                        continue;
                    }

                    return;
                }

                for (int i = 0; i < claims.Count; i++)
                {
                    var item = claims[i];
                    if (!this.ensuredGenerationScopes.ContainsKey((item.Allocation.Tenant, item.Allocation.Scope)))
                    {
                        await this.EnsureScopeCachedAsync(item.Allocation.Tenant, item.Allocation.Scope, CancellationToken.None);
                    }
                }

                if (completes.Count > 0 && claims.Count > 0)
                {
                    int reserved = this.dispatcher.TryReserveDirectSlots(claims.Count, out var runToken);
                    if (reserved > 0)
                    {
                        await this.FlushFusedCompletesAndClaimsAsync(completes, claims, reserved, runToken!);
                    }
                    else
                    {
                        await this.FlushDirectCompletesBatchAsync(completes);
                        await this.FlushDirectClaimsBatchAsync(claims);
                    }
                }
                else if (completes.Count > 0)
                {
                    await this.FlushDirectCompletesBatchAsync(completes);
                }
                else
                {
                    await this.FlushDirectClaimsBatchAsync(claims);
                }

                Volatile.Write(ref this.lastDirectLaneCommitTicks, Stopwatch.GetTimestamp());
            }
        }
        finally
        {
            if (Volatile.Read(ref this.directUnifiedLaneActive) != 0)
            {
                Interlocked.Exchange(ref this.directUnifiedLaneActive, 0);
                if (!this.directClaimQueue.IsEmpty || !this.directCompleteQueue.IsEmpty)
                {
                    this.EnsureDirectUnifiedLaneRunning();
                }
            }
        }
    }

    private async Task FlushDirectCompletesBatchAsync(List<PendingDirectJobComplete> batch)
    {
        int count = batch.Count;
        var tenants = new string[count];
        var workIds = new Guid[count];
        var leaseIds = new Guid[count];
        var results = new string[count];
        for (int i = 0; i < count; i++)
        {
            var item = batch[i];
            tenants[i] = item.Tenant;
            workIds[i] = item.WorkId;
            leaseIds[i] = item.LeaseId;
            results[i] = item.ResultReference;
        }

        try
        {
            bool[] applied = await this.directClaimSession!.ExecuteCompleteBatchAsync(
                tenants,
                workIds,
                leaseIds,
                results,
                CancellationToken.None);

            for (int i = 0; i < count; i++)
            {
                if (applied[i])
                {
                    this.dispatcher.RecordDirectSingleCompletion(batch[i].RunToken);
                }
            }

            for (int i = 0; i < count; i++)
            {
                batch[i].Tcs.TrySetResult(applied[i]);
            }
        }
        catch (Exception error)
        {
            for (int i = 0; i < count; i++)
            {
                batch[i].Tcs.TrySetException(error);
            }
        }
    }

    private async Task FlushDirectClaimsBatchAsync(List<PendingDirectJobClaim> batch)
    {
        int count = batch.Count;
        var requests = new AllocationRequest[count];
        var fingerprints = new byte[count][];
        var defers = new bool[count];
        for (int i = 0; i < count; i++)
        {
            var item = batch[i];
            requests[i] = item.Allocation;
            fingerprints[i] = item.Fingerprint;
            defers[i] = item.DeferLocalWorkerDispatch;
        }

        try
        {
            var (actions, overflow) = await this.TryClaimDirectBatchCoreAsync(
                requests,
                fingerprints,
                defers,
                CancellationToken.None);
            if (overflow is null)
            {
                for (int i = 0; i < count; i++)
                {
                    batch[i].Tcs.TrySetResult(actions[i]);
                }
            }
            else
            {
                _ = this.CompleteOverflowDirectClaimBatchAsync(batch.ToList(), actions, overflow);
            }
        }
        catch (Exception error)
        {
            for (int i = 0; i < count; i++)
            {
                batch[i].Tcs.TrySetException(error);
            }
        }
    }

    private async Task FlushFusedCompletesAndClaimsAsync(
        List<PendingDirectJobComplete> completes,
        List<PendingDirectJobClaim> claims,
        int reserved,
        object runToken)
    {
        int compCount = completes.Count;
        var compTenants = new string[compCount];
        var compWorkIds = new Guid[compCount];
        var compLeaseIds = new Guid[compCount];
        var compResults = new string[compCount];
        for (int i = 0; i < compCount; i++)
        {
            var c = completes[i];
            compTenants[i] = c.Tenant;
            compWorkIds[i] = c.WorkId;
            compLeaseIds[i] = c.LeaseId;
            compResults[i] = c.ResultReference;
        }

        int claimTotal = claims.Count;
        var claimRequests = new AllocationRequest[claimTotal];
        var claimFps = new byte[claimTotal][];
        var claimDefers = new bool[claimTotal];
        for (int i = 0; i < claimTotal; i++)
        {
            var cl = claims[i];
            claimRequests[i] = cl.Allocation;
            claimFps[i] = cl.Fingerprint;
            claimDefers[i] = cl.DeferLocalWorkerDispatch;
        }

        var workIds = new Guid[reserved];
        var leaseIds = new Guid[reserved];
        for (int i = 0; i < reserved; i++)
        {
            workIds[i] = Guid.CreateVersion7();
            leaseIds[i] = Guid.CreateVersion7();
        }

        var actions = new Action?[claimTotal];
        var handedOff = new bool[reserved];
        int handedOffCount = 0;

        try
        {
            var (compApplied, admittedAts) = await this.directClaimSession!.ExecuteCompleteAndClaimBatchAsync(
                this.options.DefaultPool,
                claimRequests.AsMemory(0, reserved),
                claimFps.AsMemory(0, reserved),
                workIds,
                leaseIds,
                this.pendingLimits,
                this.allocationLimits.Pool,
                this.allocationLimits.PerTenant,
                this.options.StepLeaseDuration,
                compTenants,
                compWorkIds,
                compLeaseIds,
                compResults,
                CancellationToken.None);

            for (int i = 0; i < compCount; i++)
            {
                if (compApplied[i])
                {
                    this.dispatcher.RecordDirectSingleCompletion(completes[i].RunToken);
                }
            }

            for (int i = 0; i < compCount; i++)
            {
                completes[i].Tcs.TrySetResult(compApplied[i]);
            }

            for (int i = 0; i < reserved; i++)
            {
                if (admittedAts[i] is not { } admitted)
                {
                    continue;
                }

                var req = claimRequests[i];
                var lease = new AllocationLease(
                    workIds[i],
                    leaseIds[i],
                    admitted + this.options.StepLeaseDuration,
                    req.Payload);
                var grant = new AllocatedWorkGrant(
                    req.Tenant,
                    req.InvocationId,
                    workIds[i],
                    admitted,
                    lease);
                if (claimDefers[i])
                {
                    var capturedToken = runToken;
                    var capturedGrant = grant;
                    actions[i] = () =>
                    {
                        _ = this.dispatcher.TryDispatchReservedDirectGrant(capturedToken, capturedGrant);
                    };
                    handedOff[i] = true;
                    handedOffCount++;
                }
                else if (this.dispatcher.TryDispatchReservedDirectGrant(runToken, grant))
                {
                    handedOff[i] = true;
                    handedOffCount++;
                }
                else
                {
                    reserved--;
                }
            }
        }
        catch (Exception error)
        {
            for (int i = 0; i < compCount; i++)
            {
                completes[i].Tcs.TrySetException(error);
            }

            for (int i = 0; i < claimTotal; i++)
            {
                claims[i].Tcs.TrySetException(error);
            }

            return;
        }
        finally
        {
            int unused = reserved - handedOffCount;
            if (unused > 0)
            {
                this.dispatcher.ReleaseReservedDirectSlots(runToken, unused);
            }
        }

        if (handedOffCount == claimTotal)
        {
            for (int i = 0; i < claimTotal; i++)
            {
                claims[i].Tcs.TrySetResult(actions[i]);
            }

            return;
        }

        var overflow = new AllocationRequest[claimTotal - handedOffCount];
        int outIdx = 0;
        for (int i = 0; i < claimTotal; i++)
        {
            if (i < handedOff.Length && handedOff[i])
            {
                continue;
            }

            overflow[outIdx++] = claimRequests[i];
        }

        _ = this.CompleteOverflowDirectClaimBatchAsync(claims.ToList(), actions, overflow);
    }

    private async Task CompleteOverflowDirectClaimBatchAsync(
        List<PendingDirectJobClaim> batch,
        Action?[] actions,
        AllocationRequest[] overflow)
    {
        try
        {
            await this.dispatcher.StartAndClaimAsync(overflow, this.pendingLimits, CancellationToken.None);
            for (int i = 0; i < batch.Count; i++)
            {
                batch[i].Tcs.TrySetResult(actions[i]);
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

    private async Task<(Action?[] Actions, AllocationRequest[]? Overflow)> TryClaimDirectBatchCoreAsync(
        AllocationRequest[] requests,
        byte[][] fingerprints,
        bool[] deferDispatch,
        CancellationToken cancellationToken)
    {
        int count = requests.Length;
        var actions = new Action?[count];
        int reserved = this.dispatcher.TryReserveDirectSlots(count, out var runToken);
        bool[]? handedOff = null;
        int handedOffCount = 0;

        if (reserved > 0)
        {
            handedOff = new bool[reserved];
            var workIds = new Guid[reserved];
            var leaseIds = new Guid[reserved];
            for (int i = 0; i < reserved; i++)
            {
                workIds[i] = Guid.CreateVersion7();
                leaseIds[i] = Guid.CreateVersion7();
            }

            try
            {
                DateTimeOffset?[] admittedAts = await this.directClaimSession!.TryClaimBatchFifoAsync(
                    this.options.DefaultPool,
                    requests.AsMemory(0, reserved),
                    fingerprints.AsMemory(0, reserved),
                    workIds,
                    leaseIds,
                    this.pendingLimits,
                    this.allocationLimits.Pool,
                    this.allocationLimits.PerTenant,
                    this.options.StepLeaseDuration,
                    cancellationToken);

                for (int i = 0; i < reserved; i++)
                {
                    if (admittedAts[i] is not { } admitted)
                    {
                        continue;
                    }

                    var req = requests[i];
                    var lease = new AllocationLease(
                        workIds[i],
                        leaseIds[i],
                        admitted + this.options.StepLeaseDuration,
                        req.Payload);
                    var grant = new AllocatedWorkGrant(
                        req.Tenant,
                        req.InvocationId,
                        workIds[i],
                        admitted,
                        lease);
                    if (deferDispatch[i])
                    {
                        var capturedToken = runToken!;
                        var capturedGrant = grant;
                        actions[i] = () =>
                        {
                            _ = this.dispatcher.TryDispatchReservedDirectGrant(capturedToken, capturedGrant);
                        };
                        handedOff[i] = true;
                        handedOffCount++;
                    }
                    else if (this.dispatcher.TryDispatchReservedDirectGrant(runToken!, grant))
                    {
                        handedOff[i] = true;
                        handedOffCount++;
                    }
                    else
                    {
                        reserved--;
                    }
                }
            }
            finally
            {
                int unused = reserved - handedOffCount;
                if (unused > 0)
                {
                    this.dispatcher.ReleaseReservedDirectSlots(runToken!, unused);
                }
            }
        }

        if (handedOffCount == count)
        {
            return (actions, null);
        }

        if (handedOffCount == 0)
        {
            return (actions, requests);
        }

        var overflow = new AllocationRequest[count - handedOffCount];
        int outIdx = 0;
        for (int i = 0; i < count; i++)
        {
            if (i < (handedOff?.Length ?? 0) && handedOff![i])
            {
                continue;
            }

            overflow[outIdx++] = requests[i];
        }

        return (actions, overflow);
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
        bool spawnWorker = false;
        lock (this.workflowStartGate)
        {
            this.workflowStartQueue.Enqueue(item);
            if (this.workflowStartActiveWorkers == 0 ||
                (this.workflowStartActiveWorkers < MaxWorkflowFlushWorkers && this.workflowStartQueue.Count >= 4))
            {
                this.workflowStartActiveWorkers++;
                spawnWorker = true;
            }
        }

        if (spawnWorker)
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
                    this.workflowStartActiveWorkers--;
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
        var canDirect = new bool[count];
        var step1InvIds = new Guid[count];
        var step1WorkIds = new Guid[count];
        var step1LeaseIds = new Guid[count];
        var step1OpKeys = new string[count];
        var step1Fps = new byte[count][];
        var step1Payloads = new string[count];
        var step1Deadlines = new DateTimeOffset[count];
        var step1HydratedPayloads = new DispatchedGrantPayload?[count];
        var startedTimes = new DateTimeOffset?[count];
        var leasedTimes = new DateTimeOffset?[count];

        int directCandidateCount = 0;
        DateTimeOffset fallbackDeadline = DateTimeOffset.UtcNow.AddHours(1);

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

            Guid invId = Guid.CreateVersion7();
            step1InvIds[i] = invId;
            string effectScope = invId.ToString("N");
            effectScopes[i] = effectScope;

            if (entry.Continuation.NextDispatch is { } staged && entry.Continuation.NextNode is { } nodeKey)
            {
                stagedJsons[i] = JsonSerializer.Serialize(staged, WireOptions);
                if (string.IsNullOrEmpty(staged.FairnessKey))
                {
                    canDirect[i] = true;
                    directCandidateCount++;
                    step1WorkIds[i] = Guid.CreateVersion7();
                    step1LeaseIds[i] = Guid.CreateVersion7();
                    step1OpKeys[i] = staged.OperationKey;
                    step1Deadlines[i] = DateTimeOffset.TryParse(staged.DeadlineUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsedDeadline)
                        ? parsedDeadline
                        : fallbackDeadline;

                    var continuationContext = new StepContinuationContextV1
                    {
                        WorkflowName = entry.WorkflowName,
                        WorkflowVersion = entry.WorkflowVersion,
                        Scope = entry.Scope,
                        DeploymentId = entry.Binding.DeploymentId,
                        GraphDigest = entry.Binding.GraphDigest,
                        CurrentNode = nodeKey,
                        ExpectedRunRevision = 1,
                        CurrentState = entry.Continuation.NextState,
                        LoopIterations = entry.Continuation.LoopIterations,
                    };

                    var compactStep1 = CreateCompactGrantPayload(
                        kind: "workflow-step",
                        deploymentId: entry.Binding.DeploymentId,
                        graphDigest: entry.Binding.GraphDigest,
                        workflowName: entry.WorkflowName,
                        workflowVersion: entry.WorkflowVersion,
                        workflowScope: entry.Scope,
                        generation: 1L,
                        jobName: staged.JobName,
                        jobVersion: staged.JobVersion,
                        operationKey: staged.OperationKey,
                        requestSchemaId: staged.RequestSchemaId,
                        effectScope: effectScope,
                        hydratePriorMemos: false,
                        input: ToJsonElement(staged.Request),
                        continuationContext: continuationContext,
                        invocationId: invId,
                        intentScope: entry.Scope);

                    var carrierStub = new DispatchedGrantPayload
                    {
                        Kind = "workflow-step",
                        WorkflowName = entry.WorkflowName,
                        WorkflowVersion = entry.WorkflowVersion != 1 ? entry.WorkflowVersion : null,
                        WorkflowScope = entry.Scope,
                        JobName = string.Empty,
                        OperationKey = string.Empty,
                        Input = EmptyObjectJsonElement,
                    };
                    byte[] stubUtf8 = JsonSerializer.SerializeToUtf8Bytes(carrierStub, WireOptions);
                    step1Fps[i] = SHA256.HashData(stubUtf8);
                    step1Payloads[i] = Encoding.UTF8.GetString(stubUtf8);
                    step1HydratedPayloads[i] = compactStep1 with
                    {
                        GraphDigest = entry.Binding.GraphDigest,
                        EffectScope = effectScope,
                        WorkflowScope = entry.Scope,
                        WorkflowVersion = entry.WorkflowVersion,
                        Generation = 1L,
                    };
                    continue;
                }
            }
            else
            {
                stagedJsons[i] = string.Empty;
            }

            canDirect[i] = false;
            step1WorkIds[i] = Guid.Empty;
            step1LeaseIds[i] = Guid.Empty;
            step1OpKeys[i] = string.Empty;
            step1Fps[i] = [];
            step1Payloads[i] = string.Empty;
            step1Deadlines[i] = fallbackDeadline;
        }

        object? directRunToken = null;
        int reservedSlots = directCandidateCount > 0
            ? this.dispatcher.TryReserveDirectSlots(directCandidateCount, out directRunToken)
            : 0;

        int dispatchedDirect = 0;
        try
        {
            var (connection, rented) = await this.OpenWorkflowBatchConnectionAsync();
            try
            {
                await using var cmd = new NpgsqlCommand(BatchStartAndLeaseWorkflowRunsUnnestSql, connection);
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
                cmd.Parameters.Add(new NpgsqlParameter<bool[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Boolean, TypedValue = canDirect });
                cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = step1InvIds });
                cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = step1WorkIds });
                cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = step1LeaseIds });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = step1OpKeys });
                cmd.Parameters.Add(new NpgsqlParameter<byte[][]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, TypedValue = step1Fps });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = step1Payloads });
                cmd.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, TypedValue = step1Deadlines });
                cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = this.options.DefaultPool });
                cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.pendingLimits.Pool });
                cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.pendingLimits.PerTenant });
                cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.allocationLimits.Pool });
                cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.allocationLimits.PerTenant });
                cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = this.options.StepLeaseDuration });
                cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = reservedSlots });

                await using var reader = await cmd.ExecuteReaderAsync(CancellationToken.None);
                while (await reader.ReadAsync(CancellationToken.None))
                {
                    int ord = reader.GetInt32(0);
                    if (!await reader.IsDBNullAsync(1, CancellationToken.None))
                    {
                        startedTimes[ord] = await reader.GetFieldValueAsync<DateTimeOffset>(1, CancellationToken.None);
                    }

                    if (!await reader.IsDBNullAsync(2, CancellationToken.None))
                    {
                        leasedTimes[ord] = await reader.GetFieldValueAsync<DateTimeOffset>(2, CancellationToken.None);
                    }
                }

                await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: false);
            }
            catch
            {
                await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: true);
                throw;
            }

            var spillDispatches = new List<AllocationRequest>();
            for (int i = 0; i < count; i++)
            {
                var entry = batch[i];
                this.knownStartedRuns.TryAdd(FormatRunWaiterKey(entry.Tenant, entry.WorkflowName, entry.WorkflowVersion, entry.Scope), 1);
                if (!startedTimes[i].HasValue)
                {
                    continue;
                }

                this.ensuredGenerationScopes.TryAdd((entry.Tenant, entry.Scope), 1);
                if (leasedTimes[i] is { } admittedAt && directRunToken is not null)
                {
                    if (step1HydratedPayloads[i] is { } hydratedStep1)
                    {
                        this.CacheResidentGrantPayload(step1InvIds[i], hydratedStep1);
                    }

                    var lease = new AllocationLease(
                        step1WorkIds[i],
                        step1LeaseIds[i],
                        admittedAt + this.options.StepLeaseDuration,
                        step1Payloads[i]);
                    var grant = new AllocatedWorkGrant(
                        tenants[i],
                        step1InvIds[i],
                        step1WorkIds[i],
                        admittedAt,
                        lease);
                    if (this.dispatcher.TryDispatchReservedDirectGrant(directRunToken, grant))
                    {
                        dispatchedDirect++;
                    }
                    else
                    {
                        reservedSlots--;
                    }
                }
                else if (entry.Continuation.NextDispatch is { } nextDispatch && entry.Continuation.NextNode is not null)
                {
                    spillDispatches.Add(this.BuildWorkflowStepAllocation(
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

            if (spillDispatches.Count > 0)
            {
                await this.dispatcher.StartAndClaimAsync(spillDispatches, this.pendingLimits, CancellationToken.None);
            }
        }
        finally
        {
            int unused = reservedSlots - dispatchedDirect;
            if (unused > 0 && directRunToken is not null)
            {
                this.dispatcher.ReleaseReservedDirectSlots(directRunToken, unused);
            }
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
        bool spawnWorker = false;
        lock (this.fusedHandoffGate)
        {
            this.fusedHandoffQueue.Enqueue(item);
            if (this.fusedHandoffActiveWorkers == 0 ||
                (this.fusedHandoffActiveWorkers < MaxWorkflowFlushWorkers && this.fusedHandoffQueue.Count >= 4))
            {
                this.fusedHandoffActiveWorkers++;
                spawnWorker = true;
            }
        }

        if (spawnWorker)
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
                        next.CurrentPayload.EffectiveWorkflowVersion,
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
                    this.fusedHandoffActiveWorkers--;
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
                            next.CurrentPayload.EffectiveWorkflowVersion,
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
        var carrierWorkIds = new Guid[count];
        var prevLeaseIds = new Guid[count];
        var nextNodes = new string[count];
        var stateJsons = new string[count];
        var loopsJsons = new string[count];
        var nextEffectScopes = new string[count];
        var stagedJsons = new string[count];
        var nextLeaseIds = new Guid[count];
        var nextDeadlines = new DateTimeOffset[count];
        var nextPayloadObjects = new DispatchedGrantPayload[count];
        var rotatedTimes = new DateTimeOffset?[count];

        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
            var staged = entry.Continuation.NextDispatch!;
            string nextNode = entry.Continuation.NextNode!;
            string deploymentId = entry.CurrentPayload.DeploymentId ?? "default";
            string graphDigest = entry.CurrentPayload.EffectiveGraphDigest;
            string wfName = entry.CurrentPayload.WorkflowName!;
            int wfVer = entry.CurrentPayload.EffectiveWorkflowVersion;
            string scope = entry.CurrentPayload.WorkflowScope!;
            long gen = entry.CurrentPayload.EffectiveGeneration;
            int expectedRev = entry.Continuation.ExpectedRunRevision;
            Guid carrierInvId = entry.CurrentGrant.InvocationId;
            Guid carrierWorkId = entry.CurrentGrant.WorkId;
            string nextEffectScope = Guid.CreateVersion7().ToString("N");

            var continuationContext = new StepContinuationContextV1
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
            };

            var compactPayloadObj = CreateCompactGrantPayload(
                kind: "workflow-step",
                deploymentId: deploymentId,
                graphDigest: graphDigest,
                workflowName: wfName,
                workflowVersion: wfVer,
                workflowScope: scope,
                generation: gen,
                jobName: staged.JobName,
                jobVersion: staged.JobVersion,
                operationKey: staged.OperationKey,
                requestSchemaId: staged.RequestSchemaId,
                effectScope: nextEffectScope,
                hydratePriorMemos: false,
                input: ToJsonElement(staged.Request),
                continuationContext: continuationContext,
                invocationId: carrierInvId,
                intentScope: scope);

            var hydratedNextPayload = compactPayloadObj with
            {
                GraphDigest = graphDigest,
                EffectScope = nextEffectScope,
                WorkflowScope = scope,
                WorkflowVersion = wfVer,
                Generation = gen,
            };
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
            carrierWorkIds[i] = carrierWorkId;
            prevLeaseIds[i] = entry.CurrentLease.LeaseId;
            nextNodes[i] = nextNode;
            stateJsons[i] = JsonSerializer.Serialize(entry.Continuation.NextState, WireOptions);
            loopsJsons[i] = JsonSerializer.Serialize(entry.Continuation.LoopIterations, WireOptions);
            nextEffectScopes[i] = nextEffectScope;
            stagedJsons[i] = JsonSerializer.Serialize(staged, WireOptions);
            nextLeaseIds[i] = Guid.CreateVersion7();
            nextDeadlines[i] = deadline;
            nextPayloadObjects[i] = hydratedNextPayload;
        }

        int appliedCount = 0;
        var (connection, rented) = await this.OpenWorkflowBatchConnectionAsync();
        try
        {
            await using var cmd = new NpgsqlCommand(BatchFusedStepHandoffUnnestSql, connection);
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ords });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = wfNames });
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = wfVers });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
            cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = expectedGens });
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = expectedRevs });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = carrierWorkIds });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = prevLeaseIds });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = nextNodes });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = stateJsons });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = loopsJsons });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = nextEffectScopes });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = stagedJsons });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = nextLeaseIds });
            cmd.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, TypedValue = nextDeadlines });
            cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = this.options.StepLeaseDuration });

            await using var reader = await cmd.ExecuteReaderAsync(CancellationToken.None);
            while (await reader.ReadAsync(CancellationToken.None))
            {
                int ord = reader.GetInt32(0);
                rotatedTimes[ord] = await reader.GetFieldValueAsync<DateTimeOffset>(1, CancellationToken.None);
                appliedCount++;
            }

            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: false);
        }
        catch
        {
            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: true);
            throw;
        }

        if (appliedCount > 0)
        {
            this.dispatcher.RecordFusedCompletions(appliedCount);
        }

        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
            if (rotatedTimes[i] is { } rotatedAt)
            {
                this.CacheResidentGrantPayload(entry.CurrentGrant.InvocationId, nextPayloadObjects[i]);
                var nextLease = new AllocationLease(
                    carrierWorkIds[i],
                    nextLeaseIds[i],
                    rotatedAt + this.options.StepLeaseDuration,
                    entry.CurrentLease.Payload);
                var nextGrant = new AllocatedWorkGrant(
                    tenants[i],
                    entry.CurrentGrant.InvocationId,
                    carrierWorkIds[i],
                    entry.CurrentGrant.AdmittedAt,
                    nextLease)
                {
                    DirectSingleSlotRunToken = entry.CurrentGrant.DirectSingleSlotRunToken,
                };
                entry.Tcs.TrySetResult(new FusedNextStepGrant(nextGrant, nextLease, nextPayloadObjects[i]));
            }
            else
            {
                entry.Tcs.TrySetResult(null);
            }
        }
    }

    private Task<bool> EnqueueFusedTerminalStepAsync(
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        DispatchedGrantPayload currentPayload,
        string previousResultReference,
        SpeculativeContinuationV1 continuation,
        ServerWorkflowRunStatus terminalStatus,
        CancellationToken cancellationToken)
    {
        this.ValidateStateEnvelope(continuation.NextState);
        var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var item = new PendingFusedTerminalStep(
            currentGrant,
            currentLease,
            currentPayload,
            previousResultReference,
            continuation,
            terminalStatus,
            tcs);
        bool spawnWorker = false;
        lock (this.fusedTerminalGate)
        {
            this.fusedTerminalQueue.Enqueue(item);
            if (this.fusedTerminalActiveWorkers == 0 ||
                (this.fusedTerminalActiveWorkers < MaxWorkflowFlushWorkers && this.fusedTerminalQueue.Count >= 4))
            {
                this.fusedTerminalActiveWorkers++;
                spawnWorker = true;
            }
        }

        if (spawnWorker)
        {
            _ = this.DrainFusedTerminalStepsAsync();
        }

        return tcs.Task.WaitAsync(cancellationToken);
    }

    private async Task DrainFusedTerminalStepsAsync()
    {
        var batch = new List<PendingFusedTerminalStep>(MaxGroupCommitBatchSize);
        var deferred = new List<PendingFusedTerminalStep>();
        var seenKeys = new HashSet<(string, string, int, string)>();
        while (true)
        {
            batch.Clear();
            deferred.Clear();
            seenKeys.Clear();
            lock (this.fusedTerminalGate)
            {
                while (batch.Count < MaxGroupCommitBatchSize && this.fusedTerminalQueue.TryDequeue(out var next))
                {
                    var key = (
                        next.CurrentGrant.Tenant,
                        next.CurrentPayload.WorkflowName!,
                        next.CurrentPayload.EffectiveWorkflowVersion,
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
                    this.fusedTerminalQueue.Enqueue(deferred[i]);
                }

                if (batch.Count == 0)
                {
                    this.fusedTerminalActiveWorkers--;
                    return;
                }
            }

            if (batch.Count < 8)
            {
                await Task.Yield();
                lock (this.fusedTerminalGate)
                {
                    deferred.Clear();
                    while (batch.Count < MaxGroupCommitBatchSize && this.fusedTerminalQueue.TryDequeue(out var next))
                    {
                        var key = (
                            next.CurrentGrant.Tenant,
                            next.CurrentPayload.WorkflowName!,
                            next.CurrentPayload.EffectiveWorkflowVersion,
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
                        this.fusedTerminalQueue.Enqueue(deferred[i]);
                    }
                }
            }

            try
            {
                await this.FlushFusedTerminalStepBatchAsync(batch);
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

    private async Task FlushFusedTerminalStepBatchAsync(List<PendingFusedTerminalStep> batch)
    {
        int count = batch.Count;
        var ords = new int[count];
        var tenants = new string[count];
        var wfNames = new string[count];
        var wfVers = new int[count];
        var scopes = new string[count];
        var expectedGens = new long[count];
        var expectedRevs = new int[count];
        var carrierWorkIds = new Guid[count];
        var prevLeaseIds = new Guid[count];
        var prevResults = new string[count];
        var statusTexts = new string[count];
        var stateJsons = new string[count];
        var loopsJsons = new string[count];
        var applied = new bool[count];

        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
            ords[i] = i;
            tenants[i] = entry.CurrentGrant.Tenant;
            wfNames[i] = entry.CurrentPayload.WorkflowName!;
            wfVers[i] = entry.CurrentPayload.EffectiveWorkflowVersion;
            scopes[i] = entry.CurrentPayload.WorkflowScope!;
            expectedGens[i] = entry.CurrentPayload.EffectiveGeneration;
            expectedRevs[i] = entry.Continuation.ExpectedRunRevision;
            carrierWorkIds[i] = entry.CurrentGrant.WorkId;
            prevLeaseIds[i] = entry.CurrentLease.LeaseId;
            prevResults[i] = entry.PreviousResultReference;
            statusTexts[i] = entry.TerminalStatus.ToString();
            stateJsons[i] = JsonSerializer.Serialize(entry.Continuation.NextState, WireOptions);
            loopsJsons[i] = JsonSerializer.Serialize(entry.Continuation.LoopIterations, WireOptions);
        }

        var (connection, rented) = await this.OpenWorkflowBatchConnectionAsync();
        try
        {
            await using var cmd = new NpgsqlCommand(BatchFusedTerminalStepUnnestSql, connection);
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ords });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = wfNames });
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = wfVers });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
            cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = expectedGens });
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = expectedRevs });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = carrierWorkIds });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = prevLeaseIds });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = prevResults });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = statusTexts });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = stateJsons });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = loopsJsons });

            await using var reader = await cmd.ExecuteReaderAsync(CancellationToken.None);
            while (await reader.ReadAsync(CancellationToken.None))
            {
                applied[reader.GetInt32(0)] = true;
            }

            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: false);
        }
        catch
        {
            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: true);
            throw;
        }

        for (int i = 0; i < count; i++)
        {
            batch[i].Tcs.TrySetResult(applied[i]);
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

        var (connection, rented) = await this.OpenWorkflowBatchConnectionAsync();
        try
        {
            await using var cmd = new NpgsqlCommand(BatchUpdateContinuationsUnnestSql, connection);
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

            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: false);
        }
        catch
        {
            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: true);
            throw;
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

        var continuationContext = new StepContinuationContextV1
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
        };

        var grantPayload = CreateCompactGrantPayload(
            kind: "workflow-step",
            deploymentId: deploymentId,
            graphDigest: graphDigest,
            workflowName: workflowName,
            workflowVersion: workflowVersion,
            workflowScope: scope,
            generation: generation,
            jobName: staged.JobName,
            jobVersion: staged.JobVersion,
            operationKey: staged.OperationKey,
            requestSchemaId: staged.RequestSchemaId,
            effectScope: effectScope,
            hydratePriorMemos: hydratePriorMemos,
            input: ToJsonElement(staged.Request),
            continuationContext: continuationContext,
            invocationId: invocationId,
            intentScope: scope);

        string allocatorOperationKey = generation > 1
            ? string.Create(CultureInfo.InvariantCulture, $"{staged.OperationKey}:g{generation}")
            : staged.OperationKey;
        string allocatorScope = FormatWorkflowAllocatorScope(workflowName, workflowVersion, scope);

        this.CacheResidentGrantPayload(
            invocationId,
            grantPayload with
            {
                GraphDigest = graphDigest,
                EffectScope = effectScope,
                WorkflowScope = scope,
                WorkflowVersion = workflowVersion,
                Generation = generation,
            });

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

    private sealed record PendingDirectJobClaim(
        AllocationRequest Allocation,
        byte[] Fingerprint,
        bool DeferLocalWorkerDispatch,
        TaskCompletionSource<Action?> Tcs);

    private sealed record PendingDirectJobComplete(
        object RunToken,
        string Tenant,
        Guid WorkId,
        Guid LeaseId,
        string ResultReference,
        TaskCompletionSource<bool> Tcs);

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

    private sealed record PendingFusedTerminalStep(
        AllocatedWorkGrant CurrentGrant,
        AllocationLease CurrentLease,
        DispatchedGrantPayload CurrentPayload,
        string PreviousResultReference,
        SpeculativeContinuationV1 Continuation,
        ServerWorkflowRunStatus TerminalStatus,
        TaskCompletionSource<bool> Tcs);

    private sealed record FusedNextStepGrant(
        AllocatedWorkGrant NextGrant,
        AllocationLease NextLease,
        DispatchedGrantPayload NextPayload);

    private async ValueTask<(NpgsqlConnection Connection, bool Rented)> OpenWorkflowBatchConnectionAsync()
    {
        if (this.directClaimSession is { } session)
        {
            return (await session.RentWorkflowBatchConnectionAsync(), true);
        }

        var conn = await this.dataSource.OpenConnectionAsync(CancellationToken.None);
        await using (var initCmd = new NpgsqlCommand("SET enable_seqscan = off; SET jit = off;", conn))
        {
            await initCmd.ExecuteNonQueryAsync(CancellationToken.None);
        }

        return (conn, false);
    }

    private async ValueTask ReturnWorkflowBatchConnectionAsync(NpgsqlConnection connection, bool rented, bool faulted)
    {
        if (rented && this.directClaimSession is { } session)
        {
            await session.ReturnWorkflowBatchConnectionAsync(connection, faulted);
            return;
        }

        await connection.DisposeAsync();
    }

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
    public const int MaxDirectLaneBatchSize = 128;

    private readonly ConcurrentBag<NpgsqlConnection> workflowBatchConnections = [];
    private readonly UnifiedDirectLane lane = new(dataSource);
    private int disposed;

    public Task WarmAsync(CancellationToken cancellationToken) =>
        this.lane.WarmAsync(cancellationToken);

    public ValueTask<DateTimeOffset?[]> TryClaimBatchFifoAsync(
        string pool,
        ReadOnlyMemory<AllocationRequest> requests,
        ReadOnlyMemory<byte[]> fingerprints,
        ReadOnlyMemory<Guid> workIds,
        ReadOnlyMemory<Guid> leaseIds,
        WorkflowPendingLimits pendingLimits,
        int poolCap,
        int tenantCap,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken) =>
        this.lane.ExecuteClaimBatchAsync(
            pool,
            requests,
            fingerprints,
            workIds,
            leaseIds,
            pendingLimits,
            poolCap,
            tenantCap,
            leaseDuration,
            cancellationToken);

    public ValueTask<bool[]> ExecuteCompleteBatchAsync(
        ReadOnlyMemory<string> tenants,
        ReadOnlyMemory<Guid> workIds,
        ReadOnlyMemory<Guid> leaseIds,
        ReadOnlyMemory<string> resultReferences,
        CancellationToken cancellationToken) =>
        this.lane.ExecuteCompleteBatchAsync(
            tenants,
            workIds,
            leaseIds,
            resultReferences,
            cancellationToken);

    public ValueTask<(bool[] Completed, DateTimeOffset?[] Admitted)> ExecuteCompleteAndClaimBatchAsync(
        string pool,
        ReadOnlyMemory<AllocationRequest> requests,
        ReadOnlyMemory<byte[]> fingerprints,
        ReadOnlyMemory<Guid> workIds,
        ReadOnlyMemory<Guid> leaseIds,
        WorkflowPendingLimits pendingLimits,
        int poolCap,
        int tenantCap,
        TimeSpan leaseDuration,
        ReadOnlyMemory<string> completeTenants,
        ReadOnlyMemory<Guid> completeWorkIds,
        ReadOnlyMemory<Guid> completeLeaseIds,
        ReadOnlyMemory<string> completeResults,
        CancellationToken cancellationToken) =>
        this.lane.ExecuteCompleteAndClaimBatchAsync(
            pool,
            requests,
            fingerprints,
            workIds,
            leaseIds,
            pendingLimits,
            poolCap,
            tenantCap,
            leaseDuration,
            completeTenants,
            completeWorkIds,
            completeLeaseIds,
            completeResults,
            cancellationToken);

    public async ValueTask<NpgsqlConnection> RentWorkflowBatchConnectionAsync()
    {
        while (this.workflowBatchConnections.TryTake(out var cached))
        {
            if (cached.State == ConnectionState.Open && Volatile.Read(ref this.disposed) == 0)
            {
                return cached;
            }

            await cached.DisposeAsync();
        }

        var conn = await dataSource.OpenConnectionAsync(CancellationToken.None);
        await using (var initCmd = new NpgsqlCommand("SET enable_seqscan = off; SET jit = off;", conn))
        {
            await initCmd.ExecuteNonQueryAsync(CancellationToken.None);
        }

        return conn;
    }

    public async ValueTask ReturnWorkflowBatchConnectionAsync(NpgsqlConnection connection, bool faulted)
    {
        if (faulted || connection.State != ConnectionState.Open || Volatile.Read(ref this.disposed) != 0)
        {
            await connection.DisposeAsync();
            return;
        }

        this.workflowBatchConnections.Add(connection);
    }

    public async ValueTask DisposeAsync()
    {
        Interlocked.Exchange(ref this.disposed, 1);
        while (this.workflowBatchConnections.TryTake(out var conn))
        {
            await conn.DisposeAsync();
        }

        await this.lane.DisposeAsync();
    }

    private sealed class UnifiedDirectLane(NpgsqlDataSource laneDataSource) : IAsyncDisposable
    {
        private readonly SemaphoreSlim gate = new(1, 1);
        private readonly int[] claimOrdsBuffer = new int[MaxDirectLaneBatchSize];
        private readonly string[] claimTenantsBuffer = new string[MaxDirectLaneBatchSize];
        private readonly string[] claimScopesBuffer = new string[MaxDirectLaneBatchSize];
        private readonly long[] claimGensBuffer = new long[MaxDirectLaneBatchSize];
        private readonly Guid[] claimInvsBuffer = new Guid[MaxDirectLaneBatchSize];
        private readonly string[] claimOpKeysBuffer = new string[MaxDirectLaneBatchSize];
        private readonly byte[][] claimFpsBuffer = new byte[MaxDirectLaneBatchSize][];
        private readonly string[] claimPayloadsBuffer = new string[MaxDirectLaneBatchSize];
        private readonly DateTime[] claimDeadlinesBuffer = new DateTime[MaxDirectLaneBatchSize];
        private readonly Guid[] claimWorkIdsBuffer = new Guid[MaxDirectLaneBatchSize];
        private readonly Guid[] claimLeaseIdsBuffer = new Guid[MaxDirectLaneBatchSize];

        private readonly int[] compOrdsBuffer = new int[MaxDirectLaneBatchSize];
        private readonly string[] compTenantsBuffer = new string[MaxDirectLaneBatchSize];
        private readonly Guid[] compWorkIdsBuffer = new Guid[MaxDirectLaneBatchSize];
        private readonly Guid[] compLeaseIdsBuffer = new Guid[MaxDirectLaneBatchSize];
        private readonly string[] compResultsBuffer = new string[MaxDirectLaneBatchSize];

        private NpgsqlConnection? connection;
        private NpgsqlCommand? claimCommand;
        private NpgsqlCommand? completeCommand;
        private NpgsqlCommand? fusedCommand;
        private int lastClaimCount;
        private int lastCompCount;

        public async Task WarmAsync(CancellationToken cancellationToken)
        {
            await this.gate.WaitAsync(cancellationToken);
            try
            {
                if (this.connection is null || this.connection.State != ConnectionState.Open || this.claimCommand is null)
                {
                    await this.ResetAsync(cancellationToken);
                }
            }
            finally
            {
                this.gate.Release();
            }
        }

        public async ValueTask<DateTimeOffset?[]> ExecuteClaimBatchAsync(
            string pool,
            ReadOnlyMemory<AllocationRequest> requests,
            ReadOnlyMemory<byte[]> fingerprints,
            ReadOnlyMemory<Guid> workIds,
            ReadOnlyMemory<Guid> leaseIds,
            WorkflowPendingLimits pendingLimits,
            int poolCap,
            int tenantCap,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken)
        {
            int count = requests.Length;
            var admitted = new DateTimeOffset?[count];
            if (count == 0)
            {
                return admitted;
            }

            await this.gate.WaitAsync(cancellationToken);
            try
            {
                if (this.connection is null || this.connection.State != ConnectionState.Open || this.claimCommand is null)
                {
                    await this.ResetAsync(cancellationToken);
                }

                this.BindClaimBuffers(requests.Span, fingerprints.Span, workIds.Span, leaseIds.Span);
                BindClaimParameters(
                    this.claimCommand!,
                    pool,
                    count,
                    this.claimOrdsBuffer,
                    this.claimTenantsBuffer,
                    this.claimScopesBuffer,
                    this.claimGensBuffer,
                    this.claimInvsBuffer,
                    this.claimOpKeysBuffer,
                    this.claimFpsBuffer,
                    pendingLimits,
                    poolCap,
                    this.claimPayloadsBuffer,
                    this.claimDeadlinesBuffer,
                    this.claimWorkIdsBuffer,
                    this.claimLeaseIdsBuffer,
                    leaseDuration,
                    tenantCap);

                await using var reader = await this.claimCommand!.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    int ord = reader.GetInt32(0);
                    DateTime dt = reader.GetDateTime(1);
                    admitted[ord] = new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc));
                }

                return admitted;
            }
            catch (NpgsqlException)
            {
                await this.CloseQuietlyAsync();
                return new DateTimeOffset?[count];
            }
            finally
            {
                this.gate.Release();
            }
        }

        public async ValueTask<bool[]> ExecuteCompleteBatchAsync(
            ReadOnlyMemory<string> tenants,
            ReadOnlyMemory<Guid> workIds,
            ReadOnlyMemory<Guid> leaseIds,
            ReadOnlyMemory<string> resultReferences,
            CancellationToken cancellationToken)
        {
            int count = tenants.Length;
            var applied = new bool[count];
            if (count == 0)
            {
                return applied;
            }

            await this.gate.WaitAsync(cancellationToken);
            try
            {
                if (this.connection is null || this.connection.State != ConnectionState.Open || this.completeCommand is null)
                {
                    await this.ResetAsync(cancellationToken);
                }

                this.BindCompBuffers(tenants.Span, workIds.Span, leaseIds.Span, resultReferences.Span);
                BindCompParameters(
                    this.completeCommand!,
                    0,
                    count,
                    this.compOrdsBuffer,
                    this.compTenantsBuffer,
                    this.compWorkIdsBuffer,
                    this.compLeaseIdsBuffer,
                    this.compResultsBuffer);

                await using var reader = await this.completeCommand!.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    applied[reader.GetInt32(0)] = true;
                }

                return applied;
            }
            catch (NpgsqlException)
            {
                await this.CloseQuietlyAsync();
                return new bool[count];
            }
            finally
            {
                this.gate.Release();
            }
        }

        public async ValueTask<(bool[] Completed, DateTimeOffset?[] Admitted)> ExecuteCompleteAndClaimBatchAsync(
            string pool,
            ReadOnlyMemory<AllocationRequest> requests,
            ReadOnlyMemory<byte[]> fingerprints,
            ReadOnlyMemory<Guid> workIds,
            ReadOnlyMemory<Guid> leaseIds,
            WorkflowPendingLimits pendingLimits,
            int poolCap,
            int tenantCap,
            TimeSpan leaseDuration,
            ReadOnlyMemory<string> completeTenants,
            ReadOnlyMemory<Guid> completeWorkIds,
            ReadOnlyMemory<Guid> completeLeaseIds,
            ReadOnlyMemory<string> completeResults,
            CancellationToken cancellationToken)
        {
            int claimCount = requests.Length;
            int compCount = completeTenants.Length;
            var completed = new bool[compCount];
            var admitted = new DateTimeOffset?[claimCount];
            if (claimCount == 0 && compCount == 0)
            {
                return (completed, admitted);
            }

            await this.gate.WaitAsync(cancellationToken);
            try
            {
                if (this.connection is null || this.connection.State != ConnectionState.Open || this.fusedCommand is null)
                {
                    await this.ResetAsync(cancellationToken);
                }

                this.BindClaimBuffers(requests.Span, fingerprints.Span, workIds.Span, leaseIds.Span);
                this.BindCompBuffers(completeTenants.Span, completeWorkIds.Span, completeLeaseIds.Span, completeResults.Span);

                BindClaimParameters(
                    this.fusedCommand!,
                    pool,
                    claimCount,
                    this.claimOrdsBuffer,
                    this.claimTenantsBuffer,
                    this.claimScopesBuffer,
                    this.claimGensBuffer,
                    this.claimInvsBuffer,
                    this.claimOpKeysBuffer,
                    this.claimFpsBuffer,
                    pendingLimits,
                    poolCap,
                    this.claimPayloadsBuffer,
                    this.claimDeadlinesBuffer,
                    this.claimWorkIdsBuffer,
                    this.claimLeaseIdsBuffer,
                    leaseDuration,
                    tenantCap);
                BindCompParameters(
                    this.fusedCommand!,
                    17,
                    compCount,
                    this.compOrdsBuffer,
                    this.compTenantsBuffer,
                    this.compWorkIdsBuffer,
                    this.compLeaseIdsBuffer,
                    this.compResultsBuffer);

                await using var reader = await this.fusedCommand!.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    bool isComplete = reader.GetBoolean(0);
                    int ord = reader.GetInt32(1);
                    if (isComplete)
                    {
                        completed[ord] = true;
                    }
                    else
                    {
                        DateTime dt = reader.GetDateTime(2);
                        admitted[ord] = new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc));
                    }
                }

                return (completed, admitted);
            }
            catch (NpgsqlException)
            {
                await this.CloseQuietlyAsync();
                return (new bool[compCount], new DateTimeOffset?[claimCount]);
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

        private static void AddClaimParameters(NpgsqlCommand cmd)
        {
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<int>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ArraySegment<int>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = ArraySegment<string>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = ArraySegment<string>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<long>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = ArraySegment<long>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<Guid>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = ArraySegment<Guid>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = ArraySegment<string>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<byte[]>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, TypedValue = ArraySegment<byte[]>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 });
            cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 });
            cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = ArraySegment<string>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<DateTime>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, TypedValue = ArraySegment<DateTime>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<Guid>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = ArraySegment<Guid>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<Guid>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = ArraySegment<Guid>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = TimeSpan.FromMinutes(1) });
            cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 });
        }

        private static void AddCompParameters(NpgsqlCommand cmd)
        {
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<int>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ArraySegment<int>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = ArraySegment<string>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<Guid>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = ArraySegment<Guid>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<Guid>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = ArraySegment<Guid>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = ArraySegment<string>.Empty });
        }

        private static void BindClaimParameters(
            NpgsqlCommand cmd,
            string pool,
            int count,
            int[] ords,
            string[] tenants,
            string[] scopes,
            long[] gens,
            Guid[] invs,
            string[] opKeys,
            byte[][] fps,
            WorkflowPendingLimits pendingLimits,
            int poolCap,
            string[] payloads,
            DateTime[] deadlines,
            Guid[] workIds,
            Guid[] leaseIds,
            TimeSpan leaseDuration,
            int tenantCap)
        {
            ((NpgsqlParameter<string>)cmd.Parameters[0]).TypedValue = pool;
            ((NpgsqlParameter<ArraySegment<int>>)cmd.Parameters[1]).TypedValue = new ArraySegment<int>(ords, 0, count);
            ((NpgsqlParameter<ArraySegment<string>>)cmd.Parameters[2]).TypedValue = new ArraySegment<string>(tenants, 0, count);
            ((NpgsqlParameter<ArraySegment<string>>)cmd.Parameters[3]).TypedValue = new ArraySegment<string>(scopes, 0, count);
            ((NpgsqlParameter<ArraySegment<long>>)cmd.Parameters[4]).TypedValue = new ArraySegment<long>(gens, 0, count);
            ((NpgsqlParameter<ArraySegment<Guid>>)cmd.Parameters[5]).TypedValue = new ArraySegment<Guid>(invs, 0, count);
            ((NpgsqlParameter<ArraySegment<string>>)cmd.Parameters[6]).TypedValue = new ArraySegment<string>(opKeys, 0, count);
            ((NpgsqlParameter<ArraySegment<byte[]>>)cmd.Parameters[7]).TypedValue = new ArraySegment<byte[]>(fps, 0, count);
            ((NpgsqlParameter<int>)cmd.Parameters[8]).TypedValue = pendingLimits.Pool;
            ((NpgsqlParameter<int>)cmd.Parameters[9]).TypedValue = pendingLimits.PerTenant;
            ((NpgsqlParameter<int>)cmd.Parameters[10]).TypedValue = poolCap;
            ((NpgsqlParameter<ArraySegment<string>>)cmd.Parameters[11]).TypedValue = new ArraySegment<string>(payloads, 0, count);
            ((NpgsqlParameter<ArraySegment<DateTime>>)cmd.Parameters[12]).TypedValue = new ArraySegment<DateTime>(deadlines, 0, count);
            ((NpgsqlParameter<ArraySegment<Guid>>)cmd.Parameters[13]).TypedValue = new ArraySegment<Guid>(workIds, 0, count);
            ((NpgsqlParameter<ArraySegment<Guid>>)cmd.Parameters[14]).TypedValue = new ArraySegment<Guid>(leaseIds, 0, count);
            ((NpgsqlParameter<TimeSpan>)cmd.Parameters[15]).TypedValue = leaseDuration;
            ((NpgsqlParameter<int>)cmd.Parameters[16]).TypedValue = tenantCap;
        }

        private static void BindCompParameters(
            NpgsqlCommand cmd,
            int offset,
            int count,
            int[] ords,
            string[] tenants,
            Guid[] workIds,
            Guid[] leaseIds,
            string[] results)
        {
            ((NpgsqlParameter<ArraySegment<int>>)cmd.Parameters[offset]).TypedValue = new ArraySegment<int>(ords, 0, count);
            ((NpgsqlParameter<ArraySegment<string>>)cmd.Parameters[offset + 1]).TypedValue = new ArraySegment<string>(tenants, 0, count);
            ((NpgsqlParameter<ArraySegment<Guid>>)cmd.Parameters[offset + 2]).TypedValue = new ArraySegment<Guid>(workIds, 0, count);
            ((NpgsqlParameter<ArraySegment<Guid>>)cmd.Parameters[offset + 3]).TypedValue = new ArraySegment<Guid>(leaseIds, 0, count);
            ((NpgsqlParameter<ArraySegment<string>>)cmd.Parameters[offset + 4]).TypedValue = new ArraySegment<string>(results, 0, count);
        }

        private void BindClaimBuffers(
            ReadOnlySpan<AllocationRequest> reqSpan,
            ReadOnlySpan<byte[]> fpSpan,
            ReadOnlySpan<Guid> widSpan,
            ReadOnlySpan<Guid> lidSpan)
        {
            int count = reqSpan.Length;
            for (int i = 0; i < count; i++)
            {
                var req = reqSpan[i];
                this.claimOrdsBuffer[i] = i;
                this.claimTenantsBuffer[i] = req.Tenant;
                this.claimScopesBuffer[i] = req.Scope;
                this.claimGensBuffer[i] = req.Generation;
                this.claimInvsBuffer[i] = req.InvocationId;
                this.claimOpKeysBuffer[i] = req.OperationKey;
                this.claimFpsBuffer[i] = fpSpan[i];
                this.claimPayloadsBuffer[i] = req.Payload;
                this.claimDeadlinesBuffer[i] = DateTime.SpecifyKind(req.Deadline.UtcDateTime, DateTimeKind.Utc);
                this.claimWorkIdsBuffer[i] = widSpan[i];
                this.claimLeaseIdsBuffer[i] = lidSpan[i];
            }

            if (count < this.lastClaimCount)
            {
                int tail = this.lastClaimCount - count;
                this.claimTenantsBuffer.AsSpan(count, tail).Clear();
                this.claimScopesBuffer.AsSpan(count, tail).Clear();
                this.claimOpKeysBuffer.AsSpan(count, tail).Clear();
                this.claimFpsBuffer.AsSpan(count, tail).Clear();
                this.claimPayloadsBuffer.AsSpan(count, tail).Clear();
            }

            this.lastClaimCount = count;
        }

        private void BindCompBuffers(
            ReadOnlySpan<string> tSpan,
            ReadOnlySpan<Guid> widSpan,
            ReadOnlySpan<Guid> lidSpan,
            ReadOnlySpan<string> resSpan)
        {
            int count = tSpan.Length;
            for (int i = 0; i < count; i++)
            {
                this.compOrdsBuffer[i] = i;
                this.compTenantsBuffer[i] = tSpan[i];
                this.compWorkIdsBuffer[i] = widSpan[i];
                this.compLeaseIdsBuffer[i] = lidSpan[i];
                this.compResultsBuffer[i] = resSpan[i];
            }

            if (count < this.lastCompCount)
            {
                int tail = this.lastCompCount - count;
                this.compTenantsBuffer.AsSpan(count, tail).Clear();
                this.compResultsBuffer.AsSpan(count, tail).Clear();
            }

            this.lastCompCount = count;
        }

        private async Task ResetAsync(CancellationToken cancellationToken)
        {
            await this.CloseQuietlyAsync();
            var conn = await laneDataSource.OpenConnectionAsync(cancellationToken);
            await using (var initCmd = new NpgsqlCommand("SET enable_seqscan = off; SET jit = off;", conn))
            {
                await initCmd.ExecuteNonQueryAsync(cancellationToken);
            }

            var claimCmd = new NpgsqlCommand(PostgresAllocator.TryClaimBatchFifoUnnestSql, conn);
            AddClaimParameters(claimCmd);
            await claimCmd.PrepareAsync(cancellationToken);

            var compCmd = new NpgsqlCommand(PostgresAllocator.CompleteBatchFifoSucceededUnnestSql, conn);
            AddCompParameters(compCmd);
            await compCmd.PrepareAsync(cancellationToken);

            var fusedCmd = new NpgsqlCommand(PostgresAllocator.CompleteAndClaimBatchFifoUnnestSql, conn);
            AddClaimParameters(fusedCmd);
            AddCompParameters(fusedCmd);
            await fusedCmd.PrepareAsync(cancellationToken);

            this.connection = conn;
            this.claimCommand = claimCmd;
            this.completeCommand = compCmd;
            this.fusedCommand = fusedCmd;
        }

        private async Task CloseQuietlyAsync()
        {
            if (this.claimCommand is { } claimCmd)
            {
                this.claimCommand = null;
                await claimCmd.DisposeAsync();
            }

            if (this.completeCommand is { } compCmd)
            {
                this.completeCommand = null;
                await compCmd.DisposeAsync();
            }

            if (this.fusedCommand is { } fusedCmd)
            {
                this.fusedCommand = null;
                await fusedCmd.DisposeAsync();
            }

            if (this.connection is { } conn)
            {
                this.connection = null;
                await conn.DisposeAsync();
            }
        }
    }
}
