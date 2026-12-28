// =============================================================================
// <copyright file="ServerWorkflowStore.Recovery.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

/// <summary>
/// Classified server workflow persistence owner for recovery scans, lease rotation, quarantine, and 4.1.0 adoption scans.
/// </summary>
internal sealed partial class ServerWorkflowStore
{
    private const string ScanRecoverableCarriersSql = """
        WITH candidate_intents AS MATERIALIZED (
            SELECT i.tenant,
                   i.scope,
                   i.generation,
                   i.invocation_id,
                   i.work_id,
                   i.lease_id,
                   i.admitted_at,
                   i.payload,
                   i.pool
            FROM (
                SELECT ow.tenant, ow.invocation_id
                FROM bifrost_allocation.open_work AS ow
                WHERE ow.pool = ANY($1::text[])
                UNION ALL
                SELECT shw.tenant, shw.invocation_id
                FROM bifrost_allocation.shard_held_work AS shw
                WHERE shw.pool = ANY($1::text[])
            ) AS ow
            JOIN bifrost_allocation.intent AS i
              ON i.tenant = ow.tenant
             AND i.invocation_id = ow.invocation_id
            WHERE i.work_id IS NOT NULL
              AND i.pruned_at IS NULL
              AND i.outcome_kind IS NULL
              AND i.scope >= 'wf:' COLLATE "C"
              AND i.scope < 'wf;' COLLATE "C"
              AND ((i.lease_id IS NOT NULL AND i.lease_expires_at <= clock_timestamp())
                   OR (i.lease_id IS NULL AND (i.first_grant_after IS NULL OR i.first_grant_after <= clock_timestamp())))
              AND NOT EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.workflow_pending AS wp
                  WHERE wp.tenant = i.tenant
                    AND wp.invocation_id = i.invocation_id)
            UNION ALL
            SELECT fc.tenant,
                   fc.scope,
                   fc.generation,
                   fc.invocation_id,
                   fc.work_id,
                   fc.lease_id,
                   fc.admitted_at,
                   fc.payload,
                   fc.pool
            FROM (
                SELECT pta.pool,
                       pta.tenant,
                       (pta.active_count
                        - (
                           SELECT count(*)::int
                           FROM bifrost_server.workflow_slot AS ws
                           WHERE ws.tenant = pta.tenant
                             AND ws.pool = pta.pool
                        )
                        - (
                           SELECT count(*)::int
                           FROM bifrost_allocation.open_work AS owc
                           WHERE owc.tenant = pta.tenant
                             AND owc.pool = pta.pool
                        )
                        - (
                           SELECT count(*)::int
                           FROM bifrost_allocation.shard_held_work AS shwc
                           WHERE shwc.tenant = pta.tenant
                             AND shwc.pool = pta.pool
                        )) AS fast_carriers
                FROM bifrost_allocation.pool_tenant_active AS pta
                WHERE pta.pool = ANY($1::text[])
                  AND pta.active_count > 0
                  AND EXISTS (
                      SELECT 1
                      FROM bifrost_allocation.intent AS wf_probe
                      WHERE wf_probe.tenant = pta.tenant
                        AND wf_probe.pool = pta.pool
                        AND wf_probe.scope >= 'wf:' COLLATE "C"
                        AND wf_probe.scope < 'wf;' COLLATE "C")
                OFFSET 0
            ) AS active_pta
            CROSS JOIN LATERAL (
                WITH recent AS MATERIALIZED (
                    SELECT i.tenant,
                           i.scope,
                           i.generation,
                           i.invocation_id,
                           i.work_id,
                           i.lease_id,
                           i.lease_expires_at,
                           i.first_grant_after,
                           i.admitted_at,
                           i.payload,
                           i.pool,
                           (i.pool = active_pta.pool
                            AND i.pruned_at IS NULL
                            AND i.outcome_kind IS NULL
                            AND i.dispatch_shard IS NULL
                            AND i.fast_claim
                            AND i.supervisor_retry_at IS NULL
                            AND i.fairness_key IS NULL) AS live
                    FROM bifrost_allocation.intent AS i
                    WHERE active_pta.fast_carriers > 0
                      AND i.tenant = active_pta.tenant
                      AND i.work_id IS NOT NULL
                    ORDER BY i.work_id DESC
                    LIMIT 128
                )
                SELECT r.tenant, r.scope, r.generation, r.invocation_id, r.work_id, r.lease_id, r.lease_expires_at, r.first_grant_after, r.admitted_at, r.payload, r.pool
                FROM recent AS r
                WHERE r.live
                UNION ALL
                SELECT i.tenant, i.scope, i.generation, i.invocation_id, i.work_id, i.lease_id, i.lease_expires_at, i.first_grant_after, i.admitted_at, i.payload, i.pool
                FROM bifrost_allocation.intent AS i
                WHERE active_pta.fast_carriers > 0
                  AND (SELECT count(*) = 128 AND count(*) FILTER (WHERE live) < active_pta.fast_carriers FROM recent)
                  AND i.tenant = active_pta.tenant
                  AND i.pool = active_pta.pool
                  AND i.work_id IS NOT NULL
                  AND i.work_id < (SELECT work_id FROM recent ORDER BY work_id LIMIT 1)
                  AND i.pruned_at IS NULL
                  AND i.outcome_kind IS NULL
                  AND i.dispatch_shard IS NULL
                  AND i.fast_claim
                  AND i.supervisor_retry_at IS NULL
                  AND i.fairness_key IS NULL
            ) AS fc
            WHERE active_pta.fast_carriers > 0
              AND fc.scope >= 'wf:' COLLATE "C"
              AND fc.scope < 'wf;' COLLATE "C"
              AND ((fc.lease_id IS NOT NULL AND fc.lease_expires_at <= clock_timestamp())
                   OR (fc.lease_id IS NULL AND (fc.first_grant_after IS NULL OR fc.first_grant_after <= clock_timestamp())))
              AND NOT EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.workflow_pending AS wp
                  WHERE wp.tenant = fc.tenant
                    AND wp.invocation_id = fc.invocation_id)
        ),
        parsed_carriers AS MATERIALIZED (
            SELECT ci.tenant,
                   ci.scope AS allocator_scope,
                   ci.generation,
                   ci.invocation_id,
                   ci.work_id,
                   ci.lease_id,
                   ci.admitted_at,
                   ci.payload,
                   ci.pool,
                   regexp_match(ci.scope, '^wf:(.+?)@([0-9]{1,10}):(.+)$') AS m
            FROM candidate_intents AS ci
            WHERE ($2::text IS NULL OR (ci.tenant COLLATE "C", ci.work_id) > ($2 COLLATE "C", $3::uuid))
        )
        SELECT r.tenant,
               r.workflow_name,
               r.workflow_version,
               r.scope,
               r.deployment_id,
               r.graph_digest,
               r.generation,
               r.revision,
               FALSE AS checkpoint_stale,
               pc.invocation_id,
               pc.work_id,
               pc.lease_id,
               pc.admitted_at,
               pc.payload,
               TRUE AS lease_recoverable,
               TRUE AS has_open_intent,
               COALESCE(r.current_node, cp.node_key),
               COALESCE(r.current_effect_scope, cp.effect_scope),
               cp.state_envelope::text,
               cp.loop_iterations::text,
               COALESCE(r.staged_dispatch::text, cp.staged_dispatch::text) AS staged_json,
               pc.pool
        FROM parsed_carriers AS pc
        CROSS JOIN LATERAL (
            SELECT wr.tenant,
                   wr.workflow_name,
                   wr.workflow_version,
                   wr.scope,
                   wr.run_id,
                   wr.deployment_id,
                   wr.graph_digest,
                   wr.generation,
                   wr.revision,
                   wr.current_node,
                   wr.current_effect_scope,
                   wr.staged_dispatch,
                   wr.active_work_id
            FROM bifrost_server.workflow_run AS wr
            WHERE pc.m IS NOT NULL
              AND pc.m[2]::bigint <= 2147483647
              AND wr.tenant = pc.tenant COLLATE "C"
              AND wr.workflow_name = pc.m[1] COLLATE "C"
              AND wr.workflow_version = pc.m[2]::int
              AND wr.scope = pc.m[3] COLLATE "C"
              AND wr.generation = pc.generation
              AND wr.status = 'Running'
              AND NOT EXISTS (
                  SELECT 1
                  FROM bifrost_server.workflow_slot AS s
                  WHERE s.tenant = wr.tenant
                    AND s.work_id = wr.active_work_id)
              AND NOT EXISTS (
                  SELECT 1
                  FROM bifrost_server.workflow_queue AS wq
                  WHERE wq.tenant = wr.tenant
                    AND wq.workflow_name = wr.workflow_name
                    AND wq.workflow_version = wr.workflow_version
                    AND wq.scope = wr.scope)
            OFFSET 0
        ) AS r
        LEFT JOIN LATERAL (
            SELECT wc.node_key, wc.effect_scope, wc.state_envelope, wc.loop_iterations, wc.staged_dispatch
            FROM bifrost_server.workflow_checkpoint AS wc
            WHERE wc.run_id = r.run_id
            ORDER BY wc.revision DESC
            LIMIT 1
        ) AS cp ON TRUE
        WHERE NOT EXISTS (
            SELECT 1
            FROM bifrost_allocation.intent AS newer
            WHERE newer.tenant = pc.tenant
              AND newer.scope = pc.allocator_scope
              AND newer.generation = pc.generation
              AND newer.pool = ANY($1::text[])
              AND newer.work_id IS NOT NULL
              AND newer.pruned_at IS NULL
              AND ((newer.work_id = r.active_work_id AND pc.work_id IS DISTINCT FROM r.active_work_id AND newer.outcome_kind IS NULL)
                   OR newer.admitted_at > pc.admitted_at))
        ORDER BY pc.tenant COLLATE "C", pc.work_id
        LIMIT $4
        """;

    private const string ScanUnadmittedCheckpointsSql = """
        SELECT * FROM (
        SELECT r.tenant,
               r.workflow_name,
               r.workflow_version,
               r.scope,
               r.deployment_id,
               r.graph_digest,
               r.generation,
               r.revision,
               r.updated_at <= clock_timestamp() - $2 AS checkpoint_stale,
               i.invocation_id,
               i.work_id,
               i.lease_id,
               i.admitted_at,
               i.payload,
               FALSE AS lease_recoverable,
               (i.invocation_id IS NOT NULL AND i.outcome_kind IS NULL) AS has_open_intent,
               COALESCE(r.current_node, cp.node_key),
               COALESCE(r.current_effect_scope, cp.effect_scope),
               cp.state_envelope::text,
               cp.loop_iterations::text,
               COALESCE(r.staged_dispatch::text, cp.staged_dispatch::text) AS staged_json,
               i.pool
        FROM bifrost_server.workflow_run AS r
        LEFT JOIN LATERAL (
            SELECT li.invocation_id,
                   li.work_id,
                   li.lease_id,
                   li.outcome_kind,
                   li.admitted_at,
                   li.payload,
                   li.pool
            FROM bifrost_allocation.intent AS li
            WHERE li.tenant = r.tenant
              AND li.scope = ('wf:' || r.workflow_name || '@' || r.workflow_version::text || ':' || r.scope)
              AND li.generation = r.generation
              AND li.pool = ANY($1::text[])
              AND li.pruned_at IS NULL
              AND (li.work_id IS NOT NULL
                OR EXISTS (
                    SELECT 1
                    FROM bifrost_allocation.workflow_pending AS wp
                    WHERE wp.tenant = li.tenant
                      AND wp.invocation_id = li.invocation_id
                      AND wp.pool = li.pool))
            ORDER BY (li.work_id = r.active_work_id) DESC NULLS LAST, li.admitted_at DESC
            LIMIT 1
        ) AS i ON TRUE
        LEFT JOIN LATERAL (
            SELECT wc.node_key, wc.effect_scope, wc.state_envelope, wc.loop_iterations, wc.staged_dispatch
            FROM bifrost_server.workflow_checkpoint AS wc
            WHERE wc.run_id = r.run_id
            ORDER BY wc.revision DESC
            LIMIT 1
        ) AS cp ON TRUE
        WHERE r.status = 'Running'
          AND ($8::timestamptz IS NULL OR r.started_at < $8)
          AND ($3::text IS NULL OR (r.tenant COLLATE "C", r.workflow_name COLLATE "C", r.workflow_version, r.scope COLLATE "C") > ($3 COLLATE "C", $4 COLLATE "C", $5::int, $6 COLLATE "C"))
          AND NOT EXISTS (
              SELECT 1
              FROM bifrost_server.workflow_slot AS s
              WHERE s.tenant = r.tenant
                AND s.work_id = r.active_work_id)
          AND NOT EXISTS (
              SELECT 1
              FROM bifrost_server.workflow_queue AS wq
              WHERE wq.tenant = r.tenant
                AND wq.workflow_name = r.workflow_name
                AND wq.workflow_version = r.workflow_version
                AND wq.scope = r.scope)
        ) AS q
        WHERE q.staged_json IS NOT NULL
        ORDER BY q.tenant COLLATE "C", q.workflow_name COLLATE "C", q.workflow_version, q.scope COLLATE "C"
        LIMIT $7
        """;

    private const string RotateLeaseForRetrySql = """
        WITH locked_run AS MATERIALIZED (
            SELECT 1 AS ok
            FROM (
                SELECT k.*
                FROM bifrost_server.workflow_run AS k
                WHERE $6::text IS NOT NULL
                  AND k.tenant = $1
                  AND k.workflow_name = $6
                  AND k.workflow_version = $7
                  AND k.scope >= $8
                  AND k.scope <= $8
                ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                LIMIT 1
            ) AS wr
            WHERE wr.generation = $9
              AND wr.status = 'Running'
            FOR NO KEY UPDATE
        ),
        rotated AS (
            UPDATE bifrost_allocation.intent AS i
            SET lease_id = $4,
                fast_lease_id = CASE WHEN i.fast_claim AND i.fast_lease_id IS NOT NULL THEN $4 ELSE i.fast_lease_id END,
                lease_expires_at = clock_timestamp() + $5
            FROM (
                SELECT 1 AS ok WHERE $6::text IS NULL
                UNION ALL
                SELECT ok FROM locked_run
            ) AS gate
            WHERE i.tenant = $1
              AND i.work_id = $2
              AND i.lease_id = $3
              AND i.outcome_kind IS NULL
            RETURNING i.lease_expires_at
        ),
        bumped AS (
            UPDATE bifrost_server.workflow_run
            SET attempt = attempt + 1
            FROM rotated
            WHERE $6::text IS NOT NULL
              AND tenant = $1
              AND workflow_name = $6
              AND workflow_version = $7
              AND scope = $8
              AND generation = $9
              AND status = 'Running'
        )
        SELECT lease_expires_at FROM rotated
        """;

    private const string LockExpiredOrYieldedIntentForRecoverySql = """
        SELECT admitted_at
        FROM bifrost_allocation.intent AS i
        WHERE i.tenant = $1
          AND i.work_id = $2
          AND i.outcome_kind IS NULL
          AND (
              (i.lease_id IS NOT NULL AND i.lease_expires_at <= clock_timestamp() AND ($3::uuid IS NOT NULL AND i.lease_id = $3))
              OR (i.lease_id IS NULL AND $3::uuid IS NULL AND (i.first_grant_after IS NULL OR i.first_grant_after <= clock_timestamp())
                  AND NOT EXISTS (
                      SELECT 1
                      FROM bifrost_allocation.workflow_pending AS wp
                      WHERE wp.tenant = i.tenant AND wp.invocation_id = i.invocation_id))
          )
        FOR NO KEY UPDATE
        """;

    private const string RotateLockedRecoveredIntentSql = """
        UPDATE bifrost_allocation.intent
        SET lease_id = $3,
            fast_lease_id = CASE WHEN fast_claim AND fast_lease_id IS NOT NULL THEN $3 ELSE fast_lease_id END,
            lease_expires_at = clock_timestamp() + $4,
            first_grant_after = NULL,
            payload = $5,
            ever_leased = TRUE
        WHERE tenant = $1
          AND work_id = $2
          AND outcome_kind IS NULL
        RETURNING admitted_at, lease_expires_at
        """;

    private const string CompleteRecoveredIntentSql = """
        WITH updated AS (
            UPDATE bifrost_allocation.intent AS i
            SET external_recheck_at = NULL,
                outcome_kind = $4,
                revision = i.revision + 1,
                lease_id = NULL,
                lease_expires_at = NULL
            WHERE i.tenant = $1
              AND i.work_id = $2
              AND i.lease_id = $3
              AND i.outcome_kind IS NULL
            RETURNING i.tenant, i.work_id, i.revision
        )
        INSERT INTO bifrost_allocation.outcome
            (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
        SELECT u.tenant, u.work_id, u.revision, $4, $5, $6, $3, clock_timestamp()
        FROM updated AS u
        """;

    private const string ScanUnadoptedWaitsSql = """
        SELECT wr.tenant, wr.workflow_name, wr.workflow_version, wr.scope, wr.deployment_id, wr.graph_digest, wr.generation,
               wr.revision, wr.current_node, wr.updated_at, cp.state_envelope::text, cp.loop_iterations::text
        FROM bifrost_server.workflow_run AS wr
        LEFT JOIN bifrost_server.workflow_checkpoint AS cp ON cp.run_id = wr.run_id AND cp.revision = wr.revision
        WHERE wr.status = 'Waiting'
          AND wr.service_schema = ''
          AND wr.lease_id IS NULL
          AND (wr.tenant, wr.workflow_name, wr.workflow_version, wr.scope) > ($1, $2, $3, $4)
          AND NOT EXISTS (
              SELECT 1 FROM bifrost_server.workflow_signal_cursor AS v
              WHERE v.tenant = wr.tenant AND v.workflow_name = wr.workflow_name AND v.workflow_version = wr.workflow_version
                AND v.scope = wr.scope AND v.generation = wr.generation AND v.revision = wr.revision)
          AND NOT EXISTS (
              SELECT 1 FROM bifrost_server.workflow_approval AS v
              WHERE v.tenant = wr.tenant AND v.workflow_name = wr.workflow_name AND v.workflow_version = wr.workflow_version
                AND v.scope = wr.scope AND v.generation = wr.generation AND v.revision = wr.revision)
          AND NOT EXISTS (
              SELECT 1 FROM bifrost_server.workflow_timer AS v
              WHERE v.tenant = wr.tenant AND v.workflow_name = wr.workflow_name AND v.workflow_version = wr.workflow_version
                AND v.scope = wr.scope AND v.generation = wr.generation AND v.revision = wr.revision)
          AND NOT EXISTS (
              SELECT 1 FROM bifrost_server.workflow_join_barrier AS b
              WHERE b.parent_run_id = wr.run_id AND b.generation = wr.generation AND b.parent_revision = wr.revision)
          AND NOT EXISTS (
              SELECT 1 FROM bifrost_server.workflow_child_link AS l
              WHERE l.parent_run_id = wr.run_id AND l.parent_generation = wr.generation AND l.parent_revision = wr.revision)
          AND NOT EXISTS (
              SELECT 1 FROM bifrost_server.workflow_queue AS q
              WHERE q.tenant = wr.tenant AND q.workflow_name = wr.workflow_name AND q.workflow_version = wr.workflow_version
                AND q.scope = wr.scope AND q.queue_kind = 1)
        ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
        LIMIT $5
        """;

    private const string ScanUnnamedWaitsWithSignalsSql = """
        SELECT DISTINCT sc.tenant, sc.workflow_name, sc.workflow_version, sc.scope
        FROM bifrost_server.workflow_signal_cursor AS sc
        JOIN bifrost_server.workflow_run AS wr
          ON wr.tenant = sc.tenant AND wr.workflow_name = sc.workflow_name AND wr.workflow_version = sc.workflow_version
         AND wr.scope = sc.scope AND wr.generation = sc.generation AND wr.revision = sc.revision
        WHERE sc.status = 'Pending'
          AND sc.signal_name = $1
          AND sc.service_schema = ''
          AND wr.status = 'Waiting'
          AND EXISTS (
              SELECT 1 FROM bifrost_server.workflow_signal AS s
              WHERE s.tenant = sc.tenant AND s.workflow_name = sc.workflow_name AND s.workflow_version = sc.workflow_version
                AND s.scope = sc.scope AND NOT s.consumed)
        """;

    internal static async Task<(List<ServerWorkflowRuntime.RecoverableWorkflowCandidate> Candidates, bool SawFreshUnadmitted)> ScanRecoverableWorkflowCandidatesAsync(
        NpgsqlDataSource dataSource,
        string[] pools,
        int effectivePageSize,
        bool shouldScanUnadmitted,
        TimeSpan checkpointGrace,
        DateTimeOffset? unadmittedStartedBeforeUtc,
        CancellationToken cancellationToken)
    {
        var candidates = new List<ServerWorkflowRuntime.RecoverableWorkflowCandidate>();
        HashSet<(string Tenant, string Name, int Version, string Scope)>? seenRunKeys = null;
        bool sawFreshUnadmitted = false;

        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        string? afterCarrierTenant = null;
        Guid afterCarrierWorkId = Guid.Empty;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await using var carrierCmd = new PlannerPinnedCommand(ScanRecoverableCarriersSql, conn);
            carrierCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = pools });
            carrierCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)afterCarrierTenant ?? DBNull.Value });
            carrierCmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = afterCarrierWorkId });
            carrierCmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = effectivePageSize });

            int pageRows = 0;
            await using (var reader = await carrierCmd.ExecuteReaderAsync(cancellationToken))
            {
                while (await reader.ReadAsync(cancellationToken))
                {
                    pageRows++;
                    var (candidate, _, _) = await ReadRecoverableCandidateRowAsync(reader, cancellationToken);
                    afterCarrierTenant = candidate.Tenant;
                    afterCarrierWorkId = candidate.WorkId ?? Guid.Empty;
                    (seenRunKeys ??= []).Add((candidate.Tenant, candidate.WorkflowName, candidate.WorkflowVersion, candidate.Scope));
                    candidates.Add(candidate);
                }
            }

            if (pageRows < effectivePageSize)
            {
                break;
            }
        }

        if (shouldScanUnadmitted)
        {
            string? afterTenant = null;
            string? afterWfName = null;
            int? afterWfVer = null;
            string? afterScope = null;

            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await using var cmd = new PlannerPinnedCommand(ScanUnadmittedCheckpointsSql, conn);
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = pools });
                cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = checkpointGrace });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)afterTenant ?? DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)afterWfName ?? DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = afterWfVer is { } v ? v : DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)afterScope ?? DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = effectivePageSize });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = unadmittedStartedBeforeUtc is { } cutoff ? cutoff : DBNull.Value });

                int pageRows = 0;
                await using (var reader = await cmd.ExecuteReaderAsync(cancellationToken))
                {
                    while (await reader.ReadAsync(cancellationToken))
                    {
                        pageRows++;
                        var (candidate, checkpointStale, hasOpenIntent) = await ReadRecoverableCandidateRowAsync(reader, cancellationToken);
                        afterTenant = candidate.Tenant;
                        afterWfName = candidate.WorkflowName;
                        afterWfVer = candidate.WorkflowVersion;
                        afterScope = candidate.Scope;

                        if (hasOpenIntent || !checkpointStale)
                        {
                            sawFreshUnadmitted = true;
                            continue;
                        }

                        if (seenRunKeys is not null &&
                            !seenRunKeys.Add((candidate.Tenant, candidate.WorkflowName, candidate.WorkflowVersion, candidate.Scope)))
                        {
                            continue;
                        }

                        candidates.Add(candidate);
                    }
                }

                if (pageRows < effectivePageSize)
                {
                    break;
                }
            }
        }

        return (candidates, sawFreshUnadmitted);
    }

    internal static async Task<AllocationLease?> TryRotateStepLeaseForRetryAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        Guid workId,
        Guid currentLeaseId,
        Guid nextLeaseId,
        TimeSpan leaseDuration,
        string payloadJson,
        string? wfName,
        int wfVersion,
        string? wfScope,
        long wfGeneration,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(RotateLeaseForRetrySql, conn);
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = tenant });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = workId });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = currentLeaseId });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = nextLeaseId });
        cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = leaseDuration });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)wfName ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = wfName is not null ? wfVersion : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)wfScope ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = wfName is not null ? wfGeneration : DBNull.Value });

        object? scalar = await cmd.ExecuteScalarAsync(cancellationToken);
        return scalar switch
        {
            DateTimeOffset expiresAt => new AllocationLease(workId, nextLeaseId, expiresAt, payloadJson),
            DateTime dt => new AllocationLease(workId, nextLeaseId, new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)), payloadJson),
            _ => null,
        };
    }

    /// <summary>
    /// Ends an attempt whose result is lost and whose lease is on a carrier intent: the intent gets a new lease id when no
    /// effect of the attempt is open.
    /// </summary>
    /// <remarks>
    /// The transaction locks the run and then the intent. The call that opens an effect permit locks the intent and reads
    /// its lease id, so a permit is open before this transaction, which then sees it, or it does not open.
    /// </remarks>
    /// <returns>The end of the lease, or null when it did not change, and whether an effect of the attempt is open.</returns>
    internal static async Task<(DateTimeOffset? ExpiresAt, bool EffectOpen)> TryEndCarrierAttemptAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        WorkflowKernel.Run run,
        Guid invocationId,
        Guid workId,
        Guid leaseId,
        Guid nextLeaseId,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await using (var lockRun = new NpgsqlCommand(
            """
            SELECT 1
            FROM (
                SELECT k.*
                FROM bifrost_server.workflow_run AS k
                WHERE k.tenant = $1 AND k.workflow_name = $2 AND k.workflow_version = $3
                  AND k.scope >= $4 AND k.scope <= $4
                ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                LIMIT 1
            ) AS wr
            WHERE wr.generation = $5 AND wr.status = 'Running'
            FOR NO KEY UPDATE
            """,
            conn,
            tx))
        {
            lockRun.Parameters.AddWithValue(tenant);
            lockRun.Parameters.AddWithValue(run.WorkflowName);
            lockRun.Parameters.AddWithValue(run.WorkflowVersion);
            lockRun.Parameters.AddWithValue(run.Scope);
            lockRun.Parameters.AddWithValue(run.Generation);
            if (await lockRun.ExecuteScalarAsync(cancellationToken) is null)
            {
                return (null, false);
            }
        }

        await using (var lockIntent = new NpgsqlCommand(
            """
            SELECT 1
            FROM bifrost_allocation.intent
            WHERE tenant = $1 AND work_id = $2 AND lease_id = $3 AND outcome_kind IS NULL
            FOR NO KEY UPDATE
            """,
            conn,
            tx))
        {
            lockIntent.Parameters.AddWithValue(tenant);
            lockIntent.Parameters.AddWithValue(workId);
            lockIntent.Parameters.AddWithValue(leaseId);
            if (await lockIntent.ExecuteScalarAsync(cancellationToken) is null)
            {
                return (null, false);
            }
        }

        if (await ServerStepStore.HasUnconfirmedExternalEffectsInTransactionAsync(tx, tenant, invocationId, workId, cancellationToken))
        {
            return (null, true);
        }

        await using var end = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.intent AS i
            SET lease_id = $4,
                fast_lease_id = CASE WHEN i.fast_claim AND i.fast_lease_id IS NOT NULL THEN $4 ELSE i.fast_lease_id END,
                lease_expires_at = t.now + $5
            FROM (SELECT clock_timestamp() AS now OFFSET 0) AS t
            WHERE i.tenant = $1 AND i.work_id = $2 AND i.lease_id = $3 AND i.lease_expires_at > t.now
            RETURNING i.lease_expires_at
            """,
            conn,
            tx);
        end.Parameters.AddWithValue(tenant);
        end.Parameters.AddWithValue(workId);
        end.Parameters.AddWithValue(leaseId);
        end.Parameters.AddWithValue(nextLeaseId);
        end.Parameters.AddWithValue(NpgsqlDbType.Interval, leaseDuration);
        DateTimeOffset expiresAt;
        await using (var reader = await end.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken))
            {
                return (null, false);
            }

            expiresAt = await reader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken);
        }

        await tx.CommitAsync(cancellationToken);
        return (expiresAt, false);
    }

    internal static async Task<RecoveredIntentClaimResult> TryClaimOrQuarantineRecoveredIntentAsync(
        NpgsqlDataSource dataSource,
        ServerWorkflowRuntime.RecoverableWorkflowCandidate candidate,
        Guid invocationId,
        Guid workId,
        Guid newLeaseId,
        TimeSpan leaseDuration,
        string updatedPayload,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);

        await using (var lockRunCmd = new NpgsqlCommand(
            """
            SELECT 1
            FROM bifrost_server.workflow_run
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
              AND generation = $5
              AND revision = $6
              AND status = 'Running'
            FOR NO KEY UPDATE
            """,
            conn,
            tx))
        {
            lockRunCmd.Parameters.AddWithValue(candidate.Tenant);
            lockRunCmd.Parameters.AddWithValue(candidate.WorkflowName);
            lockRunCmd.Parameters.AddWithValue(candidate.WorkflowVersion);
            lockRunCmd.Parameters.AddWithValue(candidate.Scope);
            lockRunCmd.Parameters.AddWithValue(candidate.Generation);
            lockRunCmd.Parameters.AddWithValue(candidate.Revision);
            if (await lockRunCmd.ExecuteScalarAsync(cancellationToken) is null)
            {
                await tx.RollbackAsync(cancellationToken);
                return RecoveredIntentClaimResult.Skipped();
            }
        }

        await using (var lockCmd = new NpgsqlCommand(LockExpiredOrYieldedIntentForRecoverySql, conn, tx))
        {
            lockCmd.Parameters.AddWithValue(candidate.Tenant);
            lockCmd.Parameters.AddWithValue(workId);
            lockCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = (object?)candidate.PriorLeaseId ?? DBNull.Value });
            await using var lockReader = await lockCmd.ExecuteReaderAsync(cancellationToken);
            if (!await lockReader.ReadAsync(cancellationToken))
            {
                await tx.RollbackAsync(cancellationToken);
                return RecoveredIntentClaimResult.Skipped();
            }
        }

        bool unconfirmed = await ServerStepStore.HasUnconfirmedExternalEffectsInTransactionAsync(
            tx,
            candidate.Tenant,
            invocationId,
            workId,
            cancellationToken);
        if (unconfirmed)
        {
            await QuarantineRecoveredWorkflowInTransactionAsync(tx, candidate, workId, cancellationToken);
            await tx.CommitAsync(cancellationToken);
            return RecoveredIntentClaimResult.Quarantined();
        }

        DateTimeOffset admittedAt;
        DateTimeOffset expiresAt;
        await using (var claimCmd = new NpgsqlCommand(RotateLockedRecoveredIntentSql, conn, tx))
        {
            claimCmd.Parameters.AddWithValue(candidate.Tenant);
            claimCmd.Parameters.AddWithValue(workId);
            claimCmd.Parameters.AddWithValue(newLeaseId);
            claimCmd.Parameters.AddWithValue(leaseDuration);
            claimCmd.Parameters.AddWithValue(updatedPayload);

            await using var reader = await claimCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                await tx.RollbackAsync(cancellationToken);
                return RecoveredIntentClaimResult.Skipped();
            }

            admittedAt = await reader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken);
            expiresAt = await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
        }

        int recoveredAttempt = 1;
        await using (var bumpRunAttemptCmd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET attempt = attempt + 1
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
              AND generation = $5
              AND revision = $6
              AND status = 'Running'
            RETURNING attempt
            """,
            conn,
            tx))
        {
            bumpRunAttemptCmd.Parameters.AddWithValue(candidate.Tenant);
            bumpRunAttemptCmd.Parameters.AddWithValue(candidate.WorkflowName);
            bumpRunAttemptCmd.Parameters.AddWithValue(candidate.WorkflowVersion);
            bumpRunAttemptCmd.Parameters.AddWithValue(candidate.Scope);
            bumpRunAttemptCmd.Parameters.AddWithValue(candidate.Generation);
            bumpRunAttemptCmd.Parameters.AddWithValue(candidate.Revision);
            if (await bumpRunAttemptCmd.ExecuteScalarAsync(cancellationToken) is int storedAttempt)
            {
                recoveredAttempt = storedAttempt;
            }
        }

        await tx.CommitAsync(cancellationToken);
        return RecoveredIntentClaimResult.Claimed(admittedAt, expiresAt, recoveredAttempt);
    }

    internal static async Task CompleteRecoveredIntentAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        Guid doneWorkId,
        Guid doneLeaseId,
        short kindCode,
        string? resultRef,
        string? reason)
    {
        await using var conn = await dataSource.OpenConnectionAsync(CancellationToken.None);
        await using var cmd = new NpgsqlCommand(CompleteRecoveredIntentSql, conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(doneWorkId);
        cmd.Parameters.AddWithValue(doneLeaseId);
        cmd.Parameters.AddWithValue(kindCode);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)resultRef ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)reason ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync(CancellationToken.None);
    }

    internal static async Task<UnadmittedCheckResult> CheckExistingUnadmittedIntentAsync(
        NpgsqlDataSource dataSource,
        ServerWorkflowRuntime.RecoverableWorkflowCandidate candidate,
        string[] recoverablePools,
        string defaultPool,
        string allocatorScope,
        string allocatorOperationKey,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var existsCmd = candidate.IntentPool is not null
            ? new NpgsqlCommand(
                """
                SELECT i.pool
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = $1
                  AND i.pool = $2
                  AND i.scope = $3
                  AND i.operation_key = $4
                LIMIT 1
                """,
                conn)
            : new NpgsqlCommand(
                """
                SELECT i.pool
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = $1
                  AND i.pool = ANY($2::text[])
                  AND i.scope = $3
                  AND i.operation_key = $4
                LIMIT 1
                """,
                conn);
        existsCmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = candidate.Tenant });
        if (candidate.IntentPool is { } poolParam)
        {
            existsCmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = poolParam });
        }
        else
        {
            existsCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = recoverablePools });
        }

        existsCmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = allocatorScope });
        existsCmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = allocatorOperationKey });
        if (await existsCmd.ExecuteScalarAsync(cancellationToken) is not string matchedPool)
        {
            return UnadmittedCheckResult.Missing;
        }

        if (candidate.WorkId is not Guid workId || candidate.InvocationId is not Guid invocationId ||
            candidate.IntentPayloadJson is null)
        {
            return UnadmittedCheckResult.Exists;
        }

        string resolvedPool = candidate.IntentPool ?? matchedPool;
        await using var command = new NpgsqlCommand(
            """
            WITH matched AS MATERIALIZED (
                SELECT i.work_id, i.generation, i.payload AS raw_payload,
                       CASE WHEN pg_input_is_valid(i.payload, 'jsonb') THEN i.payload::jsonb END AS payload
                FROM bifrost_allocation.intent i
                JOIN bifrost_allocation.generation g
                  ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                WHERE i.tenant = $1 AND i.pool = $2 AND i.scope = $3 AND i.operation_key = $4
                  AND i.generation = $5 AND i.invocation_id = $6 AND i.work_id = $7
                  AND i.outcome_kind = 1 AND i.lease_id IS NULL AND i.pruned_at IS NULL
                FOR SHARE OF i, g
            ), quarantined AS (
                UPDATE bifrost_server.workflow_run AS r
                SET status = 'ReviewRequired', revision = r.revision + 1, updated_at = clock_timestamp()
                FROM matched m, bifrost_server.workflow_checkpoint cp
                WHERE r.tenant = $1 AND r.workflow_name = $8 AND r.workflow_version = $9 AND r.scope = $10
                  AND r.generation = m.generation AND r.revision = $11 AND r.status = 'Running'
                  AND cp.run_id = r.run_id AND cp.generation = r.generation AND cp.revision = r.revision
                  AND cp.node_key = r.current_node AND cp.effect_scope = $12
                  AND (m.raw_payload = '' OR (
                      m.payload->>'kind' = 'workflow-step'
                      AND COALESCE(NULLIF(m.payload->>'effectScope', ''), replace($6::uuid::text, '-', '')) = cp.effect_scope
                      AND m.payload->>'workflowName' = r.workflow_name
                      AND COALESCE(m.payload->>'workflowVersion', '1') = r.workflow_version::text
                      AND COALESCE(NULLIF(m.payload->>'workflowScope', ''), m.payload->'continuationContext'->>'scope') = r.scope
                      AND COALESCE(m.payload->>'generation', '1') = r.generation::text
                      AND COALESCE(m.payload->>'deploymentId', '') = r.deployment_id
                      AND COALESCE(NULLIF(m.payload->>'graphDigest', ''), repeat('0', 64)) = CASE WHEN r.graph_digest IN ('', 'sha256:' || repeat('0', 64)) THEN repeat('0', 64) ELSE r.graph_digest END
                      AND m.payload->>'operationKey' = COALESCE(cp.staged_dispatch->>'k', cp.staged_dispatch->>'operationKey')
                      AND m.payload->'continuationContext'->>'currentNode' = cp.node_key
                      AND m.payload->'continuationContext'->>'expectedRunRevision' = r.revision::text))
                RETURNING r.tenant, r.workflow_name, r.workflow_version, r.scope, r.generation, r.revision, r.current_node
            )
            INSERT INTO bifrost_server.workflow_operator_event
                (tenant, workflow_name, workflow_version, scope, action, actor, reason, prior_generation, new_generation, revision, target_node)
            SELECT tenant, workflow_name, workflow_version, scope, 'ReviewRequired', 'recovery',
                   'Missing continuation after successful work ' || $7::uuid::text, generation, generation, revision, current_node
            FROM quarantined
            """,
            conn);
        command.Parameters.AddWithValue(candidate.Tenant);
        command.Parameters.AddWithValue(string.IsNullOrEmpty(resolvedPool) ? (candidate.IntentPool ?? defaultPool) : resolvedPool);
        command.Parameters.AddWithValue(allocatorScope);
        command.Parameters.AddWithValue(allocatorOperationKey);
        command.Parameters.AddWithValue(candidate.Generation);
        command.Parameters.AddWithValue(invocationId);
        command.Parameters.AddWithValue(workId);
        command.Parameters.AddWithValue(candidate.WorkflowName);
        command.Parameters.AddWithValue(candidate.WorkflowVersion);
        command.Parameters.AddWithValue(candidate.Scope);
        command.Parameters.AddWithValue(candidate.Revision);
        command.Parameters.AddWithValue(candidate.CheckpointEffectScope!);
        return await command.ExecuteNonQueryAsync(cancellationToken) == 1
            ? UnadmittedCheckResult.Quarantined
            : UnadmittedCheckResult.Exists;
    }

    internal static async Task<List<(string Tenant, string Name, int Version, string Scope)>> ScanUnnamedWaitsWithSignalsAsync(
        NpgsqlDataSource dataSource,
        string untypedSignalWaitName,
        CancellationToken cancellationToken)
    {
        var runs = new List<(string Tenant, string Name, int Version, string Scope)>();
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new PlannerPinnedCommand(ScanUnnamedWaitsWithSignalsSql, conn);
        cmd.Parameters.AddWithValue(untypedSignalWaitName);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            runs.Add((reader.GetString(0), reader.GetString(1), reader.GetInt32(2), reader.GetString(3)));
        }

        return runs;
    }

    internal static async Task<List<ServerWorkflowRuntime.UnadoptedWait>> ReadUnadoptedPageAsync(
        NpgsqlDataSource dataSource,
        (string Tenant, string Name, int Version, string Scope) after,
        int pageSize,
        CancellationToken cancellationToken)
    {
        var page = new List<ServerWorkflowRuntime.UnadoptedWait>(pageSize);
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new PlannerPinnedCommand(ScanUnadoptedWaitsSql, conn);
        cmd.Parameters.AddWithValue(after.Tenant);
        cmd.Parameters.AddWithValue(after.Name);
        cmd.Parameters.AddWithValue(after.Version);
        cmd.Parameters.AddWithValue(after.Scope);
        cmd.Parameters.AddWithValue(pageSize);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            page.Add(new ServerWorkflowRuntime.UnadoptedWait(
                reader.GetString(0),
                new WorkflowKernel.Run(reader.GetString(1), reader.GetInt32(2), reader.GetString(3), reader.GetString(4), reader.GetString(5), reader.GetInt64(6)),
                reader.GetInt32(7),
                await reader.IsDBNullAsync(8, cancellationToken) ? null : reader.GetString(8),
                await reader.GetFieldValueAsync<DateTimeOffset>(9, cancellationToken),
                await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetString(10),
                await reader.IsDBNullAsync(11, cancellationToken) ? "{}" : reader.GetString(11)));
        }

        return page;
    }

    private static async Task QuarantineRecoveredWorkflowInTransactionAsync(
        NpgsqlTransaction tx,
        ServerWorkflowRuntime.RecoverableWorkflowCandidate candidate,
        Guid workId,
        CancellationToken cancellationToken)
    {
        var conn = tx.Connection!;

        await using (var quarantineIntent = new NpgsqlCommand(
            """
            WITH updated AS (
                UPDATE bifrost_allocation.intent AS i
                SET external_recheck_at = NULL,
                    outcome_kind = 4,
                    revision = i.revision + 1,
                    lease_id = NULL,
                    lease_expires_at = NULL
                WHERE i.tenant = $1
                  AND i.work_id = $2
                  AND i.outcome_kind IS NULL
                RETURNING i.tenant, i.work_id, i.revision, $3::uuid AS lid
            )
            INSERT INTO bifrost_allocation.outcome
                (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
            SELECT u.tenant, u.work_id, u.revision, 4, NULL, 'UnconfirmedExternalEffectPermit', u.lid, clock_timestamp()
            FROM updated AS u
            """,
            conn,
            tx))
        {
            quarantineIntent.Parameters.AddWithValue(candidate.Tenant);
            quarantineIntent.Parameters.AddWithValue(workId);
            quarantineIntent.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = (object?)candidate.PriorLeaseId ?? DBNull.Value });
            await quarantineIntent.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var quarantineRun = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET status = 'ReviewRequired',
                revision = revision + 1,
                lease_id = NULL,
                lease_expires_at = NULL,
                updated_at = clock_timestamp()
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
              AND generation = $5
              AND status = 'Running'
            """,
            conn,
            tx);
        quarantineRun.Parameters.AddWithValue(candidate.Tenant);
        quarantineRun.Parameters.AddWithValue(candidate.WorkflowName);
        quarantineRun.Parameters.AddWithValue(candidate.WorkflowVersion);
        quarantineRun.Parameters.AddWithValue(candidate.Scope);
        quarantineRun.Parameters.AddWithValue(candidate.Generation);
        await quarantineRun.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async ValueTask<(ServerWorkflowRuntime.RecoverableWorkflowCandidate Candidate, bool CheckpointStale, bool HasOpenIntent)> ReadRecoverableCandidateRowAsync(
        NpgsqlDataReader reader,
        CancellationToken cancellationToken)
    {
        string tenant = reader.GetString(0);
        string workflowName = reader.GetString(1);
        int workflowVersion = reader.GetInt32(2);
        string scope = reader.GetString(3);
        string deploymentId = reader.GetString(4);
        string graphDigest = reader.GetString(5);
        long generation = reader.GetInt64(6);
        int revision = reader.GetInt32(7);
        bool checkpointStale = reader.GetBoolean(8);
        Guid? invocationId = await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetGuid(9);
        Guid? workId = await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetGuid(10);
        Guid? priorLeaseId = await reader.IsDBNullAsync(11, cancellationToken) ? null : reader.GetGuid(11);
        DateTimeOffset? admittedAt = await reader.IsDBNullAsync(12, cancellationToken)
            ? null
            : await reader.GetFieldValueAsync<DateTimeOffset>(12, cancellationToken);
        string? intentPayloadJson = await reader.IsDBNullAsync(13, cancellationToken) ? null : reader.GetString(13);
        bool leaseRecoverable = !await reader.IsDBNullAsync(14, cancellationToken) && reader.GetBoolean(14);
        bool hasOpenIntent = !await reader.IsDBNullAsync(15, cancellationToken) && reader.GetBoolean(15);
        string? checkpointNodeKey = await reader.IsDBNullAsync(16, cancellationToken) ? null : reader.GetString(16);
        string? checkpointEffectScope = await reader.IsDBNullAsync(17, cancellationToken) ? null : reader.GetString(17);
        string? checkpointStateJson = await reader.IsDBNullAsync(18, cancellationToken) ? null : reader.GetString(18);
        string? checkpointLoopsJson = await reader.IsDBNullAsync(19, cancellationToken) ? null : reader.GetString(19);
        string? checkpointStagedJson = await reader.IsDBNullAsync(20, cancellationToken) ? null : reader.GetString(20);
        string? intentPool = await reader.IsDBNullAsync(21, cancellationToken) ? null : reader.GetString(21);

        var candidate = new ServerWorkflowRuntime.RecoverableWorkflowCandidate(
            Tenant: tenant,
            WorkflowName: workflowName,
            WorkflowVersion: workflowVersion,
            Scope: scope,
            DeploymentId: deploymentId,
            GraphDigest: graphDigest,
            Generation: generation,
            Revision: revision,
            InvocationId: invocationId,
            WorkId: workId,
            PriorLeaseId: priorLeaseId,
            AdmittedAt: admittedAt,
            IntentPayloadJson: intentPayloadJson,
            IntentPool: intentPool,
            LeaseRecoverable: leaseRecoverable,
            CheckpointNodeKey: checkpointNodeKey,
            CheckpointEffectScope: checkpointEffectScope,
            CheckpointStateJson: checkpointStateJson,
            CheckpointLoopsJson: checkpointLoopsJson,
            CheckpointStagedJson: checkpointStagedJson);
        return (candidate, checkpointStale, hasOpenIntent);
    }

    internal enum RecoveredIntentClaimKind
    {
        Skipped,
        Quarantined,
        Claimed,
    }

    internal readonly record struct RecoveredIntentClaimResult(
        RecoveredIntentClaimKind Kind,
        DateTimeOffset AdmittedAt,
        DateTimeOffset ExpiresAt,
        int RecoveredAttempt)
    {
        internal static RecoveredIntentClaimResult Skipped() => new(RecoveredIntentClaimKind.Skipped, default, default, 0);

        internal static RecoveredIntentClaimResult Quarantined() => new(RecoveredIntentClaimKind.Quarantined, default, default, 0);

        internal static RecoveredIntentClaimResult Claimed(DateTimeOffset admittedAt, DateTimeOffset expiresAt, int recoveredAttempt) =>
            new(RecoveredIntentClaimKind.Claimed, admittedAt, expiresAt, recoveredAttempt);
    }

    [Bifrost.Conventions.ClosedOutcome]
    internal enum UnadmittedCheckResult
    {
        Missing,
        Exists,
        Quarantined,
    }
}
