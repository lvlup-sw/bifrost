// =============================================================================
// <copyright file="ServerWorkflowRuntime.Recovery.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Services;
using Npgsql;

namespace Bifrost.Server;

/// <summary>
/// Post-crash, physical PITR, and <c>pg_promote</c> primary-failover recovery sweeper for <see cref="ServerWorkflowRuntime"/>.
/// Reclaims expired or yielded workflow step leases with inline memo hydration, quarantines unconfirmed external
/// effects into <see cref="ServerWorkflowRunStatus.ReviewRequired"/> (<c>I-4</c>), and re-enqueues committed
/// <c>Running</c> workflow checkpoints whose dispatch transaction was interrupted before admission.
/// </summary>
public sealed partial class ServerWorkflowRuntime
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
               (i.work_id IS NOT NULL AND i.outcome_kind IS NULL) AS has_open_intent,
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
              AND li.work_id IS NOT NULL
              AND li.pruned_at IS NULL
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
            FROM bifrost_server.workflow_run
            WHERE $6::text IS NOT NULL
              AND tenant = $1
              AND workflow_name = $6
              AND workflow_version = $7
              AND scope = $8
              AND generation = $9
              AND status = 'Running'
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

    private static readonly TimeSpan UnlisteningUnadmittedScanInterval = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan PeriodicUnadmittedSafetyScanInterval = TimeSpan.FromMinutes(5);

    private readonly ConcurrentDictionary<Guid, Task> activeRecoveredTasks = new();
    private long nonFusedCheckpointWriteEpoch = 1;
    private long scannedNonFusedCheckpointEpoch;
    private long lastUnadmittedScanTicks = Stopwatch.GetTimestamp();

    internal static Task<long> WaitForDispatcherCompletedCountAsync(
        PostgresWorkDispatcher dispatcher,
        long targetCount,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dispatcher);
        return dispatcher.WaitForCompletedCountAsync(targetCount, cancellationToken);
    }

    internal void RecordNonFusedCheckpointWrite() =>
        Interlocked.Increment(ref this.nonFusedCheckpointWriteEpoch);

    internal async Task WaitForRecoveredTasksAsync(CancellationToken cancellationToken)
    {
        Task[] snapshot = this.activeRecoveredTasks.Values.ToArray();
        if (snapshot.Length == 0)
        {
            return;
        }

        await Task.WhenAll(snapshot).WaitAsync(cancellationToken);
    }

    internal Task RecoverInFlightWorkflowsAsync(CancellationToken cancellationToken) =>
        this.RecoverInFlightWorkflowsAsync(cancellationToken, pageSize: 64);

    private long lastIdleQueueDrainTicks = Stopwatch.GetTimestamp();

    internal async Task RecoverInFlightWorkflowsAsync(CancellationToken cancellationToken, int pageSize)
    {
        cancellationToken.ThrowIfCancellationRequested();
        int effectivePageSize = Math.Max(1, pageSize);
        bool explicitSweep = !cancellationToken.CanBeCanceled;
        if (explicitSweep || this.AnyLaneHasQueuedWaiters() || Stopwatch.GetElapsedTime(this.lastWaitScanTicks) >= TimeSpan.FromSeconds(1))
        {
            this.lastWaitScanTicks = Stopwatch.GetTimestamp();
            await this.DrainDueTimedWaitsAsync(cancellationToken, refreshHorizon: true);
        }

        TimeSpan idleQueueInterval = TimeSpan.FromMilliseconds(
            Math.Clamp(this.options.StepLeaseDuration.TotalMilliseconds * 0.5, 100.0, 2500.0));
        bool idleQueueDue = Stopwatch.GetElapsedTime(Volatile.Read(ref this.lastIdleQueueDrainTicks)) >= idleQueueInterval;
        if (idleQueueDue)
        {
            Volatile.Write(ref this.lastIdleQueueDrainTicks, Stopwatch.GetTimestamp());
        }

        foreach (var lane in this.lanes)
        {
            await this.RecoverKernelLeasesAsync(lane, cancellationToken, effectivePageSize);
            if (lane.Kernel.HasPotentialQueuedWaiters || (lane.Kernel.QueueDeniedStarts && (explicitSweep || idleQueueDue)))
            {
                await this.DrainQueuedKernelRunsAsync(lane, cancellationToken);
            }
        }

        var candidates = new List<RecoverableWorkflowCandidate>();
        HashSet<(string Tenant, string Name, int Version, string Scope)>? seenRunKeys = null;
        TimeSpan checkpointGrace = TimeSpan.FromMilliseconds(Math.Clamp(this.options.StepLeaseDuration.TotalMilliseconds, 250.0, 2000.0));
        string[] pools = this.RecoverablePools();

        var wakeNotifier = PostgresWakeNotifier.SharedFor(this.dataSource);
        long currentNonFusedEpoch = Volatile.Read(ref this.nonFusedCheckpointWriteEpoch)
            + this.LaneNonFusedCheckpointWrites()
            + NonFusedStagedCheckpointEpoch
            + wakeNotifier.ReadEpoch(UnadmittedCheckpointWakeKey);
        long previouslyScannedEpoch = Volatile.Read(ref this.scannedNonFusedCheckpointEpoch);
        TimeSpan unadmittedFallbackInterval = wakeNotifier.IsListening
            ? PeriodicUnadmittedSafetyScanInterval
            : UnlisteningUnadmittedScanInterval;
        bool periodicUnadmittedDue = Stopwatch.GetElapsedTime(Volatile.Read(ref this.lastUnadmittedScanTicks)) >= unadmittedFallbackInterval;
        bool shouldScanUnadmitted = explicitSweep ||
            this.AdmitThroughAllocatorOnly ||
            currentNonFusedEpoch != previouslyScannedEpoch ||
            periodicUnadmittedDue;

        DateTimeOffset? unadmittedStartedBeforeUtc = null;
        if (shouldScanUnadmitted &&
            !explicitSweep &&
            !this.AdmitThroughAllocatorOnly &&
            !periodicUnadmittedDue &&
            previouslyScannedEpoch == 0 &&
            currentNonFusedEpoch == 1 &&
            this.kernel.TryGetFirstPureFusedStartUtc(out DateTimeOffset firstFusedUtc))
        {
            unadmittedStartedBeforeUtc = firstFusedUtc;
        }

        bool sawFreshUnadmitted = false;
        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        {
            string? afterCarrierTenant = null;
            Guid afterCarrierWorkId = Guid.Empty;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await using var carrierCmd = new PlannerPinnedCommand(ScanRecoverableCarriersSql, conn);
                carrierCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = pools });
                carrierCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)afterCarrierTenant ?? DBNull.Value });
                carrierCmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = afterCarrierWorkId });
                carrierCmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = effectivePageSize });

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
                    cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = pools });
                    cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Interval, TypedValue = checkpointGrace });
                    cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)afterTenant ?? DBNull.Value });
                    cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)afterWfName ?? DBNull.Value });
                    cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = afterWfVer is { } v ? v : DBNull.Value });
                    cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)afterScope ?? DBNull.Value });
                    cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = effectivePageSize });
                    cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.TimestampTz, Value = unadmittedStartedBeforeUtc is { } cutoff ? cutoff : DBNull.Value });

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
        }

        foreach (var candidate in candidates)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (candidate.LeaseRecoverable &&
                candidate.InvocationId is { } invocationId &&
                candidate.WorkId is { } workId)
            {
                if (this.activeRecoveredTasks.TryGetValue(workId, out var activeTask))
                {
                    if (!activeTask.IsCompleted)
                    {
                        continue;
                    }

                    this.activeRecoveredTasks.TryRemove(new KeyValuePair<Guid, Task>(workId, activeTask));
                }

                await this.RecoverExpiredOrYieldedIntentAsync(candidate, invocationId, workId, cancellationToken);
            }
            else if (!string.IsNullOrWhiteSpace(candidate.CheckpointStagedJson) &&
                     !string.IsNullOrWhiteSpace(candidate.CheckpointNodeKey) &&
                     !string.IsNullOrWhiteSpace(candidate.CheckpointEffectScope) &&
                     !string.IsNullOrWhiteSpace(candidate.CheckpointStateJson))
            {
                await this.RecoverUnadmittedCheckpointAsync(candidate, cancellationToken);
            }
        }

        if (shouldScanUnadmitted)
        {
            Volatile.Write(ref this.lastUnadmittedScanTicks, Stopwatch.GetTimestamp());
            if (!sawFreshUnadmitted && !this.AdmitThroughAllocatorOnly)
            {
                Interlocked.Exchange(ref this.scannedNonFusedCheckpointEpoch, currentNonFusedEpoch);
            }
        }
    }

    private static async ValueTask<(RecoverableWorkflowCandidate Candidate, bool CheckpointStale, bool HasOpenIntent)> ReadRecoverableCandidateRowAsync(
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

        var candidate = new RecoverableWorkflowCandidate(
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

    /// <summary>
    /// Takes over kernel leases that expired or whose yield time passed, and runs their steps (#533 DR-10).
    /// </summary>
    /// <remarks>
    /// The store takes each lease over in place: it sets a new lease id on the run row and leaves the slot row, so the
    /// pool place does not move. The step is rebuilt from the run row. A run with a kernel lease never has an effect
    /// permit, because a permit first gives the run a carrier lease; this path therefore needs no quarantine test.
    /// A run row that has no step to run gets no resident payload: its grant finds none and gives the pool place
    /// back. The attempt count of the store seeds the count in memory, and the executor adds one for the attempt it
    /// starts. Each served pool takes over the leases of its own steps, with its own kernel, and runs them in its own
    /// lanes (DR-12).
    /// </remarks>
    private async Task RecoverKernelLeasesAsync(ServerPoolLane lane, CancellationToken cancellationToken, int pageSize)
    {
        _ = await lane.Kernel.ClaimExpiredLeasesAsync(
            cancellationToken,
            pageSize,
            onClaimed: step =>
            {
                var grant = step.Grant;
                grant.ResidentPayload = this.TryHydrateClaimedKernelStepPayload(step, hydratePriorMemos: true);
                Guid leaseId = grant.Lease!.LeaseId;
                this.StartRecoveredGrantTask(leaseId, grant, leaseId, cancellationToken, lane);
            });
    }

    /// <summary>Gets the number of checkpoints that the lanes of all served pools wrote with no fused dispatch.</summary>
    private long LaneNonFusedCheckpointWrites()
    {
        long total = 0;
        foreach (var lane in this.lanes)
        {
            total += lane.Kernel.NonFusedCheckpointWriteCount;
        }

        return total;
    }

    /// <summary>Tells if a served pool may have a queued step or start that waits for a place.</summary>
    private bool AnyLaneHasQueuedWaiters()
    {
        foreach (var lane in this.lanes)
        {
            if (lane.Kernel.HasPotentialQueuedWaiters)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Claims the queued steps of one served pool, up to the free places of its dispatcher, with the limits of that pool,
    /// and runs them on its dispatcher (DR-12).
    /// </summary>
    private async Task DrainQueuedKernelRunsAsync(ServerPoolLane lane, CancellationToken cancellationToken)
    {
        if (this.AdmitThroughAllocatorOnly)
        {
            return;
        }

        int freeSlots = lane.Dispatcher.AvailableDirectSlots;
        if (freeSlots == 0)
        {
            return;
        }

        object? reservedRunToken = null;
        int reserved = 0;
        int claimLimit = freeSlots < 0 ? 64 : Math.Min(64, freeSlots);
        if (freeSlots > 0)
        {
            reserved = lane.Dispatcher.TryReserveDirectSlots(claimLimit, out reservedRunToken);
            if (reserved <= 0)
            {
                return;
            }

            claimLimit = reserved;
        }

        int used = 0;
        try
        {
            var claimed = await lane.Kernel.ClaimQueuedLeasesAsync(
                lane.PendingLimits,
                lane.AllocationLimits,
                claimLimit,
                cancellationToken);
            lane.Kernel.RecordQueuedStartsClaimed(claimed.Count);
            foreach (var step in claimed)
            {
                step.Grant.ResidentPayload = this.TryHydrateClaimedKernelStepPayload(step, hydratePriorMemos: false);
                if (reservedRunToken is not null && used < reserved)
                {
                    used++;
                    _ = lane.Dispatcher.TryDispatchReservedDirectGrant(reservedRunToken, step.Grant);
                    continue;
                }

                Guid leaseId = step.Grant.Lease!.LeaseId;
                this.StartRecoveredGrantTask(leaseId, step.Grant, leaseId, cancellationToken, lane);
            }
        }
        finally
        {
            int unused = reserved - used;
            if (unused > 0 && reservedRunToken is not null)
            {
                lane.Dispatcher.ReleaseReservedDirectSlots(reservedRunToken, unused);
            }
        }
    }

    private long lastWaitScanTicks;

    internal async Task DrainDueTimedWaitsAsync(CancellationToken cancellationToken, bool refreshHorizon = true)
    {
        if (Volatile.Read(ref this.timersDisposed) || cancellationToken.IsCancellationRequested)
        {
            return;
        }

        try
        {
            Interlocked.Exchange(ref this.pendingTimedResweep, 1);
            if (!await this.timedSweepGate.WaitAsync(0, cancellationToken))
            {
                return;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return;
        }

        while (true)
        {
            try
            {
                if (Volatile.Read(ref this.timersDisposed) || cancellationToken.IsCancellationRequested)
                {
                    return;
                }

                do
                {
                    Interlocked.Exchange(ref this.pendingTimedResweep, 0);
                    foreach (var lane in this.lanes)
                    {
                        await this.DrainDueSleepsCoreAsync(lane, cancellationToken);
                        if (lane.Kernel.HasPotentialQueuedWaiters)
                        {
                            await this.DrainQueuedKernelRunsAsync(lane, cancellationToken);
                        }
                    }

                    if (refreshHorizon && !Volatile.Read(ref this.timersDisposed))
                    {
                        await this.RefreshServerTimedWakeHorizonAsync(cancellationToken);
                    }
                }
                while (Volatile.Read(ref this.pendingTimedResweep) != 0 &&
                       !Volatile.Read(ref this.timersDisposed) &&
                       !cancellationToken.IsCancellationRequested);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
            catch (ObjectDisposedException) when (Volatile.Read(ref this.timersDisposed))
            {
            }
            finally
            {
                this.timedSweepGate.Release();
            }

            if (Volatile.Read(ref this.pendingTimedResweep) == 0 ||
                Volatile.Read(ref this.timersDisposed) ||
                cancellationToken.IsCancellationRequested ||
                !await this.timedSweepGate.WaitAsync(0, cancellationToken))
            {
                break;
            }
        }
    }

    /// <summary>
    /// Claims the due wakes of one served pool and serves each one. A claim is its own commit, so no lock is held
    /// while a worker evaluates, and each timer input commits with the successor of its run. Each pool claims only its
    /// own timed waits (DR-12).
    /// </summary>
    private async Task DrainDueSleepsCoreAsync(ServerPoolLane lane, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            var dueWaits = await lane.Kernel.ClaimDueWaitsAsync(lane.Name, 64, cancellationToken);
            if (dueWaits.Count == 0)
            {
                break;
            }

            for (int i = 0; i < dueWaits.Count; i++)
            {
                await this.ServeDueWaitAsync(dueWaits[i], cancellationToken);
            }

            if (dueWaits.Count < 64)
            {
                break;
            }
        }
    }

    /// <summary>Arms the one wake timer of the host at the earliest due wake of the served pools.</summary>
    private async Task RefreshServerTimedWakeHorizonAsync(CancellationToken cancellationToken)
    {
        DateTimeOffset? earliest = null;
        foreach (var lane in this.lanes)
        {
            if (await lane.Kernel.ReadEarliestDueWakeAsync(lane.Name, cancellationToken) is not { } laneDue)
            {
                lane.Kernel.ClearPotentialTimedWaits();
                continue;
            }

            lane.Kernel.RecordTimedWaitParked();
            earliest = earliest is { } known && known <= laneDue ? known : laneDue;
        }

        if (earliest is not { } dueAt)
        {
            return;
        }

        DateTimeOffset now = this.clock.GetUtcNow();
        DateTimeOffset target = dueAt <= now ? now + TimeSpan.FromMilliseconds(15) : dueAt;
        this.ArmLocalWakeTimer(target, notifyPeers: false);
    }

    private void StartRecoveredGrantTask(
        Guid taskKey,
        AllocatedWorkGrant grant,
        Guid initialLeaseId,
        CancellationToken cancellationToken,
        ServerPoolLane? lane = null)
    {
        Task? workerTask = null;
        var pending = new Task<Task>(
            async () =>
            {
                try
                {
                    await this.RunRecoveredGrantAsync(lane ?? this.defaultLane, grant, initialLeaseId, cancellationToken);
                }
                finally
                {
                    this.activeRecoveredTasks.TryRemove(new KeyValuePair<Guid, Task>(taskKey, workerTask!));
                }
            },
            CancellationToken.None);
        workerTask = pending.Unwrap();
        this.activeRecoveredTasks[taskKey] = workerTask;
        pending.Start(TaskScheduler.Default);
    }

    internal DispatchedGrantPayload? TryHydrateClaimedKernelStepPayload(
        Bifrost.Durable.Workflow.Kernel.WorkflowKernel.RecoveredStep step,
        bool hydratePriorMemos)
    {
        var (workflowName, workflowVersion, scope, deploymentId, graphDigest, generation) = step.Run;
        var (currentNode, effectScope, revision) = (step.CurrentNode, step.EffectScope, step.Revision);
        Guid invocationId = step.Grant.InvocationId;
        var state = DeserializeStoredStateEnvelope(step.StateJson);
        var loops = JsonSerializer.Deserialize<Dictionary<string, int>>(step.LoopsJson, WireOptions)
            ?? new Dictionary<string, int>(StringComparer.Ordinal);
        var staged = step.StagedJson is { } json ? DeserializeStoredStagedDispatch(json) : null;
        if (currentNode is null || state is null || staged is null)
        {
            return null;
        }

        return new DispatchedGrantPayload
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
            EffectScope = effectScope ?? invocationId.ToString("N"),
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
                ExpectedRunRevision = revision,
                CurrentState = state,
                LoopIterations = loops,
            },
        };
    }

    private async ValueTask<AllocationLease?> TryRotateStepLeaseForRetryAsync(
        string tenant,
        Guid workId,
        Guid currentLeaseId,
        string payloadJson,
        DispatchedGrantPayload? workflowPayload,
        CancellationToken cancellationToken)
    {
        Guid nextLeaseId = Guid.CreateVersion7();
        string? wfName = null;
        int wfVersion = 0;
        string? wfScope = null;
        long wfGeneration = 0;
        if (workflowPayload is { WorkflowName: { } candidateName } &&
            (workflowPayload.WorkflowScope ?? workflowPayload.ContinuationContext?.Scope) is { } candidateScope)
        {
            wfName = candidateName;
            wfVersion = workflowPayload.EffectiveWorkflowVersion;
            wfScope = candidateScope;
            wfGeneration = Math.Max(1L, workflowPayload.EffectiveGeneration);
        }

        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(RotateLeaseForRetrySql, conn);
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = tenant });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = workId });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = currentLeaseId });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = nextLeaseId });
        cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Interval, TypedValue = this.options.StepLeaseDuration });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)wfName ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = wfName is not null ? wfVersion : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)wfScope ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint, Value = wfName is not null ? wfGeneration : DBNull.Value });

        object? scalar = await cmd.ExecuteScalarAsync(cancellationToken);
        return scalar switch
        {
            DateTimeOffset expiresAt => new AllocationLease(workId, nextLeaseId, expiresAt, payloadJson),
            DateTime dt => new AllocationLease(workId, nextLeaseId, new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)), payloadJson),
            _ => null,
        };
    }

    private async Task RecoverExpiredOrYieldedIntentAsync(
        RecoverableWorkflowCandidate candidate,
        Guid invocationId,
        Guid workId,
        CancellationToken cancellationToken)
    {
        bool wasEmptyPayload = string.IsNullOrWhiteSpace(candidate.IntentPayloadJson);
        DispatchedGrantPayload? parsed;
        if (wasEmptyPayload)
        {
            parsed = new DispatchedGrantPayload
            {
                Kind = "workflow-step",
                WorkflowName = candidate.WorkflowName,
                WorkflowVersion = candidate.WorkflowVersion,
                WorkflowScope = candidate.Scope,
                DeploymentId = candidate.DeploymentId,
                GraphDigest = candidate.GraphDigest,
                Generation = candidate.Generation,
            };
        }
        else
        {
            try
            {
                parsed = DeserializeAndHydrateGrantPayload(candidate.IntentPayloadJson!, invocationId, candidate.Scope);
            }
            catch (JsonException)
            {
                return;
            }
        }

        if (parsed is null)
        {
            return;
        }

        if (string.Equals(parsed.Kind, "workflow-step", StringComparison.Ordinal))
        {
            if (string.IsNullOrWhiteSpace(candidate.CheckpointStagedJson) ||
                string.IsNullOrWhiteSpace(candidate.CheckpointStateJson) ||
                string.IsNullOrWhiteSpace(candidate.CheckpointNodeKey))
            {
                if (wasEmptyPayload)
                {
                    return;
                }
            }
            else
            {
                var staged = DeserializeStoredStagedDispatch(candidate.CheckpointStagedJson);
                var state = DeserializeStoredStateEnvelope(candidate.CheckpointStateJson);
                var loops = !string.IsNullOrWhiteSpace(candidate.CheckpointLoopsJson)
                    ? JsonSerializer.Deserialize<Dictionary<string, int>>(candidate.CheckpointLoopsJson, WireOptions) ?? new Dictionary<string, int>(StringComparer.Ordinal)
                    : new Dictionary<string, int>(StringComparer.Ordinal);
                if (staged is not null && state is not null)
                {
                    parsed = parsed with
                    {
                        DeploymentId = candidate.DeploymentId,
                        GraphDigest = candidate.GraphDigest,
                        WorkflowName = candidate.WorkflowName,
                        WorkflowVersion = candidate.WorkflowVersion,
                        WorkflowScope = candidate.Scope,
                        Generation = candidate.Generation,
                        JobName = staged.JobName,
                        JobVersion = staged.JobVersion,
                        OperationKey = staged.OperationKey,
                        RequestSchemaId = staged.RequestSchemaId,
                        EffectScope = candidate.CheckpointEffectScope ?? invocationId.ToString("N"),
                        HydratePriorMemos = true,
                        Input = ToJsonElement(staged.Request),
                        ContinuationContext = new StepContinuationContextV1
                        {
                            WorkflowName = candidate.WorkflowName,
                            WorkflowVersion = candidate.WorkflowVersion,
                            Scope = candidate.Scope,
                            DeploymentId = candidate.DeploymentId,
                            GraphDigest = candidate.GraphDigest,
                            CurrentNode = candidate.CheckpointNodeKey,
                            ExpectedRunRevision = candidate.Revision,
                            CurrentState = state,
                            LoopIterations = loops,
                        },
                    };
                }
                else if (wasEmptyPayload)
                {
                    return;
                }
            }
        }

        string updatedPayload;
        if (wasEmptyPayload)
        {
            updatedPayload = string.Empty;
        }
        else
        {
            var compactRecovered = CreateCompactGrantPayload(
                kind: parsed.Kind,
                deploymentId: parsed.DeploymentId,
                graphDigest: parsed.EffectiveGraphDigest,
                workflowName: parsed.WorkflowName,
                workflowVersion: parsed.EffectiveWorkflowVersion,
                workflowScope: parsed.WorkflowScope,
                generation: parsed.EffectiveGeneration,
                jobName: parsed.JobName,
                jobVersion: parsed.JobVersion,
                operationKey: parsed.OperationKey,
                requestSchemaId: parsed.RequestSchemaId,
                effectScope: parsed.EffectScope,
                hydratePriorMemos: true,
                input: parsed.Input,
                continuationContext: parsed.ContinuationContext,
                invocationId: invocationId,
                intentScope: candidate.Scope) with
            {
                WorkflowStart = parsed.WorkflowStart,
            };
            updatedPayload = JsonSerializer.Serialize(compactRecovered, WireOptions);
        }

        Guid newLeaseId = Guid.CreateVersion7();
        DateTimeOffset admittedAt;
        DateTimeOffset expiresAt;
        int recoveredAttempt = 1;

        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        await using (var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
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
                    return;
                }
            }

            await using (var lockCmd = new NpgsqlCommand(LockExpiredOrYieldedIntentForRecoverySql, conn, tx))
            {
                lockCmd.Parameters.AddWithValue(candidate.Tenant);
                lockCmd.Parameters.AddWithValue(workId);
                lockCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid, Value = (object?)candidate.PriorLeaseId ?? DBNull.Value });
                await using var lockReader = await lockCmd.ExecuteReaderAsync(cancellationToken);
                if (!await lockReader.ReadAsync(cancellationToken))
                {
                    await tx.RollbackAsync(cancellationToken);
                    return;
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
                await this.QuarantineRecoveredWorkflowInTransactionAsync(tx, candidate, workId, cancellationToken);
                await tx.CommitAsync(cancellationToken);
                this.PulseAttachWaiters(candidate.Tenant, candidate.WorkflowName, candidate.WorkflowVersion, candidate.Scope);
                return;
            }

            await using (var claimCmd = new NpgsqlCommand(RotateLockedRecoveredIntentSql, conn, tx))
            {
                claimCmd.Parameters.AddWithValue(candidate.Tenant);
                claimCmd.Parameters.AddWithValue(workId);
                claimCmd.Parameters.AddWithValue(newLeaseId);
                claimCmd.Parameters.AddWithValue(this.options.StepLeaseDuration);
                claimCmd.Parameters.AddWithValue(updatedPayload);

                await using var reader = await claimCmd.ExecuteReaderAsync(cancellationToken);
                if (!await reader.ReadAsync(cancellationToken))
                {
                    await tx.RollbackAsync(cancellationToken);
                    return;
                }

                admittedAt = await reader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken);
                expiresAt = await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
            }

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
        }

        var grant = new AllocatedWorkGrant(
            candidate.Tenant,
            invocationId,
            workId,
            admittedAt,
            new AllocationLease(workId, newLeaseId, expiresAt, updatedPayload))
        {
            ResidentPayload = wasEmptyPayload ? parsed : null,
            RecoveredAttempt = recoveredAttempt,
        };

        this.StartRecoveredGrantTask(workId, grant, newLeaseId, cancellationToken, this.LaneOf(candidate.IntentPool));
    }

    /// <summary>
    /// Gives the pools whose expired and unadmitted work the recovery sweep of this host scans: the pools of the default
    /// kernel and every other pool that this host serves (DR-12, task 5.5). Work in a served pool is run in the lane of
    /// that pool, so a step that a stopped peer held in an extra pool has a recovery path on each standby.
    /// </summary>
    private string[] RecoverablePools()
    {
        var registered = this.kernel.GetRegisteredPools();
        return this.lanes.Length == 1
            ? [.. registered]
            : [.. registered.Concat(this.ServedPools).Distinct(StringComparer.Ordinal)];
    }

    private async Task RunRecoveredGrantAsync(
        ServerPoolLane lane,
        AllocatedWorkGrant grant,
        Guid initialLeaseId,
        CancellationToken cancellationToken)
    {
        AllocationOutcome outcome;
        try
        {
            outcome = await this.ExecuteLaneGrantAsync(lane, grant, cancellationToken, fromDispatcherWorker: false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return;
        }

        if (grant.CompletedInline || outcome.Kind == AllocationOutcomeKind.None)
        {
            return;
        }

        var (doneWorkId, doneLeaseId) = grant.ActiveLeaseOverride ?? (grant.WorkId, initialLeaseId);
        short kindCode = (short)outcome.Kind;
        string? resultRef = outcome.Kind == AllocationOutcomeKind.Succeeded
            ? (string.IsNullOrEmpty(outcome.ResultReference) ? "{}" : outcome.ResultReference)
            : null;
        string? reason = outcome.Kind == AllocationOutcomeKind.Succeeded
            ? null
            : (string.IsNullOrWhiteSpace(outcome.Reason) ? "RecoveredStepFailed" : outcome.Reason);

        await using var conn = await this.dataSource.OpenConnectionAsync(CancellationToken.None);
        await using var cmd = new NpgsqlCommand(CompleteRecoveredIntentSql, conn);
        cmd.Parameters.AddWithValue(grant.Tenant);
        cmd.Parameters.AddWithValue(doneWorkId);
        cmd.Parameters.AddWithValue(doneLeaseId);
        cmd.Parameters.AddWithValue(kindCode);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)resultRef ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)reason ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync(CancellationToken.None);
    }

    private async Task QuarantineRecoveredWorkflowInTransactionAsync(
        NpgsqlTransaction tx,
        RecoverableWorkflowCandidate candidate,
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
            quarantineIntent.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid, Value = (object?)candidate.PriorLeaseId ?? DBNull.Value });
            await quarantineIntent.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var quarantineRun = new NpgsqlCommand(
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
            tx))
        {
            quarantineRun.Parameters.AddWithValue(candidate.Tenant);
            quarantineRun.Parameters.AddWithValue(candidate.WorkflowName);
            quarantineRun.Parameters.AddWithValue(candidate.WorkflowVersion);
            quarantineRun.Parameters.AddWithValue(candidate.Scope);
            quarantineRun.Parameters.AddWithValue(candidate.Generation);
            await quarantineRun.ExecuteNonQueryAsync(cancellationToken);
        }
    }

    private async Task RecoverUnadmittedCheckpointAsync(
        RecoverableWorkflowCandidate candidate,
        CancellationToken cancellationToken)
    {
        var staged = DeserializeStoredStagedDispatch(candidate.CheckpointStagedJson!);
        var stateEnvelope = DeserializeStoredStateEnvelope(candidate.CheckpointStateJson!);
        if (staged is null || stateEnvelope is null)
        {
            return;
        }

        var loops = !string.IsNullOrWhiteSpace(candidate.CheckpointLoopsJson)
            ? JsonSerializer.Deserialize<Dictionary<string, int>>(candidate.CheckpointLoopsJson, WireOptions) ?? new Dictionary<string, int>(StringComparer.Ordinal)
            : new Dictionary<string, int>(StringComparer.Ordinal);

        string allocatorOperationKey = candidate.Generation > 1
            ? string.Create(CultureInfo.InvariantCulture, $"{staged.OperationKey}:g{candidate.Generation}")
            : staged.OperationKey;
        string allocatorScope = FormatWorkflowAllocatorScope(candidate.WorkflowName, candidate.WorkflowVersion, candidate.Scope);

        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        {
            await using var existsCmd = candidate.IntentPool is { } explicitPool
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
            existsCmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = candidate.Tenant });
            if (candidate.IntentPool is { } poolParam)
            {
                existsCmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = poolParam });
            }
            else
            {
                string[] registeredPools = this.RecoverablePools();
                existsCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = registeredPools });
            }

            existsCmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = allocatorScope });
            existsCmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = allocatorOperationKey });
            if (await existsCmd.ExecuteScalarAsync(cancellationToken) is string matchedPool)
            {
                await this.CheckForStrandedSuccessAsync(
                    conn,
                    candidate,
                    candidate.IntentPool ?? matchedPool,
                    allocatorScope,
                    allocatorOperationKey,
                    cancellationToken);
                return;
            }
        }

        await this.EnsureScopeCachedAsync(candidate.Tenant, allocatorScope, cancellationToken);
        await this.EnqueueWorkflowDispatchAsync(
            candidate.Tenant,
            candidate.WorkflowName,
            candidate.WorkflowVersion,
            candidate.Scope,
            candidate.DeploymentId,
            candidate.GraphDigest,
            candidate.Generation,
            candidate.Revision,
            candidate.CheckpointNodeKey!,
            candidate.CheckpointEffectScope!,
            stateEnvelope,
            loops,
            staged,
            cancellationToken,
            hydratePriorMemos: true);
    }

    // A pre-commit HTTP/2 wake could finish the intent before the remote continuation saw
    // its lease. The result alone cannot reconstruct the worker's speculative continuation.
    // Preserve the successful intent and the checkpoint, and surface one operator decision.
    private async Task CheckForStrandedSuccessAsync(
        NpgsqlConnection connection,
        RecoverableWorkflowCandidate candidate,
        string pool,
        string allocatorScope,
        string operationKey,
        CancellationToken cancellationToken)
    {
        if (candidate.WorkId is not Guid workId || candidate.InvocationId is not Guid invocationId ||
            candidate.IntentPayloadJson is null)
        {
            return;
        }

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
            """, connection);
        command.Parameters.AddWithValue(candidate.Tenant);
        command.Parameters.AddWithValue(string.IsNullOrEmpty(pool) ? (candidate.IntentPool ?? this.options.DefaultPool) : pool);
        command.Parameters.AddWithValue(allocatorScope);
        command.Parameters.AddWithValue(operationKey);
        command.Parameters.AddWithValue(candidate.Generation);
        command.Parameters.AddWithValue(invocationId);
        command.Parameters.AddWithValue(workId);
        command.Parameters.AddWithValue(candidate.WorkflowName);
        command.Parameters.AddWithValue(candidate.WorkflowVersion);
        command.Parameters.AddWithValue(candidate.Scope);
        command.Parameters.AddWithValue(candidate.Revision);
        command.Parameters.AddWithValue(candidate.CheckpointEffectScope!);
        if (await command.ExecuteNonQueryAsync(cancellationToken) == 1)
        {
            this.PulseAttachWaiters(candidate.Tenant, candidate.WorkflowName, candidate.WorkflowVersion, candidate.Scope);
        }
    }

    private sealed record RecoverableWorkflowCandidate(
        string Tenant,
        string WorkflowName,
        int WorkflowVersion,
        string Scope,
        string DeploymentId,
        string GraphDigest,
        long Generation,
        int Revision,
        Guid? InvocationId,
        Guid? WorkId,
        Guid? PriorLeaseId,
        DateTimeOffset? AdmittedAt,
        string? IntentPayloadJson,
        string? IntentPool,
        bool LeaseRecoverable,
        string? CheckpointNodeKey,
        string? CheckpointEffectScope,
        string? CheckpointStateJson,
        string? CheckpointLoopsJson,
        string? CheckpointStagedJson);
    private const int AdoptionPageSize = 64;

    private const string AdoptionReasonPrefix = "Adoption: ";

    /// <summary>
    /// Reads one page of the server runs that wait with no visit: the <c>Waiting</c> rows that a 4.1.0 server wrote. A
    /// run of this release always commits its wait with a visit, a timer, a join barrier or a child link at the same
    /// generation and revision, so it never appears here. The page is in key order after the key of the last row. The
    /// planner is pinned, as for the other recovery scans, so the scan reads the run table through its key and never
    /// scans it in full.
    /// </summary>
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
        ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
        LIMIT $5
        """;

    /// <summary>
    /// Reads the server runs that wait on the unnamed signal wait and have a stored signal that no input consumed. The
    /// function of a named wait stages a run-ready row for such a signal; the unnamed wait has no name to match.
    /// </summary>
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

    /// <summary>
    /// Gets or sets a probe that runs after each run that the adoption committed, with the number of runs adopted so far
    /// in this pass. A test stops the host there, as a host that is killed between two commits.
    /// </summary>
    internal Func<int, CancellationToken, ValueTask>? AfterRunAdoptedProbe { get; set; }

    /// <summary>
    /// Adopts the server runs that a 4.1.0 server left in <c>Waiting</c> with no visit, once, at the start of the host
    /// (DR-10). The host starts no run and applies no input before this ends, because a run that is not adopted has no
    /// recovery binding (U-12).
    /// </summary>
    /// <remarks>
    /// <para>
    /// Each run is adopted in its own commit through <c>register_wait_v1</c>, with the generation and the revision that
    /// the scan read and no claim. The new visit, or the reason of the move to review, is the marker of the adoption: the
    /// scan does not find the run again, and a host that read the same run first makes the second call stale, so it
    /// writes nothing. A host that stops in the middle leaves each run adopted or not adopted, and the next start goes on.
    /// </para>
    /// <para>
    /// A signal wait or an approval of the node table gets its visit. Its deadline is the authored timeout after
    /// <c>updated_at</c>, the time of the transition into the wait, so the timeout does not start again. A sleep of
    /// the node table with a fixed duration counts that duration from the same time. Any other sleep gets its duration
    /// from the pinned worker, as a resume asks it, and counts from the same time. A worker graph with no
    /// node table gets the unnamed signal wait, as its new runs do, when its worker says that the node is not a sleep.
    /// A run whose worker does not answer, or whose node the server cannot run for a legacy graph, moves to
    /// <c>ReviewRequired</c> with the reason.
    /// </para>
    /// </remarks>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The number of runs that got a visit, a sleep and a review.</returns>
    internal async Task<ServerAdoptionReport> AdoptReleasedRunsAsync(CancellationToken cancellationToken)
    {
        var report = default(ServerAdoptionReport);
        (string Tenant, string Name, int Version, string Scope) after = (string.Empty, string.Empty, int.MinValue, string.Empty);
        while (true)
        {
            var page = await this.ReadUnadoptedPageAsync(after, cancellationToken);
            foreach (var run in page)
            {
                after = (run.Tenant, run.Run.WorkflowName, run.Run.WorkflowVersion, run.Run.Scope);
                short? adopted = await this.AdoptRunAsync(run, cancellationToken);
                if (adopted is not { } kind)
                {
                    continue;
                }

                report = report.Add(kind);
                if (this.AfterRunAdoptedProbe is { } probe)
                {
                    await probe(report.Total, cancellationToken);
                }
            }

            if (page.Count < AdoptionPageSize)
            {
                return report;
            }
        }
    }

    /// <summary>
    /// Offers the stored signals of each server run that waits on the unnamed signal wait, after the host has started.
    /// An adopted run of a worker graph with no node table can have a signal that a 4.1.0 server stored, and only an
    /// offer of the stored signals moves it. It runs once for each start, not as a standing scan.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The number of runs that got an offer.</returns>
    internal async Task<int> OfferSignalsOfUnnamedWaitsAsync(CancellationToken cancellationToken)
    {
        var runs = new List<(string Tenant, string Name, int Version, string Scope)>();
        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        await using (var cmd = new PlannerPinnedCommand(ScanUnnamedWaitsWithSignalsSql, conn))
        {
            cmd.Parameters.AddWithValue(UntypedSignalWaitName);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                runs.Add((reader.GetString(0), reader.GetString(1), reader.GetInt32(2), reader.GetString(3)));
            }
        }

        foreach (var (tenant, name, version, scope) in runs)
        {
            await this.OfferStoredSignalsAsync(tenant, name, version, scope, cancellationToken);
        }

        return runs.Count;
    }

    private async Task<List<UnadoptedWait>> ReadUnadoptedPageAsync(
        (string Tenant, string Name, int Version, string Scope) after,
        CancellationToken cancellationToken)
    {
        var page = new List<UnadoptedWait>(AdoptionPageSize);
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new PlannerPinnedCommand(ScanUnadoptedWaitsSql, conn);
        cmd.Parameters.AddWithValue(after.Tenant);
        cmd.Parameters.AddWithValue(after.Name);
        cmd.Parameters.AddWithValue(after.Version);
        cmd.Parameters.AddWithValue(after.Scope);
        cmd.Parameters.AddWithValue(AdoptionPageSize);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            page.Add(new UnadoptedWait(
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

    /// <summary>
    /// Adopts one run: it decides the wait and commits it with the generation and the revision of the scan.
    /// </summary>
    /// <returns>The wait kind that was committed, or null when the run moved and nothing was written.</returns>
    private async Task<short?> AdoptRunAsync(UnadoptedWait unadopted, CancellationToken cancellationToken)
    {
        var run = unadopted.Run;
        string node = unadopted.Node ?? string.Empty;
        WorkflowKernel.WaitTarget wait = unadopted.Node is null || unadopted.StateJson is null
            ? Review(node, "the run has no node or no checkpoint at its revision.")
            : await this.DecideAdoptedWaitAsync(unadopted, unadopted.Node, unadopted.StateJson, cancellationToken);
        var result = await this.kernel.RegisterWaitAsync(
            new WorkflowKernel.WaitRegistration
            {
                Run = KeyOf(unadopted.Tenant, run.WorkflowName, run.WorkflowVersion, run.Scope),
                Generation = WorkflowKernel.RunGeneration.From(run.Generation),
                Revision = WorkflowKernel.RunRevision.From(unadopted.Revision),
                Claim = null,
                Wait = wait,
                Node = node.Length == 0 ? "adoption" : node,
                StateJson = unadopted.StateJson ?? "{}",
                LoopsJson = unadopted.LoopsJson,
                Pool = this.options.DefaultPool,
            },
            cancellationToken);
        return result.Match<short?>(
            applied: _ => wait.Kind,
            stale: static _ => null,
            busy: static _ => null,
            notFound: static _ => null,
            superseded: static _ => null,
            terminal: static _ => null,
            invalid: static invalid => Refuse<short?>(invalid.Reason));

        static WorkflowKernel.WaitTarget Review(string node, string reason) =>
            WorkflowKernel.WaitTarget.Review(
                WorkflowKernel.VisitId.From(Guid.CreateVersion7()),
                WorkflowKernel.DecisionFailure.Of(AdoptionReasonPrefix + reason, WorkflowKernel.DecisionInputKind.Position, node, "adoption"));
    }

    /// <summary>
    /// Decides the wait of an adopted run from the node table of its pinned deployment and, for a sleep or a graph with
    /// no table, from its worker. Each deadline counts from the time of the transition into the wait.
    /// </summary>
    private async ValueTask<WorkflowKernel.WaitTarget> DecideAdoptedWaitAsync(
        UnadoptedWait unadopted,
        string node,
        string stateJson,
        CancellationToken cancellationToken)
    {
        var run = unadopted.Run;
        var visit = WorkflowKernel.VisitId.From(Guid.CreateVersion7());
        var publishedProgram = await this.ResolveProgramAsync(
            unadopted.Tenant,
            run.DeploymentId,
            run.GraphDigest,
            cancellationToken);
        var binding = publishedProgram is not null
            ? new RegisteredWorkflowBinding(run.DeploymentId, run.GraphDigest, publishedProgram.Table(run.WorkflowName, run.WorkflowVersion))
            : await this.ReadWorkflowBindingAsync(unadopted.Tenant, run.WorkflowName, run.WorkflowVersion, run.DeploymentId, cancellationToken);
        NodeDefinition? authored = binding.Table is { } table && table.Nodes.TryGetValue(node, out var found) ? found : null;
        WorkflowKernel.WaitDeadline? timeout = authored?.Timeout is { } authoredTimeout
            ? WorkflowKernel.WaitDeadline.At(unadopted.EnteredAt + ClampDelay(authoredTimeout))
            : null;
        WorkflowKernel.WakeToken? token = timeout is null ? null : WorkflowKernel.WakeToken.From(Guid.CreateVersion7());
        switch (authored?.Kind)
        {
            case NodeKind.Approval:
                return WorkflowKernel.WaitTarget.Approval(visit, token, authored.ApprovalGrant, prompt: null, timeout);
            case NodeKind.Signal when authored.Signal is { } signal:
                return WorkflowKernel.WaitTarget.Signal(visit, signal.SignalName, token, signal.PayloadSchema, timeout);
            case NodeKind.Sleep when timeout is { } authoredSleep:
                return WorkflowKernel.WaitTarget.Sleep(visit, authoredSleep);
            case null or NodeKind.Sleep:
                break;
            default:
                return Failed(node, $"the node '{node}' is a {authored.Kind} node, and a legacy graph cannot wait there on this server.");
        }

        if (publishedProgram is not null && authored?.Kind == NodeKind.Sleep)
        {
            var storedState = DeserializeStoredStateEnvelope(stateJson);
            if (storedState is null)
            {
                return Failed(node, "the checkpoint of the run has no state.");
            }

            try
            {
                var programRun = publishedProgram.Run(run.Scope, run.Generation, run.WorkflowName, run.WorkflowVersion);
                TimeSpan? programSleep = publishedProgram.TryEvaluateSleepDuration(
                    programRun,
                    node,
                    UnwrapOrSerializeJsonElement(storedState.Payload),
                    unadopted.EnteredAt);
                if (programSleep is { } evaluatedDuration)
                {
                    return WorkflowKernel.WaitTarget.Sleep(
                        visit,
                        WorkflowKernel.WaitDeadline.At(unadopted.EnteredAt + ClampDelay(evaluatedDuration)));
                }
            }
            catch (Exception ex) when (ex is InvalidOperationException or JsonException or FormatException)
            {
                return Failed(node, $"the program failed to evaluate the sleep '{node}': {ex.Message}");
            }

            return Failed(node, $"the program gave no duration for the sleep '{node}'.");
        }

        var (sleep, failure) = await this.AskSleepDurationAsync(unadopted, node, stateJson, cancellationToken);
        if (failure is not null)
        {
            return Failed(node, failure);
        }

        if (sleep is { } duration)
        {
            return WorkflowKernel.WaitTarget.Sleep(visit, WorkflowKernel.WaitDeadline.At(unadopted.EnteredAt + ClampDelay(duration)));
        }

        return authored is null
            ? WorkflowKernel.WaitTarget.Signal(visit, UntypedSignalWaitName, wakeToken: null)
            : Failed(node, $"the worker gave no duration for the sleep '{node}'.");

        static WorkflowKernel.WaitTarget Failed(string node, string reason) =>
            WorkflowKernel.WaitTarget.Review(
                WorkflowKernel.VisitId.From(Guid.CreateVersion7()),
                WorkflowKernel.DecisionFailure.Of(AdoptionReasonPrefix + reason, WorkflowKernel.DecisionInputKind.Position, node, "adoption"));
    }

    /// <summary>
    /// Asks the pinned worker of an adopted run for the duration of the sleep at its node, with the
    /// <c>upcast_and_prepare</c> item that a resume sends. The answer is a duration when the worker keeps the run at the
    /// node with no dispatch and a sleep duration, no duration when it keeps the run there with none, and a failure when
    /// the worker does not answer, refuses, or moves the run.
    /// </summary>
    private async ValueTask<(TimeSpan? Sleep, string? Failure)> AskSleepDurationAsync(
        UnadoptedWait unadopted,
        string node,
        string stateJson,
        CancellationToken cancellationToken)
    {
        var run = unadopted.Run;
        var state = DeserializeStoredStateEnvelope(stateJson);
        if (state is null)
        {
            return (null, "the checkpoint of the run has no state.");
        }

        var loops = JsonSerializer.Deserialize<Dictionary<string, int>>(unadopted.LoopsJson, WireOptions)
            ?? new Dictionary<string, int>(StringComparer.Ordinal);
        BindingEvaluateResultV1 answer;
        try
        {
            answer = await this.remoteBindings.EvaluateItemAsync(
                unadopted.Tenant,
                run.DeploymentId,
                run.GraphDigest,
                new BindingEvaluateItemV1
                {
                    ItemId = Guid.CreateVersion7().ToString("N"),
                    EvaluateKind = BindingEvaluateKindV1.UpcastAndPrepare,
                    WorkflowName = run.WorkflowName,
                    WorkflowVersion = run.WorkflowVersion,
                    CurrentNode = node,
                    ExpectedRunRevision = unadopted.Revision,
                    CurrentState = state,
                    Arguments = [],
                    LoopIterations = loops,
                    EvaluatedAtUtc = this.clock.GetUtcNow().ToString("O", CultureInfo.InvariantCulture),
                },
                cancellationToken);
        }
        catch (Exception error) when (error is HttpRequestException or TimeoutException or InvalidOperationException or JsonException
                                          || (error is OperationCanceledException && !cancellationToken.IsCancellationRequested))
        {
            return (null, $"the worker of deployment '{run.DeploymentId}' is not available: {error.GetType().Name}.");
        }

        if (!answer.Succeeded || answer.Continuation is not { } continuation)
        {
            return (null, $"the worker of deployment '{run.DeploymentId}' did not answer for the node '{node}' ({answer.ErrorCode}).");
        }

        if (continuation.NextDispatch is not null || !string.Equals(continuation.NextNode, node, StringComparison.Ordinal))
        {
            return (null, $"the worker of deployment '{run.DeploymentId}' moved the run from the node '{node}'.");
        }

        return (continuation.SleepDurationMs is { } ms ? TimeSpan.FromMilliseconds(Math.Max(0, ms)) : null, null);
    }

    /// <summary>One server run that waits with no visit, as the adoption scan read it.</summary>
    /// <param name="Tenant">The tenant.</param>
    /// <param name="Run">The run, with its pinned deployment and generation.</param>
    /// <param name="Revision">The revision that the scan read.</param>
    /// <param name="Node">The node of the wait.</param>
    /// <param name="EnteredAt">The time of the transition into the wait.</param>
    /// <param name="StateJson">The state of the checkpoint at the revision.</param>
    /// <param name="LoopsJson">The loop counters of the checkpoint.</param>
    private sealed record UnadoptedWait(
        string Tenant,
        WorkflowKernel.Run Run,
        int Revision,
        string? Node,
        DateTimeOffset EnteredAt,
        string? StateJson,
        string LoopsJson);
}

/// <summary>The counts of one adoption pass: runs that got a visit, a sleep, or a review.</summary>
/// <param name="Visits">The runs that got a signal wait or an approval.</param>
/// <param name="Sleeps">The runs that got a sleep with a wake time from their worker.</param>
/// <param name="Reviews">The runs that moved to review with a reason.</param>
internal readonly record struct ServerAdoptionReport(int Visits, int Sleeps, int Reviews)
{
    /// <summary>Gets the number of runs that this pass adopted.</summary>
    internal int Total => this.Visits + this.Sleeps + this.Reviews;

    /// <summary>Counts one adopted run of the given wait kind.</summary>
    /// <param name="kind">The wait kind that the store committed.</param>
    /// <returns>The new counts.</returns>
    internal ServerAdoptionReport Add(short kind) => kind switch
    {
        WorkflowKernel.WaitKindSleep => this with { Sleeps = this.Sleeps + 1 },
        WorkflowKernel.WaitKindReview => this with { Reviews = this.Reviews + 1 },
        _ => this with { Visits = this.Visits + 1 },
    };
}
