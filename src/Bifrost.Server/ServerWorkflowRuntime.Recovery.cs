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

    internal async Task RecoverInFlightWorkflowsAsync(CancellationToken cancellationToken, int pageSize)
    {
        cancellationToken.ThrowIfCancellationRequested();
        int effectivePageSize = Math.Max(1, pageSize);
        bool explicitSweep = !cancellationToken.CanBeCanceled;
        if (explicitSweep || this.kernel.HasPotentialQueuedWaiters || Stopwatch.GetElapsedTime(this.lastWaitScanTicks) >= TimeSpan.FromSeconds(1))
        {
            this.lastWaitScanTicks = Stopwatch.GetTimestamp();
            await this.RecoverServerWaitsAsync(effectivePageSize, cancellationToken);
            await this.DrainDueTimedWaitsAsync(cancellationToken, refreshHorizon: true);
        }

        await this.RecoverKernelLeasesAsync(cancellationToken, effectivePageSize);
        if (this.kernel.QueueDeniedStarts || this.kernel.HasPotentialQueuedWaiters)
        {
            await this.DrainQueuedKernelRunsAsync(cancellationToken);
        }

        var candidates = new List<RecoverableWorkflowCandidate>();
        HashSet<(string Tenant, string Name, int Version, string Scope)>? seenRunKeys = null;
        TimeSpan checkpointGrace = TimeSpan.FromMilliseconds(Math.Clamp(this.options.StepLeaseDuration.TotalMilliseconds, 250.0, 2000.0));
        string[] pools = [.. this.kernel.GetRegisteredPools()];

        var wakeNotifier = PostgresWakeNotifier.SharedFor(this.dataSource);
        long currentNonFusedEpoch = Volatile.Read(ref this.nonFusedCheckpointWriteEpoch)
            + this.kernel.NonFusedCheckpointWriteCount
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
    /// starts.
    /// </remarks>
    private async Task RecoverKernelLeasesAsync(CancellationToken cancellationToken, int pageSize)
    {
        _ = await this.kernel.ClaimExpiredLeasesAsync(
            cancellationToken,
            pageSize,
            onClaimed: step =>
            {
                var grant = step.Grant;
                grant.ResidentPayload = this.TryHydrateClaimedKernelStepPayload(step, hydratePriorMemos: true);
                Guid leaseId = grant.Lease!.LeaseId;
                this.StartRecoveredGrantTask(leaseId, grant, leaseId, cancellationToken);
            });
    }

    private async Task DrainQueuedKernelRunsAsync(CancellationToken cancellationToken)
    {
        if (this.AdmitThroughAllocatorOnly)
        {
            return;
        }

        int freeSlots = this.dispatcher.AvailableDirectSlots;
        if (freeSlots == 0)
        {
            return;
        }

        object? reservedRunToken = null;
        int reserved = 0;
        int claimLimit = freeSlots < 0 ? 64 : Math.Min(64, freeSlots);
        if (freeSlots > 0)
        {
            reserved = this.dispatcher.TryReserveDirectSlots(claimLimit, out reservedRunToken);
            if (reserved <= 0)
            {
                return;
            }

            claimLimit = reserved;
        }

        int used = 0;
        try
        {
            var claimed = await this.kernel.ClaimQueuedLeasesAsync(
                this.pendingLimits,
                this.allocationLimits,
                claimLimit,
                cancellationToken);
            this.kernel.RecordQueuedStartsClaimed(claimed.Count);
            foreach (var step in claimed)
            {
                step.Grant.ResidentPayload = this.TryHydrateClaimedKernelStepPayload(step, hydratePriorMemos: false);
                if (reservedRunToken is not null && used < reserved)
                {
                    used++;
                    _ = this.dispatcher.TryDispatchReservedDirectGrant(reservedRunToken, step.Grant);
                    continue;
                }

                Guid leaseId = step.Grant.Lease!.LeaseId;
                this.StartRecoveredGrantTask(leaseId, step.Grant, leaseId, cancellationToken);
            }
        }
        finally
        {
            int unused = reserved - used;
            if (unused > 0 && reservedRunToken is not null)
            {
                this.dispatcher.ReleaseReservedDirectSlots(reservedRunToken, unused);
            }
        }
    }

    private long lastWaitScanTicks;

    private async Task RecoverServerWaitsAsync(int limit, CancellationToken cancellationToken)
    {
        var waits = new List<(string Tenant, string Name, int Version, string Scope, string Deployment, long Generation,
            int Revision, string Node, Guid? Approval, Guid? Decision, string? Actor, string? Outcome, string Digest, string State, string? Loops)>();
        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        {
            await using var cmd = new PlannerPinnedCommand(
                """
                WITH due AS MATERIALIZED (
                    SELECT ctid FROM bifrost_server.workflow_run
                    WHERE service_schema = '' AND status = 'Waiting' AND current_node IS NOT NULL
                      AND wait_recovery_due <= statement_timestamp()
                    ORDER BY wait_recovery_due
                    LIMIT $1 FOR NO KEY UPDATE SKIP LOCKED
                ), claimed AS (
                    UPDATE bifrost_server.workflow_run AS r
                    SET wait_recovery_due = clock_timestamp() + interval '5 seconds'
                    FROM due WHERE r.ctid = due.ctid
                    RETURNING r.*
                )
                SELECT r.tenant, r.workflow_name, r.workflow_version, r.scope, r.deployment_id,
                       r.generation, r.revision, r.current_node,
                       a.approval_id, a.decision_id, a.actor, a.status, r.graph_digest, cp.state_envelope::text, cp.loop_iterations::text
                FROM claimed r
                JOIN bifrost_server.workflow_checkpoint cp ON cp.run_id = r.run_id AND cp.revision = r.revision
                LEFT JOIN bifrost_server.workflow_approval a
                  ON a.tenant = r.tenant AND a.workflow_name = r.workflow_name AND a.workflow_version = r.workflow_version
                 AND a.scope = r.scope AND a.generation = r.generation AND a.revision = r.revision
                 AND a.node_key = r.current_node AND a.status IN ('Approved', 'Rejected')
                """,
                conn);
            cmd.Parameters.AddWithValue(limit);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                bool decided = !await reader.IsDBNullAsync(8, cancellationToken);
                waits.Add((reader.GetString(0), reader.GetString(1), reader.GetInt32(2), reader.GetString(3),
                    reader.GetString(4), reader.GetInt64(5), reader.GetInt32(6), reader.GetString(7),
                    decided ? reader.GetGuid(8) : null, decided ? reader.GetGuid(9) : null,
                    decided ? reader.GetString(10) : null, decided ? reader.GetString(11) : null,
                    reader.GetString(12), reader.GetString(13), await reader.IsDBNullAsync(14, cancellationToken) ? null : reader.GetString(14)));
            }
        }

        foreach (var wait in waits)
        {
            if (wait.Outcome is { } outcome && wait.Decision is { } decision && wait.Actor is { } actor)
            {
                await this.ContinueSavedApprovalAsync(
                    wait.Tenant, wait.Name, wait.Version, wait.Scope, wait.Deployment, wait.Digest, wait.Generation, wait.Revision,
                    wait.Node, wait.State, wait.Loops, outcome, actor, decision, cancellationToken);
            }
            else
            {
                await this.EnsureServerWaitCursorRegisteredAsync(
                    wait.Tenant, wait.Name, wait.Version, wait.Scope, wait.Deployment, wait.Generation,
                    wait.Revision, wait.Node, cancellationToken);
            }
        }
    }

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
                    await this.DrainDueSleepsCoreAsync(cancellationToken);
                    if (this.kernel.QueueDeniedStarts || this.kernel.HasPotentialQueuedWaiters)
                    {
                        await this.DrainQueuedKernelRunsAsync(cancellationToken);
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

    private async Task DrainDueSleepsCoreAsync(CancellationToken cancellationToken)
    {
        bool kernelQueueCompatible = this.allocationLimits.RelaxedPriority is null && this.allocationLimits.FairnessKey is null;
        while (!cancellationToken.IsCancellationRequested)
        {
            var dueWaits = await this.kernel.ClaimDueWaitsAsync(this.options.DefaultPool, 64, cancellationToken);
            if (dueWaits.Count == 0)
            {
                break;
            }

            for (int i = 0; i < dueWaits.Count; i++)
            {
                var due = dueWaits[i];
                var state = DeserializeStoredStateEnvelope(due.StateJson);
                if (state is null)
                {
                    continue;
                }

                if (due.QueueKind == WorkflowKernel.QueueKindApprovalTimeout)
                {
                    bool markedTimedOut = await this.TryMarkServerApprovalTimedOutAsync(due, cancellationToken);
                    if (!markedTimedOut)
                    {
                        continue;
                    }
                }
                else if (due.QueueKind == WorkflowKernel.QueueKindSignalTimeout)
                {
                    bool markedSigTimedOut = await this.TryMarkServerSignalTimedOutAsync(due, cancellationToken);
                    if (!markedSigTimedOut)
                    {
                        continue;
                    }
                }

                var evalKind = due.QueueKind switch
                {
                    WorkflowKernel.QueueKindSignalTimeout => BindingEvaluateKindV1.SignalTimedOut,
                    WorkflowKernel.QueueKindApprovalTimeout => BindingEvaluateKindV1.ApprovalDecided,
                    _ => BindingEvaluateKindV1.SleepWake,
                };
                object[] evalArgs = due.QueueKind == WorkflowKernel.QueueKindApprovalTimeout
                    ? [JsonSerializer.SerializeToElement(new { outcome = "TimedOut" }, WireOptions)]
                    : [];

                var loops = JsonSerializer.Deserialize<Dictionary<string, int>>(due.LoopsJson, WireOptions)
                    ?? new Dictionary<string, int>(StringComparer.Ordinal);
                var evaluated = await this.remoteBindings.EvaluateItemAsync(
                    due.Tenant,
                    due.Run.DeploymentId,
                    due.Run.GraphDigest,
                    new BindingEvaluateItemV1
                    {
                        ItemId = Guid.CreateVersion7().ToString("N"),
                        EvaluateKind = evalKind,
                        WorkflowName = due.Run.WorkflowName,
                        WorkflowVersion = due.Run.WorkflowVersion,
                        CurrentNode = due.CurrentNode,
                        ExpectedRunRevision = due.Revision,
                        CurrentState = state,
                        Arguments = evalArgs,
                        LoopIterations = loops,
                        EvaluatedAtUtc = this.clock.GetUtcNow().ToString("O", CultureInfo.InvariantCulture),
                    },
                    cancellationToken);
                if (!evaluated.Succeeded || evaluated.Continuation is null)
                {
                    continue;
                }

                var cont = evaluated.Continuation;
                if (!this.TryPrepareStateEnvelope(cont.NextState, out var validated, out _))
                {
                    continue;
                }

                var transition = new ServerTransition(this, cont, validated);
                if (transition.HasDispatch && transition.NextNode is not null)
                {
                    bool canUseKernelQueue = transition.CanDirect && !this.AdmitThroughAllocatorOnly && kernelQueueCompatible &&
                        cont.NextDispatch is { } dispatch && !IsStagedDeadlinePassed(dispatch, this.clock.GetUtcNow());
                    object? reservedToken = null;
                    int reserved = 0;
                    if (canUseKernelQueue && this.dispatcher.AvailableDirectSlots > 0)
                    {
                        reserved = this.dispatcher.TryReserveDirectSlots(1, out reservedToken);
                    }

                    bool allowDirect = canUseKernelQueue && (reserved > 0 || this.dispatcher.AvailableDirectSlots < 0);
                    Guid workId = Guid.CreateVersion7();
                    Guid leaseId = Guid.CreateVersion7();
                    Guid effectId = Guid.CreateVersion7();
                    string effectScope = effectId.ToString("N");
                    Guid invocationId = Guid.CreateVersion7();
                    bool usedReservedSlot = false;
                    try
                    {
                        var outcome = await this.kernel.AdvanceWaitingRunAsync(
                            due.Tenant,
                            due.Run,
                            due.Revision,
                            transition.Status,
                            transition.NextNode,
                            effectScope,
                            transition.StateJson,
                            transition.LoopsJson,
                            transition.StagedJson,
                            this.options.DefaultPool,
                            invocationId,
                            wakeAtUtc: null,
                            canDirect: canUseKernelQueue,
                            allowDirectLease: allowDirect,
                            workId,
                            leaseId,
                            this.pendingLimits,
                            this.allocationLimits,
                            cancellationToken);
                        if (outcome.Applied)
                        {
                            if (outcome.Admitted && outcome.TakenAt is { } takenAt && outcome.ExpiresAt is { } expiresAt)
                            {
                                var payload = transition.CreatePayload(due.Run, due.Revision + 1, invocationId, effectId, effectScope);
                                var lease = new AllocationLease(
                                    workId,
                                    leaseId,
                                    expiresAt,
                                    SerializeCarrierStubPayload(due.Run.WorkflowName, due.Run.WorkflowVersion));
                                var grant = new AllocatedWorkGrant(due.Tenant, invocationId, workId, takenAt, lease)
                                {
                                    ResidentPayload = payload,
                                    KernelLease = true,
                                };
                                if (reserved > 0 && reservedToken is not null)
                                {
                                    usedReservedSlot = true;
                                    _ = this.dispatcher.TryDispatchReservedDirectGrant(reservedToken, grant);
                                }
                                else
                                {
                                    this.StartRecoveredGrantTask(leaseId, grant, leaseId, cancellationToken);
                                }
                            }
                            else if (!canUseKernelQueue)
                            {
                                await this.EnqueueWorkflowDispatchAsync(
                                    due.Tenant,
                                    due.Run.WorkflowName,
                                    due.Run.WorkflowVersion,
                                    due.Run.Scope,
                                    due.Run.DeploymentId,
                                    due.Run.GraphDigest,
                                    due.Run.Generation,
                                    due.Revision + 1,
                                    transition.NextNode,
                                    effectScope,
                                    cont.NextState,
                                    cont.LoopIterations,
                                    cont.NextDispatch!,
                                    cancellationToken);
                            }
                        }
                    }
                    finally
                    {
                        if (reserved > 0 && !usedReservedSlot && reservedToken is not null)
                        {
                            this.dispatcher.ReleaseReservedDirectSlots(reservedToken, reserved);
                        }
                    }

                    continue;
                }

                if (transition.WakeAtUtc is { } nextWakeAt && transition.NextNode is not null)
                {
                    Guid nextSleepCursorId = transition.PreparedInvocationId ?? Guid.CreateVersion7();
                    string nextEffectScope = Guid.CreateVersion7().ToString("N");
                    _ = await this.kernel.AdvanceWaitingRunAsync(
                        due.Tenant,
                        due.Run,
                        due.Revision,
                        "Waiting",
                        transition.NextNode,
                        nextEffectScope,
                        transition.StateJson,
                        transition.LoopsJson,
                        transition.StagedJson,
                        this.options.DefaultPool,
                        nextSleepCursorId,
                        nextWakeAt,
                        canDirect: false,
                        allowDirectLease: false,
                        Guid.Empty,
                        Guid.Empty,
                        this.pendingLimits,
                        this.allocationLimits,
                        cancellationToken);
                    continue;
                }

                if (transition.NextNode is not null)
                {
                    var waitingOutcome = await this.kernel.AdvanceWaitingRunAsync(
                        due.Tenant,
                        due.Run,
                        due.Revision,
                        transition.Status,
                        transition.NextNode,
                        Guid.CreateVersion7().ToString("N"),
                        transition.StateJson,
                        transition.LoopsJson,
                        stagedJson: string.Empty,
                        this.options.DefaultPool,
                        Guid.Empty,
                        wakeAtUtc: null,
                        canDirect: false,
                        allowDirectLease: false,
                        Guid.Empty,
                        Guid.Empty,
                        this.pendingLimits,
                        this.allocationLimits,
                        cancellationToken);
                    if (waitingOutcome.Applied && string.Equals(transition.Status, "Waiting", StringComparison.Ordinal))
                    {
                        await this.EnsureServerWaitCursorRegisteredAsync(
                            due.Tenant,
                            due.Run.WorkflowName,
                            due.Run.WorkflowVersion,
                            due.Run.Scope,
                            due.Run.DeploymentId,
                            due.Run.Generation,
                            due.Revision + 1,
                            transition.NextNode,
                            cancellationToken);
                        _ = await this.DrainBufferedSignalsAsync(
                            due.Tenant,
                            due.Run.WorkflowName,
                            due.Run.WorkflowVersion,
                            due.Run.Scope,
                            cancellationToken);
                    }

                    continue;
                }

                var terminalOutcome = await this.kernel.AdvanceWaitingRunAsync(
                    due.Tenant,
                    due.Run,
                    due.Revision,
                    transition.Status,
                    nextNode: null,
                    effectScope: null,
                    transition.StateJson,
                    transition.LoopsJson,
                    stagedJson: null,
                    this.options.DefaultPool,
                    Guid.Empty,
                    wakeAtUtc: null,
                    canDirect: false,
                    allowDirectLease: false,
                    Guid.Empty,
                    Guid.Empty,
                    this.pendingLimits,
                    this.allocationLimits,
                    cancellationToken);
                if (terminalOutcome.Applied && transition.IsSettled)
                {
                    this.PulseAttachWaiters(due.Tenant, due.Run.WorkflowName, due.Run.WorkflowVersion, due.Run.Scope);
                }
            }

            if (dueWaits.Count < 64)
            {
                break;
            }
        }
    }

    private async Task<bool> TryMarkServerApprovalTimedOutAsync(
        WorkflowKernel.DueSleepCursor due,
        CancellationToken cancellationToken)
    {
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT o_status FROM bifrost_server.decide_approval_v1($1, $2, $3, $4, $5, $6, 'TimedOut', NULL, NULL, ARRAY[]::text[], NULL, false)",
            conn,
            tx);
        cmd.Parameters.AddWithValue(due.CursorId);
        cmd.Parameters.AddWithValue(due.Tenant);
        cmd.Parameters.AddWithValue(due.Run.WorkflowName);
        cmd.Parameters.AddWithValue(due.Run.WorkflowVersion);
        cmd.Parameters.AddWithValue(due.Run.Scope);
        cmd.Parameters.AddWithValue(due.Run.Generation);
        short status = Convert.ToInt16(await cmd.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture);
        if (status == 1)
        {
            await tx.CommitAsync(cancellationToken);
            return true;
        }

        bool alreadyTimedOutAndWaiting = false;
        if (status == 2)
        {
            await using var checkCmd = new NpgsqlCommand(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM bifrost_server.workflow_approval AS wa
                    JOIN bifrost_server.workflow_run AS wr
                      ON wr.tenant = wa.tenant
                     AND wr.workflow_name = wa.workflow_name
                     AND wr.workflow_version = wa.workflow_version
                     AND wr.scope = wa.scope
                    WHERE wa.approval_id = $1
                      AND wa.status = 'TimedOut'
                      AND wr.generation = $2
                      AND wr.revision = $3
                      AND wr.status = 'Waiting'
                      AND wr.current_node = $4)
                """,
                conn,
                tx);
            checkCmd.Parameters.AddWithValue(due.CursorId);
            checkCmd.Parameters.AddWithValue(due.Run.Generation);
            checkCmd.Parameters.AddWithValue(due.Revision);
            checkCmd.Parameters.AddWithValue(due.CurrentNode);
            alreadyTimedOutAndWaiting = await checkCmd.ExecuteScalarAsync(cancellationToken) is true;
        }

        await tx.RollbackAsync(cancellationToken);
        return alreadyTimedOutAndWaiting;
    }

    private async Task<bool> TryMarkServerSignalTimedOutAsync(
        WorkflowKernel.DueSleepCursor due,
        CancellationToken cancellationToken)
    {
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            WITH updated AS (
                UPDATE bifrost_server.workflow_signal_cursor
                SET status = 'TimedOut',
                    resolved_at = clock_timestamp()
                WHERE cursor_id = $1
                  AND generation = $2 AND revision = $3 AND node_key = $4
                  AND status = 'Pending'
                  AND timeout_at IS NOT NULL
                  AND clock_timestamp() >= timeout_at
                RETURNING 1
            )
            SELECT EXISTS (SELECT 1 FROM updated)
                OR EXISTS (
                    SELECT 1
                    FROM bifrost_server.workflow_signal_cursor AS sc
                    JOIN bifrost_server.workflow_run AS wr
                      ON wr.tenant = sc.tenant
                     AND wr.workflow_name = sc.workflow_name
                     AND wr.workflow_version = sc.workflow_version
                     AND wr.scope = sc.scope
                    WHERE sc.cursor_id = $1
                      AND sc.status = 'TimedOut'
                  AND sc.generation = $2 AND sc.revision = $3 AND sc.node_key = $4
                      AND wr.generation = $2
                      AND wr.revision = $3
                      AND wr.status = 'Waiting'
                      AND wr.current_node = $4)
            """,
            conn);
        cmd.Parameters.AddWithValue(due.CursorId);
        cmd.Parameters.AddWithValue(due.Run.Generation);
        cmd.Parameters.AddWithValue(due.Revision);
        cmd.Parameters.AddWithValue(due.CurrentNode);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    private async Task RefreshServerTimedWakeHorizonAsync(CancellationToken cancellationToken)
    {
        var earliest = await this.kernel.ReadEarliestDueWakeAsync(this.options.DefaultPool, cancellationToken);
        if (earliest is not { } dueAt)
        {
            this.kernel.ClearPotentialTimedWaits();
            return;
        }

        this.kernel.RecordTimedWaitParked();
        DateTimeOffset now = this.clock.GetUtcNow();
        DateTimeOffset target = dueAt <= now ? now + TimeSpan.FromMilliseconds(15) : dueAt;
        this.ArmLocalWakeTimer(target, notifyPeers: false);
    }

    private void StartRecoveredGrantTask(
        Guid taskKey,
        AllocatedWorkGrant grant,
        Guid initialLeaseId,
        CancellationToken cancellationToken)
    {
        Task? workerTask = null;
        var pending = new Task<Task>(
            async () =>
            {
                try
                {
                    await this.RunRecoveredGrantAsync(grant, initialLeaseId, cancellationToken);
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

        this.StartRecoveredGrantTask(workId, grant, newLeaseId, cancellationToken);
    }

    private async Task RunRecoveredGrantAsync(
        AllocatedWorkGrant grant,
        Guid initialLeaseId,
        CancellationToken cancellationToken)
    {
        AllocationOutcome outcome;
        try
        {
            outcome = await this.ExecuteDispatchedGrantAsync(grant, cancellationToken, fromDispatcherWorker: false);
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
                string[] registeredPools = [.. this.kernel.GetRegisteredPools()];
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
}
