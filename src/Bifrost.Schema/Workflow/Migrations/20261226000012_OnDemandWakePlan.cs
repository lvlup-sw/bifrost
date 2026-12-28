// =============================================================================
// <copyright file="20261226000012_OnDemandWakePlan.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>Reads a deployment's obligations from a single primary snapshot.</summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261226000012_OnDemandWakePlan")]
internal sealed class OnDemandWakePlan : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE FUNCTION bifrost_server.read_wake_plan_v1(
                service_key text, pools text[], pool_slots integer[], tenant_slots integer[],
                queues text[], schedule_service text DEFAULT NULL, supervisor_budget text DEFAULT NULL,
                checkpoint_grace interval DEFAULT interval '2 seconds')
            RETURNS TABLE(observed_at timestamptz, wake_at timestamptz)
            LANGUAGE plpgsql STABLE SECURITY INVOKER
            SET search_path = pg_catalog, pg_temp
            SET enable_seqscan = off
            SET jit = off
            SET plan_cache_mode = force_generic_plan
            AS $wake$
            DECLARE
                sampled CONSTANT timestamptz := statement_timestamp();
                next_wake timestamptz;
                calendar_wake timestamptz;
            BEGIN
                IF pg_is_in_recovery() OR service_key IS NULL OR coalesce(cardinality(pools), 0) = 0
                   OR queues IS NULL OR array_position(pools, NULL) IS NOT NULL
                   OR array_position(queues, NULL) IS NOT NULL OR '' = ANY(pools)
                   OR array_ndims(pools) IS DISTINCT FROM 1 OR array_ndims(pool_slots) IS DISTINCT FROM 1
                   OR array_ndims(tenant_slots) IS DISTINCT FROM 1
                   OR cardinality(pools) <> (SELECT count(DISTINCT name) FROM unnest(pools) AS names(name))
                   OR EXISTS (SELECT FROM unnest(pools, pool_slots, tenant_slots) AS limits(name, slots, per_tenant)
                              WHERE nullif(btrim(name), '') IS NULL OR coalesce(slots, 0) < 1 OR coalesce(per_tenant, 0) < 1)
                   OR checkpoint_grace IS NULL OR checkpoint_grace NOT BETWEEN interval '250 milliseconds' AND interval '2 seconds'
                   OR schedule_service = '' OR supervisor_budget = '' THEN
                    RAISE EXCEPTION 'A wake plan needs the primary and a complete deployment scope';
                END IF;

                -- A single-store owner cannot certify cross-domain progress.
                -- Reject an unfinished transfer even after a configuration change.
                IF (service_key = '' AND EXISTS (
                        SELECT FROM bifrost_server.domain_invocation_outbox WHERE state = 0))
                   OR EXISTS (SELECT FROM bifrost_allocation.capacity_transfer_outbox
                              WHERE pool = ANY(pools) AND acked_at IS NULL) THEN
                    RAISE EXCEPTION 'Pending cross-domain work requires a resident relay owner';
                END IF;

                -- Eligibility is advisory. A claimant samples its own clock under lock.
                -- Do not filter out the caller's leases or skip locked rows. Separate
                -- probes preserve the three partial indexes even with a generic plan.
                WITH capacity AS MATERIALIZED (
                    -- The claimant takes slots from AllocationLimits. workflow_capacity
                    -- and workflow_tenant_capacity only bound the pending queue.
                    SELECT limits.pool, CASE WHEN limits.per_tenant < limits.slots
                                             THEN limits.per_tenant END AS tenant_cap,
                           coalesce(p.active_count, 0) +
                             (SELECT count(*) FROM (SELECT FROM bifrost_allocation.open_work ow
                                WHERE ow.pool = limits.pool LIMIT limits.slots) occupied) < limits.slots AS room
                    FROM unnest(pools, pool_slots, tenant_slots) AS limits(pool, slots, per_tenant)
                    LEFT JOIN bifrost_allocation.pool p ON p.pool = limits.pool
                ), candidates AS (
                    SELECT least(
                        (SELECT sampled FROM bifrost_server.workflow_queue q
                         WHERE q.pool = c.pool AND q.not_before IS NULL AND q.queue_kind IN (0,1,3)
                           AND c.room AND (c.tenant_cap IS NULL OR
                              coalesce((SELECT a.active_count FROM bifrost_allocation.pool_tenant_active a
                                        WHERE a.pool=c.pool AND a.tenant=q.tenant), 0)
                              + (SELECT count(*) FROM bifrost_allocation.open_work ow
                                 WHERE ow.pool=c.pool AND ow.tenant=q.tenant
                                   AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= sampled)) < c.tenant_cap)
                           AND EXISTS (SELECT FROM bifrost_server.workflow_run r
                               WHERE (r.tenant,r.workflow_name,r.workflow_version,r.scope) =
                                     (q.tenant,q.workflow_name,q.workflow_version,q.scope)
                                 AND r.service_schema = service_key
                                 AND r.lease_id IS NULL AND r.revision >= 1
                                 AND EXISTS (SELECT FROM bifrost_allocation.generation g
                                     WHERE g.tenant = r.tenant AND g.generation = r.generation
                                       AND g.scope = CASE WHEN service_key = ''
                                           THEN ('wf:' || r.workflow_name || '@' || r.workflow_version::text || ':' || r.scope) COLLATE "C"
                                           ELSE r.scope END)
                                 AND ((q.queue_kind = 0 AND r.status = 'Running' AND r.revision = 1 AND r.active_work_id IS NULL)
                                   OR (q.queue_kind = 1 AND r.status = 'Waiting' AND r.active_work_id IS NOT NULL)
                                   OR (q.queue_kind = 3 AND r.status = 'Running' AND r.active_work_id IS NULL)))
                         ORDER BY q.queued_seq LIMIT 1),
                        (SELECT q.not_before FROM bifrost_server.workflow_queue q
                         WHERE q.pool = c.pool AND q.not_before IS NOT NULL AND q.queue_kind IN (0,1,3)
                           AND c.room AND (c.tenant_cap IS NULL OR
                              coalesce((SELECT a.active_count FROM bifrost_allocation.pool_tenant_active a
                                        WHERE a.pool=c.pool AND a.tenant=q.tenant), 0)
                              + (SELECT count(*) FROM bifrost_allocation.open_work ow
                                 WHERE ow.pool=c.pool AND ow.tenant=q.tenant
                                   AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= sampled)) < c.tenant_cap)
                           AND EXISTS (SELECT FROM bifrost_server.workflow_run r
                               WHERE (r.tenant,r.workflow_name,r.workflow_version,r.scope) =
                                     (q.tenant,q.workflow_name,q.workflow_version,q.scope)
                                 AND r.service_schema = service_key
                                 AND r.lease_id IS NULL AND r.revision >= 1
                                 AND EXISTS (SELECT FROM bifrost_allocation.generation g
                                     WHERE g.tenant = r.tenant AND g.generation = r.generation
                                       AND g.scope = CASE WHEN service_key = ''
                                           THEN ('wf:' || r.workflow_name || '@' || r.workflow_version::text || ':' || r.scope) COLLATE "C"
                                           ELSE r.scope END)
                                 AND ((q.queue_kind = 0 AND r.status = 'Running' AND r.revision = 1 AND r.active_work_id IS NULL)
                                   OR (q.queue_kind = 1 AND r.status = 'Waiting' AND r.active_work_id IS NOT NULL)
                                   OR (q.queue_kind = 3 AND r.status = 'Running' AND r.active_work_id IS NULL)))
                         ORDER BY q.not_before, q.queued_seq LIMIT 1),
                        (SELECT q.not_before FROM bifrost_server.workflow_queue q
                         WHERE q.pool = c.pool AND q.not_before IS NOT NULL AND q.queue_kind IN (2,4,5,6)
                           AND EXISTS (SELECT FROM bifrost_server.workflow_run r
                               WHERE (r.tenant,r.workflow_name,r.workflow_version,r.scope) =
                                     (q.tenant,q.workflow_name,q.workflow_version,q.scope)
                                 AND r.service_schema = service_key AND r.status = 'Waiting'
                                 AND r.lease_id IS NULL AND r.current_node IS NOT NULL
                                 AND (service_key = '' OR EXISTS (SELECT FROM bifrost_allocation.generation g
                                     WHERE g.tenant=r.tenant AND g.scope=r.scope AND g.generation=r.generation)))
                         ORDER BY q.not_before, q.queued_seq LIMIT 1),
                        -- The first recovery page frees orphaned capacity across this pool.
                        -- Only live leases have an owner whose service must match.
                        (SELECT min(CASE WHEN r.active_work_id IS NULL THEN sampled
                                         WHEN r.service_schema = service_key THEN r.lease_expires_at END)
                         FROM bifrost_server.workflow_slot s
                         LEFT JOIN bifrost_server.workflow_run r
                           ON (r.tenant,r.workflow_name,r.workflow_version,r.scope,r.active_work_id) =
                              (s.tenant,s.workflow_name,s.workflow_version,s.scope,s.work_id)
                          AND r.status = 'Running' AND r.lease_expires_at IS NOT NULL
                         WHERE s.pool = c.pool),
                        (SELECT min(CASE WHEN c.room AND (c.tenant_cap IS NULL OR
                              coalesce((SELECT a.active_count FROM bifrost_allocation.pool_tenant_active a
                                        WHERE a.pool=c.pool AND a.tenant=w.tenant), 0)
                              + (SELECT count(*) FROM bifrost_allocation.open_work ow
                                 WHERE ow.pool=c.pool AND ow.tenant=w.tenant
                                   AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= sampled)) < c.tenant_cap) THEN sampled ELSE w.dispatch_deadline END)
                         FROM bifrost_allocation.workflow_pending w WHERE w.pool = c.pool)
                    ) AS due
                    FROM capacity c
                    UNION ALL
                    -- As in ReadSupervisionCandidatesAsync, both the indexed open-work
                    -- sets and fast carriers have to be covered on a cold process.
                    SELECT min(greatest(sampled, i.lease_expires_at, i.external_recheck_at,
                               CASE WHEN NOT i.ever_leased THEN i.first_grant_after END))
                    FROM (
                        SELECT tenant, invocation_id FROM bifrost_allocation.open_work WHERE pool = ANY(pools)
                        UNION ALL
                        SELECT tenant, invocation_id FROM bifrost_allocation.shard_held_work WHERE pool = ANY(pools)
                        UNION ALL
                        SELECT f.tenant, f.invocation_id
                        FROM bifrost_allocation.pool_tenant_active a
                        JOIN bifrost_allocation.intent f ON f.tenant = a.tenant AND f.pool = a.pool
                        WHERE a.pool = ANY(pools) AND a.active_count > 0 AND f.fast_claim
                          AND f.pruned_at IS NULL AND f.dispatch_shard IS NULL AND f.fairness_key IS NULL
                          AND f.supervisor_retry_at IS NULL
                    ) AS work
                    JOIN bifrost_allocation.intent i USING (tenant, invocation_id)
                    JOIN bifrost_allocation.generation g USING (tenant, scope, generation)
                    WHERE i.outcome_kind IS NULL
                    UNION ALL
                    SELECT min(greatest(not_before, lease_until))
                    FROM bifrost_allocation.internal_message
                    WHERE service_schema = service_key AND queue_name = ANY(queues)
                    UNION ALL
                    SELECT min(coalesce(relay_claimed_until, sampled))
                    FROM bifrost_server.workflow_emission_receipt
                    WHERE service_schema = service_key AND relay_state = 0
                    UNION ALL
                    SELECT least(min(check_at), min(cleanup_at))
                    FROM bifrost_allocation.batch_group WHERE service_schema = service_key
                )
                SELECT min(due) INTO next_wake FROM candidates;

                -- A server can lose its process between committing the checkpoint and
                -- admitting its dispatch. Match ScanUnadmittedCheckpointsSql, including
                -- the latest checkpoint fallback and the active/latest intent rule.
                IF service_key = '' AND (next_wake IS NULL OR next_wake > sampled) THEN
                    SELECT least(next_wake, min(r.updated_at) + checkpoint_grace) INTO next_wake
                    FROM bifrost_server.workflow_run r
                    WHERE r.status = 'Running' AND r.service_schema = ''
                      AND NOT EXISTS (SELECT FROM bifrost_server.workflow_slot s
                                      WHERE s.tenant = r.tenant AND s.work_id = r.active_work_id)
                      AND NOT EXISTS (SELECT FROM bifrost_server.workflow_queue q
                                      WHERE (q.tenant, q.workflow_name, q.workflow_version, q.scope) =
                                            (r.tenant, r.workflow_name, r.workflow_version, r.scope))
                      AND (r.staged_dispatch IS NOT NULL OR (
                          SELECT wc.staged_dispatch IS NOT NULL
                          FROM bifrost_server.workflow_checkpoint wc
                          WHERE wc.run_id = r.run_id
                          ORDER BY wc.revision DESC LIMIT 1))
                      AND (SELECT i.outcome_kind IS NULL
                           FROM bifrost_allocation.intent i
                           WHERE i.tenant = r.tenant
                             AND i.scope = ('wf:' || r.workflow_name || '@' || r.workflow_version::text || ':' || r.scope) COLLATE "C"
                             AND i.generation = r.generation AND i.pool = ANY(pools)
                             AND i.work_id IS NOT NULL AND i.pruned_at IS NULL
                           ORDER BY (i.work_id = r.active_work_id) DESC NULLS LAST, i.admitted_at DESC
                           LIMIT 1) IS NOT TRUE;
                END IF;

                -- A saturated pool can still expire a pending admission. Drive the
                -- lookup from the pool's queue, then use the run's primary key.
                -- This avoids rewriting runs or indexing a frequently changed payload.
                IF service_key <> '' AND (next_wake IS NULL OR next_wake > sampled) THEN
                    SELECT least(next_wake, min((
                        SELECT (wr.staged_dispatch->>'u')::timestamptz
                        FROM bifrost_server.workflow_run wr
                        WHERE (wr.tenant, wr.workflow_name, wr.workflow_version, wr.scope) =
                              (q.tenant, q.workflow_name, q.workflow_version, q.scope)
                          AND wr.service_schema = service_key AND wr.status = 'Running'
                          AND wr.active_work_id IS NULL AND wr.lease_id IS NULL
                          AND wr.generation >= 1 AND wr.revision >= 1
                    ))) INTO next_wake
                    FROM bifrost_server.workflow_queue q
                    WHERE q.pool = ANY(pools) AND q.queue_kind IN (0, 3);
                END IF;

                -- A retired launch may still own capacity and spend. Match ReadRetiredAsync
                -- even when no open intent remains in the current generation.
                IF supervisor_budget IS NOT NULL AND (next_wake IS NULL OR next_wake > sampled) AND EXISTS (
                    SELECT FROM bifrost_allocation.supervisor_launch l
                    JOIN bifrost_allocation.intent i USING (tenant, scope, invocation_id, work_id, generation)
                    JOIN bifrost_allocation.generation g ON g.tenant = i.tenant AND g.scope = i.scope
                    WHERE l.service_schema = service_key AND l.budget_id = supervisor_budget AND l.phase <> 2
                      AND (g.generation > i.generation OR (i.revision > 0 AND EXISTS (
                          SELECT FROM bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) o
                          WHERE o.revision = i.revision AND o.outcome_kind IS NOT NULL)))) THEN
                    next_wake := sampled;
                END IF;

                -- An embedded parent can finish before its last child or arm gets a history
                -- key. The pending-deadline sweeper stamps these rows even without a queue item.
                IF service_key <> '' AND (next_wake IS NULL OR next_wake > sampled) AND EXISTS (
                    SELECT FROM bifrost_server.workflow_child_link l
                    JOIN bifrost_server.workflow_run r
                      ON (r.tenant, r.workflow_name, r.workflow_version, r.scope) =
                         (l.parent_tenant, l.parent_workflow_name, l.parent_workflow_version, l.parent_scope)
                    WHERE r.service_schema = service_key AND l.terminal_outcome IS NOT NULL AND l.settle_key IS NULL
                    UNION ALL
                    SELECT FROM bifrost_server.workflow_arm_outcome o
                    JOIN bifrost_server.workflow_join_barrier b USING (barrier_id)
                    JOIN bifrost_server.workflow_run r
                      ON (r.tenant, r.workflow_name, r.workflow_version, r.scope) =
                         (b.tenant, b.workflow_name, b.workflow_version, b.scope)
                    WHERE r.service_schema = service_key AND o.history_key IS NULL) THEN
                    next_wake := sampled;
                END IF;

                -- A held successor has infinite delivery clocks. Its owner, not the
                -- next calendar tick, determines when the journal can release it.
                IF schedule_service IS NOT NULL THEN
                    SELECT least(
                        (SELECT min(next_at) FROM bifrost_schedule.schedule WHERE service = schedule_service),
                        (SELECT min(greatest(lease_expires_at, least(available_at, deadline)))
                         FROM bifrost_schedule.occurrence WHERE service = schedule_service AND disposition = 0
                           AND reason IS DISTINCT FROM 'OverlapPending'),
                        (SELECT sampled FROM bifrost_schedule.occurrence o
                         JOIN bifrost_schedule.schedule s USING (service, tenant, schedule_key)
                         WHERE o.service = schedule_service AND (
                            (o.workflow_owner IS NOT NULL AND (
                                o.disposition NOT IN (0, 1, 2)
                                OR (o.disposition = 1 AND NOT o.workflow_owner AND EXISTS (
                                    SELECT FROM bifrost_allocation.intent i
                                    JOIN LATERAL bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) r
                                      ON r.revision = i.revision
                                    WHERE i.tenant = o.tenant AND i.work_id = o.work_id
                                      AND r.outcome_kind IN (1, 2, 3, 5)))
                                OR (o.disposition = 1 AND o.workflow_owner AND EXISTS (
                                    SELECT FROM bifrost_server.workflow_run r
                                    WHERE r.tenant = o.tenant AND r.service_schema = service_key
                                      AND r.workflow_name = o.body->'Job'->>'Name'
                                      AND r.workflow_version = (o.body->'Job'->>'Version')::integer
                                      AND r.scope = ('schedule-' || o.schedule_key || '-' || o.id) COLLATE "C"
                                      AND r.status IN ('Succeeded','Failed','Cancelled','Stopped','Superseded',
                                                       'ReviewRequired','TimedOut','Rejected')))))
                            OR (o.workflow_owner IS NULL AND o.disposition = 0 AND o.reason = 'OverlapPending'
                                AND coalesce((s.body->>'Lifecycle')::integer, 0) = 0
                                AND NOT EXISTS (SELECT FROM bifrost_schedule.occurrence active
                                    WHERE active.service = o.service AND active.tenant = o.tenant
                                      AND active.schedule_key = o.schedule_key AND active.workflow_owner IS NOT NULL)))
                         LIMIT 1))
                    INTO calendar_wake;
                END IF;
                RETURN QUERY SELECT sampled, least(next_wake, calendar_wake);
            END
            $wake$;
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
