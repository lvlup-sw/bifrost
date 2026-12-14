// =============================================================================
// <copyright file="20261204000032_HotCompletionsAndVirtualOutcomes.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Moves open-work tracking out of partial indexes on <c>bifrost_allocation.intent</c> into <c>bifrost_allocation.open_work</c>
/// so completion updates on <c>intent</c> touch zero indexed columns and execute as HOT updates, and keeps first-attempt
/// <c>revision = 1</c> fast-claim outcomes virtual on <c>intent</c> until a subsequent revision, decision, or foreign-key
/// consumer materializes the physical <c>bifrost_allocation.outcome</c> row. Unfinished work held by a dispatch shard is
/// tracked in <c>bifrost_allocation.shard_held_work</c>, outside the occupancy counts, so lease recovery and shard
/// rebuilds still find it.
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000032_HotCompletionsAndVirtualOutcomes")]
internal sealed class HotCompletionsAndVirtualOutcomes : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddColumn<DateTime>(
            name: "completed_at",
            schema: "bifrost_allocation",
            table: "intent",
            type: "timestamp with time zone",
            nullable: true);

        migrationBuilder.AddColumn<string>(
            name: "result_reference",
            schema: "bifrost_allocation",
            table: "intent",
            type: "text",
            nullable: true);

        migrationBuilder.AddColumn<string>(
            name: "outcome_reason",
            schema: "bifrost_allocation",
            table: "intent",
            type: "text",
            nullable: true);

        migrationBuilder.AddCheckConstraint(
            name: "intent_virtual_outcome_check",
            schema: "bifrost_allocation",
            table: "intent",
            sql: "(((completed_at IS NULL) AND (result_reference IS NULL) AND (outcome_reason IS NULL)) OR ((completed_at IS NOT NULL) AND (revision >= 1) AND (fast_lease_id IS NOT NULL) AND ((revision > 1) OR ((outcome_kind = 1) = (result_reference IS NOT NULL)))))");

        migrationBuilder.CreateTable(
            name: "open_work",
            schema: "bifrost_allocation",
            columns: table => new
            {
                pool = table.Column<string>(type: "text", nullable: false, collation: "C"),
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                work_id = table.Column<Guid>(type: "uuid", nullable: false),
                invocation_id = table.Column<Guid>(type: "uuid", nullable: false),
                fairness_key = table.Column<string>(type: "text", nullable: true, collation: "C"),
                supervisor_retry_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: true),
            },
            constraints: table =>
            {
                table.PrimaryKey("open_work_pkey", x => new { x.pool, x.tenant, x.work_id });
            });

        migrationBuilder.CreateTable(
            name: "shard_held_work",
            schema: "bifrost_allocation",
            columns: table => new
            {
                pool = table.Column<string>(type: "text", nullable: false, collation: "C"),
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                work_id = table.Column<Guid>(type: "uuid", nullable: false),
                invocation_id = table.Column<Guid>(type: "uuid", nullable: false),
            },
            constraints: table =>
            {
                table.PrimaryKey("shard_held_work_pkey", x => new { x.pool, x.tenant, x.work_id });
            });

        migrationBuilder.CreateIndex(
            name: "open_work_pool_fairness",
            schema: "bifrost_allocation",
            table: "open_work",
            columns: new[] { "pool", "tenant", "fairness_key" },
            filter: "(fairness_key IS NOT NULL)")
            .Annotation("Relational:Collation", new[] { "C", "C", "C" });

        migrationBuilder.Sql("""
            ALTER TABLE bifrost_allocation.open_work SET (fillfactor = 50);
            ALTER TABLE bifrost_allocation.intent SET (fillfactor = 28);

            INSERT INTO bifrost_allocation.open_work (pool, tenant, work_id, invocation_id, fairness_key, supervisor_retry_at)
            SELECT i.pool, i.tenant, i.work_id, i.invocation_id, i.fairness_key, i.supervisor_retry_at
            FROM bifrost_allocation.intent AS i
            WHERE i.work_id IS NOT NULL AND i.outcome_kind IS NULL AND i.dispatch_shard IS NULL
            ON CONFLICT (pool, tenant, work_id) DO NOTHING;

            ALTER TABLE bifrost_allocation.shard_held_work SET (fillfactor = 50);

            INSERT INTO bifrost_allocation.shard_held_work (pool, tenant, work_id, invocation_id)
            SELECT i.pool, i.tenant, i.work_id, i.invocation_id
            FROM bifrost_allocation.intent AS i
            WHERE i.work_id IS NOT NULL AND i.outcome_kind IS NULL AND i.dispatch_shard IS NOT NULL
            ON CONFLICT (pool, tenant, work_id) DO NOTHING;
            """);

        migrationBuilder.DropIndex(
            name: "intent_open_fairness",
            schema: "bifrost_allocation",
            table: "intent");

        migrationBuilder.DropIndex(
            name: "intent_open_pool",
            schema: "bifrost_allocation",
            table: "intent");

        migrationBuilder.Sql("""
            CREATE OR REPLACE FUNCTION bifrost_allocation.read_work_outcomes(
                p_tenant text,
                p_work uuid)
            RETURNS SETOF bifrost_allocation.outcome
            LANGUAGE sql STABLE PARALLEL SAFE AS $$
                SELECT i.tenant,
                       i.work_id,
                       1::bigint AS revision,
                       i.outcome_kind,
                       i.result_reference,
                       i.outcome_reason AS reason,
                       i.fast_lease_id AS lease_id,
                       NULL::uuid AS decision_id,
                       NULL::bigint AS expected_revision,
                       NULL::text AS actor,
                       NULL::text AS decision_reason,
                       i.completed_at AS recorded_at
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = p_tenant
                  AND i.work_id = p_work
                  AND i.revision = 1
                  AND i.completed_at IS NOT NULL
                  AND i.fast_lease_id IS NOT NULL
                  AND NOT EXISTS (
                      SELECT 1
                      FROM bifrost_allocation.outcome AS o0
                      WHERE o0.tenant = p_tenant AND o0.work_id = p_work AND o0.revision = 1)
                UNION ALL
                SELECT o.tenant,
                       o.work_id,
                       o.revision,
                       o.outcome_kind,
                       o.result_reference,
                       o.reason,
                       o.lease_id,
                       o.decision_id,
                       o.expected_revision,
                       o.actor,
                       o.decision_reason,
                       o.recorded_at
                FROM bifrost_allocation.outcome AS o
                WHERE o.tenant = p_tenant AND o.work_id = p_work
                ORDER BY 3
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.materialize_virtual_outcome(
                p_tenant text,
                p_work uuid)
            RETURNS boolean
            LANGUAGE plpgsql AS $$
            DECLARE
                inserted_rows integer := 0;
            BEGIN
                IF p_tenant IS NULL OR p_work IS NULL THEN
                    RETURN false;
                END IF;

                INSERT INTO bifrost_allocation.outcome
                    (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                SELECT i.tenant,
                       i.work_id,
                       1,
                       i.outcome_kind,
                       i.result_reference,
                       i.outcome_reason,
                       i.fast_lease_id,
                       i.completed_at
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = p_tenant
                  AND i.work_id = p_work
                  AND i.revision = 1
                  AND i.completed_at IS NOT NULL
                  AND i.fast_lease_id IS NOT NULL
                  AND NOT EXISTS (
                      SELECT 1
                      FROM bifrost_allocation.outcome AS o
                      WHERE o.tenant = p_tenant AND o.work_id = p_work AND o.revision = 1)
                ON CONFLICT (tenant, work_id, revision) DO NOTHING;

                GET DIAGNOSTICS inserted_rows = ROW_COUNT;
                RETURN inserted_rows > 0;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.materialize_outcome_before_revision_advance()
            RETURNS trigger
            LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO bifrost_allocation.outcome
                    (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                VALUES (OLD.tenant, OLD.work_id, 1, OLD.outcome_kind, OLD.result_reference, OLD.outcome_reason, OLD.fast_lease_id, OLD.completed_at)
                ON CONFLICT (tenant, work_id, revision) DO NOTHING;
                RETURN NEW;
            END
            $$;

            DROP TRIGGER IF EXISTS intent_materialize_virtual_outcome ON bifrost_allocation.intent;
            CREATE TRIGGER intent_materialize_virtual_outcome
                BEFORE UPDATE OF revision ON bifrost_allocation.intent
                FOR EACH ROW
                WHEN (OLD.revision = 1 AND NEW.revision > 1 AND OLD.completed_at IS NOT NULL AND OLD.fast_lease_id IS NOT NULL)
                EXECUTE FUNCTION bifrost_allocation.materialize_outcome_before_revision_advance();

            CREATE OR REPLACE FUNCTION bifrost_allocation.ensure_attempt_event_outcome()
            RETURNS trigger
            LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM bifrost_allocation.materialize_virtual_outcome(NEW.tenant, NEW.work_id);
                RETURN NEW;
            END
            $$;

            DROP TRIGGER IF EXISTS attempt_event_materialize_virtual_outcome ON bifrost_allocation.attempt_event;
            CREATE TRIGGER attempt_event_materialize_virtual_outcome
                BEFORE INSERT ON bifrost_allocation.attempt_event
                FOR EACH ROW
                WHEN (NEW.outcome_revision = 1)
                EXECUTE FUNCTION bifrost_allocation.ensure_attempt_event_outcome();

            CREATE OR REPLACE FUNCTION bifrost_allocation.clean_deleted_open_work()
            RETURNS trigger
            LANGUAGE plpgsql
            SET enable_seqscan = off
            AS $$
            BEGIN
                IF EXISTS (SELECT 1 FROM old_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL) THEN
                    WITH closed AS MATERIALIZED (
                        SELECT DISTINCT o.pool, o.tenant, o.work_id
                        FROM old_rows AS o
                        WHERE o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL
                    )
                    DELETE FROM bifrost_allocation.open_work AS ow
                    USING closed
                    WHERE ow.pool = closed.pool AND ow.tenant = closed.tenant AND ow.work_id = closed.work_id;
                END IF;
                IF EXISTS (SELECT 1 FROM old_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) THEN
                    WITH closed AS MATERIALIZED (
                        SELECT DISTINCT o.pool, o.tenant, o.work_id
                        FROM old_rows AS o
                        WHERE o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NOT NULL
                    )
                    DELETE FROM bifrost_allocation.shard_held_work AS sw
                    USING closed
                    WHERE sw.pool = closed.pool AND sw.tenant = closed.tenant AND sw.work_id = closed.work_id;
                END IF;
                RETURN NULL;
            END
            $$;

            DROP TRIGGER IF EXISTS intent_clean_deleted_open_work ON bifrost_allocation.intent;
            CREATE TRIGGER intent_clean_deleted_open_work
                AFTER DELETE ON bifrost_allocation.intent
                REFERENCING OLD TABLE AS old_rows
                FOR EACH STATEMENT
                EXECUTE FUNCTION bifrost_allocation.clean_deleted_open_work();

            CREATE OR REPLACE FUNCTION bifrost_allocation.materialize_fast_claim_history(
                p_tenant text,
                p_work uuid)
            RETURNS void
            LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM bifrost_allocation.materialize_virtual_outcome(p_tenant, p_work);

                IF EXISTS (
                    SELECT 1
                    FROM bifrost_allocation.work_history AS h
                    WHERE h.tenant = p_tenant AND h.work_id = p_work) THEN
                    RETURN;
                END IF;

                INSERT INTO bifrost_allocation.work_history
                    (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission, decision_id, actor, evidence)
                SELECT i.tenant, i.work_id, v.rev, v.kind, v.recorded_at, v.snap, true, v.decision_id, v.actor, v.evidence
                FROM bifrost_allocation.intent AS i
                LEFT JOIN LATERAL (
                    SELECT ro.*
                    FROM bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS ro
                    WHERE ro.revision = 1 AND ro.lease_id IS NOT NULL
                ) AS o ON true
                CROSS JOIN LATERAL (
                    SELECT 1::bigint AS rev, 'admitted'::text AS kind, i.admitted_at AS recorded_at,
                           jsonb_build_object('state', 'pending', 'attempts', 0, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', i.first_grant_after) AS snap,
                           NULL::uuid AS decision_id, NULL::text AS actor, NULL::text AS evidence
                    UNION ALL
                    SELECT 2::bigint, 'lease-granted'::text, i.admitted_at,
                           jsonb_build_object('state', 'pending', 'attempts', 1, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', i.first_grant_after),
                           NULL::uuid, NULL::text, NULL::text
                    UNION ALL
                    SELECT 3::bigint, 'outcome'::text, o.recorded_at,
                           jsonb_build_object(
                               'state', CASE o.outcome_kind WHEN 1 THEN 'succeeded' WHEN 2 THEN 'failed'
                                   WHEN 3 THEN 'cancelled' WHEN 4 THEN 'review-required' WHEN 5 THEN 'superseded' END,
                               'attempts', 1,
                               'failures', CASE WHEN o.outcome_kind = 2 AND o.reason IS DISTINCT FROM 'DeadlineElapsed' THEN 1 ELSE 0 END,
                               'waits', 0,
                               'permit', false,
                               'eligible', NULL,
                               'terminal', true,
                               'failureCode', CASE WHEN o.outcome_kind = 2 THEN
                                   CASE WHEN o.reason = 'DeadlineElapsed' THEN 'DeadlineElapsed' ELSE 'ExecutionFailed' END END),
                           o.decision_id, o.actor, o.decision_reason
                    WHERE o.revision IS NOT NULL
                ) AS v
                WHERE i.tenant = p_tenant AND i.work_id = p_work
                ON CONFLICT (tenant, work_id, revision) DO NOTHING;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.read_work_history(
                p_tenant text,
                p_work uuid)
            RETURNS SETOF bifrost_allocation.work_history
            LANGUAGE sql STABLE PARALLEL SAFE AS $$
                SELECT i.tenant, i.work_id, v.rev, v.kind, v.recorded_at, v.snap, true, v.decision_id, v.actor, v.evidence
                FROM bifrost_allocation.intent AS i
                LEFT JOIN LATERAL (
                    SELECT ro.*
                    FROM bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS ro
                    WHERE ro.revision = 1 AND ro.lease_id IS NOT NULL
                ) AS o ON true
                CROSS JOIN LATERAL (
                    SELECT 1::bigint AS rev, 'admitted'::text AS kind, i.admitted_at AS recorded_at,
                           jsonb_build_object('state', 'pending', 'attempts', 0, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', i.first_grant_after) AS snap,
                           NULL::uuid AS decision_id, NULL::text AS actor, NULL::text AS evidence
                    UNION ALL
                    SELECT 2::bigint, 'lease-granted'::text, i.admitted_at,
                           jsonb_build_object('state', 'pending', 'attempts', 1, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', i.first_grant_after),
                           NULL::uuid, NULL::text, NULL::text
                    UNION ALL
                    SELECT 3::bigint, 'outcome'::text, o.recorded_at,
                           jsonb_build_object(
                               'state', CASE o.outcome_kind WHEN 1 THEN 'succeeded' WHEN 2 THEN 'failed'
                                   WHEN 3 THEN 'cancelled' WHEN 4 THEN 'review-required' WHEN 5 THEN 'superseded' END,
                               'attempts', 1,
                               'failures', CASE WHEN o.outcome_kind = 2 AND o.reason IS DISTINCT FROM 'DeadlineElapsed' THEN 1 ELSE 0 END,
                               'waits', 0,
                               'permit', false,
                               'eligible', NULL,
                               'terminal', true,
                               'failureCode', CASE WHEN o.outcome_kind = 2 THEN
                                   CASE WHEN o.reason = 'DeadlineElapsed' THEN 'DeadlineElapsed' ELSE 'ExecutionFailed' END END),
                           o.decision_id, o.actor, o.decision_reason
                    WHERE o.revision IS NOT NULL
                ) AS v
                WHERE i.tenant = p_tenant AND i.work_id = p_work AND i.fast_claim
                UNION ALL
                SELECT h.*
                FROM bifrost_allocation.work_history AS h
                JOIN bifrost_allocation.intent AS i
                    ON i.tenant = h.tenant AND i.work_id = h.work_id
                WHERE h.tenant = p_tenant AND h.work_id = p_work AND NOT i.fast_claim
                ORDER BY 3
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.read_attempt_journal(
                p_tenant text,
                p_work uuid)
            RETURNS TABLE (
                sequence bigint,
                attempt bigint,
                kind smallint,
                recorded_at timestamptz,
                lease_fingerprint bytea,
                outcome_revision bigint)
            LANGUAGE sql STABLE PARALLEL SAFE AS $$
                SELECT a.sequence, a.attempt, a.kind, a.recorded_at, a.lease_fingerprint, a.outcome_revision
                FROM bifrost_allocation.attempt_event AS a
                WHERE a.tenant = p_tenant AND a.work_id = p_work
                UNION ALL
                SELECT v.sequence, v.attempt, v.kind, v.recorded_at, v.lease_fingerprint, v.outcome_revision
                FROM bifrost_allocation.intent AS i
                CROSS JOIN LATERAL (
                    SELECT 1::bigint AS sequence, 1::bigint AS attempt, 1::smallint AS kind, i.admitted_at AS recorded_at,
                           sha256(uuid_send(i.fast_lease_id)) AS lease_fingerprint, NULL::bigint AS outcome_revision
                    UNION ALL
                    SELECT 2::bigint, 1::bigint, 3::smallint, o.recorded_at, NULL::bytea, o.revision
                    FROM bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS o
                    WHERE o.revision = 1 AND o.lease_id = i.fast_lease_id
                ) AS v
                WHERE i.tenant = p_tenant AND i.work_id = p_work AND i.fast_lease_id IS NOT NULL
                  AND NOT EXISTS (
                      SELECT 1
                      FROM bifrost_allocation.attempt_event AS e
                      WHERE e.tenant = p_tenant AND e.work_id = p_work)
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.log_inserted_work()
            RETURNS trigger
            LANGUAGE plpgsql AS $$
            BEGIN
                IF EXISTS (SELECT 1 FROM new_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL) THEN
                    INSERT INTO bifrost_allocation.open_work (pool, tenant, work_id, invocation_id, fairness_key, supervisor_retry_at)
                    SELECT n.pool, n.tenant, n.work_id, n.invocation_id, n.fairness_key, n.supervisor_retry_at
                    FROM new_rows AS n
                    WHERE n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL
                    ON CONFLICT (pool, tenant, work_id) DO NOTHING;
                END IF;

                IF EXISTS (SELECT 1 FROM new_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) THEN
                    INSERT INTO bifrost_allocation.shard_held_work (pool, tenant, work_id, invocation_id)
                    SELECT n.pool, n.tenant, n.work_id, n.invocation_id
                    FROM new_rows AS n
                    WHERE n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NOT NULL
                    ON CONFLICT (pool, tenant, work_id) DO NOTHING;
                END IF;

                IF EXISTS (SELECT 1 FROM new_rows WHERE work_id IS NOT NULL AND NOT fast_claim) THEN
                    INSERT INTO bifrost_allocation.work_history (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission)
                    SELECT n.tenant, n.work_id, 1, 'admitted', n.admitted_at,
                        jsonb_build_object('state', 'pending', 'attempts', 0, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', n.first_grant_after),
                        true
                    FROM new_rows AS n
                    WHERE n.work_id IS NOT NULL AND NOT n.fast_claim;
                END IF;

                RETURN NULL;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.log_admitted_work()
            RETURNS trigger
            LANGUAGE plpgsql
            SET enable_seqscan = off
            AS $$
            DECLARE
                rec record;
            BEGIN
                IF EXISTS (SELECT 1 FROM new_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL) THEN
                    IF EXISTS (
                        SELECT 1
                        FROM (SELECT tenant, invocation_id FROM old_rows WHERE work_id IS NULL OR dispatch_shard IS NOT NULL) AS o
                        JOIN (SELECT tenant, invocation_id FROM new_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL) AS n
                            USING (tenant, invocation_id)) THEN
                        INSERT INTO bifrost_allocation.open_work (pool, tenant, work_id, invocation_id, fairness_key, supervisor_retry_at)
                        SELECT n.pool, n.tenant, n.work_id, n.invocation_id, n.fairness_key, n.supervisor_retry_at
                        FROM (SELECT tenant, invocation_id FROM old_rows WHERE work_id IS NULL OR dispatch_shard IS NOT NULL) AS o
                        JOIN (SELECT pool, tenant, work_id, invocation_id, fairness_key, supervisor_retry_at FROM new_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL) AS n
                            USING (tenant, invocation_id)
                        ON CONFLICT (pool, tenant, work_id) DO NOTHING;
                    END IF;
                END IF;

                IF EXISTS (
                    SELECT 1
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL
                      AND o.supervisor_retry_at IS DISTINCT FROM n.supervisor_retry_at) THEN
                    UPDATE bifrost_allocation.open_work AS ow
                    SET supervisor_retry_at = n.supervisor_retry_at
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL
                      AND o.supervisor_retry_at IS DISTINCT FROM n.supervisor_retry_at
                      AND ow.pool = n.pool AND ow.tenant = n.tenant AND ow.work_id = n.work_id;
                END IF;

                IF EXISTS (SELECT 1 FROM new_rows WHERE work_id IS NOT NULL AND (outcome_kind IS NOT NULL OR dispatch_shard IS NOT NULL)) THEN
                    WITH closed AS MATERIALIZED (
                        SELECT DISTINCT n.pool, n.tenant, n.work_id
                        FROM new_rows AS n
                        WHERE n.work_id IS NOT NULL AND (n.outcome_kind IS NOT NULL OR n.dispatch_shard IS NOT NULL)
                    )
                    DELETE FROM bifrost_allocation.open_work AS ow
                    USING closed
                    WHERE ow.pool = closed.pool AND ow.tenant = closed.tenant AND ow.work_id = closed.work_id;
                END IF;

                IF EXISTS (SELECT 1 FROM new_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) THEN
                    INSERT INTO bifrost_allocation.shard_held_work (pool, tenant, work_id, invocation_id)
                    SELECT n.pool, n.tenant, n.work_id, n.invocation_id
                    FROM (SELECT tenant, invocation_id FROM old_rows WHERE work_id IS NULL OR dispatch_shard IS NULL) AS o
                    JOIN (SELECT pool, tenant, work_id, invocation_id FROM new_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) AS n
                        USING (tenant, invocation_id)
                    ON CONFLICT (pool, tenant, work_id) DO NOTHING;
                END IF;

                IF EXISTS (SELECT 1 FROM old_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) THEN
                    WITH released AS MATERIALIZED (
                        SELECT DISTINCT o.pool, o.tenant, o.work_id
                        FROM (SELECT pool, tenant, invocation_id, work_id FROM old_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) AS o
                        JOIN (SELECT tenant, invocation_id FROM new_rows WHERE outcome_kind IS NOT NULL OR dispatch_shard IS NULL) AS n
                            USING (tenant, invocation_id)
                    )
                    DELETE FROM bifrost_allocation.shard_held_work AS sw
                    USING released
                    WHERE sw.pool = released.pool AND sw.tenant = released.tenant AND sw.work_id = released.work_id;
                END IF;

                IF EXISTS (SELECT 1 FROM new_rows WHERE work_id IS NOT NULL AND NOT fast_claim) THEN
                    IF EXISTS (
                        SELECT 1
                        FROM (SELECT tenant, invocation_id FROM old_rows WHERE work_id IS NULL) AS o
                        JOIN (SELECT tenant, invocation_id FROM new_rows WHERE work_id IS NOT NULL AND NOT fast_claim) AS n
                            USING (tenant, invocation_id)) THEN
                        INSERT INTO bifrost_allocation.work_history (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission)
                        SELECT n.tenant, n.work_id, 1, 'admitted', n.admitted_at,
                            jsonb_build_object('state', 'pending', 'attempts', 0, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', n.first_grant_after),
                            true
                        FROM (SELECT tenant, invocation_id FROM old_rows WHERE work_id IS NULL) AS o
                        JOIN (SELECT * FROM new_rows WHERE work_id IS NOT NULL AND NOT fast_claim) AS n
                            USING (tenant, invocation_id);
                    END IF;

                    FOR rec IN
                        SELECT DISTINCT n.tenant, n.work_id
                        FROM (SELECT tenant, invocation_id FROM old_rows WHERE fast_claim) AS o
                        JOIN (SELECT tenant, invocation_id, work_id FROM new_rows WHERE NOT fast_claim AND work_id IS NOT NULL) AS n
                            USING (tenant, invocation_id)
                    LOOP
                        PERFORM bifrost_allocation.materialize_fast_claim_history(rec.tenant, rec.work_id);
                    END LOOP;
                END IF;

                IF EXISTS (SELECT 1 FROM new_rows WHERE outcome_kind IS NOT NULL AND dispatch_shard IS NOT NULL) THEN
                    IF EXISTS (
                        SELECT 1
                        FROM (SELECT tenant, invocation_id, pool, dispatch_shard FROM old_rows WHERE outcome_kind IS NULL AND dispatch_shard IS NOT NULL) AS o
                        JOIN (SELECT tenant, invocation_id FROM new_rows WHERE outcome_kind IS NOT NULL AND dispatch_shard IS NOT NULL) AS n
                            USING (tenant, invocation_id)) THEN
                    UPDATE bifrost_allocation.pool_shard AS ps
                    SET active_count = greatest(0, ps.active_count - d.cnt)
                    FROM (
                        SELECT o.pool, o.dispatch_shard::integer AS shard, count(*)::integer AS cnt
                        FROM new_rows AS n
                        JOIN old_rows AS o USING (tenant, invocation_id)
                        WHERE o.outcome_kind IS NULL AND n.outcome_kind IS NOT NULL
                          AND o.dispatch_shard IS NOT NULL AND n.dispatch_shard IS NOT NULL
                        GROUP BY o.pool, o.dispatch_shard
                    ) AS d
                    WHERE ps.pool = d.pool AND ps.shard = d.shard;

                    UPDATE bifrost_allocation.pool_shard_key AS psk
                    SET active_count = greatest(0, psk.active_count - d.cnt)
                    FROM (
                        SELECT o.pool, o.dispatch_shard::integer AS shard, o.tenant, coalesce(o.fairness_key, '') AS key, count(*)::integer AS cnt
                        FROM new_rows AS n
                        JOIN old_rows AS o USING (tenant, invocation_id)
                        WHERE o.outcome_kind IS NULL AND n.outcome_kind IS NOT NULL
                          AND o.dispatch_shard IS NOT NULL AND n.dispatch_shard IS NOT NULL
                          AND o.supervisor_retry_at IS NULL
                        GROUP BY o.pool, o.dispatch_shard, o.tenant, coalesce(o.fairness_key, '')
                    ) AS d
                    WHERE psk.pool = d.pool AND psk.shard = d.shard AND psk.tenant = d.tenant AND psk.key = d.key;
                    END IF;
                END IF;

                IF EXISTS (
                    SELECT 1
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE o.outcome_kind IS NULL AND n.outcome_kind IS NULL AND o.work_id IS NOT NULL
                      AND o.dispatch_shard IS NOT NULL AND n.dispatch_shard = o.dispatch_shard
                      AND (o.supervisor_retry_at IS NULL) <> (n.supervisor_retry_at IS NULL)) THEN
                    UPDATE bifrost_allocation.pool_shard_key AS psk
                    SET active_count = greatest(0, psk.active_count + d.delta)
                    FROM (
                        SELECT o.pool, o.dispatch_shard::integer AS shard, o.tenant, coalesce(o.fairness_key, '') AS key,
                               sum(CASE WHEN n.supervisor_retry_at IS NULL THEN 1 ELSE -1 END)::integer AS delta
                        FROM old_rows AS o
                        JOIN new_rows AS n USING (tenant, invocation_id)
                        WHERE o.outcome_kind IS NULL AND n.outcome_kind IS NULL AND o.work_id IS NOT NULL
                          AND o.dispatch_shard IS NOT NULL AND n.dispatch_shard = o.dispatch_shard
                          AND (o.supervisor_retry_at IS NULL) <> (n.supervisor_retry_at IS NULL)
                        GROUP BY o.pool, o.dispatch_shard, o.tenant, coalesce(o.fairness_key, '')
                    ) AS d
                    WHERE psk.pool = d.pool AND psk.shard = d.shard AND psk.tenant = d.tenant AND psk.key = d.key
                      AND d.delta <> 0;
                END IF;

                RETURN NULL;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.sweep_idle_key_turns(p_pool text, p_limit integer DEFAULT 64)
            RETURNS integer
            LANGUAGE plpgsql AS $$
            DECLARE
                idle_tenants text[];
                idle_keys text[];
                idle_locks bigint[];
                held_locks bigint[];
                swept integer := 0;
            BEGIN
                SELECT array_agg(c.tenant), array_agg(c.key), array_agg(bifrost_allocation.turn_lock_id(c.pool, c.tenant, c.key))
                INTO idle_tenants, idle_keys, idle_locks
                FROM (
                    SELECT t.pool, t.tenant, t.key
                    FROM bifrost_allocation.workflow_key_turn AS t
                    WHERE t.pool = p_pool
                      AND NOT EXISTS (
                          SELECT 1 FROM bifrost_allocation.workflow_pending AS p
                          WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key
                            AND p.dispatch_stripe >= 0)
                      AND NOT EXISTS (
                          SELECT 1 FROM bifrost_allocation.pool_shard_key AS psk
                          WHERE psk.pool = t.pool AND psk.tenant = t.tenant AND psk.key = t.key
                            AND psk.active_count > 0)
                      AND NOT EXISTS (
                          SELECT 1 FROM bifrost_allocation.open_work AS ow
                          WHERE ow.pool = t.pool AND ow.tenant = t.tenant
                            AND ((t.key <> '' AND ow.fairness_key = t.key) OR (t.key = '' AND ow.fairness_key IS NULL)))
                    LIMIT greatest(1, p_limit)
                    FOR UPDATE OF t SKIP LOCKED
                ) AS c;

                IF idle_locks IS NULL OR cardinality(idle_locks) = 0 THEN
                    RETURN 0;
                END IF;

                held_locks := bifrost_allocation.claim_turn_locks(idle_locks, 'sweep');
                IF cardinality(held_locks) = 0 THEN
                    RETURN 0;
                END IF;

                DELETE FROM bifrost_allocation.workflow_key_turn AS t
                USING unnest(idle_tenants, idle_keys, idle_locks) AS c(tenant, key, lock_id)
                WHERE t.pool = p_pool AND t.tenant = c.tenant AND t.key = c.key
                  AND c.lock_id = ANY(held_locks)
                  AND NOT EXISTS (
                      SELECT 1 FROM bifrost_allocation.workflow_pending AS p
                      WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key
                        AND p.dispatch_stripe >= 0)
                  AND NOT EXISTS (
                      SELECT 1 FROM bifrost_allocation.pool_shard_key AS psk
                      WHERE psk.pool = t.pool AND psk.tenant = t.tenant AND psk.key = t.key
                        AND psk.active_count > 0)
                  AND NOT EXISTS (
                      SELECT 1 FROM bifrost_allocation.open_work AS ow
                      WHERE ow.pool = t.pool AND ow.tenant = t.tenant
                        AND ((t.key <> '' AND ow.fairness_key = t.key) OR (t.key = '' AND ow.fairness_key IS NULL)));
                GET DIAGNOSTICS swept = ROW_COUNT;

                RETURN swept;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.locked_open_work_count(p_pool text, p_limit integer)
            RETURNS integer
            LANGUAGE plpgsql VOLATILE AS $$
            DECLARE
                open_count integer;
            BEGIN
                PERFORM 1 FROM bifrost_allocation.pool AS p WHERE p.pool = p_pool FOR NO KEY UPDATE OF p;
                SELECT count(*)::integer INTO open_count
                FROM (SELECT 1 FROM bifrost_allocation.open_work AS ow WHERE ow.pool = p_pool LIMIT greatest(0, p_limit)) AS r;
                RETURN open_count;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.locked_open_tenant_count(p_pool text, p_tenant text, p_limit integer)
            RETURNS integer
            LANGUAGE plpgsql VOLATILE AS $$
            DECLARE
                open_count integer;
            BEGIN
                PERFORM 1 FROM bifrost_allocation.pool AS p WHERE p.pool = p_pool FOR NO KEY UPDATE OF p;
                SELECT count(*)::integer INTO open_count
                FROM (
                    SELECT 1 FROM bifrost_allocation.open_work AS ow
                    WHERE ow.pool = p_pool AND ow.tenant = p_tenant
                      AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= clock_timestamp())
                    LIMIT greatest(0, p_limit)) AS r;
                RETURN open_count;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.complete_relaxed_shard_batch(
                p_tenants text[],
                p_work_ids uuid[],
                p_lease_ids uuid[],
                p_kinds smallint[],
                p_results text[],
                p_reasons text[],
                p_pool text)
            RETURNS TABLE(tenant text, work_id uuid, revision bigint, recorded_at timestamp with time zone)
            LANGUAGE sql
            SET enable_seqscan = off
            AS $function$
                WITH inputs AS MATERIALIZED (
                    SELECT DISTINCT ON (a.tn, a.wid)
                        a.tn AS tenant, a.wid AS work_id, a.lid AS lease_id, a.kd AS kind,
                        NULLIF(a.res, '') AS result_ref, NULLIF(a.rsn, '') AS reason
                    FROM unnest(p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons)
                        WITH ORDINALITY AS a(tn, wid, lid, kd, res, rsn, ord)
                    JOIN bifrost_allocation.intent AS i
                      ON i.tenant = a.tn AND i.work_id = a.wid
                    JOIN bifrost_allocation.generation AS g
                      ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                    WHERE a.lid <> '00000000-0000-0000-0000-000000000000'::uuid
                      AND a.kd IN (1, 2, 4)
                      AND i.outcome_kind IS NULL
                      AND i.lease_id = a.lid
                      AND i.lease_expires_at > clock_timestamp()
                    ORDER BY a.tn, a.wid, a.ord
                ), scopes AS MATERIALIZED (
                    SELECT DISTINCT i.tenant, i.scope, i.generation
                    FROM inputs AS a
                    JOIN bifrost_allocation.intent AS i ON i.tenant = a.tenant AND i.work_id = a.work_id
                ), fences AS MATERIALIZED (
                    SELECT g.tenant, g.scope, g.generation
                    FROM bifrost_allocation.generation AS g
                    JOIN scopes AS s ON g.tenant = s.tenant AND g.scope = s.scope AND g.generation = s.generation
                    ORDER BY g.tenant, g.scope
                    FOR SHARE OF g
                ), timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ), prior AS MATERIALIZED (
                    SELECT i.tenant, i.work_id, i.dispatch_shard, coalesce(i.fairness_key, '') AS key, i.fast_claim,
                           a.kind, a.result_ref, a.reason, a.lease_id, timing.now AS ts
                    FROM inputs AS a
                    JOIN bifrost_allocation.intent AS i ON i.tenant = a.tenant AND i.work_id = a.work_id
                    JOIN fences AS g ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                    CROSS JOIN timing
                    WHERE i.pool = p_pool AND i.outcome_kind IS NULL
                      AND i.lease_id = a.lease_id AND i.lease_expires_at > timing.now
                    ORDER BY i.tenant, i.work_id
                    FOR NO KEY UPDATE OF i
                ), updated AS MATERIALIZED (
                    UPDATE bifrost_allocation.intent AS i
                    SET external_recheck_at = NULL,
                        outcome_kind = pr.kind,
                        revision = i.revision + 1,
                        lease_id = NULL,
                        lease_expires_at = NULL,
                        dispatch_shard = NULL,
                        completed_at = CASE WHEN i.revision = 0 AND pr.fast_claim AND i.fast_lease_id IS NOT NULL THEN pr.ts ELSE i.completed_at END,
                        result_reference = CASE WHEN i.revision = 0 AND pr.fast_claim AND i.fast_lease_id IS NOT NULL THEN pr.result_ref ELSE i.result_reference END,
                        outcome_reason = CASE WHEN i.revision = 0 AND pr.fast_claim AND i.fast_lease_id IS NOT NULL THEN pr.reason ELSE i.outcome_reason END
                    FROM prior AS pr
                    WHERE i.tenant = pr.tenant AND i.work_id = pr.work_id AND i.outcome_kind IS NULL
                    RETURNING i.tenant, i.work_id, i.revision, pr.kind, pr.result_ref, pr.reason, pr.lease_id, pr.ts,
                              pr.dispatch_shard, pr.key, pr.fast_claim, i.fast_lease_id
                ), locked_shards AS MATERIALIZED (
                    SELECT ps.shard, d.cnt
                    FROM bifrost_allocation.pool_shard AS ps
                    JOIN (
                        SELECT u.dispatch_shard::integer AS shard, count(*)::integer AS cnt
                        FROM updated AS u
                        WHERE u.dispatch_shard IS NOT NULL
                        GROUP BY u.dispatch_shard
                    ) AS d ON ps.shard = d.shard
                    WHERE ps.pool = p_pool
                    ORDER BY ps.shard
                    FOR UPDATE OF ps
                ), dec_shard AS (
                    UPDATE bifrost_allocation.pool_shard AS ps
                    SET active_count = greatest(0, ps.active_count - ls.cnt)
                    FROM locked_shards AS ls
                    WHERE ps.pool = p_pool AND ps.shard = ls.shard
                ), locked_keys AS MATERIALIZED (
                    SELECT psk.shard, psk.tenant, psk.key, d.cnt
                    FROM bifrost_allocation.pool_shard_key AS psk
                    JOIN (
                        SELECT u.dispatch_shard::integer AS shard, u.tenant, u.key, count(*)::integer AS cnt
                        FROM updated AS u
                        WHERE u.dispatch_shard IS NOT NULL
                        GROUP BY u.dispatch_shard, u.tenant, u.key
                    ) AS d ON psk.shard = d.shard AND psk.tenant = d.tenant AND psk.key = d.key
                    WHERE psk.pool = p_pool
                    ORDER BY psk.shard, psk.tenant, psk.key
                    FOR UPDATE OF psk
                ), dec_key AS (
                    UPDATE bifrost_allocation.pool_shard_key AS psk
                    SET active_count = greatest(0, psk.active_count - lk.cnt)
                    FROM locked_keys AS lk
                    WHERE psk.pool = p_pool AND psk.shard = lk.shard AND psk.tenant = lk.tenant AND psk.key = lk.key
                ), written AS (
                    INSERT INTO bifrost_allocation.outcome
                        (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                    SELECT u.tenant, u.work_id, u.revision, u.kind, u.result_ref, u.reason, u.lease_id, u.ts
                    FROM updated AS u
                    WHERE NOT (u.fast_claim AND u.fast_lease_id IS NOT NULL AND u.revision = 1)
                ), journal AS (
                    INSERT INTO bifrost_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, outcome_revision)
                    SELECT u.tenant, u.work_id, 2, 1, 3, u.ts, u.revision
                    FROM updated AS u
                    WHERE u.fast_claim AND u.fast_lease_id IS NULL
                    UNION ALL
                    SELECT u.tenant, u.work_id, e.sequence + 1, e.attempt, 3, u.ts, u.revision
                    FROM updated AS u
                    CROSS JOIN LATERAL (
                        SELECT a.sequence, a.attempt, a.lease_fingerprint
                        FROM bifrost_allocation.attempt_event AS a
                        WHERE a.tenant = u.tenant AND a.work_id = u.work_id
                        ORDER BY a.sequence DESC
                        LIMIT 1
                    ) AS e
                    WHERE NOT u.fast_claim AND e.lease_fingerprint = sha256(uuid_send(u.lease_id))
                )
                SELECT u.tenant, u.work_id, u.revision, u.ts AS recorded_at
                FROM updated AS u
            $function$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.complete_workflow_batch(
                p_tenants text[],
                p_work_ids uuid[],
                p_lease_ids uuid[],
                p_kinds smallint[],
                p_results text[],
                p_reasons text[])
            RETURNS TABLE(tenant text, work_id uuid, revision bigint, recorded_at timestamp with time zone)
            LANGUAGE sql AS $function$
                WITH inputs AS MATERIALIZED (
                    SELECT DISTINCT ON (a.tn, a.wid)
                        a.tn AS tenant, a.wid AS work_id, a.lid AS lease_id, a.kd AS kind,
                        NULLIF(a.res, '') AS result_ref, NULLIF(a.rsn, '') AS reason
                    FROM unnest(p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons)
                        WITH ORDINALITY AS a(tn, wid, lid, kd, res, rsn, ord)
                    JOIN bifrost_allocation.intent AS i
                      ON i.tenant = a.tn AND i.work_id = a.wid
                    JOIN bifrost_allocation.generation AS g
                      ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                    WHERE a.lid <> '00000000-0000-0000-0000-000000000000'::uuid
                      AND a.kd IN (1, 2, 4)
                      AND i.outcome_kind IS NULL
                      AND i.lease_id = a.lid
                      AND i.lease_expires_at > clock_timestamp()
                    ORDER BY a.tn, a.wid, a.ord
                ), scopes AS MATERIALIZED (
                    SELECT DISTINCT i.tenant, i.scope, i.generation
                    FROM inputs AS a
                    JOIN bifrost_allocation.intent AS i ON i.tenant = a.tenant AND i.work_id = a.work_id
                ), fences AS MATERIALIZED (
                    SELECT g.tenant, g.scope, g.generation
                    FROM bifrost_allocation.generation AS g
                    JOIN scopes AS s ON g.tenant = s.tenant AND g.scope = s.scope AND g.generation = s.generation
                    ORDER BY g.tenant, g.scope
                    FOR SHARE OF g
                ), timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ), updated AS MATERIALIZED (
                    UPDATE bifrost_allocation.intent AS i
                    SET external_recheck_at = NULL,
                        outcome_kind = a.kind,
                        revision = i.revision + 1,
                        lease_id = NULL,
                        lease_expires_at = NULL,
                        completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN timing.now ELSE i.completed_at END,
                        result_reference = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN a.result_ref ELSE i.result_reference END,
                        outcome_reason = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN a.reason ELSE i.outcome_reason END
                    FROM inputs AS a, fences AS g, timing
                    WHERE i.tenant = a.tenant AND i.work_id = a.work_id
                      AND g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                      AND i.outcome_kind IS NULL AND i.lease_id = a.lease_id AND i.lease_expires_at > timing.now
                    RETURNING i.tenant, i.work_id, i.revision, a.kind, a.result_ref, a.reason, a.lease_id, timing.now AS ts, i.fast_claim, i.fast_lease_id
                ), written AS (
                    INSERT INTO bifrost_allocation.outcome
                        (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                    SELECT u.tenant, u.work_id, u.revision, u.kind, u.result_ref, u.reason, u.lease_id, u.ts
                    FROM updated AS u
                    WHERE NOT (u.fast_claim AND u.fast_lease_id IS NOT NULL AND u.revision = 1)
                ), journal AS (
                    INSERT INTO bifrost_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, outcome_revision)
                    SELECT u.tenant, u.work_id, 2, 1, 3, u.ts, u.revision
                    FROM updated AS u
                    WHERE u.fast_claim AND u.fast_lease_id IS NULL
                    UNION ALL
                    SELECT u.tenant, u.work_id, e.sequence + 1, e.attempt, 3, u.ts, u.revision
                    FROM updated AS u
                    CROSS JOIN LATERAL (
                        SELECT a.sequence, a.attempt, a.lease_fingerprint
                        FROM bifrost_allocation.attempt_event AS a
                        WHERE a.tenant = u.tenant AND a.work_id = u.work_id
                        ORDER BY a.sequence DESC
                        LIMIT 1
                    ) AS e
                    WHERE NOT u.fast_claim AND e.lease_fingerprint = sha256(uuid_send(u.lease_id))
                )
                SELECT u.tenant, u.work_id, u.revision, u.ts AS recorded_at
                FROM updated AS u
            $function$;

            DO $$
            DECLARE
                definition text;
                rewritten text;
                holds text := '\(i\.supervisor_retry_at IS NULL OR i\.supervisor_retry_at <= clock_timestamp\(\)\)';
                busy_read text := 'SELECT coalesce\(array_agg\(i\.tenant\) FILTER \(WHERE ' || holds || '\), ''\{\}''\), '
                    || 'coalesce\(array_agg\(coalesce\(i\.fairness_key, ''''\)\) FILTER \(WHERE ' || holds || '\), ''\{\}''\)';
                intent_scan text := '\s+FROM bifrost_allocation\.intent AS i\s+WHERE i\.pool = p_pool AND i\.work_id IS NOT NULL AND i\.outcome_kind IS NULL;';
                open_scan text := ' FROM (SELECT i.tenant, coalesce(i.fairness_key, '''') AS lane, '
                    || '(i.supervisor_retry_at IS NULL OR i.supervisor_retry_at <= clock_timestamp()) AS holds, true AS counts_pool '
                    || 'FROM bifrost_allocation.open_work AS i WHERE i.pool = p_pool '
                    || 'UNION ALL SELECT psk.tenant, psk.key, true, false FROM bifrost_allocation.pool_shard_key AS psk '
                    || 'CROSS JOIN LATERAL generate_series(1, psk.active_count) WHERE psk.pool = p_pool AND psk.active_count > 0 '
                    || 'UNION ALL SELECT NULL::text, NULL::text, false, true FROM bifrost_allocation.pool_shard AS ps '
                    || 'CROSS JOIN LATERAL generate_series(1, ps.active_count) WHERE ps.pool = p_pool AND ps.active_count > 0) AS b;';
            BEGIN
                definition := pg_get_functiondef('bifrost_allocation.ensure_pool_shards'::regproc);
                rewritten := regexp_replace(
                    definition,
                    'FROM bifrost_allocation\.intent AS o\s+WHERE o\.pool = p_pool AND o\.work_id IS NOT NULL AND o\.outcome_kind IS NULL',
                    'FROM (SELECT ow.tenant, ow.invocation_id FROM bifrost_allocation.open_work AS ow WHERE ow.pool = p_pool UNION ALL SELECT sw.tenant, sw.invocation_id FROM bifrost_allocation.shard_held_work AS sw WHERE sw.pool = p_pool) AS ow JOIN bifrost_allocation.intent AS o ON o.tenant = ow.tenant AND o.invocation_id = ow.invocation_id WHERE o.pool = p_pool AND o.work_id IS NOT NULL AND o.outcome_kind IS NULL');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'ensure_pool_shards does not have the expected open-work scan.';
                END IF;
                EXECUTE rewritten;

                definition := pg_get_functiondef('bifrost_allocation.grant_workflow_batch'::regproc);
                rewritten := regexp_replace(
                    definition,
                    'SELECT 1 FROM bifrost_allocation\.intent AS i\s+WHERE i\.pool = p_pool AND i\.work_id IS NOT NULL AND i\.outcome_kind IS NULL',
                    'SELECT 1 FROM bifrost_allocation.open_work AS i WHERE i.pool = p_pool UNION ALL SELECT 1 FROM bifrost_allocation.pool_shard AS ps CROSS JOIN LATERAL generate_series(1, ps.active_count) WHERE ps.pool = p_pool AND ps.active_count > 0');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'grant_workflow_batch does not have the expected precheck open-work scan.';
                END IF;
                definition := rewritten;
                rewritten := regexp_replace(
                    definition,
                    busy_read || ', count\(\*\)::integer\s+INTO busy_tenants, busy_lanes, active_total' || intent_scan,
                    'SELECT coalesce(array_agg(b.tenant) FILTER (WHERE b.holds), ''{}''), coalesce(array_agg(b.lane) FILTER (WHERE b.holds), ''{}''), (count(*) FILTER (WHERE b.counts_pool))::integer INTO busy_tenants, busy_lanes, active_total' || open_scan);
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'grant_workflow_batch does not have the expected first busy_tenants scan.';
                END IF;
                definition := rewritten;
                rewritten := regexp_replace(
                    definition,
                    busy_read || '\s+INTO busy_tenants, busy_lanes' || intent_scan,
                    'SELECT coalesce(array_agg(b.tenant) FILTER (WHERE b.holds), ''{}''), coalesce(array_agg(b.lane) FILTER (WHERE b.holds), ''{}'') INTO busy_tenants, busy_lanes' || open_scan);
                IF rewritten = definition OR rewritten ~ intent_scan THEN
                    RAISE EXCEPTION 'grant_workflow_batch does not have the expected second busy_tenants scan.';
                END IF;
                EXECUTE rewritten;

                definition := pg_get_functiondef('bifrost_allocation.grant_relaxed_shard_core'::regproc);
                rewritten := regexp_replace(
                    definition,
                    'SELECT count\(\*\)::integer INTO pool_open\s+FROM bifrost_allocation\.intent AS i\s+WHERE i\.pool = p_pool AND i\.work_id IS NOT NULL AND i\.outcome_kind IS NULL;',
                    'SELECT (SELECT count(*)::integer FROM bifrost_allocation.open_work AS i WHERE i.pool = p_pool) + coalesce((SELECT sum(ps.active_count)::integer FROM bifrost_allocation.pool_shard AS ps WHERE ps.pool = p_pool), 0) INTO pool_open;');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'grant_relaxed_shard_core does not have the expected pool_open scan.';
                END IF;
                EXECUTE rewritten;

                definition := pg_get_functiondef('bifrost_allocation.handoff_relaxed_shard_batch'::regproc);
                rewritten := regexp_replace(
                    definition,
                    'lease_expires_at = CASE\s+WHEN d\.op_complete THEN NULL\s+WHEN p_claim THEN batch_now \+ p_lease_duration\s+ELSE i\.lease_expires_at\s+END',
                    'lease_expires_at = CASE WHEN d.op_complete THEN NULL WHEN p_claim THEN batch_now + p_lease_duration ELSE i.lease_expires_at END, completed_at = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN batch_now ELSE i.completed_at END, result_reference = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN d.result_ref ELSE i.result_reference END, outcome_reason = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN d.reason ELSE i.outcome_reason END',
                    'g');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'handoff_relaxed_shard_batch does not have the expected lease_expires_at clause.';
                END IF;
                definition := rewritten;
                rewritten := regexp_replace(
                    definition,
                    'FROM all_updated AS u\s+WHERE u\.op_complete\s+RETURNING',
                    'FROM all_updated AS u WHERE u.op_complete AND NOT (u.fast_claim AND u.fast_lease_id IS NOT NULL AND u.revision = 1) RETURNING',
                    'g');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'handoff_relaxed_shard_batch does not have the expected written_outcomes filter.';
                END IF;
                definition := rewritten;
                rewritten := regexp_replace(
                    definition,
                    'SELECT true AS finished, w\.tenant, NULL::uuid AS invocation_id, w\.work_id, w\.revision, w\.recorded_at AS timestamp_utc,\s+NULL::uuid AS lease_id, NULL::text AS payload, NULL::timestamptz AS lease_expires_at, 0::bigint AS dispatch_rank, 0 AS assigned_shard\s+FROM written_outcomes AS w',
                    'SELECT true AS finished, u.tenant, NULL::uuid AS invocation_id, u.work_id, u.revision, batch_now AS timestamp_utc, NULL::uuid AS lease_id, NULL::text AS payload, NULL::timestamptz AS lease_expires_at, 0::bigint AS dispatch_rank, 0 AS assigned_shard FROM all_updated AS u WHERE u.op_complete',
                    'g');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'handoff_relaxed_shard_batch does not have the expected outer written_outcomes projection.';
                END IF;
                EXECUTE rewritten;
            END
            $$;
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 32,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
