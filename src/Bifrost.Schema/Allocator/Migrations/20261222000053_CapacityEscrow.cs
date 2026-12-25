// =============================================================================
// <copyright file="20261222000053_CapacityEscrow.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Adds durable capacity escrow tables and atomic debit/credit/resize SQL operations
/// for Revision 14 Item 3 (Issue #652).
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20261222000053_CapacityEscrow")]
internal sealed class CapacityEscrow : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE bifrost_allocation.capacity_policy (
                pool text COLLATE "C" PRIMARY KEY,
                policy_revision bigint NOT NULL DEFAULT 1 CHECK (policy_revision >= 1),
                total_budget integer NOT NULL CHECK (total_budget >= 0),
                protected_tenant text COLLATE "C",
                protected_floor integer NOT NULL DEFAULT 0 CHECK (protected_floor >= 0),
                frozen boolean NOT NULL DEFAULT false,
                updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                CHECK (protected_floor <= total_budget)
            );

            CREATE TABLE bifrost_allocation.capacity_unit (
                pool text COLLATE "C" NOT NULL,
                unit_id text COLLATE "C" NOT NULL,
                state smallint NOT NULL CHECK (state IN (0, 1, 2)),
                tenant text COLLATE "C",
                holder_id uuid,
                updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                PRIMARY KEY (pool, unit_id),
                CHECK ((state = 1) = (holder_id IS NOT NULL))
            );

            CREATE TABLE bifrost_allocation.capacity_transfer_outbox (
                transfer_id uuid PRIMARY KEY,
                pool text COLLATE "C" NOT NULL,
                unit_id text COLLATE "C" NOT NULL,
                source_cell text COLLATE "C" NOT NULL,
                target_cell text COLLATE "C" NOT NULL,
                policy_revision bigint NOT NULL,
                auth_mac bytea NOT NULL,
                created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                acked_at timestamptz
            );

            CREATE INDEX capacity_transfer_outbox_pending_idx
                ON bifrost_allocation.capacity_transfer_outbox (pool, created_at)
                WHERE acked_at IS NULL;

            CREATE TABLE bifrost_allocation.capacity_transfer_receipt (
                transfer_id uuid PRIMARY KEY,
                pool text COLLATE "C" NOT NULL,
                unit_id text COLLATE "C" NOT NULL,
                source_cell text COLLATE "C" NOT NULL,
                target_cell text COLLATE "C" NOT NULL,
                policy_revision bigint NOT NULL,
                auth_mac bytea NOT NULL,
                credited_at timestamptz NOT NULL DEFAULT clock_timestamp()
            );

            CREATE TABLE bifrost_allocation.capacity_resize_decision (
                pool text COLLATE "C" PRIMARY KEY,
                target_revision bigint NOT NULL CHECK (target_revision >= 1),
                new_total_budget integer NOT NULL CHECK (new_total_budget >= 0),
                new_protected_floor integer NOT NULL CHECK (new_protected_floor >= 0),
                retire_units text[] NOT NULL DEFAULT ARRAY[]::text[],
                add_units text[] NOT NULL DEFAULT ARRAY[]::text[],
                global_add_units text[] NOT NULL DEFAULT ARRAY[]::text[],
                decided_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                CHECK (new_protected_floor <= new_total_budget)
            );

            -- Grants up to p_count free local units in unit_id order while preserving protected_floor.
            CREATE FUNCTION bifrost_allocation.escrow_grant_local(
                p_pool text,
                p_tenant text,
                p_holder_id uuid,
                p_count integer)
            RETURNS TABLE(o_unit_id text)
            LANGUAGE plpgsql
            SET plan_cache_mode = force_custom_plan
            AS $fn$
            DECLARE
                v_policy bifrost_allocation.capacity_policy%ROWTYPE;
                v_free_count integer;
                v_prot_granted integer;
                v_max_grant integer;
            BEGIN
                IF p_count <= 0 THEN
                    RETURN;
                END IF;

                SELECT * INTO v_policy
                FROM bifrost_allocation.capacity_policy
                WHERE pool = p_pool
                FOR UPDATE;

                IF NOT FOUND OR v_policy.frozen THEN
                    RETURN;
                END IF;

                SELECT count(*)::integer INTO v_free_count
                FROM bifrost_allocation.capacity_unit
                WHERE pool = p_pool AND state = 0;

                v_max_grant := v_free_count;
                IF v_policy.protected_tenant IS NOT NULL
                   AND v_policy.protected_floor > 0
                   AND p_tenant <> v_policy.protected_tenant THEN
                    SELECT count(*)::integer INTO v_prot_granted
                    FROM bifrost_allocation.capacity_unit
                    WHERE pool = p_pool AND state = 1 AND tenant = v_policy.protected_tenant;

                    v_max_grant := greatest(0, v_free_count - greatest(0, v_policy.protected_floor - v_prot_granted));
                END IF;

                IF v_max_grant < p_count THEN
                    RETURN;
                END IF;

                RETURN QUERY
                WITH picked AS MATERIALIZED (
                    SELECT cu.ctid AS tid, cu.unit_id
                    FROM bifrost_allocation.capacity_unit AS cu
                    WHERE cu.pool = p_pool AND cu.state = 0
                    ORDER BY cu.unit_id ASC
                    LIMIT p_count
                    FOR UPDATE
                )
                UPDATE bifrost_allocation.capacity_unit AS cu
                SET state = 1,
                    tenant = p_tenant,
                    holder_id = p_holder_id,
                    updated_at = clock_timestamp()
                FROM picked AS p
                WHERE cu.ctid = p.tid
                RETURNING cu.unit_id;
            END
            $fn$;

            -- Atomically debits one Free unit into InTransit and records the durable transfer outbox row.
            -- Idempotent on exact p_transfer_id retry; never refunds on timeout.
            CREATE FUNCTION bifrost_allocation.escrow_debit_transfer(
                p_pool text,
                p_transfer_id uuid,
                p_source_cell text,
                p_target_cell text,
                p_unit_id text,
                p_auth_mac bytea)
            RETURNS TABLE(o_status smallint, o_policy_revision bigint)
            LANGUAGE plpgsql
            AS $fn$
            DECLARE
                v_policy bifrost_allocation.capacity_policy%ROWTYPE;
                v_existing bifrost_allocation.capacity_transfer_outbox%ROWTYPE;
                v_state smallint;
            BEGIN
                PERFORM pg_advisory_xact_lock(hashtextextended(p_transfer_id::text, 709481203));

                SELECT * INTO v_existing
                FROM bifrost_allocation.capacity_transfer_outbox
                WHERE transfer_id = p_transfer_id
                FOR UPDATE;

                IF FOUND THEN
                    IF v_existing.pool = p_pool
                       AND v_existing.unit_id = p_unit_id
                       AND v_existing.source_cell = p_source_cell
                       AND v_existing.target_cell = p_target_cell
                       AND v_existing.auth_mac = p_auth_mac THEN
                        RETURN QUERY SELECT 2::smallint, v_existing.policy_revision;
                    ELSE
                        RETURN QUERY SELECT 3::smallint, v_existing.policy_revision;
                    END IF;
                    RETURN;
                END IF;

                SELECT * INTO v_policy
                FROM bifrost_allocation.capacity_policy
                WHERE pool = p_pool
                FOR UPDATE;

                IF NOT FOUND OR v_policy.frozen THEN
                    RETURN QUERY SELECT 4::smallint, COALESCE(v_policy.policy_revision, 0::bigint);
                    RETURN;
                END IF;

                SELECT state INTO v_state
                FROM bifrost_allocation.capacity_unit
                WHERE pool = p_pool AND unit_id = p_unit_id
                FOR UPDATE;

                IF NOT FOUND OR v_state <> 0 THEN
                    RETURN QUERY SELECT 5::smallint, v_policy.policy_revision;
                    RETURN;
                END IF;

                UPDATE bifrost_allocation.capacity_unit
                SET state = 2,
                    tenant = NULL,
                    holder_id = NULL,
                    updated_at = clock_timestamp()
                WHERE pool = p_pool AND unit_id = p_unit_id;

                INSERT INTO bifrost_allocation.capacity_transfer_outbox
                    (transfer_id, pool, unit_id, source_cell, target_cell, policy_revision, auth_mac)
                VALUES
                    (p_transfer_id, p_pool, p_unit_id, p_source_cell, p_target_cell, v_policy.policy_revision, p_auth_mac);

                RETURN QUERY SELECT 1::smallint, v_policy.policy_revision;
            END
            $fn$;

            -- Replay-first authenticated credit. Remains OPEN even when capacity_policy.frozen = true!
            -- o_status: 1 = newly credited, 2 = idempotent replay, 3 = conflict
            CREATE FUNCTION bifrost_allocation.escrow_credit_transfer(
                p_pool text,
                p_transfer_id uuid,
                p_source_cell text,
                p_target_cell text,
                p_unit_id text,
                p_policy_revision bigint,
                p_auth_mac bytea)
            RETURNS smallint
            LANGUAGE plpgsql
            AS $fn$
            DECLARE
                v_existing bifrost_allocation.capacity_transfer_receipt%ROWTYPE;
                v_unit_state smallint;
            BEGIN
                PERFORM pg_advisory_xact_lock(hashtextextended(p_transfer_id::text, 709481203));

                SELECT * INTO v_existing
                FROM bifrost_allocation.capacity_transfer_receipt
                WHERE transfer_id = p_transfer_id
                FOR UPDATE;

                IF FOUND THEN
                    IF v_existing.pool = p_pool
                       AND v_existing.unit_id = p_unit_id
                       AND v_existing.source_cell = p_source_cell
                       AND v_existing.target_cell = p_target_cell
                       AND v_existing.policy_revision = p_policy_revision
                       AND v_existing.auth_mac = p_auth_mac THEN
                        RETURN 2::smallint;
                    END IF;
                    RETURN 3::smallint;
                END IF;

                SELECT state INTO v_unit_state
                FROM bifrost_allocation.capacity_unit
                WHERE pool = p_pool AND unit_id = p_unit_id
                FOR UPDATE;

                IF FOUND AND v_unit_state <> 2 THEN
                    RETURN 3::smallint;
                END IF;

                INSERT INTO bifrost_allocation.capacity_transfer_receipt
                    (transfer_id, pool, unit_id, source_cell, target_cell, policy_revision, auth_mac)
                VALUES
                    (p_transfer_id, p_pool, p_unit_id, p_source_cell, p_target_cell, p_policy_revision, p_auth_mac);

                INSERT INTO bifrost_allocation.capacity_unit
                    (pool, unit_id, state, tenant, holder_id, updated_at)
                VALUES
                    (p_pool, p_unit_id, 0, NULL, NULL, clock_timestamp())
                ON CONFLICT (pool, unit_id) DO UPDATE
                    SET state = 0,
                        tenant = NULL,
                        holder_id = NULL,
                        updated_at = clock_timestamp()
                WHERE bifrost_allocation.capacity_unit.state = 2;

                RETURN 1::smallint;
            END
            $fn$;
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 53,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
