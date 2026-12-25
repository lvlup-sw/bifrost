// =============================================================================
// <copyright file="20261222000003_BucketOwnershipAndMoves.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Control.Migrations;

/// <summary>
/// Adds durable bucket directory, local write gates, fenced write log, and atomic CAS decide
/// for Revision 14 Item 1 (Issue #652).
/// </summary>
[DbContext(typeof(ControlContext))]
[Migration("20261222000003_BucketOwnershipAndMoves")]
internal sealed class BucketOwnershipAndMoves : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE bifrost_recovery_control.bucket_directory (
                bucket_id text COLLATE "C" PRIMARY KEY,
                owner_cell text COLLATE "C" NOT NULL,
                epoch bigint NOT NULL CHECK (epoch >= 1),
                phase smallint NOT NULL CHECK (phase IN (0, 1, 2, 3, 4)),
                target_cell text COLLATE "C",
                snapshot_digest text COLLATE "C",
                protected_lsn text COLLATE "C",
                updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
            );

            CREATE TABLE bifrost_recovery_control.local_bucket_gate (
                cell_id text COLLATE "C" NOT NULL,
                bucket_id text COLLATE "C" NOT NULL,
                epoch bigint NOT NULL CHECK (epoch >= 1),
                accepting_writes boolean NOT NULL,
                snapshot_digest text COLLATE "C",
                state_payload jsonb NOT NULL DEFAULT '{}'::jsonb,
                uncertain_work_charges integer NOT NULL DEFAULT 0 CHECK (uncertain_work_charges >= 0),
                updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                PRIMARY KEY (cell_id, bucket_id)
            );

            CREATE TABLE bifrost_recovery_control.bucket_write_log (
                bucket_id text COLLATE "C" NOT NULL,
                write_id uuid NOT NULL,
                cell_id text COLLATE "C" NOT NULL,
                epoch bigint NOT NULL CHECK (epoch >= 1),
                payload text NOT NULL,
                committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                PRIMARY KEY (bucket_id, write_id)
            );

            CREATE TABLE bifrost_recovery_control.bucket_promotion_receipt (
                bucket_id text COLLATE "C" NOT NULL,
                promotion_id text COLLATE "C" NOT NULL,
                promoted_cell text COLLATE "C" NOT NULL,
                active_epoch bigint NOT NULL CHECK (active_epoch >= 1),
                uncertain_work_charges_remaining integer NOT NULL CHECK (uncertain_work_charges_remaining >= 0),
                added_charges integer NOT NULL DEFAULT 0 CHECK (added_charges >= 0),
                preserved_state jsonb NOT NULL DEFAULT '{}'::jsonb,
                promoted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                PRIMARY KEY (bucket_id, promotion_id)
            );

            -- Atomically validates local epoch gate and records an idempotent fenced write.
            CREATE FUNCTION bifrost_recovery_control.bucket_fenced_write(
                p_cell_id text,
                p_bucket_id text,
                p_expected_epoch bigint,
                p_write_id uuid,
                p_payload text)
            RETURNS TABLE(o_accepted boolean, o_current_epoch bigint, o_duplicate boolean)
            LANGUAGE plpgsql
            AS $fn$
            DECLARE
                v_gate bifrost_recovery_control.local_bucket_gate%ROWTYPE;
                v_rows integer;
                v_existing_payload text;
            BEGIN
                SELECT * INTO v_gate
                FROM bifrost_recovery_control.local_bucket_gate
                WHERE cell_id = p_cell_id AND bucket_id = p_bucket_id
                FOR UPDATE;

                IF NOT FOUND OR NOT v_gate.accepting_writes OR v_gate.epoch <> p_expected_epoch THEN
                    RETURN QUERY SELECT false, COALESCE(v_gate.epoch, 0::bigint), false;
                    RETURN;
                END IF;

                INSERT INTO bifrost_recovery_control.bucket_write_log
                    (bucket_id, write_id, cell_id, epoch, payload)
                VALUES
                    (p_bucket_id, p_write_id, p_cell_id, p_expected_epoch, p_payload)
                ON CONFLICT (bucket_id, write_id) DO NOTHING;

                GET DIAGNOSTICS v_rows = ROW_COUNT;
                IF v_rows = 0 THEN
                    SELECT bwl.payload INTO v_existing_payload
                    FROM bifrost_recovery_control.bucket_write_log AS bwl
                    WHERE bwl.bucket_id = p_bucket_id AND bwl.write_id = p_write_id;

                    IF v_existing_payload IS DISTINCT FROM p_payload THEN
                        RETURN QUERY SELECT false, v_gate.epoch, true;
                        RETURN;
                    END IF;
                END IF;

                RETURN QUERY SELECT true, v_gate.epoch, (v_rows = 0);
            END
            $fn$;

            -- Single atomic CAS flipping bucket ownership from epoch e -> e+1 after verified Copy.
            CREATE FUNCTION bifrost_recovery_control.bucket_move_cas_decide(
                p_bucket_id text,
                p_expected_epoch bigint,
                p_expected_target text,
                p_snapshot_digest text)
            RETURNS TABLE(o_decided boolean, o_epoch bigint, o_owner text)
            LANGUAGE plpgsql
            AS $fn$
            DECLARE
                v_dir bifrost_recovery_control.bucket_directory%ROWTYPE;
            BEGIN
                SELECT * INTO v_dir
                FROM bifrost_recovery_control.bucket_directory
                WHERE bucket_id = p_bucket_id
                FOR UPDATE;

                IF NOT FOUND THEN
                    RETURN QUERY SELECT false, 0::bigint, ''::text;
                    RETURN;
                END IF;

                IF v_dir.epoch = p_expected_epoch
                   AND v_dir.phase = 3
                   AND v_dir.target_cell = p_expected_target
                   AND v_dir.snapshot_digest = p_snapshot_digest THEN
                    UPDATE bifrost_recovery_control.bucket_directory
                    SET owner_cell = p_expected_target,
                        epoch = p_expected_epoch + 1,
                        phase = 4,
                        target_cell = NULL,
                        updated_at = clock_timestamp()
                    WHERE bucket_id = p_bucket_id;

                    RETURN QUERY SELECT true, p_expected_epoch + 1, p_expected_target;
                    RETURN;
                END IF;

                RETURN QUERY SELECT false, v_dir.epoch, v_dir.owner_cell;
            END
            $fn$;

            CREATE FUNCTION bifrost_recovery_control.require_bucket_epoch_v1(
                p_cell_id text,
                p_bucket_ids text[],
                p_expected_epochs bigint[])
            RETURNS void
            LANGUAGE plpgsql
            SET plan_cache_mode = force_custom_plan
            AS $fn$
            DECLARE
                v_item record;
                v_gate bifrost_recovery_control.local_bucket_gate%ROWTYPE;
            BEGIN
                IF p_bucket_ids IS NULL OR cardinality(p_bucket_ids) = 0 THEN
                    RETURN;
                END IF;

                IF p_expected_epochs IS NULL OR cardinality(p_bucket_ids) <> cardinality(p_expected_epochs) THEN
                    RAISE EXCEPTION 'Mismatched bucket epoch fence arrays for cell %', p_cell_id
                        USING ERRCODE = 'BFR02';
                END IF;

                FOR v_item IN
                    SELECT u.bucket_id COLLATE "C" AS bucket_id, u.expected_epoch
                    FROM unnest(p_bucket_ids, p_expected_epochs) AS u(bucket_id, expected_epoch)
                    GROUP BY u.bucket_id COLLATE "C", u.expected_epoch
                    ORDER BY u.bucket_id COLLATE "C", u.expected_epoch ASC
                LOOP
                    SELECT * INTO v_gate
                    FROM bifrost_recovery_control.local_bucket_gate
                    WHERE cell_id = p_cell_id AND bucket_id = v_item.bucket_id
                    FOR SHARE;

                    IF NOT FOUND OR NOT v_gate.accepting_writes OR v_gate.epoch <> v_item.expected_epoch THEN
                        RAISE EXCEPTION 'Stale or sealed bucket epoch gate for cell % bucket % (expected %, current %, accepting %)',
                            p_cell_id,
                            v_item.bucket_id,
                            v_item.expected_epoch,
                            COALESCE(v_gate.epoch, 0::bigint),
                            COALESCE(v_gate.accepting_writes, false)
                            USING ERRCODE = 'BFR02';
                    END IF;
                END LOOP;
            END
            $fn$;
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
