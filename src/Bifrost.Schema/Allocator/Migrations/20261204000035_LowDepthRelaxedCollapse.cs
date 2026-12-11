// =============================================================================
// <copyright file="20261204000035_LowDepthRelaxedCollapse.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Lets one shard session grant and hand off across every stripe of its pool in one core call, while the dispatcher
/// collapses a low-depth Relaxed pool to one shard pump.
/// </summary>
/// <remarks>
/// <para>
/// The session sets <c>bifrost.relaxed_collapse</c> to <c>pool|first stripe|last stripe</c>. While that setting names
/// the pool, <c>grant_relaxed_shard_batch</c> and <c>handoff_relaxed_shard_batch</c> read that stripe range instead of
/// the shard's own range, and they do not steal, because the range already covers every other shard. Capacity, key
/// turns and lease accounting stay on the calling shard's row, as they do for a steal.
/// </para>
/// <para>
/// A session without the setting, or with the setting for another pool, runs exactly as before.
/// </para>
/// </remarks>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000035_LowDepthRelaxedCollapse")]
internal sealed class LowDepthRelaxedCollapse : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE FUNCTION bifrost_allocation.collapsed_stripe_bound(p_pool text, p_part integer)
            RETURNS integer
            LANGUAGE sql STABLE AS $$
                SELECT CASE WHEN s.m[1] = p_pool THEN s.m[p_part + 1]::integer END
                FROM (SELECT regexp_match(
                    coalesce(current_setting('bifrost.relaxed_collapse', true), ''),
                    '^(.*)\|(-?[0-9]+)\|(-?[0-9]+)$') AS m) AS s
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.grant_relaxed_shard_batch(
                p_pool text,
                p_shard integer,
                p_wanted integer,
                p_key_cap integer,
                p_retention interval,
                p_max_window interval,
                p_claim boolean,
                p_lease_duration interval)
            RETURNS TABLE(
                tenant text,
                invocation_id uuid,
                work_id uuid,
                admitted_at timestamptz,
                lease_id uuid,
                payload text,
                lease_expires_at timestamptz,
                dispatch_rank bigint,
                assigned_shard integer)
            LANGUAGE plpgsql
            SET enable_seqscan = off
            AS $$
            DECLARE
                owner_sr bifrost_allocation.pool_shard%ROWTYPE;
                rows_out integer;
                steal_lo integer;
                steal_hi integer;
                collapsed_lo integer := bifrost_allocation.collapsed_stripe_bound(p_pool, 1);
                collapsed_hi integer := bifrost_allocation.collapsed_stripe_bound(p_pool, 2);
            BEGIN
                SELECT * INTO owner_sr
                FROM bifrost_allocation.pool_shard AS ps
                WHERE ps.pool = p_pool AND ps.shard = p_shard
                FOR UPDATE;
                IF NOT FOUND OR owner_sr.active_count >= owner_sr.capacity THEN
                    RETURN;
                END IF;

                IF collapsed_lo IS NOT NULL AND collapsed_hi IS NOT NULL THEN
                    RETURN QUERY
                    SELECT * FROM bifrost_allocation.grant_relaxed_shard_core(
                        p_pool, p_shard, collapsed_lo, collapsed_hi,
                        p_wanted, p_key_cap, p_retention, p_max_window, p_claim, p_lease_duration);
                    GET DIAGNOSTICS rows_out = ROW_COUNT;
                    IF rows_out = 0 THEN
                        PERFORM bifrost_allocation.sweep_idle_key_turns(p_pool, 64);
                    END IF;

                    RETURN;
                END IF;

                RETURN QUERY
                SELECT * FROM bifrost_allocation.grant_relaxed_shard_core(
                    p_pool, p_shard, owner_sr.stripe_start, owner_sr.stripe_end,
                    p_wanted, p_key_cap, p_retention, p_max_window, p_claim, p_lease_duration);

                GET DIAGNOSTICS rows_out = ROW_COUNT;
                IF rows_out > 0 THEN
                    RETURN;
                END IF;

                FOR steal_lo, steal_hi IN
                    SELECT ps.stripe_start, ps.stripe_end
                    FROM bifrost_allocation.pool_shard AS ps
                    WHERE ps.pool = p_pool AND ps.shard <> p_shard
                      AND EXISTS (
                          SELECT 1 FROM bifrost_allocation.workflow_pending AS wp
                          WHERE wp.pool = p_pool
                            AND wp.dispatch_stripe >= ps.stripe_start AND wp.dispatch_stripe <= ps.stripe_end
                            AND wp.dispatch_stripe >= 0)
                    ORDER BY ((ps.shard - p_shard + ps.shard_count) % ps.shard_count)
                LOOP
                    RETURN QUERY
                    SELECT * FROM bifrost_allocation.grant_relaxed_shard_core(
                        p_pool, p_shard, steal_lo, steal_hi,
                        p_wanted, p_key_cap, p_retention, p_max_window, p_claim, p_lease_duration);
                    GET DIAGNOSTICS rows_out = ROW_COUNT;
                    IF rows_out > 0 THEN
                        RETURN;
                    END IF;
                END LOOP;

                PERFORM bifrost_allocation.sweep_idle_key_turns(p_pool, 64);
            END
            $$;

            DO $$
            DECLARE
                definition text := pg_get_functiondef('bifrost_allocation.handoff_relaxed_shard_batch'::regproc);
                rewritten text;
            BEGIN
                rewritten := regexp_replace(definition,
                    '(\n\s*)IF p_wanted <= 0 THEN',
                    '\1sr.stripe_start := coalesce(bifrost_allocation.collapsed_stripe_bound(p_pool, 1), sr.stripe_start);'
                    || '\1sr.stripe_end := coalesce(bifrost_allocation.collapsed_stripe_bound(p_pool, 2), sr.stripe_end);'
                    || '\1IF p_wanted <= 0 THEN');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'handoff_relaxed_shard_batch does not have the expected p_wanted guard.';
                END IF;

                definition := rewritten;
                rewritten := regexp_replace(definition,
                    'IF sr\.active_count < sr\.capacity AND remaining_wanted > 0 THEN',
                    'IF sr.active_count < sr.capacity AND remaining_wanted > 0 AND bifrost_allocation.collapsed_stripe_bound(p_pool, 1) IS NULL THEN');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'handoff_relaxed_shard_batch does not have the expected steal guard.';
                END IF;

                EXECUTE rewritten;
            END
            $$;
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 35,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
