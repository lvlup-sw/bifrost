// -----------------------------------------------------------------------
// <copyright file="ServerWorkflowRuntime.KernelFunctions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Globalization;
using System.Text.RegularExpressions;

namespace Bifrost.Server;

/// <summary>
/// The PL/pgSQL functions that let each workflow lane commit a flush as one top-level statement (#533 DR-5).
/// </summary>
/// <remarks>
/// A function is one implicit transaction, so a flush needs no <c>BEGIN</c>, <c>COMMIT</c> or planner pin statement: the
/// planner settings are function settings. PL/pgSQL keeps the plans of its statements for the session. The bodies are
/// the lane statements themselves, so the fences and the row-by-row results are unchanged. A function whose body must
/// change gets a new name, because hosts of two versions can share one database.
/// </remarks>
public sealed partial class ServerWorkflowRuntime
{
    /// <summary>One step-lane flush: every hand-off of the batch.</summary>
    internal const string HandOffCallSql =
        "SELECT o_ord, o_rotated_at FROM bifrost_server.hand_off_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)";

    /// <summary>One slot-lane flush: the finishes first, then the starts, so a start sees the slots the finishes freed.</summary>
    internal const string AdvanceSlotsCallSql =
        "SELECT o_kind, o_ord, o_started_at, o_admitted_at FROM bifrost_server.advance_slots_v1(" +
        "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, " +
        "$14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35, $36, $37, " +
        "$38, $39, $40, $41, $42, $43, $44)";

    /// <summary>The result kind of a finished run in <see cref="AdvanceSlotsCallSql"/>.</summary>
    internal const short SlotResultFinish = 1;

    /// <summary>The result kind of a started run in <see cref="AdvanceSlotsCallSql"/>.</summary>
    internal const short SlotResultStart = 2;

    private const int TerminalParameterCount = 13;

    private const string FunctionSettings = """
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        SET bifrost.kernel_counts = 'on'
        """;

    private const string HandOffParameterTypes =
        "integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], " +
        "text[], text[], text[], text[], text[], uuid[], timestamptz[], interval";

    private const string TerminalParameterTypes =
        "integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[]";

    private const string StartParameterTypes =
        "integer[], text[], text[], integer[], text[], uuid[], text[], text[], text[], text[], text[], text[], text[], text[], text[], text[], " +
        "boolean[], uuid[], uuid[], uuid[], text[], bytea[], text[], timestamptz[], " +
        "text, integer, integer, integer, integer, interval, integer";

    private const string TerminalResult = """
        SELECT ur.ord
        FROM updated_runs AS ur
        ORDER BY ur.ord
        """;

    private const string StartResult = "SELECT inp.ord, ins.started_at, ls.admitted_at";

    private const string StartOrder = "ORDER BY inp.ord";

    private const string PoolRoom = "$28::integer - (p.active_count + (";

    private const string TenantRoom =
        "coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta WHERE pta.pool = $25::text AND pta.tenant = dt.tenant), 0)";

    /// <summary>The idempotent DDL for the lane functions; it runs after the server tables exist.</summary>
    internal static readonly string KernelFunctionsSql = BuildKernelFunctionsSql();

    /// <summary>Builds the DDL of the lane functions from the lane statements.</summary>
    /// <remarks>
    /// The lane functions set <c>bifrost.kernel_counts</c>, so the allocator's statement triggers leave the unkeyed
    /// <c>fast_claim</c> counters (<c>pool.active_count</c>, <c>pool_tenant_active</c>) alone.
    /// <c>advance_slots_v1</c> adds their net change itself, once per call and under the same pool row lock: a finish
    /// frees a place, a leased start takes one, and the start statement counts the places its own call freed. A
    /// hand-off never changes a counter.
    /// </remarks>
    private static string BuildKernelFunctionsSql()
    {
        string terminal = ReplaceOnce(
            BatchFusedTerminalStepUnnestSql,
            TerminalResult,
            """
            SELECT array_agg(ur.ord) FILTER (WHERE ur.ord IS NOT NULL),
                   array_agg(ci.pool) FILTER (WHERE ci.counted),
                   array_agg(ci.tenant) FILTER (WHERE ci.counted)
            INTO v_fin_ords, v_fin_pools, v_fin_tenants
            FROM completed_intent AS ci
            LEFT JOIN updated_runs AS ur ON ur.ord = ci.ord
            """);

        string start = BatchStartAndLeaseWorkflowRunsUnnestSql.TrimEnd();
        if (!start.EndsWith(StartOrder, StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"The start statement must end with '{StartOrder}'.");
        }

        start = start[..^StartOrder.Length];
        start = ReplaceOnce(start, PoolRoom, "$28::integer - (p.active_count - v_freed + (");
        start = ReplaceOnce(
            start,
            TenantRoom,
            TenantRoom + " - (SELECT count(*)::integer FROM unnest(v_fin_pools, v_fin_tenants) AS freed(pool, tenant) WHERE freed.pool = $25::text AND freed.tenant = dt.tenant)");
        start = ReplaceOnce(
            start,
            StartResult,
            """
            SELECT array_agg(inp.ord), array_agg(ins.started_at), array_agg(ls.admitted_at), array_agg(inp.tenant)
            INTO v_st_ords, v_st_started, v_st_admitted, v_st_tenants
            """);
        start = ShiftParameters(start, TerminalParameterCount);

        return $"""
            SELECT pg_advisory_xact_lock(hashtextextended('bifrost_server.kernel_functions', 0));

            CREATE OR REPLACE FUNCTION bifrost_server.hand_off_v1({HandOffParameterTypes})
            RETURNS TABLE (o_ord integer, o_rotated_at timestamptz)
            {FunctionSettings}
            AS $kernel$
            #variable_conflict use_column
            BEGIN
                RETURN QUERY
                {BatchFusedStepHandoffUnnestSql};
            END
            $kernel$;

            CREATE OR REPLACE FUNCTION bifrost_server.advance_slots_v1({TerminalParameterTypes}, {StartParameterTypes})
            RETURNS TABLE (o_kind smallint, o_ord integer, o_started_at timestamptz, o_admitted_at timestamptz)
            {FunctionSettings}
            AS $kernel$
            #variable_conflict use_column
            DECLARE
                v_fin_ords integer[];
                v_fin_pools text[];
                v_fin_tenants text[];
                v_freed integer := 0;
                v_st_ords integer[];
                v_st_started timestamptz[];
                v_st_admitted timestamptz[];
                v_st_tenants text[];
                v_net_pools text[];
                v_net_tenants text[];
                v_net_deltas integer[];
            BEGIN
                IF cardinality($1) > 0 THEN
                    {terminal};

                    SELECT count(*)::integer INTO v_freed
                    FROM unnest(v_fin_pools) AS freed(pool)
                    WHERE freed.pool = $38;
                END IF;

                IF cardinality($14) > 0 THEN
                    {start};
                END IF;

                SELECT array_agg(d.pool ORDER BY d.pool COLLATE "C", d.tenant COLLATE "C"),
                       array_agg(d.tenant ORDER BY d.pool COLLATE "C", d.tenant COLLATE "C"),
                       array_agg(d.delta ORDER BY d.pool COLLATE "C", d.tenant COLLATE "C")
                INTO v_net_pools, v_net_tenants, v_net_deltas
                FROM (
                    SELECT s.pool, s.tenant, sum(s.change)::integer AS delta
                    FROM (
                        SELECT f.pool, f.tenant, -1 AS change
                        FROM unnest(v_fin_pools, v_fin_tenants) AS f(pool, tenant)
                        UNION ALL
                        SELECT $38, a.tenant, 1
                        FROM unnest(v_st_tenants, v_st_admitted) AS a(tenant, admitted_at)
                        WHERE a.admitted_at IS NOT NULL
                    ) AS s
                    GROUP BY s.pool, s.tenant
                    HAVING sum(s.change) <> 0
                ) AS d;

                IF v_net_pools IS NOT NULL THEN
                    INSERT INTO bifrost_allocation.pool (pool, active_count)
                    SELECT n.pool, greatest(0, sum(n.delta))::integer
                    FROM unnest(v_net_pools, v_net_deltas) AS n(pool, delta)
                    GROUP BY n.pool
                    HAVING sum(n.delta) <> 0
                    ORDER BY n.pool COLLATE "C"
                    ON CONFLICT (pool) DO UPDATE
                    SET active_count = greatest(0, bifrost_allocation.pool.active_count + (
                        SELECT sum(n2.delta)::integer
                        FROM unnest(v_net_pools, v_net_deltas) AS n2(pool, delta)
                        WHERE n2.pool = EXCLUDED.pool));

                    INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                    SELECT n.pool, n.tenant, greatest(0, n.delta)
                    FROM unnest(v_net_pools, v_net_tenants, v_net_deltas) AS n(pool, tenant, delta)
                    ORDER BY n.pool COLLATE "C", n.tenant COLLATE "C"
                    ON CONFLICT (pool, tenant) DO UPDATE
                    SET active_count = greatest(0, bifrost_allocation.pool_tenant_active.active_count + (
                        SELECT n2.delta
                        FROM unnest(v_net_pools, v_net_tenants, v_net_deltas) AS n2(pool, tenant, delta)
                        WHERE n2.pool = EXCLUDED.pool AND n2.tenant = EXCLUDED.tenant));
                END IF;

                RETURN QUERY
                SELECT 1::smallint, f.ord, NULL::timestamptz, NULL::timestamptz
                FROM unnest(v_fin_ords) AS f(ord);

                RETURN QUERY
                SELECT 2::smallint, s.ord, s.started_at, s.admitted_at
                FROM unnest(v_st_ords, v_st_started, v_st_admitted) AS s(ord, started_at, admitted_at);
            END
            $kernel$;
            """;
    }

    private static string ShiftParameters(string sql, int offset) =>
        Regex.Replace(
            sql,
            @"\$(\d+)",
            match => "$" + (int.Parse(match.Groups[1].ValueSpan, CultureInfo.InvariantCulture) + offset).ToString(CultureInfo.InvariantCulture),
            RegexOptions.CultureInvariant);

    private static string ReplaceOnce(string sql, string find, string replacement)
    {
        int at = sql.IndexOf(find, StringComparison.Ordinal);
        if (at < 0 || sql.IndexOf(find, at + find.Length, StringComparison.Ordinal) >= 0)
        {
            throw new InvalidOperationException($"The lane statement must contain exactly one '{find}'.");
        }

        return string.Concat(sql.AsSpan(0, at), replacement, sql.AsSpan(at + find.Length));
    }
}
