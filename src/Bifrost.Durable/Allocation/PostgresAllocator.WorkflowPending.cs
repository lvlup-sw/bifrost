using Npgsql;

using Strategos.Execution;

namespace Strategos.Durable.Allocation;

/// <summary>Bounds pending workflow admission separately from live worker capacity.</summary>
public readonly record struct WorkflowPendingLimits(int Pool, int PerTenant)
{
    /// <summary>Optional lower ceiling on all pending work for the tenant when admitting this job route.</summary>
    /// <remarks>Set a lower ceiling on batch job routes to reserve admission headroom for interactive jobs in the same pool.</remarks>
    public int? RoutePerTenant { get; init; }
}

internal readonly record struct ScheduledPendingIdentity(string Tenant, string Scope, long Generation, Guid InvocationId, string OperationKey);

public sealed partial class PostgresAllocator
{
    /// <summary>Counts the exact pending reservations used by workflow admission for the trusted tenant and physical pool.</summary>
    public async Task<long> ReadTenantPendingAsync(NpgsqlTransaction transaction, string pool, string tenant,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        await using var query = ReadCommand(transaction,
            "SELECT count(*) FROM strategos_allocation.workflow_pending WHERE pool = $1 AND tenant = $2", pool, tenant);
        return (long)(await query.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
    }

    internal async Task<IntentStatus> RecordWorkflowIntentAsync(
        NpgsqlTransaction transaction, AllocationRequest request, WorkflowPendingLimits pending, int priority,
        AllocationLimits limits, CancellationToken cancellationToken, bool adoptExisting = false)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pending.Pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pending.PerTenant);

        const string savepoint = "strategos_workflow_pending";
        await transaction.SaveAsync(savepoint, cancellationToken).ConfigureAwait(false);
        var recorded = await this.RecordIntentAsync(transaction, request, cancellationToken).ConfigureAwait(false);
        if (recorded != IntentStatus.Recorded && !(adoptExisting && recorded == IntentStatus.Duplicate))
        {
            await transaction.ReleaseAsync(savepoint, cancellationToken).ConfigureAwait(false);
            return recorded;
        }

        if (adoptExisting)
        {
            await using var closed = Command(transaction, """
                SELECT clock_timestamp() >= $1 OR work_id IS NOT NULL OR pruned_at IS NOT NULL
                FROM strategos_allocation.intent WHERE tenant = $2 AND invocation_id = $3
                """, request.Deadline.ToUniversalTime(), request.Tenant, request.InvocationId);
            if (await closed.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true)
            {
                await transaction.ReleaseAsync(savepoint, cancellationToken).ConfigureAwait(false);
                return recorded;
            }
        }

        await this.LockPoolAsync(transaction, request, cancellationToken).ConfigureAwait(false);
        var topology = limits.RelaxedPriority?.Bind();
        var fairness = limits.FairnessKey;
        var rank = limits.VirtualPriority;
        await CheckFairnessPolicyAsync(transaction, request, fairness, cancellationToken).ConfigureAwait(false);
        await using (var configure = Command(transaction, """
            UPDATE strategos_allocation.pool
            SET workflow_capacity = $2, workflow_tenant_capacity = $3,
                relaxed_version = $4, relaxed_sizing_input = $5, relaxed_explicit = $6, relaxed_stripes = $7, virtual_policy = NULLIF($8, '')
            WHERE pool = $1 AND (
                (workflow_capacity IS NULL AND ($4 = 0 OR NOT EXISTS (
                    SELECT 1 FROM strategos_allocation.intent AS i
                    WHERE i.pool = $1 AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL)))
                OR (workflow_capacity = $2 AND workflow_tenant_capacity = $3 AND COALESCE(virtual_policy, '') = $8 AND
                    (relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes) = ($4, $5, $6, $7)))
            """, request.Pool, pending.Pool, pending.PerTenant, topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion,
            topology?.SizingInput ?? 0, topology?.ExplicitSizing ?? false, topology?.StripeCount ?? 0, limits.OrderingIdentity))
        {
            if (await configure.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) != 1)
            {
                throw new InvalidOperationException("The workflow pool has different pending limits or topology, or needs to drain direct work first.");
            }
        }

        await CheckWorkflowTopologyAsync(transaction, request.Pool, topology, limits.OrderingIdentity, cancellationToken).ConfigureAwait(false);
        await using (var find = Command(transaction, """
            SELECT EXISTS (SELECT 1 FROM strategos_allocation.workflow_pending WHERE tenant = $1 AND invocation_id = $2)
            """, request.Tenant, request.InvocationId))
        {
            if (await find.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true)
            {
                await transaction.ReleaseAsync(savepoint, cancellationToken).ConfigureAwait(false);
                return recorded;
            }
        }

        await using var reserve = Command(transaction, """
            INSERT INTO strategos_allocation.workflow_pending (tenant, invocation_id, pool, priority, virtual_time, rotates_keys)
            SELECT $1, $2, $3, $4, CASE WHEN $9 THEN
                (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint + $10::bigint END, $11
            WHERE (SELECT count(*) FROM strategos_allocation.workflow_pending WHERE pool = $3) < $5
                AND (SELECT count(*) FROM strategos_allocation.workflow_pending WHERE pool = $3 AND tenant = $1) < $6
                AND ($7 IS NULL OR (SELECT count(*) FROM strategos_allocation.workflow_pending AS p
                    JOIN strategos_allocation.intent AS i ON i.tenant = p.tenant AND i.invocation_id = p.invocation_id
                    WHERE p.pool = $3 AND p.tenant = $1 AND i.fairness_key = $7) < $8)
            """, request.Tenant, request.InvocationId, request.Pool, priority, pending.Pool, pending.RoutePerTenant ?? pending.PerTenant);
        AddFairnessKey(reserve, request.FairnessKey);
        reserve.Parameters.AddWithValue(fairness?.Pending ?? 0);
        reserve.Parameters.AddWithValue(rank is not null);
        reserve.Parameters.AddWithValue(rank?.Offset(request.WorkClass) ?? 0L);
        reserve.Parameters.AddWithValue(limits.RotatesFairnessKeys);
        if (await reserve.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) != 1)
        {
            await transaction.RollbackAsync(savepoint, cancellationToken).ConfigureAwait(false);
            await transaction.ReleaseAsync(savepoint, cancellationToken).ConfigureAwait(false);
            return IntentStatus.PendingOverloaded;
        }

        await transaction.ReleaseAsync(savepoint, cancellationToken).ConfigureAwait(false);
        await this.ObserveWriteAsync(ExecutionTransaction.Request, request.InvocationId.ToString("N"),
            "pending-reservation", cancellationToken).ConfigureAwait(false);
        return recorded;
    }

    private static async Task<long> CheckWorkflowTopologyAsync(
        NpgsqlTransaction transaction, string pool, RelaxedDispatchTopology? topology, string orderingIdentity, CancellationToken cancellationToken)
    {
        await using var check = Command(transaction, """
            SELECT last_workflow_position
            FROM strategos_allocation.pool
            WHERE pool = $1 AND COALESCE(virtual_policy, '') = $6 AND
                (relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes) = ($2, $3, $4, $5)
            """, pool, topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion,
            topology?.SizingInput ?? 0, topology?.ExplicitSizing ?? false, topology?.StripeCount ?? 0, orderingIdentity);
        return await check.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is long position
            ? position
            : throw new InvalidOperationException("The physical pool is configured with a different priority topology.");
    }

    // All dispatchers under the pool lock use the same samples until an admission advances the cursor.
    private static async Task<bool> IsNextWorkflowAsync(
        NpgsqlTransaction transaction, AllocationRequest request, AllocationLimits limits,
        RelaxedDispatchTopology? topology, long lastPosition, CancellationToken cancellationToken)
    {
        const string tenantTurn = "CASE WHEN pool.last_workflow_tenant IS NULL OR p.tenant > pool.last_workflow_tenant THEN 0 ELSE 1 END, p.tenant";
        // A key starts at its oldest reservation and moves behind waiting keys after a grant.
        // Keep the existing global ordering for FIFO and pool-wide priority.
        bool rotateKeys = limits.RotatesFairnessKeys;
        // Look up the marker after eligibility is established. Joining on pool and tenant first
        // lets the planner expand each reservation across every key before it finds its intent.
        const string keyTurn = """
            , greatest(min(p.position) OVER (PARTITION BY p.tenant, i.fairness_key),
                (SELECT m.last_turn FROM strategos_allocation.workflow_key_turn m
                 WHERE m.pool = p.pool AND m.tenant = p.tenant AND m.fairness_key = i.fairness_key))
            """;
        string turn = rotateKeys ? tenantTurn + keyTurn : tenantTurn;
        string orderBy = topology is not null ? turn : limits switch
        {
            { FirstInFirstOut: true } => "p.position",
            { VirtualPriority: null } => turn + ", p.priority DESC, p.position",
            { VirtualPriority.PoolWide: true } => "p.virtual_time, p.position",
            _ => turn + ", p.virtual_time, p.position",
        };
        // Exact needs one ranked row. Relaxed needs only the winning turn, with no rank sort:
        // the selector below takes the minimum within each stripe in a single pass.
        string fetch = topology is null ? "FETCH FIRST 1 ROW ONLY" : "FETCH FIRST 1 ROW WITH TIES";
        await using var select = Command(transaction, $"""
            WITH activity AS MATERIALIZED (
                SELECT tenant, fairness_key, count(*) AS key_active,
                       sum(count(*)) OVER (PARTITION BY tenant) AS tenant_active
                FROM strategos_allocation.intent
                WHERE pool = $1 AND work_id IS NOT NULL AND outcome_kind IS NULL
                GROUP BY tenant, fairness_key
            )
            SELECT p.tenant, p.invocation_id, COALESCE(p.virtual_time, -p.priority::bigint), p.position, i.fairness_key
            FROM strategos_allocation.workflow_pending AS p
            JOIN strategos_allocation.intent AS i ON i.tenant = p.tenant AND i.invocation_id = p.invocation_id
            JOIN strategos_allocation.generation AS g
                ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
            JOIN strategos_allocation.pool AS pool ON pool.pool = p.pool
            LEFT JOIN activity ON activity.tenant = p.tenant AND activity.fairness_key IS NOT DISTINCT FROM i.fairness_key
            WHERE p.pool = $1 AND i.work_id IS NULL AND i.deadline > clock_timestamp()
                AND NOT EXISTS (SELECT 1 FROM activity AS busy WHERE busy.tenant = p.tenant AND busy.tenant_active >= $2)
                AND (i.fairness_key IS NULL OR coalesce(activity.key_active, 0) < $3)
            ORDER BY {orderBy}
            {fetch}
            """, request.Pool, limits.PerTenant, limits.FairnessKey?.Concurrency ?? 0);
        await using var selected = await select.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await selected.ReadAsync(cancellationToken).ConfigureAwait(false) || selected.GetString(0) != request.Tenant)
        {
            return false;
        }

        if (topology is null)
        {
            return selected.GetGuid(1) == request.InvocationId;
        }

        if (rotateKeys && selected.GetString(4) != request.FairnessKey)
        {
            return false;
        }

        var heads = new PendingHead?[topology.StripeCount];
        do
        {
            long position = selected.GetInt64(3);
            int stripe = topology.GetStripe(position);
            var rank = new DispatchRank(selected.GetInt64(2), position);
            if (heads[stripe] is not { } head || rank < head.Rank)
            {
                heads[stripe] = new(selected.GetGuid(1), rank);
            }
        }
        while (await selected.ReadAsync(cancellationToken).ConfigureAwait(false) && selected.GetString(0) == request.Tenant
            && (!rotateKeys || selected.GetString(4) == request.FairnessKey));

        var draw = new Random(unchecked((int)(lastPosition ^ (lastPosition >> 32))));
        return topology.SelectEligible(stripe => heads[stripe], head => head.Rank, draw)?.InvocationId == request.InvocationId;
    }

    private sealed record PendingHead(Guid InvocationId, DispatchRank Rank);

    internal async Task CloseWorkflowPendingAsync(
        NpgsqlTransaction transaction, AllocationRequest request, CancellationToken cancellationToken)
    {
        await this.LockPoolAsync(transaction, request, cancellationToken).ConfigureAwait(false);
        await ReleaseWorkflowPendingAsync(transaction, request, null, cancellationToken).ConfigureAwait(false);
    }

    // The caller holds the occurrence locks, so a late delivery cannot reserve these rows again.
    internal static async Task CloseScheduledPendingAsync(NpgsqlTransaction transaction,
        IReadOnlyList<ScheduledPendingIdentity> scheduled, CancellationToken cancellationToken)
    {
        if (scheduled.Count == 0)
        {
            return;
        }

        await ReleaseClosedReservationsAsync(transaction, """
            JOIN unnest($1::text[], $2::text[], $3::bigint[], $4::uuid[], $5::text[])
                AS occurrence(tenant, scope, generation, invocation, operation)
                ON i.tenant = occurrence.tenant AND i.scope = occurrence.scope AND i.generation = occurrence.generation
                AND i.invocation_id = occurrence.invocation AND i.operation_key = occurrence.operation
            """, cancellationToken, scheduled.Select(item => item.Tenant).ToArray(), scheduled.Select(item => item.Scope).ToArray(),
            scheduled.Select(item => item.Generation).ToArray(), scheduled.Select(item => item.InvocationId).ToArray(),
            scheduled.Select(item => item.OperationKey).ToArray()).ConfigureAwait(false);
    }

    // The caller holds the generation or occurrence locks, so the reservation set cannot grow.
    // Materialize every affected physical-pool lock in order before retiring any keyed rows.
    // A later reservation in this transaction must never acquire a pool after its key marker.
    private static async Task ReleaseClosedReservationsAsync(NpgsqlTransaction transaction, string scopeFilter,
        CancellationToken cancellationToken, params object[] parameters)
    {
        await using var release = Command(transaction, $"""
            WITH closing AS MATERIALIZED (
                SELECT p.tenant, p.invocation_id, p.pool, p.rotates_keys FROM strategos_allocation.workflow_pending p
                JOIN strategos_allocation.intent i USING (tenant, invocation_id)
                {scopeFilter}
            ), pools AS MATERIALIZED (
                SELECT pool FROM strategos_allocation.pool
                WHERE pool IN (SELECT c.pool FROM closing c WHERE c.rotates_keys)
                ORDER BY pool FOR UPDATE
            )
            DELETE FROM strategos_allocation.workflow_pending p USING closing c
            WHERE p.tenant = c.tenant AND p.invocation_id = c.invocation_id
                AND (NOT c.rotates_keys OR c.pool = ANY(ARRAY(SELECT pool FROM pools)))
            """, parameters);
        await release.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task ReleaseWorkflowPendingAsync(
        NpgsqlTransaction transaction, AllocationRequest request, AllocationLimits? granted, CancellationToken cancellationToken)
    {
        await using var delete = Command(transaction, """
            DELETE FROM strategos_allocation.workflow_pending WHERE tenant = $1 AND invocation_id = $2 RETURNING position
            """, request.Tenant, request.InvocationId);
        var position = await delete.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);

        if (granted is { } limits && position is long admittedPosition)
        {
            // Both cursors move with the receipt. The delete trigger already retired an empty key.
            string rotate = limits.RotatesFairnessKeys ? """
                WITH rotated AS (
                    UPDATE strategos_allocation.workflow_key_turn
                    SET last_turn = nextval(pg_get_serial_sequence('strategos_allocation.workflow_pending', 'position'))
                    WHERE pool = $1 AND tenant = $2 AND fairness_key = $4)
                """ : string.Empty;
            await using var advance = Command(transaction, $"""
                {rotate}
                UPDATE strategos_allocation.pool SET last_workflow_tenant = $2, last_workflow_position = $3 WHERE pool = $1
                """, request.Pool, request.Tenant, admittedPosition);
            if (limits.RotatesFairnessKeys)
            {
                AddFairnessKey(advance, request.FairnessKey);
            }

            await advance.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
