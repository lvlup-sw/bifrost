using Npgsql;

using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Allocation;

/// <summary>Bounds pending workflow admission separately from live worker capacity.</summary>
public readonly record struct WorkflowPendingLimits(int Pool, int PerTenant)
{
    /// <summary>Optional lower ceiling on all pending work for the tenant when admitting this job route.</summary>
    /// <remarks>Set a lower ceiling on batch job routes to reserve admission headroom for interactive jobs in the same pool.</remarks>
    public int? RoutePerTenant { get; init; }
}

internal readonly record struct ScheduledPendingIdentity(string Tenant, string Scope, long Generation, Guid InvocationId, string OperationKey);

internal readonly record struct WorkflowGrantAuthorization(AllocationLimits Limits, DateTimeOffset Cutoff);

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
            INSERT INTO strategos_allocation.workflow_pending (tenant, invocation_id, pool, priority, virtual_time)
            SELECT $1, $2, $3, $4, CASE WHEN $9 THEN
                (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint + $10::bigint END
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
        NpgsqlTransaction transaction, string pool, RelaxedDispatchTopology? topology, string orderingIdentity, CancellationToken cancellationToken, bool lockPool = false,
        DurableFairnessLimits? fairness = null)
    {
        await using var check = Command(transaction, $"""
            SELECT last_workflow_position
            FROM strategos_allocation.pool
            WHERE pool = $1 AND COALESCE(virtual_policy, '') = $6 AND
                (relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes) = ($2, $3, $4, $5)
            {(lockPool ? "AND coalesce(fairness_pending, 0) = $7 AND coalesce(fairness_concurrency, 0) = $8 FOR UPDATE" : string.Empty)}
            """, pool, topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion,
            topology?.SizingInput ?? 0, topology?.ExplicitSizing ?? false, topology?.StripeCount ?? 0, orderingIdentity);
        if (lockPool)
        {
            check.Parameters.AddWithValue(fairness?.Pending ?? 0);
            check.Parameters.AddWithValue(fairness?.Concurrency ?? 0);
        }

        return await check.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is long position
            ? position
            : throw new InvalidOperationException("The physical pool is configured with a different priority topology.");
    }

    internal static async ValueTask<bool> MatchesPendingRequestAsync(
        NpgsqlTransaction transaction, AllocationRequest request, CancellationToken cancellationToken) =>
        await FindIntentAsync(transaction, request, Fingerprint(request), cancellationToken).ConfigureAwait(false)
            is { Matches: true, Pruned: false, Receipt: null };

    // The owner authorizes the selected visit and
    // supplies its external admission cutoff, or returns null to defer it (e.g. a scheduled claim).
    // The owner must commit its workflow link and grant in this transaction.
    internal Task<(DispatchAddress? Address, AdmissionResult Result)> GrantNextWorkflowAsync(
        NpgsqlTransaction transaction, string pool, AllocationLimits limits,
        Func<DispatchAddress, CancellationToken, ValueTask<DateTimeOffset?>> authorize, CancellationToken cancellationToken)
        => this.GrantAuthorizedWorkflowAsync(transaction, pool, limits, async (address, ct) =>
            await authorize(address, ct).ConfigureAwait(false) is { } cutoff ? new(limits, cutoff) : null, cancellationToken);

    // Routes can share ordering while retaining different caps and receipt retention.

    // Named admissions lock generation before pool. Never wait for a generation while holding
    // the pool, and never grant a runner-up when the winning generation is busy.
    // Routes can share ordering while retaining their own caps and receipt retention.
    internal async Task<(DispatchAddress? Address, AdmissionResult Result)> GrantAuthorizedWorkflowAsync(
        NpgsqlTransaction transaction, string pool, AllocationLimits limits,
        Func<DispatchAddress, CancellationToken, ValueTask<WorkflowGrantAuthorization?>> authorize, CancellationToken cancellationToken)
    {
        ValidateLimits(limits);
        var topology = limits.RelaxedPriority?.Bind();
        long position = await CheckWorkflowTopologyAsync(transaction, pool, topology, limits.OrderingIdentity,
            cancellationToken, lockPool: true, limits.FairnessKey).ConfigureAwait(false);
        var winner = await SelectNextWorkflowAsync(transaction, pool, limits, topology, position, cancellationToken).ConfigureAwait(false);
        if (winner is null) return (null, new(AdmissionStatus.Full));

        await using var fence = Command(transaction, """
            SELECT i.deadline, i.fairness_key
            FROM strategos_allocation.generation AS g
            JOIN strategos_allocation.intent AS i ON i.tenant = g.tenant AND i.scope = g.scope AND i.generation = g.generation
            JOIN strategos_allocation.workflow_pending AS p ON p.tenant = i.tenant AND p.invocation_id = i.invocation_id
            WHERE g.tenant = $1 AND g.scope = $2 AND g.generation = $3 AND i.invocation_id = $4 AND p.pool = $5
            FOR UPDATE OF g, p SKIP LOCKED
            """, winner.Tenant, winner.Scope, winner.Generation, winner.InvocationId, pool);
        DateTimeOffset deadline;
        string? key;
        await using (var row = await fence.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            if (!await row.ReadAsync(cancellationToken).ConfigureAwait(false)) return (null, new(AdmissionStatus.Full));
            deadline = AsUtc(row.GetDateTime(0));
            key = await row.IsDBNullAsync(1, cancellationToken).ConfigureAwait(false) ? null : row.GetString(1);
        }

        var authorization = await authorize(winner, cancellationToken).ConfigureAwait(false);
        if (authorization is not { } owner) return (winner, new(AdmissionStatus.Full));
        if (owner.Limits != limits)
        {
            ValidateLimits(owner.Limits);
            if (owner.Limits.OrderingIdentity != limits.OrderingIdentity || owner.Limits.RelaxedPriority != limits.RelaxedPriority ||
                owner.Limits.FairnessKey != limits.FairnessKey) return (winner, new(AdmissionStatus.Full));
            if (owner.Limits.PerTenant != limits.PerTenant &&
                await SelectNextWorkflowAsync(transaction, pool, owner.Limits, topology, position, cancellationToken).ConfigureAwait(false) != winner)
                return (winner, new(AdmissionStatus.Full));
        }

        var target = new GrantTarget(winner.Tenant, winner.InvocationId, pool, key, deadline, owner.Cutoff);
        var result = await this.GrantUnderLocksAsync(transaction, target, owner.Limits,
            AdmissionTurn.SelectedWorkflow, allowNewAllocation: true, topology, position, cancellationToken).ConfigureAwait(false);
        return (winner, result);
    }

    // All dispatchers under the pool lock use the same samples until an admission advances the cursor.
    // A key starts at its oldest reservation and moves behind waiting keys after a grant. Exact ranking
    // selects the best row. Relaxed ranking finds the best row in each sampled stripe of the winning
    // turn. FIFO and pool-wide priority retain their global order.
    private static async Task<DispatchAddress?> SelectNextWorkflowAsync(
        NpgsqlTransaction transaction, string pool, AllocationLimits limits, RelaxedDispatchTopology? topology,
        long lastPosition, CancellationToken cancellationToken, GrantTarget? expected = null)
    {
        const string tenantTurn = "CASE WHEN pool.last_workflow_tenant IS NULL OR p.tenant > pool.last_workflow_tenant THEN 0 ELSE 1 END, p.tenant";
        bool rotateKeys = limits.RotatesFairnessKeys;
        string turn = rotateKeys
            ? tenantTurn + ", min(greatest(p.position, p.key_turn)) OVER (PARTITION BY p.tenant, i.fairness_key)"
            : tenantTurn;
        string orderBy = topology is not null ? turn : limits switch
        {
            { FirstInFirstOut: true } => "p.position",
            { VirtualPriority: null } => turn + ", p.priority DESC, p.position",
            { VirtualPriority.PoolWide: true } => "p.virtual_time, p.position",
            _ => turn + ", p.virtual_time, p.position",
        };
        string fetch = topology is null ? "FETCH FIRST 1 ROW ONLY" : "FETCH FIRST 1 ROW WITH TIES";
        await using var select = Command(transaction, $"""
            WITH activity AS MATERIALIZED (
                SELECT tenant, fairness_key, count(*) AS key_active,
                       sum(count(*)) OVER (PARTITION BY tenant) AS tenant_active
                FROM strategos_allocation.intent
                WHERE pool = $1 AND work_id IS NOT NULL AND outcome_kind IS NULL
                GROUP BY tenant, fairness_key
            )
            SELECT p.tenant, p.invocation_id, COALESCE(p.virtual_time, -p.priority::bigint), p.position, i.fairness_key, i.scope, i.generation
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
            """, pool, limits.PerTenant, limits.FairnessKey?.Concurrency ?? 0);
        await using var selected = await select.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await selected.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        string tenant = selected.GetString(0);
        string? key = rotateKeys ? selected.GetString(4) : null;
        if (expected is { } named && (tenant != named.Tenant || (rotateKeys && key != named.FairnessKey)))
        {
            return null;
        }

        DispatchAddress Address() => new(tenant, selected.GetString(5), selected.GetInt64(6), selected.GetGuid(1));
        if (topology is null) return Address();

        var heads = new PendingHead?[topology.StripeCount];
        do
        {
            long position = selected.GetInt64(3);
            int stripe = topology.GetStripe(position);
            var rank = new DispatchRank(selected.GetInt64(2), position);
            if (heads[stripe] is not { } head || rank < head.Rank)
            {
                heads[stripe] = new(Address(), rank);
            }
        }
        while (await selected.ReadAsync(cancellationToken).ConfigureAwait(false) && selected.GetString(0) == tenant
            && (!rotateKeys || selected.GetString(4) == key));

        var draw = new Random(unchecked((int)(lastPosition ^ (lastPosition >> 32))));
        return topology.SelectEligible(stripe => heads[stripe], head => head.Rank, draw)?.Address;
    }

    private sealed record PendingHead(DispatchAddress Address, DispatchRank Rank);

    internal async Task CloseWorkflowPendingAsync(
        NpgsqlTransaction transaction, AllocationRequest request, CancellationToken cancellationToken)
    {
        await this.LockPoolAsync(transaction, request, cancellationToken).ConfigureAwait(false);
        await ReleaseWorkflowPendingAsync(transaction, new GrantTarget(request), null, cancellationToken).ConfigureAwait(false);
    }

    // The caller holds the occurrence locks, so a late delivery cannot reserve these rows again.
    internal static async Task CloseScheduledPendingAsync(NpgsqlTransaction transaction,
        IReadOnlyList<ScheduledPendingIdentity> scheduled, CancellationToken cancellationToken)
    {
        if (scheduled.Count == 0)
        {
            return;
        }

        await using var close = Command(transaction, """
            DELETE FROM strategos_allocation.workflow_pending AS p
            USING strategos_allocation.intent AS i, unnest($1::text[], $2::text[], $3::bigint[], $4::uuid[], $5::text[])
                AS occurrence(tenant, scope, generation, invocation, operation)
            WHERE p.tenant = i.tenant AND p.invocation_id = i.invocation_id
                AND i.tenant = occurrence.tenant AND i.scope = occurrence.scope AND i.generation = occurrence.generation
                AND i.invocation_id = occurrence.invocation AND i.operation_key = occurrence.operation
            """, scheduled.Select(item => item.Tenant).ToArray(), scheduled.Select(item => item.Scope).ToArray(),
            scheduled.Select(item => item.Generation).ToArray(), scheduled.Select(item => item.InvocationId).ToArray(),
            scheduled.Select(item => item.OperationKey).ToArray());
        await close.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    // New and returning keys take their turn numbers from the reservation sequence.
    private static async Task ReleaseWorkflowPendingAsync(
        NpgsqlTransaction transaction, GrantTarget request, AllocationLimits? granted, CancellationToken cancellationToken)
    {
        await using var delete = Command(transaction, """
            DELETE FROM strategos_allocation.workflow_pending WHERE tenant = $1 AND invocation_id = $2 RETURNING position
            """, request.Tenant, request.InvocationId);
        var position = await delete.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);

        if (granted is { } limits && position is long admittedPosition)
        {
            if (limits.RotatesFairnessKeys && request.FairnessKey is { } key)
            {
                await using var rotate = Command(transaction, """
                    WITH turn AS MATERIALIZED (
                        SELECT nextval(pg_get_serial_sequence('strategos_allocation.workflow_pending', 'position')) AS position)
                    UPDATE strategos_allocation.workflow_pending AS p SET key_turn = turn.position
                    FROM strategos_allocation.intent AS i, turn
                    WHERE p.pool = $1 AND p.tenant = $2 AND i.tenant = p.tenant
                        AND i.invocation_id = p.invocation_id AND i.fairness_key = $3
                    """, request.Pool, request.Tenant, key);
                await rotate.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            await using var advance = Command(transaction, """
                UPDATE strategos_allocation.pool SET last_workflow_tenant = $2, last_workflow_position = $3 WHERE pool = $1
                """, request.Pool, request.Tenant, admittedPosition);
            await advance.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
