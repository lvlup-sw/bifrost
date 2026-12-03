using Npgsql;

using Strategos.Execution;

namespace Strategos.Durable.Allocation;

/// <summary>Bounds pending workflow admission separately from live worker capacity.</summary>
public readonly record struct WorkflowPendingLimits(int Pool, int PerTenant);

internal readonly record struct ScheduledPendingIdentity(string Tenant, string Scope, long Generation, Guid InvocationId, string OperationKey);

public sealed partial class PostgresAllocator
{
    internal async Task<IntentStatus> RecordWorkflowIntentAsync(
        NpgsqlTransaction transaction, AllocationRequest request, WorkflowPendingLimits pending, int priority,
        DurableFairnessLimits? fairness, CancellationToken cancellationToken, bool adoptExisting = false)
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
        await CheckFairnessPolicyAsync(transaction, request, fairness, cancellationToken).ConfigureAwait(false);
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

        await using (var configure = Command(transaction, """
            UPDATE strategos_allocation.pool
            SET workflow_capacity = $2, workflow_tenant_capacity = $3
            WHERE pool = $1 AND (workflow_capacity IS NULL OR (workflow_capacity = $2 AND workflow_tenant_capacity = $3))
            """, request.Pool, pending.Pool, pending.PerTenant))
        {
            if (await configure.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) != 1)
            {
                throw new InvalidOperationException("The workflow pool already has different pending admission limits.");
            }
        }

        await using var reserve = Command(transaction, """
            INSERT INTO strategos_allocation.workflow_pending (tenant, invocation_id, pool, priority)
            SELECT $1, $2, $3, $4
            WHERE (SELECT count(*) FROM strategos_allocation.workflow_pending WHERE pool = $3) < $5
                AND (SELECT count(*) FROM strategos_allocation.workflow_pending WHERE pool = $3 AND tenant = $1) < $6
                AND ($7 IS NULL OR (SELECT count(*) FROM strategos_allocation.workflow_pending AS p
                    JOIN strategos_allocation.intent AS i ON i.tenant = p.tenant AND i.invocation_id = p.invocation_id
                    WHERE p.pool = $3 AND p.tenant = $1 AND i.fairness_key = $7) < $8)
            """, request.Tenant, request.InvocationId, request.Pool, priority, pending.Pool, pending.PerTenant);
        AddFairnessKey(reserve, request.FairnessKey);
        reserve.Parameters.AddWithValue(fairness?.Pending ?? 0);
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

    private static async Task<bool> IsNextWorkflowAsync(
        NpgsqlTransaction transaction, AllocationRequest request, AllocationLimits limits, CancellationToken cancellationToken)
    {
        await using var select = Command(transaction, """
            SELECT p.tenant, p.invocation_id
            FROM strategos_allocation.workflow_pending AS p
            JOIN strategos_allocation.intent AS i ON i.tenant = p.tenant AND i.invocation_id = p.invocation_id
            JOIN strategos_allocation.generation AS g
                ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
            JOIN strategos_allocation.pool AS pool ON pool.pool = p.pool
            WHERE p.pool = $1 AND i.work_id IS NULL AND i.deadline > clock_timestamp()
                AND (SELECT count(*) FROM strategos_allocation.intent AS active
                    WHERE active.pool = p.pool AND active.tenant = p.tenant
                    AND active.work_id IS NOT NULL AND active.outcome_kind IS NULL) < $2
                AND (i.fairness_key IS NULL OR (SELECT count(*) FROM strategos_allocation.intent AS active
                    WHERE active.pool = p.pool AND active.tenant = p.tenant AND active.fairness_key = i.fairness_key
                    AND active.work_id IS NOT NULL AND active.outcome_kind IS NULL) < $3)
            ORDER BY CASE WHEN pool.last_workflow_tenant IS NULL OR p.tenant > pool.last_workflow_tenant THEN 0 ELSE 1 END,
                p.tenant, p.priority DESC, p.position
            LIMIT 1
            """, request.Pool, limits.PerTenant, limits.FairnessKey?.Concurrency ?? 0);
        await using var selected = await select.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        return await selected.ReadAsync(cancellationToken).ConfigureAwait(false)
            && selected.GetString(0) == request.Tenant && selected.GetGuid(1) == request.InvocationId;
    }

    internal async Task CloseWorkflowPendingAsync(
        NpgsqlTransaction transaction, AllocationRequest request, CancellationToken cancellationToken)
    {
        await this.LockPoolAsync(transaction, request, cancellationToken).ConfigureAwait(false);
        await ReleaseWorkflowPendingAsync(transaction, request, false, cancellationToken).ConfigureAwait(false);
    }

    internal static async Task CloseScheduledPendingAsync(NpgsqlTransaction transaction,
        IReadOnlyList<ScheduledPendingIdentity> scheduled, CancellationToken cancellationToken)
    {
        if (scheduled.Count == 0)
        {
            return;
        }

        // The caller holds the occurrence locks, so a late delivery cannot reserve these rows again.
        await using var close = Command(transaction, """
            DELETE FROM strategos_allocation.workflow_pending AS p
            USING strategos_allocation.intent AS i, unnest($1::text[], $2::text[], $3::bigint[], $4::uuid[], $5::text[])
                AS occurrence(tenant, scope, generation, invocation, operation)
            WHERE p.tenant = i.tenant AND p.invocation_id = i.invocation_id AND i.fairness_key IS NOT NULL
                AND i.tenant = occurrence.tenant AND i.scope = occurrence.scope AND i.generation = occurrence.generation
                AND i.invocation_id = occurrence.invocation AND i.operation_key = occurrence.operation
            """, scheduled.Select(item => item.Tenant).ToArray(), scheduled.Select(item => item.Scope).ToArray(),
            scheduled.Select(item => item.Generation).ToArray(), scheduled.Select(item => item.InvocationId).ToArray(),
            scheduled.Select(item => item.OperationKey).ToArray());
        await close.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task ReleaseWorkflowPendingAsync(
        NpgsqlTransaction transaction, AllocationRequest request, bool admitted, CancellationToken cancellationToken)
    {
        await using (var delete = Command(transaction, """
            DELETE FROM strategos_allocation.workflow_pending WHERE tenant = $1 AND invocation_id = $2
            """, request.Tenant, request.InvocationId))
        {
            await delete.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        if (admitted)
        {
            await using var advance = Command(transaction, """
                UPDATE strategos_allocation.pool SET last_workflow_tenant = $2 WHERE pool = $1
                """, request.Pool, request.Tenant);
            await advance.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
