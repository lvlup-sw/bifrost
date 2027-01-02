using System.Text.Json;

using Bifrost.Collections;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Allocation;

// The existing pool ordering field is fenced at every reservation. Include the complete
// deployment so an untyped claim port can enforce the same limits after a process restart.
internal sealed record CapacityDeployment(int Pool, int PerTenant, int? PerKey, DurableVirtualPriority? Priority, TenantCapacityPolicy Policy)
{
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingDefault)]
    public int ContinuationBurst { get; init; }

    internal const string Prefix = "capacity.v1:";

    internal CapacityPlan Plan() => new(Policy, Pool, PerTenant, PerKey);

    internal static string Identity(AllocationLimits limits)
    {
        if (limits.FirstInFirstOut || limits.RelaxedPriority is not null || limits.VirtualPriority?.PoolWide == true)
            throw new ArgumentException("Capacity guarantees require exact tenant rotation.", nameof(limits));
        var policy = limits.Capacity!;
        var deployment = new CapacityDeployment(limits.Pool, limits.PerTenant, limits.FairnessKey?.Concurrency, limits.VirtualPriority, policy) { ContinuationBurst = limits.ContinuationBurst };
        _ = deployment.Plan();
        var sorted = policy with
        {
            Shares = [.. policy.Shares.OrderBy(item => item.Tenant, StringComparer.Ordinal).ThenBy(item => item.Key, StringComparer.Ordinal)],
        };
        return Prefix + JsonSerializer.Serialize(deployment with { Policy = sorted }, DurableDefaultJsonContext.Default.CapacityDeployment);
    }

    internal static CapacityDeployment Read(string identity) =>
        JsonSerializer.Deserialize(identity.AsSpan(Prefix.Length), DurableDefaultJsonContext.Default.CapacityDeployment)
        ?? throw new InvalidOperationException("Missing capacity policy.");
}

public sealed partial class PostgresAllocator
{
    // Admission counts outstanding allocations, including a deferred retry. Execution
    // counts live claims. Neither stage admits more than the hard ceiling. The pool
    // lock serializes both stages. Never wait on a second intent while holding it.
    private sealed class CapacityUse
    {
        private readonly Dictionary<(string Tenant, string? Key), int> counts = [];
        internal int Used { get; private set; }

        internal void Add(string tenant, string key, int count)
        {
            counts[(tenant, null)] = Count(tenant, null) + count;
            counts[(tenant, key)] = Count(tenant, key) + count;
            Used += count;
        }

        internal int Count(string tenant, string? key) => counts.GetValueOrDefault((tenant, key));
    }

    // Keep each intent lookup on both parts of its primary key. Before ANALYZE the
    // planner can otherwise start at intent and rescan a whole tenant per invocation.
    // OFFSET 0 preserves the correlation with the pending or open row.
    internal const string SelectCapacitySql = """
        WITH ready AS (
            SELECT DISTINCT ON (p.tenant, p.dispatch_key)
                p.tenant, p.dispatch_key, i.scope, i.generation, i.invocation_id,
                min(p.position) OVER (PARTITION BY p.tenant, p.dispatch_key) AS first_position
            FROM bifrost_allocation.workflow_pending p
            CROSS JOIN LATERAL (
                SELECT tenant, invocation_id, scope, generation, is_continuation, work_id, pruned_at, first_grant_after
                FROM bifrost_allocation.intent
                WHERE tenant = p.tenant AND invocation_id = p.invocation_id
                OFFSET 0
            ) AS i
            JOIN bifrost_allocation.generation g ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
            LEFT JOIN bifrost_allocation.workflow_key_turn k
                ON k.pool=p.pool AND k.tenant=p.tenant AND k.key=p.dispatch_key AND $3 > 0
            WHERE p.pool = $1 AND i.work_id IS NULL AND i.pruned_at IS NULL AND p.dispatch_deadline > statement_timestamp()
              AND (i.first_grant_after IS NULL OR i.first_grant_after <= statement_timestamp())
            ORDER BY p.tenant, p.dispatch_key, p.dispatch_rank,
                CASE WHEN $3 > 0 THEN i.is_continuation <> (coalesce(k.continuation_streak, 0) < $3) ELSE false END,
                p.position
        )
        SELECT r.tenant, r.dispatch_key, r.scope, r.generation, r.invocation_id
        FROM ready r LEFT JOIN bifrost_allocation.workflow_key_turn t
          ON t.pool = $1 AND t.tenant = r.tenant AND t.key = r.dispatch_key
        ORDER BY CASE WHEN $2::text IS NULL OR r.tenant > $2 THEN 0 ELSE 1 END,
                 r.tenant, greatest(r.first_position, t.last_turn), r.dispatch_key
        """;

    internal const string ClaimCapacitySql = """
        SELECT i.work_id, i.tenant, coalesce(i.fairness_key, ''),
               coalesce(i.lease_expires_at > statement_timestamp(), false)
        FROM bifrost_allocation.open_work o
        CROSS JOIN LATERAL (
            SELECT tenant, invocation_id, scope, generation, work_id, fairness_key, lease_expires_at, outcome_kind,
                   external_recheck_at, supervisor_retry_at, first_grant_after, ever_leased
            FROM bifrost_allocation.intent
            WHERE tenant = o.tenant AND invocation_id = o.invocation_id
            OFFSET 0
        ) AS i
        JOIN bifrost_allocation.generation g ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
        WHERE o.pool = $1 AND i.outcome_kind IS NULL
          AND (i.external_recheck_at IS NULL OR i.external_recheck_at <= statement_timestamp())
          AND (i.supervisor_retry_at IS NULL OR i.supervisor_retry_at <= statement_timestamp())
          AND (i.first_grant_after IS NULL OR i.ever_leased OR i.first_grant_after <= statement_timestamp())
        """;

    private static async Task<DispatchAddress?> SelectCapacityAsync(NpgsqlTransaction tx, string pool, AllocationLimits limits,
        PoolRotationCursor cursor, CancellationToken token)
    {
        var capacity = limits.Capacity ?? throw new InvalidOperationException("Capacity limits are required for capacity selection.");
        var plan = new CapacityPlan(capacity, limits.Pool, limits.PerTenant, limits.FairnessKey?.Concurrency);
        await using var batch = Batch(tx);
        var usage = new NpgsqlBatchCommand("""
            SELECT tenant, coalesce(fairness_key, ''), count(*)::integer
            FROM bifrost_allocation.open_work WHERE pool = $1 GROUP BY tenant, fairness_key
            """);
        PgParamBuilder.For(usage.Parameters).Text(pool);
        batch.BatchCommands.Add(usage);
        var command = new NpgsqlBatchCommand(SelectCapacitySql);
        PgParamBuilder.For(command.Parameters)
            .Text(pool)
            .Text(cursor.LastTenant)
            .Int(limits.ContinuationBurst);
        batch.BatchCommands.Add(command);
        var occupancy = new CapacityUse();
        await using var rows = await batch.ExecuteReaderAsync(token);
        while (await rows.ReadAsync(token)) occupancy.Add(rows.GetString(0), rows.GetString(1), rows.GetInt32(2));
        var snapshot = plan.Measure(limits.Pool, occupancy.Used, occupancy.Count);
        await rows.NextResultAsync(token);
        DispatchAddress? borrower = null;
        while (await rows.ReadAsync(token))
        {
            string tenant = rows.GetString(0);
            int rank = snapshot.Rank(tenant, rows.GetString(1));
            if (rank < 0 || (rank == 0 && borrower is not null)) continue;
            var address = new DispatchAddress(tenant, rows.GetString(2), rows.GetInt64(3), rows.GetGuid(4));
            if (rank == 1) return address;
            borrower = address;
        }

        return borrower;
    }

    private static async Task<bool> CanClaimCapacityAsync(NpgsqlTransaction tx, string pool, string identity, Guid id, CancellationToken token)
    {
        await using var locked = Command(tx, LockPoolOrderingSql, pool);
        if (await locked.ExecuteScalarAsync(token) is not string current || current != identity) return false;
        var deployed = CapacityDeployment.Read(current);
        var plan = deployed.Plan();
        var live = new CapacityUse();
        var waiting = new List<(Guid Work, string Tenant, string Key)>();
        await using var command = Command(tx, ClaimCapacitySql, pool);
        await using var rows = await command.ExecuteReaderAsync(token);
        while (await rows.ReadAsync(token))
        {
            if (rows.GetBoolean(3)) live.Add(rows.GetString(1), rows.GetString(2), 1);
            else waiting.Add((rows.GetGuid(0), rows.GetString(1), rows.GetString(2)));
        }

        var snapshot = plan.Measure(deployed.Pool, live.Used, live.Count);
        int own = -1;
        foreach (var item in waiting)
        {
            int rank = snapshot.Rank(item.Tenant, item.Key);
            if (item.Work == id) own = rank;
            if (rank == 1 && item.Work != id && own == 0) return false;
        }

        return own == 1 || (own == 0 && !waiting.Any(snapshot, static (snapshot, item) => snapshot.Rank(item.Tenant, item.Key) == 1));
    }

    // Re-enter the same locked selector after each grant. A fused batch must see the new
    // occupancy and rotation before assigning the next slot, including its own releases.
    // An idle poller yields a busy pool before its first grant. Handoffs with completions
    // retain their blocking lock to apply releases and replacements in one transaction.
    private static async Task<AllocationHandoffResult> CapacityHandoffAsync(NpgsqlConnection connection, NpgsqlTransaction? ambient,
        IReadOnlyList<AllocationCompletionItem> completions, string pool, int wanted, AllocationLimits limits, TimeSpan? duration,
        bool replaceOnly, CancellationToken token)
    {
        await using var owned = ambient is null ? await connection.BeginTransactionAsync(token) : null;
        var tx = ambient ?? owned ?? throw new InvalidOperationException("Expected active transaction.");
        var allocator = new PostgresAllocator();
        IReadOnlyList<AppliedOutcomeItem> applied = completions.Count == 0
            ? []
            : await ExecuteCompleteBatchAsync(connection, tx, completions, token);
        if (replaceOnly)
        {
            wanted = Math.Min(wanted, applied.Count);
        }

        var grants = new List<AllocatedWorkGrant>();
        var rankBox = new RankCaptureBox(new WorkflowGrantAuthorization(limits, DateTimeOffset.MaxValue));
        for (int i = 0; i < wanted; ++i)
        {
            var granted = await TryGrantOneCapacityTurnAsync(
                allocator,
                tx,
                pool,
                limits,
                duration,
                rankBox,
                skipBusyPool: i == 0 && completions.Count == 0,
                token);
            if (granted is null)
            {
                break;
            }

            grants.Add(granted);
        }

        if (owned is not null)
        {
            await FencedCommit.CommitOnceAsync(owned, token);
        }

        return new(applied, grants);
    }

    private static async Task<AllocatedWorkGrant?> TryGrantOneCapacityTurnAsync(
        PostgresAllocator allocator,
        NpgsqlTransaction tx,
        string pool,
        AllocationLimits limits,
        TimeSpan? duration,
        RankCaptureBox rankBox,
        bool skipBusyPool,
        CancellationToken token)
    {
        const string savepoint = "bifrost_capacity_turn";
        if (duration.HasValue)
        {
            await tx.SaveAsync(savepoint, token);
        }

        rankBox.ResetRank();
        var (address, admission) = await allocator.GrantAuthorizedWorkflowCoreAsync(
            tx,
            pool,
            limits,
            includeFacts: false,
            rankBox.AuthorizeCallback,
            static (authorize, winner, facts, ct) => authorize(winner, facts, ct),
            token,
            poolCeiling: null,
            rankBox.CaptureCallback,
            skipBusyPool);
        if (address is null || admission.Receipt is not { } receipt)
        {
            if (duration.HasValue)
            {
                await tx.ReleaseAsync(savepoint, token);
            }

            return null;
        }

        AllocationLease? lease = null;
        if (duration is { } lifetime)
        {
            lease = await allocator.ClaimAsync(tx, address.Tenant, receipt.WorkId, lifetime, token);
            if (lease is null)
            {
                await tx.RollbackAsync(savepoint, token);
                await tx.ReleaseAsync(savepoint, token);
                return null;
            }

            await tx.ReleaseAsync(savepoint, token);
        }

        return new(address.Tenant, address.InvocationId, receipt.WorkId, receipt.AdmittedAt, lease, rankBox.DispatchRank);
    }

    private sealed class RankCaptureBox
    {
        private readonly WorkflowGrantAuthorization authorization;

        public RankCaptureBox(WorkflowGrantAuthorization authorization)
        {
            this.authorization = authorization;
            this.CaptureCallback = this.Capture;
            this.AuthorizeCallback = this.Authorize;
        }

        public long DispatchRank { get; private set; }

        public Action<long> CaptureCallback { get; }

        public Func<DispatchAddress, PendingIntentFacts, CancellationToken, ValueTask<WorkflowGrantAuthorization?>> AuthorizeCallback { get; }

        public void ResetRank() => this.DispatchRank = 0;

        private void Capture(long rank) => this.DispatchRank = rank;

        private ValueTask<WorkflowGrantAuthorization?> Authorize(DispatchAddress address, PendingIntentFacts facts, CancellationToken ct) =>
            ValueTask.FromResult<WorkflowGrantAuthorization?>(this.authorization);
    }
}
