using System.Buffers;
using System.Data;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

using Npgsql;
using NpgsqlTypes;

using Bifrost.Execution;

namespace Bifrost.Durable.Allocation;

/// <summary>An admitted workflow allocation and its optional initial worker lease.</summary>
/// <param name="Tenant">Authorized tenant that owns the work.</param>
/// <param name="InvocationId">Visit that owns the allocation.</param>
/// <param name="WorkId">Allocated work identifier.</param>
/// <param name="AdmittedAt">Database admission timestamp.</param>
/// <param name="Lease">Initial worker lease when claimed together with admission.</param>
/// <param name="Rank">persisted dispatch rank used by relaxed priority queues.</param>
public sealed record AllocatedWorkGrant(
    string Tenant,
    Guid InvocationId,
    Guid WorkId,
    DateTimeOffset AdmittedAt,
    AllocationLease? Lease = null,
    long Rank = 0)
{
    internal (Guid WorkId, Guid LeaseId)? ActiveLeaseOverride { get; set; }

    internal object? DirectSingleSlotRunToken { get; set; }

    internal bool CompletedInline { get; set; }

    /// <summary>Gets or sets an optional pre-hydrated in-memory grant payload attached directly at kernel admission.</summary>
    internal object? ResidentPayload { get; set; }

    /// <summary>Gets or sets the durable prior attempt count restored when a sweeper reclaims an expired or yielded lease.</summary>
    internal int? RecoveredAttempt { get; set; }
    /// <summary>Gets or sets a value indicating whether a workflow slot holds the pool place for this lease.</summary>
    internal bool KernelLease { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the grant runs a step of a workflow run. The server sets it when it knows
    /// the payload. A fault of such a grant leaves the lease as it is, so the recovery takes the step.
    /// </summary>
    internal bool WorkflowStep { get; set; }
}

/// <summary>One leased work outcome submitted in a completion or handoff batch.</summary>
/// <param name="Tenant">Authorized tenant that owns the work.</param>
/// <param name="WorkId">Allocated work identifier.</param>
/// <param name="LeaseId">Active worker lease fence token.</param>
/// <param name="Outcome">Terminal worker disposition.</param>
public readonly record struct AllocationCompletionItem(
    string Tenant,
    Guid WorkId,
    Guid LeaseId,
    AllocationOutcome Outcome);

/// <summary>A newly applied outcome recorded by a batch completion or handoff.</summary>
/// <param name="Tenant">Authorized tenant that owns the work.</param>
/// <param name="WorkId">Allocated work identifier.</param>
/// <param name="Revision">Committed outcome revision.</param>
/// <param name="RecordedAt">Database timestamp of the outcome.</param>
public sealed record AppliedOutcomeItem(
    string Tenant,
    Guid WorkId,
    long Revision,
    DateTimeOffset RecordedAt);

/// <summary>Outcomes applied and replacement workflow allocations granted in one atomic handoff.</summary>
/// <param name="Completed">Lease completions newly applied by the batch.</param>
/// <param name="Granted">Replacement workflow allocations admitted in the same commit.</param>
public sealed record AllocationHandoffResult(
    IReadOnlyList<AppliedOutcomeItem> Completed,
    IReadOnlyList<AllocatedWorkGrant> Granted);

public sealed partial class PostgresAllocator
{
    internal const string GrantBatchSql = """
        SELECT tenant, invocation_id, work_id, admitted_at, lease_id, payload, lease_expires_at
        FROM (SELECT $1::text AS queue WHERE bifrost_allocation.allow_grant($1) OFFSET 0) gate
        CROSS JOIN LATERAL bifrost_allocation.grant_workflow_batch(gate.queue, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
        """;

    /// <summary>Claims the next <c>$2</c> eligible <c>Fifo</c> rows of pool <c>$1</c> in position order.</summary>
    /// <remarks>
    /// Migration 36 pins the generic plan and locks both the pending row and its intent.
    /// Under READ COMMITTED the statement snapshot can predate a wait on the pool lock.
    /// The row locks force a recheck before an inline handler can run a step already leased by another host.
    /// </remarks>
    internal const string LockWakeFifoSql = """
        SELECT tenant, invocation_id, work_id, admitted_at, lease_id, payload, lease_expires_at
        FROM (SELECT $1::text AS queue WHERE bifrost_allocation.allow_grant($1) OFFSET 0) gate
        CROSS JOIN LATERAL bifrost_allocation.lock_wake_fifo(gate.queue, $2, $3, $4)
        """;

    internal const string FinalizeWakeFifoSucceededSql = """
        /* complete_workflow_batch */
        SELECT bifrost_allocation.finish_wake_fifo($1, $2, $3, $4, $5, $6, $7)
        """;

    internal const string FinalizeWakeFifoLeaseSql = """
        WITH retired AS (
            DELETE FROM bifrost_allocation.workflow_pending AS wp
            USING unnest($1::text[], $2::uuid[]) AS u(tn, inv)
            WHERE wp.tenant = u.tn AND wp.invocation_id = u.inv
        )
        UPDATE bifrost_allocation.intent AS i
        SET work_id = u.wid,
            admitted_at = u.adm,
            ever_leased = true,
            fast_claim = true,
            fast_lease_id = u.lid,
            external_recheck_at = NULL,
            lease_id = u.lid,
            lease_expires_at = u.exp,
            receipt_replay_until = CASE WHEN $7::interval > interval '0' THEN u.adm + $7::interval ELSE i.receipt_replay_until END
        FROM unnest($1::text[], $2::uuid[], $3::uuid[], $4::uuid[], $5::timestamptz[], $6::timestamptz[])
            AS u(tn, inv, wid, lid, adm, exp)
        WHERE i.tenant = u.tn AND i.invocation_id = u.inv AND i.work_id IS NULL
        """;

    internal const string CompleteBatchSql = """
        SELECT tenant, work_id, revision, recorded_at
        FROM bifrost_allocation.complete_workflow_batch($1, $2, $3, $4, $5, $6)
        """;

    internal const string HasPermitFenceProbeSql =
        "SELECT pg_catalog.to_regprocedure('bifrost_allocation.find_unconfirmed_effect_permits(text[],uuid[],uuid[])') IS NOT NULL";

    internal const string CompleteInlineClaimPre0044Sql = """
        /* complete_workflow_batch */
        WITH timing AS MATERIALIZED (SELECT clock_timestamp() AS now),
        upd AS MATERIALIZED (
            UPDATE bifrost_allocation.intent AS i
            SET external_recheck_at = NULL,
                outcome_kind = u.kd,
                revision = i.revision + 1,
                lease_id = NULL,
                lease_expires_at = NULL,
                completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN timing.now ELSE i.completed_at END,
                result_reference = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN NULLIF(u.res, '') ELSE i.result_reference END,
                outcome_reason = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN NULLIF(u.rsn, '') ELSE i.outcome_reason END
            FROM (
                SELECT DISTINCT ON (a.tn, a.wid)
                    a.tn, a.wid, a.lid, a.kd, a.res, a.rsn
                FROM unnest($1::text[], $2::uuid[], $3::uuid[], $4::smallint[], $5::text[], $6::text[])
                    WITH ORDINALITY AS a(tn, wid, lid, kd, res, rsn, ord)
                WHERE a.lid <> '00000000-0000-0000-0000-000000000000'::uuid
                  AND a.kd IN (1, 2, 4)
                  AND (a.kd = 1) = (NULLIF(a.res, '') IS NOT NULL)
                ORDER BY a.tn, a.wid, a.ord
            ) AS u, timing
            WHERE i.tenant = u.tn
              AND i.work_id = u.wid
              AND i.lease_id = u.lid
              AND i.outcome_kind IS NULL
              AND i.lease_expires_at > timing.now
              AND EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = i.tenant
                    AND g.scope = i.scope
                    AND g.generation = i.generation)
            RETURNING i.tenant, i.work_id, i.revision, u.kd, NULLIF(u.res, '') AS res, NULLIF(u.rsn, '') AS rsn, u.lid, timing.now, i.fast_claim, i.fast_lease_id
        ),
        written AS (
            INSERT INTO bifrost_allocation.outcome
                (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
            SELECT tenant, work_id, revision, kd, res, rsn, lid, now
            FROM upd
            WHERE NOT (fast_claim AND fast_lease_id IS NOT NULL AND revision = 1)
        )
        SELECT tenant, work_id, revision, now AS recorded_at
        FROM upd
        """;

    internal const string CompleteInlineClaimSql = """
        /* complete_workflow_batch */
        WITH timing AS MATERIALIZED (SELECT clock_timestamp() AS now),
        candidates AS MATERIALIZED (
            SELECT i.tenant,
                   i.invocation_id,
                   i.work_id,
                   u.lid,
                   u.kd,
                   u.res,
                   u.rsn
            FROM (
                SELECT DISTINCT ON (a.tn, a.wid)
                    a.tn, a.wid, a.lid, a.kd, a.res, a.rsn
                FROM unnest($1::text[], $2::uuid[], $3::uuid[], $4::smallint[], $5::text[], $6::text[])
                    WITH ORDINALITY AS a(tn, wid, lid, kd, res, rsn, ord)
                WHERE a.lid <> '00000000-0000-0000-0000-000000000000'::uuid
                  AND a.kd IN (1, 2, 4)
                  AND (a.kd = 1) = (NULLIF(a.res, '') IS NOT NULL)
                ORDER BY a.tn, a.wid, a.ord
            ) AS u
            JOIN bifrost_allocation.intent AS i
              ON i.tenant = u.tn
             AND i.work_id = u.wid
            CROSS JOIN timing
            WHERE i.lease_id = u.lid
              AND i.outcome_kind IS NULL
              AND i.lease_expires_at > timing.now
              AND EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = i.tenant
                    AND g.scope = i.scope
                    AND g.generation = i.generation)
            ORDER BY i.tenant, i.work_id
            FOR NO KEY UPDATE OF i
        ),
        unconfirmed AS MATERIALIZED (
            SELECT fp.tenant, fp.work_id
            FROM (
                SELECT coalesce(array_agg(c.tenant), '{}'::text[]) AS tns,
                       coalesce(array_agg(c.invocation_id), '{}'::uuid[]) AS invs,
                       coalesce(array_agg(c.work_id), '{}'::uuid[]) AS wids
                FROM candidates AS c
                WHERE c.kd = 1
            ) AS batch
            CROSS JOIN LATERAL bifrost_allocation.find_unconfirmed_effect_permits(batch.tns, batch.invs, batch.wids) AS fp
        ),
        fenced AS (
            SELECT c.tenant,
                   c.work_id,
                   c.lid,
                   CASE WHEN uc.work_id IS NOT NULL THEN 4::smallint ELSE c.kd END AS kd,
                   CASE WHEN uc.work_id IS NOT NULL THEN NULL::text ELSE NULLIF(NULLIF(c.res, ''), '{}') END AS res,
                   CASE WHEN uc.work_id IS NOT NULL THEN 'UnconfirmedExternalEffectPermit'::text ELSE NULLIF(c.rsn, '') END AS rsn
            FROM candidates AS c
            LEFT JOIN unconfirmed AS uc
              ON uc.tenant = c.tenant AND uc.work_id = c.work_id
        ),
        upd AS MATERIALIZED (
            UPDATE bifrost_allocation.intent AS i
            SET external_recheck_at = NULL,
                outcome_kind = f.kd,
                revision = i.revision + 1,
                lease_id = NULL,
                lease_expires_at = NULL,
                completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN timing.now ELSE i.completed_at END,
                result_reference = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN f.res ELSE i.result_reference END,
                outcome_reason = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN f.rsn ELSE i.outcome_reason END
            FROM fenced AS f, timing
            WHERE i.tenant = f.tenant
              AND i.work_id = f.work_id
              AND i.lease_id = f.lid
              AND i.outcome_kind IS NULL
              AND i.lease_expires_at > timing.now
            RETURNING i.tenant, i.work_id, i.revision, f.kd, f.res, f.rsn, f.lid, timing.now, i.fast_claim, i.fast_lease_id
        ),
        written AS (
            INSERT INTO bifrost_allocation.outcome
                (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
            SELECT tenant, work_id, revision, kd, res, rsn, lid, now
            FROM upd
            WHERE NOT (fast_claim AND fast_lease_id IS NOT NULL AND revision = 1)
        )
        SELECT tenant, work_id, revision, now AS recorded_at
        FROM upd
        """;

    internal const string HandoffBatchSql = """
        SELECT finished, tenant, invocation_id, work_id, revision, timestamp_utc, lease_id, payload, lease_expires_at
        FROM bifrost_allocation.handoff_workflow_batch(
            $1, $2, $3, $4, $5, $6, $7, CASE WHEN bifrost_allocation.allow_grant($7) THEN $8::integer ELSE 0 END, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22)
        """;

    /// <summary>Applies <c>Fifo</c> completions and claims their replacements in position order.</summary>
    /// <remarks>Store migration 36 holds the statement and pins it to a cached generic plan.</remarks>
    internal const string HandoffFastFifoSql = """
        SELECT finished, tenant, invocation_id, work_id, revision, timestamp_utc, lease_id, payload, lease_expires_at
        FROM bifrost_allocation.handoff_fast_fifo($1, $2, $3, $4, $5, $6, $7, CASE WHEN bifrost_allocation.allow_grant($7) THEN $8::integer ELSE 0 END, $9, $10, $11, $12)
        """;

    internal const string SweepIdleTurnsSql = """
        SELECT bifrost_allocation.sweep_idle_key_turns($1, 256)
        """;

    internal const string EnsurePoolShardsSql = """
        SELECT bifrost_allocation.ensure_pool_shards($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
        """;

    /// <summary>Read-only check whether any reservation of the pool is still waiting for a grant.</summary>
    internal const string PoolHasPendingSql = """
        SELECT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE pool = $1)
        """;

    // Sets synchronous_commit for the statement's implicit transaction only. If the planner skips the setting (an empty
    // grant), the statement commits synchronously, which is the safe direction.
    internal static string WithAsynchronousCommit(string grantSql) => $"""
        WITH async_commit AS MATERIALIZED (SELECT set_config('synchronous_commit', 'off', true) AS setting)
        SELECT g.* FROM async_commit CROSS JOIN LATERAL ({grantSql}) AS g
        """;

    internal const string GrantRelaxedShardSql = """
        SELECT tenant, invocation_id, work_id, admitted_at, lease_id, payload, lease_expires_at, dispatch_rank, assigned_shard
        FROM bifrost_allocation.grant_relaxed_shard_batch($1, $2, $3, $4, $5, $6, $7, $8)
        """;

    internal const string CompleteRelaxedShardSql = """
        SELECT tenant, work_id, revision, recorded_at
        FROM bifrost_allocation.complete_relaxed_shard_batch($1, $2, $3, $4, $5, $6, $7)
        """;

    /// <summary>
    /// Sets <c>bifrost.relaxed_collapse</c> for the session to the pool's full stripe range, or clears it. Migration 35
    /// makes the shard grant and handoff read it.
    /// </summary>
    internal const string SetRelaxedCollapseSql = """
        SELECT set_config(
            'bifrost.relaxed_collapse',
            CASE WHEN $2 THEN coalesce($1 || '|' || min(ps.stripe_start)::text || '|' || max(ps.stripe_end)::text, '') ELSE '' END,
            false)
        FROM bifrost_allocation.pool_shard AS ps
        WHERE ps.pool = $1
        """;

    internal const string HandoffRelaxedShardSql = """
        SELECT finished, tenant, invocation_id, work_id, revision, timestamp_utc, lease_id, payload, lease_expires_at, dispatch_rank, assigned_shard
        FROM bifrost_allocation.handoff_relaxed_shard_batch($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
        """;

    /// <summary>Computes one shard's share of pool-wide fairness key concurrency when expanded across <paramref name="shardCount"/> shards.</summary>
    internal static int GetRelaxedShardKeyCapacity(int poolKeyCapacity, int shardIndex, int shardCount)
    {
        if (poolKeyCapacity <= 0)
        {
            return 0;
        }

        if (shardCount <= 1)
        {
            return poolKeyCapacity;
        }

        return Math.Max(1, (poolKeyCapacity / shardCount) + (shardIndex < (poolKeyCapacity % shardCount) ? 1 : 0));
    }

    /// <summary>Grants up to <paramref name="maxCount"/> eligible workflow reservations in policy order.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="pool">Execution pool.</param>
    /// <param name="maxCount">Maximum allocations to grant.</param>
    /// <param name="limits">Configured pool limits and dispatch policy.</param>
    /// <param name="leaseDuration">Optional initial worker lease duration when claiming together with admission.</param>
    /// <param name="cancellationToken">Cancellation for the batch grant.</param>
    /// <returns>The ordered prefix of granted workflow allocations.</returns>
    public Task<IReadOnlyList<AllocatedWorkGrant>> GrantBatchAsync(
        NpgsqlTransaction transaction,
        string pool,
        int maxCount,
        AllocationLimits limits,
        TimeSpan? leaseDuration = null,
        CancellationToken cancellationToken = default)
    {
        var connection = RequireReadCommittedConnection(transaction);
        return ExecuteGrantBatchAsync(connection, transaction, pool, maxCount, limits, leaseDuration, cancellationToken);
    }

    /// <summary>Grants up to <paramref name="maxCount"/> eligible workflow reservations in a single autocommit round-trip.</summary>
    /// <param name="connection">An open PostgreSQL connection; executes in autocommit mode unless an ambient transaction is already active on the connection.</param>
    /// <param name="pool">Execution pool.</param>
    /// <param name="maxCount">Maximum allocations to grant.</param>
    /// <param name="limits">Configured pool limits and dispatch policy.</param>
    /// <param name="leaseDuration">Optional initial worker lease duration when claiming together with admission.</param>
    /// <param name="cancellationToken">Cancellation for the batch grant.</param>
    /// <returns>The ordered prefix of granted workflow allocations.</returns>
    public Task<IReadOnlyList<AllocatedWorkGrant>> GrantBatchAsync(
        NpgsqlConnection connection,
        string pool,
        int maxCount,
        AllocationLimits limits,
        TimeSpan? leaseDuration = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        return ExecuteGrantBatchAsync(connection, null, pool, maxCount, limits, leaseDuration, cancellationToken);
    }

    /// <summary>Applies a batch of unexpired worker lease completions in one set-based write.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="completions">Candidate worker completions.</param>
    /// <param name="cancellationToken">Cancellation for the batch completion.</param>
    /// <returns>The completions that matched an active generation and unexpired lease.</returns>
    public Task<IReadOnlyList<AppliedOutcomeItem>> CompleteBatchAsync(
        NpgsqlTransaction transaction,
        IReadOnlyList<AllocationCompletionItem> completions,
        CancellationToken cancellationToken = default)
    {
        var connection = RequireReadCommittedConnection(transaction);
        return ExecuteCompleteBatchAsync(connection, transaction, completions, cancellationToken);
    }

    /// <summary>Applies a batch of unexpired worker lease completions in a single round-trip (autocommit unless an ambient transaction is active on <paramref name="connection"/>).</summary>
    /// <param name="connection">An open PostgreSQL connection; joins an active transaction on the connection if one is open.</param>
    /// <param name="completions">Candidate worker completions.</param>
    /// <param name="cancellationToken">Cancellation for the batch completion.</param>
    /// <returns>The completions that matched an active generation and unexpired lease.</returns>
    public Task<IReadOnlyList<AppliedOutcomeItem>> CompleteBatchAsync(
        NpgsqlConnection connection,
        IReadOnlyList<AllocationCompletionItem> completions,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        return ExecuteCompleteBatchAsync(connection, null, completions, cancellationToken);
    }

    /// <summary>Completes finished worker leases and grants replacement workflow allocations in the same commit.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="completions">Candidate worker completions for <paramref name="pool"/>.</param>
    /// <param name="pool">Execution pool.</param>
    /// <param name="maxGrants">Upper bound on replacement workflow grants.</param>
    /// <param name="limits">Configured pool limits and dispatch policy.</param>
    /// <param name="leaseDuration">Optional initial worker lease duration for replacement grants.</param>
    /// <param name="replaceAcceptedOnly">When true, caps replacement grants to the number of newly applied completions.</param>
    /// <param name="cancellationToken">Cancellation for the handoff.</param>
    /// <returns>Applied outcomes and replacement workflow grants.</returns>
    public Task<AllocationHandoffResult> HandoffBatchAsync(
        NpgsqlTransaction transaction,
        IReadOnlyList<AllocationCompletionItem> completions,
        string pool,
        int maxGrants,
        AllocationLimits limits,
        TimeSpan? leaseDuration = null,
        bool replaceAcceptedOnly = true,
        CancellationToken cancellationToken = default)
    {
        var connection = RequireReadCommittedConnection(transaction);
        return ExecuteHandoffBatchAsync(
            connection, transaction, completions, pool, maxGrants, limits, leaseDuration, replaceAcceptedOnly, cancellationToken);
    }

    /// <summary>Completes finished worker leases and grants replacement workflow allocations in a single round-trip (autocommit unless an ambient transaction is active on <paramref name="connection"/>).</summary>
    /// <param name="connection">An open PostgreSQL connection; joins an active transaction on the connection if one is open.</param>
    /// <param name="completions">Candidate worker completions for <paramref name="pool"/>.</param>
    /// <param name="pool">Execution pool.</param>
    /// <param name="maxGrants">Upper bound on replacement workflow grants.</param>
    /// <param name="limits">Configured pool limits and dispatch policy.</param>
    /// <param name="leaseDuration">Optional initial worker lease duration for replacement grants.</param>
    /// <param name="replaceAcceptedOnly">When true, caps replacement grants to the number of newly applied completions.</param>
    /// <param name="cancellationToken">Cancellation for the handoff.</param>
    /// <returns>Applied outcomes and replacement workflow grants.</returns>
    public Task<AllocationHandoffResult> HandoffBatchAsync(
        NpgsqlConnection connection,
        IReadOnlyList<AllocationCompletionItem> completions,
        string pool,
        int maxGrants,
        AllocationLimits limits,
        TimeSpan? leaseDuration = null,
        bool replaceAcceptedOnly = true,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        return ExecuteHandoffBatchAsync(
            connection, null, completions, pool, maxGrants, limits, leaseDuration, replaceAcceptedOnly, cancellationToken);
    }

    internal static void ValidateBatchGrantInputs(
        string pool, int maxCount, AllocationLimits limits, TimeSpan? leaseDuration, out RelaxedDispatchTopology? topology)
    {
        ValidateKey(pool, nameof(pool));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);
        ValidateLimits(limits);
        if (leaseDuration is { } duration)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(duration, TimeSpan.FromMicroseconds(1));
        }

        topology = limits.RelaxedPriority?.Bind();
    }

    internal static void PackCompletions(
        IReadOnlyList<AllocationCompletionItem> completions,
        out string[] tenants,
        out Guid[] workIds,
        out Guid[] leaseIds,
        out short[] kinds,
        out string[] results,
        out string[] reasons)
    {
        ArgumentNullException.ThrowIfNull(completions);
        int count = completions.Count;
        tenants = new string[count];
        workIds = new Guid[count];
        leaseIds = new Guid[count];
        kinds = new short[count];
        results = new string[count];
        reasons = new string[count];
        PackCompletionsInto(completions, tenants, workIds, leaseIds, kinds, results, reasons);
    }

    internal static void PackCompletionsInto(
        IReadOnlyList<AllocationCompletionItem> completions,
        Span<string> tenants,
        Span<Guid> workIds,
        Span<Guid> leaseIds,
        Span<short> kinds,
        Span<string> results,
        Span<string> reasons)
    {
        ArgumentNullException.ThrowIfNull(completions);
        if (completions is AllocationCompletionItem[] array)
        {
            PackCompletionsSpan(array, tenants, workIds, leaseIds, kinds, results, reasons);
            return;
        }

        if (completions is List<AllocationCompletionItem> list)
        {
            PackCompletionsSpan(CollectionsMarshal.AsSpan(list), tenants, workIds, leaseIds, kinds, results, reasons);
            return;
        }

        int count = completions.Count;
        for (int i = 0; i < count; i++)
        {
            UnpackAndValidateCompletion(
                completions[i],
                out tenants[i],
                out workIds[i],
                out leaseIds[i],
                out kinds[i],
                out results[i],
                out reasons[i]);
        }
    }

    internal static AllocatedWorkGrant ReadBatchGrantRow(NpgsqlDataReader reader, int offset, bool hasLease)
    {
        string tenant = reader.GetString(offset);
        Guid invocationId = reader.GetGuid(offset + 1);
        Guid workId = reader.GetGuid(offset + 2);
        DateTimeOffset admittedAt = AsUtc(reader.GetDateTime(offset + 3));
        AllocationLease? lease = !hasLease
            ? null
            : new AllocationLease(
                workId,
                reader.GetGuid(offset + 4),
                AsUtc(reader.GetDateTime(offset + 6)),
                reader.GetString(offset + 5));
        return new AllocatedWorkGrant(tenant, invocationId, workId, admittedAt, lease);
    }

    private static void PackCompletionsSpan(
        ReadOnlySpan<AllocationCompletionItem> items,
        Span<string> tenants,
        Span<Guid> workIds,
        Span<Guid> leaseIds,
        Span<short> kinds,
        Span<string> results,
        Span<string> reasons)
    {
        for (int i = 0; i < items.Length; i++)
        {
            UnpackAndValidateCompletion(
                items[i],
                out tenants[i],
                out workIds[i],
                out leaseIds[i],
                out kinds[i],
                out results[i],
                out reasons[i]);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    [SuppressMessage("Usage", "CA2208:Instantiate argument exceptions correctly", Justification = "The parameter name is the public batch argument this private helper validates.")]
    private static void UnpackAndValidateCompletion(
        in AllocationCompletionItem item,
        out string tenant,
        out Guid workId,
        out Guid leaseId,
        out short kind,
        out string result,
        out string reason)
    {
        ValidateKey(item.Tenant, "completions");
        ValidateId(item.WorkId, "completions");
        ValidateId(item.LeaseId, "completions");
        var outcome = item.Outcome;
        ValidateOutcome(outcome);
        if (outcome.Kind is AllocationOutcomeKind.Cancelled or AllocationOutcomeKind.Superseded)
        {
            throw new ArgumentException("Worker leases cannot record cancellation or supersession.", "completions");
        }

        tenant = item.Tenant;
        workId = item.WorkId;
        leaseId = item.LeaseId;
        kind = (short)outcome.Kind;
        result = outcome.ResultReference ?? string.Empty;
        reason = outcome.Reason ?? string.Empty;
    }

    private static NpgsqlConnection RequireReadCommittedConnection(NpgsqlTransaction transaction)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var connection = transaction.Connection ?? throw new InvalidOperationException("The transaction must be active.");
        if (transaction.IsolationLevel != IsolationLevel.ReadCommitted)
        {
            throw new InvalidOperationException("Allocation requires a read-committed transaction.");
        }

        return connection;
    }

    private static async Task<IReadOnlyList<AllocatedWorkGrant>> ExecuteGrantBatchAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string pool,
        int maxCount,
        AllocationLimits limits,
        TimeSpan? leaseDuration,
        CancellationToken cancellationToken)
    {
        ValidateBatchGrantInputs(pool, maxCount, limits, leaseDuration, out var topology);
        if (limits.Capacity is not null)
            return (await CapacityHandoffAsync(connection, transaction, [], pool, maxCount, limits, leaseDuration, false, cancellationToken)).Granted;

        await using var command = new NpgsqlCommand(GrantBatchSql, connection, transaction);
        AddGrantParameters(command, pool, maxCount, limits, topology, leaseDuration);
        try
        {
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            var grants = new List<AllocatedWorkGrant>(Math.Min(maxCount, 64));
            bool hasLease = leaseDuration.HasValue;
            while (await reader.ReadAsync(cancellationToken))
            {
                grants.Add(ReadBatchGrantRow(reader, 0, hasLease));
            }

            return grants;
        }
        catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
        {
            throw new InvalidOperationException(exception.MessageText, exception);
        }
    }

    private static async Task<IReadOnlyList<AppliedOutcomeItem>> ExecuteCompleteBatchAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        IReadOnlyList<AllocationCompletionItem> completions,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(completions);
        int count = completions.Count;
        if (count == 0)
        {
            return [];
        }

        string[] tenants = ArrayPool<string>.Shared.Rent(count);
        Guid[] workIds = ArrayPool<Guid>.Shared.Rent(count);
        Guid[] leaseIds = ArrayPool<Guid>.Shared.Rent(count);
        short[] kinds = ArrayPool<short>.Shared.Rent(count);
        string[] results = ArrayPool<string>.Shared.Rent(count);
        string[] reasons = ArrayPool<string>.Shared.Rent(count);
        try
        {
            PackCompletionsInto(
                completions,
                tenants.AsSpan(0, count),
                workIds.AsSpan(0, count),
                leaseIds.AsSpan(0, count),
                kinds.AsSpan(0, count),
                results.AsSpan(0, count),
                reasons.AsSpan(0, count));
            await using var command = new NpgsqlCommand(CompleteBatchSql, connection, transaction);
            AddCompletionSegmentParameters(command, count, tenants, workIds, leaseIds, kinds, results, reasons);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            var applied = new List<AppliedOutcomeItem>(count);
            while (await reader.ReadAsync(cancellationToken))
            {
                applied.Add(new AppliedOutcomeItem(
                    reader.GetString(0),
                    reader.GetGuid(1),
                    reader.GetInt64(2),
                    AsUtc(reader.GetDateTime(3))));
            }

            return applied;
        }
        finally
        {
            ReturnPooledCompletionArrays(count, tenants, workIds, leaseIds, kinds, results, reasons);
        }
    }

    private static async Task<AllocationHandoffResult> ExecuteHandoffBatchAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        IReadOnlyList<AllocationCompletionItem> completions,
        string pool,
        int maxGrants,
        AllocationLimits limits,
        TimeSpan? leaseDuration,
        bool replaceAcceptedOnly,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(completions);
        ValidateKey(pool, nameof(pool));
        ArgumentOutOfRangeException.ThrowIfNegative(maxGrants);
        ValidateLimits(limits);
        if (leaseDuration is { } duration)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(duration, TimeSpan.FromMicroseconds(1));
        }

        int count = completions.Count;
        if (count == 0)
        {
            return new AllocationHandoffResult([], []);
        }

        if (limits.Capacity is not null)
            return await CapacityHandoffAsync(connection, transaction, completions, pool, maxGrants, limits, leaseDuration, replaceAcceptedOnly, cancellationToken);

        var topology = limits.RelaxedPriority?.Bind();
        string[] tenants = ArrayPool<string>.Shared.Rent(count);
        Guid[] workIds = ArrayPool<Guid>.Shared.Rent(count);
        Guid[] leaseIds = ArrayPool<Guid>.Shared.Rent(count);
        short[] kinds = ArrayPool<short>.Shared.Rent(count);
        string[] results = ArrayPool<string>.Shared.Rent(count);
        string[] reasons = ArrayPool<string>.Shared.Rent(count);
        try
        {
            PackCompletionsInto(
                completions,
                tenants.AsSpan(0, count),
                workIds.AsSpan(0, count),
                leaseIds.AsSpan(0, count),
                kinds.AsSpan(0, count),
                results.AsSpan(0, count),
                reasons.AsSpan(0, count));
            await using var command = new NpgsqlCommand(HandoffBatchSql, connection, transaction);
            AddCompletionSegmentParameters(command, count, tenants, workIds, leaseIds, kinds, results, reasons);
            AddTextParam(command, pool);
            AddIntParam(command, maxGrants);
            AddBoolParam(command, replaceAcceptedOnly);
            AddPoolPolicyParameters(command, limits, topology, leaseDuration);
            try
            {
                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                var completed = new List<AppliedOutcomeItem>(count);
                var granted = new List<AllocatedWorkGrant>(Math.Min(maxGrants, 64));
                bool hasLease = leaseDuration.HasValue;
                while (await reader.ReadAsync(cancellationToken))
                {
                    if (reader.GetBoolean(0))
                    {
                        completed.Add(new AppliedOutcomeItem(
                            reader.GetString(1),
                            reader.GetGuid(3),
                            reader.GetInt64(4),
                            AsUtc(reader.GetDateTime(5))));
                    }
                    else
                    {
                        Guid workId = reader.GetGuid(3);
                        AllocationLease? lease = !hasLease
                            ? null
                            : new AllocationLease(
                                workId,
                                reader.GetGuid(6),
                                AsUtc(reader.GetDateTime(8)),
                                reader.GetString(7));
                        granted.Add(new AllocatedWorkGrant(
                            reader.GetString(1),
                            reader.GetGuid(2),
                            workId,
                            AsUtc(reader.GetDateTime(5)),
                            lease));
                    }
                }

                return new AllocationHandoffResult(completed, granted);
            }
            catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
            {
                throw new InvalidOperationException(exception.MessageText, exception);
            }
        }
        finally
        {
            ReturnPooledCompletionArrays(count, tenants, workIds, leaseIds, kinds, results, reasons);
        }
    }

    private static void AddGrantParameters(
        NpgsqlCommand command,
        string pool,
        int maxCount,
        AllocationLimits limits,
        RelaxedDispatchTopology? topology,
        TimeSpan? leaseDuration)
    {
        AddTextParam(command, pool);
        AddIntParam(command, maxCount);
        AddPoolPolicyParameters(command, limits, topology, leaseDuration);
    }

    private static void AddPoolPolicyParameters(
        NpgsqlCommand command,
        AllocationLimits limits,
        RelaxedDispatchTopology? topology,
        TimeSpan? leaseDuration)
    {
        AddIntParam(command, limits.Pool);
        AddIntParam(command, limits.PerTenant);
        AddIntParam(command, limits.FairnessKey?.Concurrency ?? 0);
        AddIntParam(command, limits.FairnessKey?.Pending ?? 0);
        AddTextParam(command, limits.OrderingIdentity);
        AddIntParam(command, topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion);
        AddIntParam(command, topology?.SizingInput ?? 0);
        AddBoolParam(command, topology?.ExplicitSizing ?? false);
        AddIntParam(command, topology?.StripeCount ?? 0);
        AddIntervalParam(command, limits.ReceiptRetention ?? TimeSpan.Zero);
        AddNullableIntervalParam(command, limits.MaximumAdmissionWindow);
        AddBoolParam(command, leaseDuration.HasValue);
        AddIntervalParam(command, leaseDuration ?? TimeSpan.Zero);
    }

    private static void AddCompletionSegmentParameters(
        NpgsqlCommand command,
        int count,
        string[] tenants,
        Guid[] workIds,
        Guid[] leaseIds,
        short[] kinds,
        string[] results,
        string[] reasons)
    {
        AddArraySegmentParam(command, NpgsqlDbType.Text, new ArraySegment<string>(tenants, 0, count));
        AddArraySegmentParam(command, NpgsqlDbType.Uuid, new ArraySegment<Guid>(workIds, 0, count));
        AddArraySegmentParam(command, NpgsqlDbType.Uuid, new ArraySegment<Guid>(leaseIds, 0, count));
        AddArraySegmentParam(command, NpgsqlDbType.Smallint, new ArraySegment<short>(kinds, 0, count));
        AddArraySegmentParam(command, NpgsqlDbType.Text, new ArraySegment<string>(results, 0, count));
        AddArraySegmentParam(command, NpgsqlDbType.Text, new ArraySegment<string>(reasons, 0, count));
    }

    private static void ReturnPooledCompletionArrays(
        int count,
        string[] tenants,
        Guid[] workIds,
        Guid[] leaseIds,
        short[] kinds,
        string[] results,
        string[] reasons)
    {
        tenants.AsSpan(0, count).Clear();
        results.AsSpan(0, count).Clear();
        reasons.AsSpan(0, count).Clear();
        ArrayPool<string>.Shared.Return(tenants);
        ArrayPool<Guid>.Shared.Return(workIds);
        ArrayPool<Guid>.Shared.Return(leaseIds);
        ArrayPool<short>.Shared.Return(kinds);
        ArrayPool<string>.Shared.Return(results);
        ArrayPool<string>.Shared.Return(reasons);
    }
}
