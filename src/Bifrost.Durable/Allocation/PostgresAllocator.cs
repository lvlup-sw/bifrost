using Bifrost.Schema;

using System.Buffers;
using System.Data;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;

using Npgsql;
using NpgsqlTypes;

using Bifrost.Execution;

namespace Bifrost.Durable.Allocation;

/// <summary>Allocates work using the caller's PostgreSQL transaction.</summary>
/// <remarks>All writes are staged. The caller owns commit, rollback and retries.</remarks>
/// <param name="observer">Optional execution checkpoints for fault injection.</param>
public sealed partial class PostgresAllocator(ITransactionObserver? observer = null)
{
    private const long PostgresEpochTicks = 630822816000000000L;
    private static readonly bool DisableInfinityConversions =
        AppContext.TryGetSwitch("Npgsql.DisableDateTimeInfinityConversions", out bool disabled) && disabled;

    private const string InsertGenerationSql = """
        INSERT INTO bifrost_allocation.generation AS current (tenant, scope, generation)
        VALUES ($1, $2, $3)
        ON CONFLICT (tenant, scope) DO UPDATE SET generation = EXCLUDED.generation
            WHERE current.generation <= EXCLUDED.generation
        """;

    private const string RetireGenerationSql = """
        WITH retired AS (
            UPDATE bifrost_allocation.intent AS i
            SET outcome_kind = 5, revision = revision + 1, lease_id = NULL, lease_expires_at = NULL
            WHERE i.tenant = $1 AND i.scope = $2 AND i.generation < $3
                AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL
            RETURNING i.tenant, i.work_id, i.invocation_id, i.revision
        ), recorded AS (
            INSERT INTO bifrost_allocation.outcome (tenant, work_id, revision, outcome_kind, reason, recorded_at)
            SELECT tenant, work_id, revision, 5, 'generation superseded', clock_timestamp() FROM retired
            RETURNING work_id, revision
        )
        SELECT retired.invocation_id, recorded.work_id, recorded.revision
        FROM retired JOIN recorded USING (work_id)
        ORDER BY retired.invocation_id
        """;

    private const string ReleaseSupersededPendingSql = """
        DELETE FROM bifrost_allocation.workflow_pending AS p
        USING bifrost_allocation.intent AS i
        WHERE p.tenant = i.tenant AND p.invocation_id = i.invocation_id
            AND i.tenant = $1 AND i.scope = $2 AND i.generation < $3
        """;

    // Lock the generation and stage the intent in one round trip. Zero means inserted, since generations are positive.
    private const string InsertIntentSql = """
        WITH owner AS MATERIALIZED (
            SELECT generation FROM bifrost_allocation.generation WHERE tenant=$1 AND scope=$3 FOR UPDATE
        ), recorded AS (
            INSERT INTO bifrost_allocation.intent
                (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline,
                 fairness_key, first_grant_after)
            SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11 FROM owner WHERE generation=$4
            ON CONFLICT DO NOTHING RETURNING generation
        )
        SELECT CASE WHEN EXISTS (SELECT FROM recorded) THEN 0::bigint ELSE generation END FROM owner
        """;

    private const string FindIntentSql = """
        SELECT invocation_id, work_id, admitted_at,
               invocation_id = $2 AND scope = $3 AND generation = $4 AND pool = $5
                   AND operation_key = $6 AND request_fingerprint = $7 AND deadline = $8
                   AND fairness_key IS NOT DISTINCT FROM $9 AND first_grant_after IS NOT DISTINCT FROM $10,
            pruned_at IS NOT NULL
        FROM bifrost_allocation.intent
        WHERE tenant = $1 AND (invocation_id = $2 OR (scope = $3 AND pool = $5 AND operation_key = $6))
        ORDER BY (invocation_id = $2) DESC
        LIMIT 1
        """;

    private const string FindIntentForUpdateSql = """
        SELECT invocation_id, work_id, admitted_at,
               invocation_id = $2 AND scope = $3 AND generation = $4 AND pool = $5
                   AND operation_key = $6 AND request_fingerprint = $7 AND deadline = $8
                   AND fairness_key IS NOT DISTINCT FROM $9 AND first_grant_after IS NOT DISTINCT FROM $10,
            pruned_at IS NOT NULL
        FROM bifrost_allocation.intent
        WHERE tenant = $1 AND (invocation_id = $2 OR (scope = $3 AND pool = $5 AND operation_key = $6))
        ORDER BY (invocation_id = $2) DESC
        LIMIT 1
        FOR NO KEY UPDATE
        """;

    private const string InspectDeferredWorkflowSql = """
        WITH timing AS MATERIALIZED (SELECT clock_timestamp() AS now),
        existing AS MATERIALIZED (
            SELECT invocation_id, work_id, admitted_at,
                   invocation_id = $2 AND scope = $3 AND generation = $4 AND pool = $5
                       AND operation_key = $6 AND request_fingerprint = $7 AND deadline = $8
                       AND fairness_key IS NOT DISTINCT FROM $9 AND first_grant_after IS NOT DISTINCT FROM $10 AS matches,
                   pruned_at IS NOT NULL AS pruned
            FROM bifrost_allocation.intent
            WHERE tenant = $1 AND (invocation_id = $2 OR (scope = $3 AND pool = $5 AND operation_key = $6))
            ORDER BY (invocation_id = $2) DESC
            LIMIT 1
        ),
        pool_ok AS (
            SELECT true AS valid
            FROM bifrost_allocation.pool AS p
            WHERE p.pool = $5
                AND COALESCE(p.virtual_policy, '') = $11
                AND (p.relaxed_version, p.relaxed_sizing_input, p.relaxed_explicit, p.relaxed_stripes) = ($12, $13, $14, $15)
                AND coalesce(p.fairness_pending, 0) = $16 AND coalesce(p.fairness_concurrency, 0) = $17
        )
        SELECT e.invocation_id IS NOT NULL, e.matches, e.pruned, e.invocation_id, e.work_id, e.admitted_at,
               EXISTS (SELECT 1 FROM pool_ok),
               timing.now >= $8,
               timing.now > $18,
               $19::interval IS NOT NULL AND ($8 - timing.now) > $19
        FROM timing
        LEFT JOIN existing AS e ON true
        """;

    private const string TryLockConfiguredPoolSql = """
        SELECT last_workflow_tenant, last_workflow_position
        FROM bifrost_allocation.pool AS p
        WHERE p.pool = $1 AND COALESCE(p.virtual_policy, '') = $6
            AND (p.relaxed_version, p.relaxed_sizing_input, p.relaxed_explicit, p.relaxed_stripes) = ($2, $3, $4, $5)
            AND coalesce(p.fairness_pending, 0) = $7 AND coalesce(p.fairness_concurrency, 0) = $8
        FOR UPDATE
        """;

    private const string TryDeferWithoutPoolLockSql = $"""
        SELECT clock_timestamp() >= $9,
               clock_timestamp() > $10,
               $11 IS NOT NULL AND ($9 - clock_timestamp()) > $11,
               NOT $12 OR (
                   SELECT count(*) FILTER (WHERE i.counts_pool) >= $13
                       OR count(*) FILTER (WHERE i.tenant = $14 AND {HoldsTenantPlaceOfI}) >= $15
                       OR ($16 IS NOT NULL AND count(*) FILTER (WHERE i.tenant = $14 AND i.fairness_key = $16 AND {HoldsTenantPlaceOfI}) >= $8)
                   FROM (
                       SELECT tenant, fairness_key, supervisor_retry_at, true AS counts_pool FROM bifrost_allocation.open_work WHERE pool = $1
                       UNION ALL
                       SELECT pta.tenant, NULL::text AS fairness_key, NULL::timestamptz AS supervisor_retry_at, false AS counts_pool
                       FROM bifrost_allocation.pool_tenant_active AS pta
                       CROSS JOIN LATERAL generate_series(1, pta.active_count)
                       WHERE pta.pool = $1 AND pta.active_count > 0
                       UNION ALL
                       SELECT NULL::text AS tenant, NULL::text AS fairness_key, NULL::timestamptz AS supervisor_retry_at, true AS counts_pool
                       FROM bifrost_allocation.pool AS pl
                       CROSS JOIN LATERAL generate_series(1, pl.active_count)
                       WHERE pl.pool = $1 AND pl.active_count > 0
                       UNION ALL
                       SELECT psk.tenant, NULLIF(psk.key, '') AS fairness_key, NULL::timestamptz AS supervisor_retry_at, false AS counts_pool
                       FROM bifrost_allocation.pool_shard_key AS psk
                       CROSS JOIN LATERAL generate_series(1, psk.active_count)
                       WHERE psk.pool = $1 AND psk.active_count > 0
                       UNION ALL
                       SELECT i.tenant, i.fairness_key, NULL::timestamptz AS supervisor_retry_at, false AS counts_pool
                       FROM bifrost_allocation.shard_held_work AS sw
                       JOIN bifrost_allocation.intent AS i ON i.tenant = sw.tenant AND i.invocation_id = sw.invocation_id
                       WHERE sw.pool = $1 AND i.outcome_kind IS NULL AND i.dispatch_shard IS NOT NULL
                           AND i.supervisor_retry_at IS NOT NULL AND i.supervisor_retry_at <= clock_timestamp()
                       UNION ALL
                       SELECT NULL::text AS tenant, NULL::text AS fairness_key, NULL::timestamptz AS supervisor_retry_at, true AS counts_pool
                       FROM bifrost_allocation.pool_shard AS ps
                       CROSS JOIN LATERAL generate_series(1, ps.active_count)
                       WHERE ps.pool = $1 AND ps.active_count > 0
                   ) AS i)
        FROM bifrost_allocation.pool AS p
        WHERE p.pool = $1 AND COALESCE(p.virtual_policy, '') = $6
            AND (p.relaxed_version, p.relaxed_sizing_input, p.relaxed_explicit, p.relaxed_stripes) = ($2, $3, $4, $5)
            AND coalesce(p.fairness_pending, 0) = $7 AND coalesce(p.fairness_concurrency, 0) = $8
        """;

    private const string CheckCapacitySql = $"""
        SELECT count(*) FILTER (WHERE counts_pool) < $3 AND count(*) FILTER (WHERE tenant = $2 AND {HoldsTenantPlace}) < $4 AND
                   ($6 IS NULL OR count(*) FILTER (WHERE tenant = $2 AND fairness_key = $6 AND {HoldsTenantPlace}) < $7),
               clock_timestamp() >= $5, clock_timestamp() > $8,
               $9 IS NOT NULL AND ($5 - clock_timestamp()) > $9
        FROM (
            SELECT tenant, fairness_key, supervisor_retry_at, true AS counts_pool FROM bifrost_allocation.open_work WHERE pool = $1
            UNION ALL
            SELECT pta.tenant, NULL::text AS fairness_key, NULL::timestamptz AS supervisor_retry_at, false AS counts_pool
            FROM bifrost_allocation.pool_tenant_active AS pta
            CROSS JOIN LATERAL generate_series(1, pta.active_count)
            WHERE pta.pool = $1 AND pta.active_count > 0
            UNION ALL
            SELECT NULL::text AS tenant, NULL::text AS fairness_key, NULL::timestamptz AS supervisor_retry_at, true AS counts_pool
            FROM bifrost_allocation.pool AS pl
            CROSS JOIN LATERAL generate_series(1, pl.active_count)
            WHERE pl.pool = $1 AND pl.active_count > 0
            UNION ALL
            SELECT psk.tenant, NULLIF(psk.key, '') AS fairness_key, NULL::timestamptz AS supervisor_retry_at, false AS counts_pool
            FROM bifrost_allocation.pool_shard_key AS psk
            CROSS JOIN LATERAL generate_series(1, psk.active_count)
            WHERE psk.pool = $1 AND psk.active_count > 0
            UNION ALL
            SELECT i.tenant, i.fairness_key, NULL::timestamptz AS supervisor_retry_at, false AS counts_pool
            FROM bifrost_allocation.shard_held_work AS sw
            JOIN bifrost_allocation.intent AS i ON i.tenant = sw.tenant AND i.invocation_id = sw.invocation_id
            WHERE sw.pool = $1 AND i.outcome_kind IS NULL AND i.dispatch_shard IS NOT NULL
                AND i.supervisor_retry_at IS NOT NULL AND i.supervisor_retry_at <= clock_timestamp()
            UNION ALL
            SELECT NULL::text AS tenant, NULL::text AS fairness_key, NULL::timestamptz AS supervisor_retry_at, true AS counts_pool
            FROM bifrost_allocation.pool_shard AS ps
            CROSS JOIN LATERAL generate_series(1, ps.active_count)
            WHERE ps.pool = $1 AND ps.active_count > 0
        ) AS combined_open
        """;

    private const string SettleNamedGrantSql = """
        WITH timing AS MATERIALIZED (SELECT clock_timestamp() AS now),
        allocated AS (
            UPDATE bifrost_allocation.intent AS i
            SET work_id = $3, admitted_at = timing.now, supervisor_waiting = false,
                receipt_replay_until = CASE WHEN $4 > interval '0' THEN timing.now + $4 END
            FROM timing
            WHERE i.tenant = $1 AND i.invocation_id = $2 AND i.work_id IS NULL AND deadline > timing.now AND timing.now <= $5
            RETURNING admitted_at
        ),
        released AS (
            DELETE FROM bifrost_allocation.workflow_pending AS p
            WHERE $6 AND p.tenant = $1 AND p.invocation_id = $2
                AND (EXISTS (SELECT 1 FROM allocated) OR $9)
            RETURNING p.position, p.dispatch_key
        ),
        rotated AS (
            UPDATE bifrost_allocation.workflow_key_turn AS t
            SET last_turn = nextval(pg_get_serial_sequence('bifrost_allocation.workflow_pending', 'position'))
            FROM allocated, released AS r
            WHERE $7 AND t.pool = $8 AND t.tenant = $1 AND t.key = r.dispatch_key
        ),
        advanced AS (
            UPDATE bifrost_allocation.pool AS pool
            SET last_workflow_tenant = $1, last_workflow_position = r.position
            FROM allocated, released AS r
            WHERE pool.pool = $8
        )
        SELECT allocated.admitted_at, timing.now > $5
        FROM timing LEFT JOIN allocated ON true
        """;

    private const string FusedGrantUnderLocksSql = $"""
        WITH timing AS MATERIALIZED (SELECT clock_timestamp() AS now),
        checks AS MATERIALIZED (
            SELECT open_counts.total_open < $3
                       AND open_counts.tenant_open < $4
                       AND ($6 IS NULL OR open_counts.key_open < $7) AS available,
                   timing.now >= $5 AS expired,
                   timing.now > $8 AS invalid_policy,
                   $9::interval IS NOT NULL AND ($5 - timing.now) > $9 AS too_long,
                   timing.now
            FROM timing,
            LATERAL (
                SELECT count(*) FILTER (WHERE counts_pool) AS total_open,
                       count(*) FILTER (WHERE tenant = $2 AND {HoldsTenantPlace}) AS tenant_open,
                       count(*) FILTER (WHERE tenant = $2 AND fairness_key = $6 AND {HoldsTenantPlace}) AS key_open
                FROM (
                    SELECT tenant, fairness_key, supervisor_retry_at, true AS counts_pool FROM bifrost_allocation.open_work WHERE pool = $1
                    UNION ALL
                    SELECT pta.tenant, NULL::text AS fairness_key, NULL::timestamptz AS supervisor_retry_at, false AS counts_pool
                    FROM bifrost_allocation.pool_tenant_active AS pta
                    CROSS JOIN LATERAL generate_series(1, pta.active_count)
                    WHERE pta.pool = $1 AND pta.active_count > 0
                    UNION ALL
                    SELECT NULL::text AS tenant, NULL::text AS fairness_key, NULL::timestamptz AS supervisor_retry_at, true AS counts_pool
                    FROM bifrost_allocation.pool AS pl
                    CROSS JOIN LATERAL generate_series(1, pl.active_count)
                    WHERE pl.pool = $1 AND pl.active_count > 0
                    UNION ALL
                    SELECT psk.tenant, NULLIF(psk.key, '') AS fairness_key, NULL::timestamptz AS supervisor_retry_at, false AS counts_pool
                    FROM bifrost_allocation.pool_shard_key AS psk
                    CROSS JOIN LATERAL generate_series(1, psk.active_count)
                    WHERE psk.pool = $1 AND psk.active_count > 0
                    UNION ALL
                    SELECT i.tenant, i.fairness_key, NULL::timestamptz AS supervisor_retry_at, false AS counts_pool
                    FROM bifrost_allocation.shard_held_work AS sw
                    JOIN bifrost_allocation.intent AS i ON i.tenant = sw.tenant AND i.invocation_id = sw.invocation_id
                    WHERE sw.pool = $1 AND i.outcome_kind IS NULL AND i.dispatch_shard IS NOT NULL
                        AND i.supervisor_retry_at IS NOT NULL AND i.supervisor_retry_at <= clock_timestamp()
                    UNION ALL
                    SELECT NULL::text AS tenant, NULL::text AS fairness_key, NULL::timestamptz AS supervisor_retry_at, true AS counts_pool
                    FROM bifrost_allocation.pool_shard AS ps
                    CROSS JOIN LATERAL generate_series(1, ps.active_count)
                    WHERE ps.pool = $1 AND ps.active_count > 0
                ) AS combined_open
            ) AS open_counts
        ),
        allocated AS (
            UPDATE bifrost_allocation.intent AS i
            SET work_id = $10,
                admitted_at = checks.now,
                supervisor_waiting = false,
                receipt_replay_until = CASE WHEN $11 > interval '0' THEN checks.now + $11 END
            FROM checks
            WHERE $12
                AND NOT checks.too_long
                AND NOT checks.expired
                AND NOT checks.invalid_policy
                AND checks.available
                AND i.tenant = $2 AND i.invocation_id = $13
                AND i.work_id IS NULL AND i.deadline > checks.now AND checks.now <= $8
            RETURNING i.admitted_at
        ),
        released AS (
            DELETE FROM bifrost_allocation.workflow_pending AS p
            USING checks
            WHERE $14
                AND p.tenant = $2 AND p.invocation_id = $13
                AND NOT checks.too_long
                AND (EXISTS (SELECT 1 FROM allocated)
                    OR checks.expired
                    OR checks.invalid_policy
                    OR ($12 AND checks.available))
            RETURNING p.position, p.dispatch_key
        ),
        rotated AS (
            UPDATE bifrost_allocation.workflow_key_turn AS t
            SET last_turn = nextval(pg_get_serial_sequence('bifrost_allocation.workflow_pending', 'position'))
            FROM allocated, released AS r
            WHERE $15 AND t.pool = $1 AND t.tenant = $2 AND t.key = r.dispatch_key
        ),
        advanced AS (
            UPDATE bifrost_allocation.pool AS pool
            SET last_workflow_tenant = $2, last_workflow_position = r.position
            FROM allocated, released AS r
            WHERE pool.pool = $1
        )
        SELECT checks.too_long, checks.expired, checks.invalid_policy, checks.available, allocated.admitted_at
        FROM checks
        LEFT JOIN allocated ON true
        """;

    private const string FindReceiptSql = """
        SELECT invocation_id, work_id, admitted_at
        FROM bifrost_allocation.intent
        WHERE tenant = $1 AND scope = $2 AND pool = $3 AND operation_key = $4 AND work_id IS NOT NULL AND pruned_at IS NULL
        """;

    private const string LockGenerationForUpdateSql =
        "SELECT generation FROM bifrost_allocation.generation WHERE tenant = $1 AND scope = $2 FOR UPDATE";

    private const string LockGenerationForShareSql =
        "SELECT generation FROM bifrost_allocation.generation WHERE tenant = $1 AND scope = $2 FOR SHARE";

    private const string SelectPoolForUpdateSql =
        "SELECT pool FROM bifrost_allocation.pool WHERE pool = $1 FOR UPDATE";

    private const string InsertPoolSql =
        "INSERT INTO bifrost_allocation.pool (pool) VALUES ($1) ON CONFLICT DO NOTHING";

    /// <summary>Creates the allocation schema during host migration.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="cancellationToken">Cancellation for the migration.</param>
    /// <returns>The asynchronous schema operation.</returns>
    public async Task InitializeAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken = default)
    {
        await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), transaction, cancellationToken);
    }

    /// <summary>Establishes or advances the active generation for an authorized scope.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="tenant">Authorized tenant.</param>
    /// <param name="scope">Workflow generation scope.</param>
    /// <param name="generation">Positive, monotonically increasing generation.</param>
    /// <param name="cancellationToken">Cancellation for the generation update.</param>
    /// <returns>Whether the requested generation is now active in this transaction.</returns>
    public async Task<bool> SetGenerationAsync(
        NpgsqlTransaction transaction, string tenant, string scope, long generation,
        CancellationToken cancellationToken = default) =>
        (await this.AdvanceGenerationAsync(transaction, tenant, scope, generation, cancellationToken)).Active;

    // Read committed obtains a fresh snapshot after any wait on the generation row.
    // Generation one has no strictly older positive generation in intent or workflow_pending.
    /// <summary>Advances a generation and stages a superseded outcome for each older open allocation.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="tenant">Authorized tenant.</param>
    /// <param name="scope">Workflow generation scope.</param>
    /// <param name="generation">Positive, monotonically increasing generation.</param>
    /// <param name="cancellationToken">Cancellation for the generation update.</param>
    /// <returns>Whether the generation is active and the revisions for host notifications.</returns>
    public async Task<GenerationAdvanceResult> AdvanceGenerationAsync(
        NpgsqlTransaction transaction, string tenant, string scope, long generation,
        CancellationToken cancellationToken = default)
    {
        ValidateKey(tenant, nameof(tenant));
        ValidateKey(scope, nameof(scope));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(generation);
        await using (var command = Command(transaction, InsertGenerationSql))
        {
            AddTextParam(command, tenant);
            AddTextParam(command, scope);
            AddLongParam(command, generation);
            if (await command.ExecuteNonQueryAsync(cancellationToken) == 0)
            {
                return new(false, []);
            }
        }

        await this.ObserveScopeWriteAsync(ExecutionTransaction.Request, tenant, scope, "generation", cancellationToken);
        if (generation == 1)
        {
            return new(true, []);
        }

        var retired = new List<SupersededAllocation>();
        await using (var retire = Command(transaction, RetireGenerationSql))
        {
            AddTextParam(retire, tenant);
            AddTextParam(retire, scope);
            AddLongParam(retire, generation);
            await using var reader = await retire.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                retired.Add(new(reader.GetGuid(0), reader.GetGuid(1), reader.GetInt64(2)));
            }
        }

        if (retired.Count > 0)
        {
            await this.ObserveScopeWriteAsync(ExecutionTransaction.Request, tenant, scope, "superseded-outcomes", cancellationToken);
        }

        await using (var release = Command(transaction, ReleaseSupersededPendingSql))
        {
            AddTextParam(release, tenant);
            AddTextParam(release, scope);
            AddLongParam(release, generation);
            await release.ExecuteNonQueryAsync(cancellationToken);
        }

        return new(true, retired.AsReadOnly());
    }

    /// <summary>Stages an immutable dispatch intent with the caller's request transaction.</summary>
    /// <remarks>This raw allocator call applies no job input contract. Typed callers use <see cref="Workflow.IPostgresRemoteJobAdmission"/>.</remarks>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="request">The immutable request to record.</param>
    /// <param name="cancellationToken">Cancellation for the intent write.</param>
    /// <returns>The status within the caller's transaction.</returns>
    public async Task<IntentStatus> RecordIntentAsync(
        NpgsqlTransaction transaction, AllocationRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        var fingerprint = Fingerprint(request);
        await using var command = Command(transaction, InsertIntentSql);
        AddTextParam(command, request.Tenant);
        AddGuidParam(command, request.InvocationId);
        AddTextParam(command, request.Scope);
        AddLongParam(command, request.Generation);
        AddTextParam(command, request.Pool);
        AddTextParam(command, request.OperationKey);
        AddByteaParam(command, fingerprint);
        AddTextParam(command, request.Payload);
        AddTimestampParam(command, request.Deadline);
        AddFairnessKey(command, request.FairnessKey);
        AddNullableTimestampParam(command, request.FirstGrantAfter);
        var generation = await command.ExecuteScalarAsync(cancellationToken) as long?;
        if (generation == 0)
        {
            await this.ObserveWriteAsync(ExecutionTransaction.Request, request.InvocationId, "intent", cancellationToken);
            return IntentStatus.Recorded;
        }

        var existing = await FindIntentAsync(transaction, request, fingerprint, cancellationToken);
        if (existing is { } found) return found.Matches ? IntentStatus.Duplicate : IntentStatus.Conflict;
        if (generation == request.Generation) return IntentStatus.Conflict;
        return generation > request.Generation ? IntentStatus.Superseded : IntentStatus.UnknownGeneration;
    }

    /// <summary>Stages a new receipt or recovers the retained receipt for a matching visit.</summary>
    /// <remarks>This raw allocator call applies no job input contract. Typed callers use <see cref="Workflow.IPostgresRemoteJobAdmission"/>.</remarks>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="request">The immutable request previously recorded.</param>
    /// <param name="limits">The current limits for the dispatch pool.</param>
    /// <param name="cancellationToken">Cancellation for the admission attempt.</param>
    /// <returns>An admission disposition and any receipt.</returns>
    public Task<AdmissionResult> AdmitAsync(
        NpgsqlTransaction transaction, AllocationRequest request, AllocationLimits limits,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return this.AdmitCoreAsync(transaction, request, limits, workflow: false, cancellationToken);
    }

    internal Task<AdmissionResult> AdmitWorkflowAsync(
        NpgsqlTransaction transaction, AllocationRequest request, AllocationLimits limits, CancellationToken cancellationToken,
        bool allowNewAllocation = true) =>
        this.AdmitCoreAsync(transaction, request, limits, workflow: true, cancellationToken, allowNewAllocation);

    internal async Task<AdmissionResult> AdmitRecordedWorkflowIntentAsync(
        NpgsqlTransaction transaction,
        AllocationRequest request,
        AllocationLimits limits,
        CancellationToken cancellationToken,
        bool releaseOnFailure = true)
    {
        ValidateLimits(limits);
        _ = Fingerprint(request);
        ValidateFairnessPolicyInputs(request, limits.FairnessKey);
        var topology = limits.RelaxedPriority?.Bind();
        var grantRequest = new GrantTarget(request);

        PoolRotationCursor? maybeCursor = null;
        bool tooLong = false;
        bool expired = false;
        bool invalidPolicy = false;
        bool available = false;
        await using (var batch = Batch(transaction))
        {
            var lockPool = new NpgsqlBatchCommand(TryLockConfiguredPoolSql);
            AddTextParam(lockPool, request.Pool);
            AddIntParam(lockPool, topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion);
            AddIntParam(lockPool, topology?.SizingInput ?? 0);
            AddBoolParam(lockPool, topology?.ExplicitSizing ?? false);
            AddIntParam(lockPool, topology?.StripeCount ?? 0);
            AddTextParam(lockPool, limits.OrderingIdentity);
            AddIntParam(lockPool, limits.FairnessKey?.Pending ?? 0);
            AddIntParam(lockPool, limits.FairnessKey?.Concurrency ?? 0);
            batch.BatchCommands.Add(lockPool);

            var capacity = new NpgsqlBatchCommand(CheckCapacitySql);
            AddTextParam(capacity, grantRequest.Pool);
            AddTextParam(capacity, grantRequest.Tenant);
            AddIntParam(capacity, limits.Pool);
            AddIntParam(capacity, limits.PerTenant);
            AddTimestampParam(capacity, grantRequest.Deadline);
            AddFairnessKey(capacity, grantRequest.FairnessKey);
            AddIntParam(capacity, limits.FairnessKey?.Concurrency ?? 0);
            AddTimestampParam(capacity, grantRequest.LatestExternalAdmission);
            AddNullableIntervalParam(capacity, limits.MaximumAdmissionWindow);
            batch.BatchCommands.Add(capacity);

            await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                string? lastTenant = await reader.IsDBNullAsync(0, cancellationToken)
                    ? null
                    : reader.GetString(0);
                maybeCursor = new PoolRotationCursor(lastTenant, reader.GetInt64(1));
            }

            if (maybeCursor.HasValue &&
                await reader.NextResultAsync(cancellationToken) &&
                await reader.ReadAsync(cancellationToken))
            {
                available = reader.GetBoolean(0);
                expired = reader.GetBoolean(1);
                invalidPolicy = reader.GetBoolean(2);
                tooLong = reader.GetBoolean(3);
            }
        }

        if (maybeCursor is not { } cursor)
        {
            if (!releaseOnFailure)
            {
                return new(AdmissionStatus.Full);
            }

            return await this.AdmitCoreAsync(transaction, request, limits, workflow: true, cancellationToken, allowNewAllocation: true);
        }

        if (tooLong)
        {
            return new(AdmissionStatus.ReplayWindowTooLong);
        }

        if (expired || invalidPolicy)
        {
            if (releaseOnFailure)
            {
                await ReleaseWorkflowPendingAsync(transaction, grantRequest, null, cancellationToken);
            }

            return new(expired ? AdmissionStatus.Expired : AdmissionStatus.InvalidPolicy);
        }

        if (!available ||
            (await SelectNextWorkflowAsync(transaction, grantRequest.Pool, limits, topology, cursor, cancellationToken, grantRequest))?.InvocationId != grantRequest.InvocationId)
        {
            return new(AdmissionStatus.Full);
        }

        var workId = Guid.NewGuid();
        await using var allocate = Command(transaction, SettleNamedGrantSql);
        AddTextParam(allocate, grantRequest.Tenant);
        AddGuidParam(allocate, grantRequest.InvocationId);
        AddGuidParam(allocate, workId);
        AddIntervalParam(allocate, limits.ReceiptRetention ?? TimeSpan.Zero);
        AddTimestampParam(allocate, grantRequest.LatestExternalAdmission);
        AddBoolParam(allocate, true);
        AddBoolParam(allocate, limits.RotatesFairnessKeys && grantRequest.FairnessKey is not null);
        AddTextParam(allocate, grantRequest.Pool);
        AddBoolParam(allocate, releaseOnFailure);
        DateTime? admissionTime;
        await using (var allocation = await allocate.ExecuteReaderAsync(cancellationToken))
        {
            await allocation.ReadAsync(cancellationToken);
            admissionTime = await allocation.IsDBNullAsync(0, cancellationToken) ? null : allocation.GetDateTime(0);
            invalidPolicy = allocation.GetBoolean(1);
        }

        if (admissionTime is not { } admittedAt)
        {
            return new(invalidPolicy ? AdmissionStatus.InvalidPolicy : AdmissionStatus.Expired);
        }

        if (limits.ContinuationBurst > 0) await RecordTurnAsync(transaction, grantRequest, limits.ContinuationBurst, cancellationToken);
        await this.ObserveWriteAsync(ExecutionTransaction.Admit, grantRequest.InvocationId, "receipt", cancellationToken);
        return new(AdmissionStatus.Accepted, new AllocationReceipt(grantRequest.InvocationId, workId, AsUtc(admittedAt)));
    }

    internal async Task<AdmissionResult> InspectDeferredWorkflowAsync(
        NpgsqlTransaction transaction,
        AllocationRequest request,
        AllocationLimits limits,
        long? lockedGeneration,
        CancellationToken cancellationToken)
    {
        ValidateLimits(limits);
        var fingerprint = Fingerprint(request);
        bool topologyValid = TryBindTopology(limits.RelaxedPriority, out var preboundTopology);
        RelaxedDispatchTopology? topology;
        long? generation = lockedGeneration;

        await using (var batch = Batch(transaction))
        {
            if (lockedGeneration is null)
            {
                var lockGen = new NpgsqlBatchCommand(LockGenerationForUpdateSql);
                AddTextParam(lockGen, request.Tenant);
                AddTextParam(lockGen, request.Scope);
                batch.BatchCommands.Add(lockGen);
            }

            var inspect = new NpgsqlBatchCommand(InspectDeferredWorkflowSql);
            AddTextParam(inspect, request.Tenant);
            AddGuidParam(inspect, request.InvocationId);
            AddTextParam(inspect, request.Scope);
            AddLongParam(inspect, request.Generation);
            AddTextParam(inspect, request.Pool);
            AddTextParam(inspect, request.OperationKey);
            AddByteaParam(inspect, fingerprint);
            AddTimestampParam(inspect, request.Deadline);
            AddFairnessKey(inspect, request.FairnessKey);
            AddNullableTimestampParam(inspect, request.FirstGrantAfter);
            AddTextParam(inspect, limits.OrderingIdentity);
            AddIntParam(inspect, !topologyValid ? -1 : preboundTopology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion);
            AddIntParam(inspect, preboundTopology?.SizingInput ?? 0);
            AddBoolParam(inspect, preboundTopology?.ExplicitSizing ?? false);
            AddIntParam(inspect, preboundTopology?.StripeCount ?? 0);
            AddIntParam(inspect, limits.FairnessKey?.Pending ?? 0);
            AddIntParam(inspect, limits.FairnessKey?.Concurrency ?? 0);
            AddTimestampParam(inspect, request.LatestExternalAdmission);
            AddNullableIntervalParam(inspect, limits.MaximumAdmissionWindow);
            batch.BatchCommands.Add(inspect);

            await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
            if (lockedGeneration is null)
            {
                generation = await reader.ReadAsync(cancellationToken) ? reader.GetInt64(0) : null;
                await reader.NextResultAsync(cancellationToken);
            }

            await reader.ReadAsync(cancellationToken);
            bool hasExisting = reader.GetBoolean(0);
            if (hasExisting)
            {
                bool matches = reader.GetBoolean(1);
                if (!matches)
                {
                    return new(AdmissionStatus.Conflict);
                }

                bool pruned = reader.GetBoolean(2);
                if (pruned)
                {
                    return new(AdmissionStatus.Pruned);
                }

                if (!await reader.IsDBNullAsync(4, cancellationToken))
                {
                    return new(
                        AdmissionStatus.Duplicate,
                        new AllocationReceipt(reader.GetGuid(3), reader.GetGuid(4), AsUtc(reader.GetDateTime(5))));
                }
            }

            if (generation > request.Generation)
            {
                return new(AdmissionStatus.Superseded);
            }

            if (!hasExisting || generation != request.Generation)
            {
                return new(AdmissionStatus.UnknownInvocation);
            }

            topology = topologyValid ? preboundTopology : limits.RelaxedPriority?.Bind();
            ValidateFairnessPolicyInputs(request, limits.FairnessKey);
            bool poolValid = reader.GetBoolean(6);
            bool expired = reader.GetBoolean(7);
            bool invalidPolicy = reader.GetBoolean(8);
            bool tooLong = reader.GetBoolean(9);
            if (poolValid)
            {
                if (tooLong)
                {
                    return new(AdmissionStatus.ReplayWindowTooLong);
                }

                if (!expired && !invalidPolicy)
                {
                    return new(AdmissionStatus.Full);
                }
            }
        }

        var existingLocked = await FindIntentAsync(transaction, request, fingerprint, cancellationToken, lockRow: true);
        if (existingLocked is { Matches: false })
        {
            return new(AdmissionStatus.Conflict);
        }

        if (existingLocked is { Pruned: true })
        {
            return new(AdmissionStatus.Pruned);
        }

        if (existingLocked?.Receipt is { } racedReceipt)
        {
            return new(AdmissionStatus.Duplicate, racedReceipt);
        }

        if (existingLocked is null)
        {
            return new(AdmissionStatus.UnknownInvocation);
        }

        PoolRotationCursor cursor;
        if (await TryLockConfiguredPoolAsync(transaction, request, limits, topology, cancellationToken) is { } lockedCursor)
        {
            cursor = lockedCursor;
        }
        else
        {
            await this.LockPoolAsync(transaction, request, cancellationToken);
            await CheckFairnessPolicyAsync(transaction, request, limits.FairnessKey, cancellationToken);
            cursor = await CheckWorkflowTopologyAsync(transaction, request.Pool, topology, limits.OrderingIdentity, cancellationToken);
        }

        return await this.GrantUnderLocksAsync(
            transaction,
            new GrantTarget(request),
            limits,
            AdmissionTurn.NamedWorkflow,
            allowNewAllocation: false,
            topology,
            cursor,
            cancellationToken);
    }

    private async Task<AdmissionResult> AdmitCoreAsync(
        NpgsqlTransaction transaction, AllocationRequest request, AllocationLimits limits, bool workflow, CancellationToken cancellationToken,
        bool allowNewAllocation = true)
    {
        if (workflow && !allowNewAllocation)
        {
            return await this.InspectDeferredWorkflowAsync(transaction, request, limits, lockedGeneration: null, cancellationToken);
        }

        ValidateLimits(limits);
        var fingerprint = Fingerprint(request);
        var (generation, existing) = await LockGenerationAndFindIntentAsync(transaction, request, fingerprint, cancellationToken);
        if (existing is { Matches: false })
        {
            return new(AdmissionStatus.Conflict);
        }

        if (existing is { Pruned: true })
        {
            return new(AdmissionStatus.Pruned);
        }

        if (existing?.Receipt is { } receipt)
        {
            return new(AdmissionStatus.Duplicate, receipt);
        }

        if (generation > request.Generation)
        {
            return new(AdmissionStatus.Superseded);
        }

        if (existing is null || generation != request.Generation)
        {
            return new(AdmissionStatus.UnknownInvocation);
        }

        var topology = limits.RelaxedPriority?.Bind();
        if (!workflow && (limits.Capacity is not null || topology is not null || limits.VirtualPriority is not null || limits.FirstInFirstOut))
        {
            throw new ArgumentException("Configured queue ordering requires a recorded workflow reservation.", nameof(limits));
        }

        if (!workflow)
        {
            ValidateFairnessPolicyInputs(request, limits.FairnessKey);
            if (await TryLockConfiguredPoolAsync(transaction, request, limits, topology, cancellationToken, skipLocked: true) is { } direct)
            {
                return await this.GrantUnderLocksAsync(transaction, new GrantTarget(request), limits, AdmissionTurn.Direct,
                    allowNewAllocation, topology, direct, cancellationToken);
            }
        }

        if (await TryDeferWithoutPoolLockAsync(transaction, request, limits, topology, allowNewAllocation, cancellationToken) is { } deferred)
        {
            return deferred;
        }

        PoolRotationCursor cursor;
        if (await TryLockConfiguredPoolAsync(transaction, request, limits, topology, cancellationToken) is { } lockedCursor)
        {
            cursor = lockedCursor;
        }
        else
        {
            await this.LockPoolAsync(transaction, request, cancellationToken);
            await CheckFairnessPolicyAsync(transaction, request, limits.FairnessKey, cancellationToken);
            cursor = await CheckWorkflowTopologyAsync(transaction, request.Pool, topology, limits.OrderingIdentity, cancellationToken);
        }

        return await this.GrantUnderLocksAsync(transaction, new GrantTarget(request), limits,
            workflow ? AdmissionTurn.NamedWorkflow : AdmissionTurn.Direct, allowNewAllocation, topology, cursor, cancellationToken);
    }

    // A direct grant checks every capacity limit and deadline under the configured pool lock.
    // Avoid a duplicate count on uncontended pools. Under contention retain the nonblocking full-pool probe.
    private static async Task<PoolRotationCursor?> TryLockConfiguredPoolAsync(
        NpgsqlTransaction transaction, AllocationRequest request, AllocationLimits limits, RelaxedDispatchTopology? topology,
        CancellationToken cancellationToken, bool skipLocked = false)
    {
        await using var check = Command(transaction, skipLocked ? TryLockConfiguredPoolSql + " SKIP LOCKED" : TryLockConfiguredPoolSql);
        AddTextParam(check, request.Pool);
        AddIntParam(check, topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion);
        AddIntParam(check, topology?.SizingInput ?? 0);
        AddBoolParam(check, topology?.ExplicitSizing ?? false);
        AddIntParam(check, topology?.StripeCount ?? 0);
        AddTextParam(check, limits.OrderingIdentity);
        AddIntParam(check, limits.FairnessKey?.Pending ?? 0);
        AddIntParam(check, limits.FairnessKey?.Concurrency ?? 0);
        await using var reader = await check.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        string? lastTenant = await reader.IsDBNullAsync(0, cancellationToken) ? null : reader.GetString(0);
        return new PoolRotationCursor(lastTenant, reader.GetInt64(1));
    }

    private static async Task<AdmissionResult?> TryDeferWithoutPoolLockAsync(
        NpgsqlTransaction transaction, AllocationRequest request, AllocationLimits limits, RelaxedDispatchTopology? topology,
        bool allowNewAllocation, CancellationToken cancellationToken)
    {
        ValidateFairnessPolicyInputs(request, limits.FairnessKey);

        await using var check = Command(transaction, TryDeferWithoutPoolLockSql);
        AddTextParam(check, request.Pool);
        AddIntParam(check, topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion);
        AddIntParam(check, topology?.SizingInput ?? 0);
        AddBoolParam(check, topology?.ExplicitSizing ?? false);
        AddIntParam(check, topology?.StripeCount ?? 0);
        AddTextParam(check, limits.OrderingIdentity);
        AddIntParam(check, limits.FairnessKey?.Pending ?? 0);
        AddIntParam(check, limits.FairnessKey?.Concurrency ?? 0);
        AddTimestampParam(check, request.Deadline);
        AddTimestampParam(check, request.LatestExternalAdmission);
        AddNullableIntervalParam(check, limits.MaximumAdmissionWindow);
        AddBoolParam(check, allowNewAllocation);
        AddIntParam(check, limits.Pool);
        AddTextParam(check, request.Tenant);
        AddIntParam(check, limits.PerTenant);
        AddFairnessKey(check, request.FairnessKey);
        await using var reader = await check.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        if (reader.GetBoolean(2))
        {
            return new(AdmissionStatus.ReplayWindowTooLong);
        }

        if (reader.GetBoolean(0) || reader.GetBoolean(1))
        {
            return null;
        }

        return reader.GetBoolean(3) ? new(AdmissionStatus.Full) : null;
    }

    private static void ValidateLimits(AllocationLimits limits)
    {
        if (limits.ContinuationBurst != 0 && (limits.Capacity is null || limits.VirtualPriority is not null ||
            limits.ContinuationBurst is < 1 or > 1000))
            throw new ArgumentException("A continuation burst of 1–1000 requires an exact capacity pool with absolute priorities.", nameof(limits));
        if (limits.Capacity is not null) _ = limits.OrderingIdentity;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limits.Pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limits.PerTenant);
        if (limits.ReceiptRetention is { } retention)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(retention, TimeSpan.FromMicroseconds(1));
        }

        if (limits.MaximumAdmissionWindow is { } window)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(window, TimeSpan.FromMicroseconds(1));
        }
    }

    private static bool TryBindTopology(DurableRelaxedPriority? relaxed, out RelaxedDispatchTopology? topology)
    {
        if (relaxed is null)
        {
            topology = null;
            return true;
        }

        if (relaxed.SelectorCount <= 0
            || (relaxed.StripeCount is int count && (count is < 1 or > 1024 || !BitOperations.IsPow2(count))))
        {
            topology = null;
            return false;
        }

        topology = relaxed.Bind();
        return true;
    }

    private static void ValidateFairnessPolicyInputs(AllocationRequest request, DurableFairnessLimits? limits)
    {
        if ((request.FairnessKey is null) != (limits is null))
        {
            throw new ArgumentException("The request and its pool must agree on fairness keying.", nameof(request));
        }

        if (limits is { } keyed)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(keyed.Pending);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(keyed.Concurrency);
        }
    }

    // Grant and rotation only need identity, admission deadlines and key. Keep payloads on the server.
    private readonly record struct GrantTarget(string Tenant, Guid InvocationId, string Pool, string? FairnessKey,
        DateTimeOffset Deadline, DateTimeOffset LatestExternalAdmission)
    {
        internal GrantTarget(AllocationRequest request) : this(request.Tenant, request.InvocationId, request.Pool,
            request.FairnessKey, request.Deadline, request.LatestExternalAdmission) { }
    }

    private enum AdmissionTurn
    {
        Direct,
        NamedWorkflow,
        SelectedWorkflow,
    }

    private readonly record struct PoolRotationCursor(string? LastTenant, long LastPosition);

    private async Task<AdmissionResult> GrantUnderLocksAsync(NpgsqlTransaction transaction, GrantTarget request,
        AllocationLimits limits, AdmissionTurn turn, bool allowNewAllocation, RelaxedDispatchTopology? topology, PoolRotationCursor cursor,
        CancellationToken cancellationToken)
    {
        if (turn != AdmissionTurn.NamedWorkflow || !allowNewAllocation)
        {
            return await this.ExecuteFusedGrantUnderLocksAsync(
                transaction,
                request,
                limits,
                turn,
                allowNewAllocation,
                cancellationToken);
        }

        await using var capacity = Command(transaction, CheckCapacitySql);
        AddTextParam(capacity, request.Pool);
        AddTextParam(capacity, request.Tenant);
        AddIntParam(capacity, limits.Pool);
        AddIntParam(capacity, limits.PerTenant);
        AddTimestampParam(capacity, request.Deadline);
        AddFairnessKey(capacity, request.FairnessKey);
        AddIntParam(capacity, limits.FairnessKey?.Concurrency ?? 0);
        AddTimestampParam(capacity, request.LatestExternalAdmission);
        AddNullableIntervalParam(capacity, limits.MaximumAdmissionWindow);
        bool tooLong;
        bool expired;
        bool invalidPolicy;
        bool available;
        await using (var reader = await capacity.ExecuteReaderAsync(cancellationToken))
        {
            await reader.ReadAsync(cancellationToken);
            available = reader.GetBoolean(0);
            expired = reader.GetBoolean(1);
            invalidPolicy = reader.GetBoolean(2);
            tooLong = reader.GetBoolean(3);
        }

        if (tooLong)
        {
            return new(AdmissionStatus.ReplayWindowTooLong);
        }

        if (expired || invalidPolicy)
        {
            await ReleaseWorkflowPendingAsync(transaction, request, null, cancellationToken);
            return new(expired ? AdmissionStatus.Expired : AdmissionStatus.InvalidPolicy);
        }

        if (!available ||
            (await SelectNextWorkflowAsync(transaction, request.Pool, limits, topology,
                cursor, cancellationToken, request))?.InvocationId != request.InvocationId)
        {
            return new(AdmissionStatus.Full);
        }

        var workId = Guid.NewGuid();
        await using var allocate = Command(transaction, SettleNamedGrantSql);
        AddTextParam(allocate, request.Tenant);
        AddGuidParam(allocate, request.InvocationId);
        AddGuidParam(allocate, workId);
        AddIntervalParam(allocate, limits.ReceiptRetention ?? TimeSpan.Zero);
        AddTimestampParam(allocate, request.LatestExternalAdmission);
        AddBoolParam(allocate, true);
        AddBoolParam(allocate, limits.RotatesFairnessKeys && request.FairnessKey is not null);
        AddTextParam(allocate, request.Pool);
        AddBoolParam(allocate, true);
        DateTime? admissionTime;
        await using (var allocation = await allocate.ExecuteReaderAsync(cancellationToken))
        {
            await allocation.ReadAsync(cancellationToken);
            admissionTime = await allocation.IsDBNullAsync(0, cancellationToken) ? null : allocation.GetDateTime(0);
            invalidPolicy = allocation.GetBoolean(1);
        }

        if (admissionTime is not { } admittedAt)
        {
            return new(invalidPolicy ? AdmissionStatus.InvalidPolicy : AdmissionStatus.Expired);
        }

        if (limits.ContinuationBurst > 0) await RecordTurnAsync(transaction, request, limits.ContinuationBurst, cancellationToken);
        await this.ObserveWriteAsync(ExecutionTransaction.Admit, request.InvocationId, "receipt", cancellationToken);
        return new(AdmissionStatus.Accepted, new AllocationReceipt(request.InvocationId, workId, AsUtc(admittedAt)));
    }

    // The pool lock serializes successful grants. Denials and rolled-back grants consume no turn.
    private static async Task RecordTurnAsync(NpgsqlTransaction tx, GrantTarget request, int burst, CancellationToken token)
    {
        await using var update = Command(tx, """
            UPDATE bifrost_allocation.workflow_key_turn t
               SET continuation_streak = CASE WHEN i.is_continuation THEN least(t.continuation_streak + 1, $3) ELSE 0 END
              FROM bifrost_allocation.intent i
             WHERE i.tenant=$1 AND i.invocation_id=$2 AND t.pool=i.pool AND t.tenant=i.tenant
               AND t.key=coalesce(i.fairness_key,'')
            """, request.Tenant, request.InvocationId, burst);
        if (await update.ExecuteNonQueryAsync(token) != 1)
            throw new InvalidOperationException("Missing continuation turn for a granted reservation.");
    }

    private async Task<AdmissionResult> ExecuteFusedGrantUnderLocksAsync(
        NpgsqlTransaction transaction,
        GrantTarget request,
        AllocationLimits limits,
        AdmissionTurn turn,
        bool allowNewAllocation,
        CancellationToken cancellationToken)
    {
        var workId = allowNewAllocation ? Guid.NewGuid() : Guid.Empty;
        await using var command = Command(transaction, FusedGrantUnderLocksSql);
        AddTextParam(command, request.Pool);
        AddTextParam(command, request.Tenant);
        AddIntParam(command, limits.Pool);
        AddIntParam(command, limits.PerTenant);
        AddTimestampParam(command, request.Deadline);
        AddFairnessKey(command, request.FairnessKey);
        AddIntParam(command, limits.FairnessKey?.Concurrency ?? 0);
        AddTimestampParam(command, request.LatestExternalAdmission);
        AddNullableIntervalParam(command, limits.MaximumAdmissionWindow);
        AddGuidParam(command, workId);
        AddIntervalParam(command, limits.ReceiptRetention ?? TimeSpan.Zero);
        AddBoolParam(command, allowNewAllocation);
        AddGuidParam(command, request.InvocationId);
        AddBoolParam(command, turn != AdmissionTurn.Direct);
        AddBoolParam(command, limits.RotatesFairnessKeys && request.FairnessKey is not null);

        bool tooLong;
        bool expired;
        bool invalidPolicy;
        bool available;
        DateTime? admissionTime;
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            await reader.ReadAsync(cancellationToken);
            tooLong = reader.GetBoolean(0);
            expired = reader.GetBoolean(1);
            invalidPolicy = reader.GetBoolean(2);
            available = reader.GetBoolean(3);
            admissionTime = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetDateTime(4);
        }

        if (tooLong)
        {
            return new(AdmissionStatus.ReplayWindowTooLong);
        }

        if (expired || invalidPolicy)
        {
            return new(expired ? AdmissionStatus.Expired : AdmissionStatus.InvalidPolicy);
        }

        if (!allowNewAllocation || !available)
        {
            return new(AdmissionStatus.Full);
        }

        if (admissionTime is not { } admittedAt)
        {
            return new(AdmissionStatus.Expired);
        }

        if (limits.ContinuationBurst > 0) await RecordTurnAsync(transaction, request, limits.ContinuationBurst, cancellationToken);
        await this.ObserveWriteAsync(ExecutionTransaction.Admit, request.InvocationId, "receipt", cancellationToken);
        return new(AdmissionStatus.Accepted, new AllocationReceipt(request.InvocationId, workId, AsUtc(admittedAt)));
    }

    /// <summary>Reads a retained receipt by its tenant-scoped operation key.</summary>
    /// <param name="transaction">The caller's active read-committed or repeatable-read transaction.</param>
    /// <param name="tenant">Authorized tenant.</param>
    /// <param name="scope">Workflow generation scope.</param>
    /// <param name="pool">Execution pool.</param>
    /// <param name="operationKey">Original operation key.</param>
    /// <param name="cancellationToken">Cancellation for the receipt lookup.</param>
    /// <returns>The receipt if this operation has allocated work.</returns>
    public async Task<AllocationReceipt?> FindReceiptAsync(
        NpgsqlTransaction transaction, string tenant, string scope, string pool, string operationKey,
        CancellationToken cancellationToken = default)
    {
        ValidateKey(tenant, nameof(tenant));
        ValidateKey(scope, nameof(scope));
        ValidateKey(pool, nameof(pool));
        ValidateKey(operationKey, nameof(operationKey));
        await using var command = ReadCommand(transaction, FindReceiptSql);
        AddTextParam(command, tenant);
        AddTextParam(command, scope);
        AddTextParam(command, pool);
        AddTextParam(command, operationKey);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? ReadReceipt(reader) : null;
    }

    private static AllocationReceipt ReadReceipt(NpgsqlDataReader reader) =>
        new(reader.GetGuid(0), reader.GetGuid(1), AsUtc(reader.GetDateTime(2)));

    internal static async Task<long?> LockGenerationAsync(
        NpgsqlTransaction transaction, string tenant, string scope, CancellationToken cancellationToken)
    {
        await using var command = Command(transaction, LockGenerationForUpdateSql);
        AddTextParam(command, tenant);
        AddTextParam(command, scope);
        return await command.ExecuteScalarAsync(cancellationToken) as long?;
    }

    private static async Task<long?> LockGenerationSharedAsync(
        NpgsqlTransaction transaction, string tenant, string scope, CancellationToken cancellationToken)
    {
        await using var command = Command(transaction, LockGenerationForShareSql);
        AddTextParam(command, tenant);
        AddTextParam(command, scope);
        return await command.ExecuteScalarAsync(cancellationToken) as long?;
    }

    private async Task LockPoolAsync(
        NpgsqlTransaction transaction, AllocationRequest request, CancellationToken cancellationToken)
    {
        await using (var existing = Command(transaction, SelectPoolForUpdateSql))
        {
            AddTextParam(existing, request.Pool);
            if (await existing.ExecuteScalarAsync(cancellationToken) is not null)
            {
                return;
            }
        }

        await using (var create = Command(transaction, InsertPoolSql))
        {
            AddTextParam(create, request.Pool);
            if (await create.ExecuteNonQueryAsync(cancellationToken) == 1)
            {
                await this.ObserveWriteAsync(ExecutionTransaction.Admit, request.InvocationId, "pool", cancellationToken);
            }
        }

        await using var take = Command(transaction, SelectPoolForUpdateSql);
        AddTextParam(take, request.Pool);
        await take.ExecuteScalarAsync(cancellationToken);
    }

    private static async Task<IntentSnapshot?> FindIntentAsync(
        NpgsqlTransaction transaction, AllocationRequest request, byte[] fingerprint, CancellationToken cancellationToken,
        bool lockRow = false)
    {
        await using var command = Command(transaction, lockRow ? FindIntentForUpdateSql : FindIntentSql);
        AddTextParam(command, request.Tenant);
        AddGuidParam(command, request.InvocationId);
        AddTextParam(command, request.Scope);
        AddLongParam(command, request.Generation);
        AddTextParam(command, request.Pool);
        AddTextParam(command, request.OperationKey);
        AddByteaParam(command, fingerprint);
        AddTimestampParam(command, request.Deadline);
        AddFairnessKey(command, request.FairnessKey);
        AddNullableTimestampParam(command, request.FirstGrantAfter);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        bool matches = reader.GetBoolean(3);
        bool pruned = reader.GetBoolean(4);
        return new IntentSnapshot(
            matches,
            matches && pruned,
            matches && !pruned && !await reader.IsDBNullAsync(1, cancellationToken)
                ? ReadReceipt(reader)
                : null);
    }

    private static async Task<(long? Generation, IntentSnapshot? Existing)> LockGenerationAndFindIntentAsync(
        NpgsqlTransaction transaction,
        AllocationRequest request,
        byte[] fingerprint,
        CancellationToken cancellationToken)
    {
        await using var batch = Batch(transaction);
        var lockGen = new NpgsqlBatchCommand(LockGenerationForUpdateSql);
        AddTextParam(lockGen, request.Tenant);
        AddTextParam(lockGen, request.Scope);
        batch.BatchCommands.Add(lockGen);

        var find = new NpgsqlBatchCommand(FindIntentForUpdateSql);
        AddTextParam(find, request.Tenant);
        AddGuidParam(find, request.InvocationId);
        AddTextParam(find, request.Scope);
        AddLongParam(find, request.Generation);
        AddTextParam(find, request.Pool);
        AddTextParam(find, request.OperationKey);
        AddByteaParam(find, fingerprint);
        AddTimestampParam(find, request.Deadline);
        AddFairnessKey(find, request.FairnessKey);
        AddNullableTimestampParam(find, request.FirstGrantAfter);
        batch.BatchCommands.Add(find);

        await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
        long? generation = await reader.ReadAsync(cancellationToken) ? reader.GetInt64(0) : null;
        IntentSnapshot? existing = null;
        if (await reader.NextResultAsync(cancellationToken) &&
            await reader.ReadAsync(cancellationToken))
        {
            bool matches = reader.GetBoolean(3);
            bool pruned = reader.GetBoolean(4);
            existing = new IntentSnapshot(
                matches,
                matches && pruned,
                matches && !pruned && !await reader.IsDBNullAsync(1, cancellationToken)
                    ? ReadReceipt(reader)
                    : null);
        }

        return (generation, existing);
    }

    internal static void WriteFingerprint(AllocationRequest request, Span<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(request);
        ValidateKey(request.Tenant, nameof(request.Tenant));
        ValidateKey(request.Scope, nameof(request.Scope));
        ValidateKey(request.Pool, nameof(request.Pool));
        ValidateKey(request.OperationKey, nameof(request.OperationKey));
        if (request.FairnessKey is { } key && (key.Contains('\0') || (key.Length > 170 && Encoding.UTF8.GetByteCount(key) > 512)))
        {
            throw new ArgumentException("Allocations require a bounded fairness key without NUL characters.", nameof(request));
        }

        ReadOnlySpan<byte> payloadUtf8 = request.PayloadUtf8.Span;
        if (payloadUtf8.IsEmpty)
        {
            ArgumentException.ThrowIfNullOrEmpty(request.Payload);
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(request.Generation);
        ValidateId(request.InvocationId, nameof(request.InvocationId));
        if (request.Deadline == default || request.Deadline == DateTimeOffset.MaxValue)
        {
            throw new ArgumentOutOfRangeException(nameof(request), "An explicit admission deadline is required.");
        }

        if (!payloadUtf8.IsEmpty)
        {
            SHA256.HashData(payloadUtf8, destination);
            return;
        }

        HashPayloadUtf8(request.Payload, destination);
    }

    private static byte[] Fingerprint(AllocationRequest request)
    {
        byte[] digest = new byte[SHA256.HashSizeInBytes];
        WriteFingerprint(request, digest);
        return digest;
    }

    private static void HashPayloadUtf8(ReadOnlySpan<char> payload, Span<byte> destination)
    {
        int maxBytes = Encoding.UTF8.GetMaxByteCount(payload.Length);
        if (maxBytes <= 1024)
        {
            Span<byte> utf8 = stackalloc byte[maxBytes];
            int written = Encoding.UTF8.GetBytes(payload, utf8);
            SHA256.HashData(utf8[..written], destination);
            return;
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(maxBytes);
        try
        {
            int written = Encoding.UTF8.GetBytes(payload, rented);
            SHA256.HashData(rented.AsSpan(0, written), destination);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    private static void AddFairnessKey(NpgsqlCommand command, string? key)
    {
        if (key is null)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value });
            return;
        }

        AddTextParam(command, key);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddTextParam(NpgsqlCommand command, string value) =>
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = value });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddIntParam(NpgsqlCommand command, int value) =>
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = value });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddLongParam(NpgsqlCommand command, long value) =>
        command.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint, TypedValue = value });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddShortParam(NpgsqlCommand command, short value) =>
        command.Parameters.Add(new NpgsqlParameter<short> { NpgsqlDbType = NpgsqlDbType.Smallint, TypedValue = value });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddBoolParam(NpgsqlCommand command, bool value) =>
        command.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = value });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddGuidParam(NpgsqlCommand command, Guid value) =>
        command.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = value });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddByteaParam(NpgsqlCommand command, byte[] value) =>
        command.Parameters.Add(new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlDbType.Bytea, TypedValue = value });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddTimestampParam(NpgsqlCommand command, DateTimeOffset value) =>
        command.Parameters.Add(new NpgsqlParameter<DateTime> { NpgsqlDbType = NpgsqlDbType.TimestampTz, TypedValue = value.UtcDateTime });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddNullableTimestampParam(NpgsqlCommand command, DateTimeOffset? value)
    {
        if (value is { } present)
        {
            AddTimestampParam(command, present);
            return;
        }

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = DBNull.Value });
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddIntervalParam(NpgsqlCommand command, TimeSpan value) =>
        command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = value });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddNullableIntervalParam(NpgsqlCommand command, TimeSpan? value)
    {
        if (value is { } present)
        {
            AddIntervalParam(command, present);
            return;
        }

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = DBNull.Value });
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddArraySegmentParam<T>(NpgsqlCommand command, NpgsqlDbType elementDbType, ArraySegment<T> segment) =>
        command.Parameters.Add(new NpgsqlParameter<ArraySegment<T>> { NpgsqlDbType = NpgsqlDbType.Array | elementDbType, TypedValue = segment });

    private static void ValidateKey(string value, string parameter)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value, parameter);
        if (value.Length > 170 && Encoding.UTF8.GetByteCount(value) > 512)
        {
            throw new ArgumentException("Allocations require an identifier of at most 512 UTF-8 bytes.", parameter);
        }
    }

    private static void ValidateId(Guid value, string parameter)
    {
        if (value == Guid.Empty)
        {
            throw new ArgumentException("Allocations require a nonempty identifier.", parameter);
        }
    }

    internal static DateTimeOffset ToPostgresTimestamp(DateTimeOffset value)
    {
        DateTime utc = value.UtcDateTime;
        if (!DisableInfinityConversions)
        {
            if (utc == DateTime.MaxValue)
            {
                return DateTimeOffset.MaxValue;
            }

            if (utc == DateTime.MinValue)
            {
                return DateTimeOffset.MinValue;
            }
        }

        long micros = (utc.Ticks - PostgresEpochTicks) / TimeSpan.TicksPerMicrosecond;
        return new DateTimeOffset((micros * TimeSpan.TicksPerMicrosecond) + PostgresEpochTicks, TimeSpan.Zero);
    }

    private static DateTimeOffset AsUtc(DateTime value) => new(value, TimeSpan.Zero);

    private static void AddFairnessKey(NpgsqlBatchCommand command, string? key)
    {
        if (key is null)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value });
            return;
        }

        AddTextParam(command, key);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddTextParam(NpgsqlBatchCommand command, string value) =>
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = value });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddIntParam(NpgsqlBatchCommand command, int value) =>
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = value });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddLongParam(NpgsqlBatchCommand command, long value) =>
        command.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint, TypedValue = value });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddBoolParam(NpgsqlBatchCommand command, bool value) =>
        command.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = value });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddGuidParam(NpgsqlBatchCommand command, Guid value) =>
        command.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = value });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddByteaParam(NpgsqlBatchCommand command, byte[] value) =>
        command.Parameters.Add(new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlDbType.Bytea, TypedValue = value });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddTimestampParam(NpgsqlBatchCommand command, DateTimeOffset value) =>
        command.Parameters.Add(new NpgsqlParameter<DateTime> { NpgsqlDbType = NpgsqlDbType.TimestampTz, TypedValue = value.UtcDateTime });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddNullableTimestampParam(NpgsqlBatchCommand command, DateTimeOffset? value)
    {
        if (value is { } present)
        {
            AddTimestampParam(command, present);
            return;
        }

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = DBNull.Value });
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddIntervalParam(NpgsqlBatchCommand command, TimeSpan value) =>
        command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = value });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddNullableIntervalParam(NpgsqlBatchCommand command, TimeSpan? value)
    {
        if (value is { } present)
        {
            AddIntervalParam(command, present);
            return;
        }

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = DBNull.Value });
    }

    private static NpgsqlBatch Batch(NpgsqlTransaction transaction)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var connection = transaction.Connection ?? throw new InvalidOperationException("The transaction must be active.");
        if (transaction.IsolationLevel != IsolationLevel.ReadCommitted)
        {
            throw new InvalidOperationException("Allocation requires a read-committed transaction.");
        }

        return new NpgsqlBatch(connection, transaction);
    }

    private static NpgsqlCommand Command(NpgsqlTransaction transaction, string sql)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var connection = transaction.Connection ?? throw new InvalidOperationException("The transaction must be active.");
        if (transaction.IsolationLevel != IsolationLevel.ReadCommitted)
        {
            throw new InvalidOperationException("Allocation requires a read-committed transaction.");
        }

        return new NpgsqlCommand(sql, connection, transaction);
    }

    private static NpgsqlCommand Command(NpgsqlTransaction transaction, string sql, params object[] parameters)
    {
        var command = Command(transaction, sql);
        foreach (var parameter in parameters)
        {
            command.Parameters.AddWithValue(parameter);
        }

        return command;
    }

    private static NpgsqlCommand ReadCommand(NpgsqlTransaction transaction, string sql)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var connection = transaction.Connection ?? throw new InvalidOperationException("The transaction must be active.");
        if (transaction.IsolationLevel is not (IsolationLevel.ReadCommitted or IsolationLevel.RepeatableRead))
        {
            throw new InvalidOperationException("Allocation reads require a read-committed or repeatable-read transaction.");
        }

        return new NpgsqlCommand(sql, connection, transaction);
    }

    private static NpgsqlCommand ReadCommand(NpgsqlTransaction transaction, string sql, params object[] parameters)
    {
        var command = ReadCommand(transaction, sql);
        foreach (var parameter in parameters)
        {
            command.Parameters.AddWithValue(parameter);
        }

        return command;
    }

    private ValueTask ObserveWriteAsync(
        ExecutionTransaction transaction, Guid invocationId, string write, CancellationToken cancellationToken) =>
        observer is null
            ? ValueTask.CompletedTask
            : observer.ReachAsync(new(transaction, TransactionMoment.AfterWrite, invocationId.ToString("N"), write), cancellationToken);

    private ValueTask ObserveScopeWriteAsync(
        ExecutionTransaction transaction, string tenant, string scope, string write, CancellationToken cancellationToken) =>
        observer is null
            ? ValueTask.CompletedTask
            : observer.ReachAsync(new(transaction, TransactionMoment.AfterWrite, $"{tenant}/{scope}", write), cancellationToken);

    private readonly record struct IntentSnapshot(bool Matches, bool Pruned, AllocationReceipt? Receipt);
}
