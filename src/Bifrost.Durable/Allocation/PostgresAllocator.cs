using Bifrost.Schema;

using System.Data;
using System.Security.Cryptography;
using System.Text;

using Npgsql;
using NpgsqlTypes;

using Strategos.Execution;

namespace Strategos.Durable.Allocation;

/// <summary>Allocates work using the caller's PostgreSQL transaction.</summary>
/// <remarks>All writes are staged. The caller owns commit, rollback and retries.</remarks>
/// <param name="observer">Optional execution checkpoints for fault injection.</param>
public sealed partial class PostgresAllocator(ITransactionObserver? observer = null)
{
    /// <summary>Creates the allocation schema during host migration.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="cancellationToken">Cancellation for the migration.</param>
    /// <returns>The asynchronous schema operation.</returns>
    public async Task InitializeAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken = default)
    {
        await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), transaction, cancellationToken).ConfigureAwait(false);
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
        (await this.AdvanceGenerationAsync(transaction, tenant, scope, generation, cancellationToken).ConfigureAwait(false)).Active;

    // Read committed obtains a fresh snapshot after any wait on the generation row.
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
        await using var command = Command(
            transaction,
            """
            INSERT INTO strategos_allocation.generation AS current (tenant, scope, generation)
            VALUES ($1, $2, $3)
            ON CONFLICT (tenant, scope) DO UPDATE SET generation = EXCLUDED.generation
                WHERE current.generation <= EXCLUDED.generation
            """,
            tenant, scope, generation);
        if (await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 0)
        {
            return new(false, []);
        }

        var checkpoint = $"{tenant}/{scope}";
        await this.ObserveWriteAsync(ExecutionTransaction.Request, checkpoint, "generation", cancellationToken).ConfigureAwait(false);

        await using var retire = Command(
            transaction,
            """
            WITH retired AS (
                UPDATE strategos_allocation.intent AS i
                SET outcome_kind = 5, revision = revision + 1, lease_id = NULL, lease_expires_at = NULL
                WHERE i.tenant = $1 AND i.scope = $2 AND i.generation < $3
                    AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL
                RETURNING i.tenant, i.work_id, i.invocation_id, i.revision
            ), recorded AS (
                INSERT INTO strategos_allocation.outcome (tenant, work_id, revision, outcome_kind, reason, recorded_at)
                SELECT tenant, work_id, revision, 5, 'generation superseded', clock_timestamp() FROM retired
                RETURNING work_id, revision
            )
            SELECT retired.invocation_id, recorded.work_id, recorded.revision
            FROM retired JOIN recorded USING (work_id)
            ORDER BY retired.invocation_id
            """,
            tenant, scope, generation);
        var retired = new List<SupersededAllocation>();
        await using (var reader = await retire.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                retired.Add(new(reader.GetGuid(0), reader.GetGuid(1), reader.GetInt64(2)));
            }
        }

        if (retired.Count > 0)
        {
            await this.ObserveWriteAsync(ExecutionTransaction.Request, checkpoint, "superseded-outcomes", cancellationToken).ConfigureAwait(false);
        }

        await using (var release = Command(transaction, """
            DELETE FROM strategos_allocation.workflow_pending AS p
            USING strategos_allocation.intent AS i
            WHERE p.tenant = i.tenant AND p.invocation_id = i.invocation_id
                AND i.tenant = $1 AND i.scope = $2 AND i.generation < $3
            """, tenant, scope, generation))
        {
            await release.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        return new(true, retired.AsReadOnly());
    }

    /// <summary>Stages an immutable dispatch intent with the caller's request transaction.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="request">The immutable request to record.</param>
    /// <param name="cancellationToken">Cancellation for the intent write.</param>
    /// <returns>The status within the caller's transaction.</returns>
    public async Task<IntentStatus> RecordIntentAsync(
        NpgsqlTransaction transaction, AllocationRequest request, CancellationToken cancellationToken = default)
    {
        var fingerprint = Fingerprint(request);
        var generation = await LockGenerationSharedAsync(transaction, request.Tenant, request.Scope, cancellationToken)
            .ConfigureAwait(false);
        var existing = await FindIntentAsync(transaction, request, fingerprint, cancellationToken).ConfigureAwait(false);
        if (existing is not null)
        {
            return existing.Matches ? IntentStatus.Duplicate : IntentStatus.Conflict;
        }

        if (generation != request.Generation)
        {
            return generation > request.Generation ? IntentStatus.Superseded : IntentStatus.UnknownGeneration;
        }

        await using var command = Command(
            transaction,
            """
            INSERT INTO strategos_allocation.intent
                (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline, fairness_key, first_grant_after)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            ON CONFLICT DO NOTHING
            """,
            request.Tenant, request.InvocationId, request.Scope, request.Generation, request.Pool, request.OperationKey,
            fingerprint, request.Payload, request.Deadline.ToUniversalTime());
        AddFairnessKey(command, request.FairnessKey);
        command.Parameters.AddWithValue(NpgsqlDbType.TimestampTz, (object?)request.FirstGrantAfter?.ToUniversalTime() ?? DBNull.Value);
        if (await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 1)
        {
            await this.ObserveWriteAsync(ExecutionTransaction.Request, request.InvocationId.ToString("N"), "intent", cancellationToken)
                .ConfigureAwait(false);
            return IntentStatus.Recorded;
        }

        var raced = await FindIntentAsync(transaction, request, fingerprint, cancellationToken).ConfigureAwait(false);
        return raced is { Matches: true } ? IntentStatus.Duplicate : IntentStatus.Conflict;
    }

    /// <summary>Stages a new receipt or recovers the retained receipt for a matching visit.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="request">The immutable request previously recorded.</param>
    /// <param name="limits">The current limits for the dispatch pool.</param>
    /// <param name="cancellationToken">Cancellation for the admission attempt.</param>
    /// <returns>An admission disposition and any receipt.</returns>
    public Task<AdmissionResult> AdmitAsync(
        NpgsqlTransaction transaction, AllocationRequest request, AllocationLimits limits,
        CancellationToken cancellationToken = default) =>
        this.AdmitCoreAsync(transaction, request, limits, workflow: false, cancellationToken);

    internal Task<AdmissionResult> AdmitWorkflowAsync(
        NpgsqlTransaction transaction, AllocationRequest request, AllocationLimits limits, CancellationToken cancellationToken,
        bool allowNewAllocation = true) =>
        this.AdmitCoreAsync(transaction, request, limits, workflow: true, cancellationToken, allowNewAllocation);

    private async Task<AdmissionResult> AdmitCoreAsync(
        NpgsqlTransaction transaction, AllocationRequest request, AllocationLimits limits, bool workflow, CancellationToken cancellationToken,
        bool allowNewAllocation = true)
    {
        ValidateLimits(limits);
        var fingerprint = Fingerprint(request);
        var generation = await LockGenerationSharedAsync(transaction, request.Tenant, request.Scope, cancellationToken)
            .ConfigureAwait(false);
        var existing = await FindIntentAsync(transaction, request, fingerprint, cancellationToken, lockRow: true).ConfigureAwait(false);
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
        if (!workflow && (topology is not null || limits.VirtualPriority is not null || limits.FirstInFirstOut))
        {
            throw new ArgumentException("Configured queue ordering requires a recorded workflow reservation.", nameof(limits));
        }

        if (await TryDeferWithoutPoolLockAsync(transaction, request, limits, topology, allowNewAllocation, cancellationToken)
            .ConfigureAwait(false) is { } deferred)
        {
            return deferred;
        }

        PoolRotationCursor cursor;
        if (await TryLockConfiguredPoolAsync(transaction, request, limits, topology, cancellationToken).ConfigureAwait(false) is { } lockedCursor)
        {
            cursor = lockedCursor;
        }
        else
        {
            await this.LockPoolAsync(transaction, request, cancellationToken).ConfigureAwait(false);
            await CheckFairnessPolicyAsync(transaction, request, limits.FairnessKey, cancellationToken).ConfigureAwait(false);
            cursor = await CheckWorkflowTopologyAsync(transaction, request.Pool, topology, limits.OrderingIdentity, cancellationToken)
                .ConfigureAwait(false);
        }

        return await this.GrantUnderLocksAsync(transaction, new GrantTarget(request), limits,
            workflow ? AdmissionTurn.NamedWorkflow : AdmissionTurn.Direct, allowNewAllocation, topology, cursor, cancellationToken).ConfigureAwait(false);
    }

    private static async Task<PoolRotationCursor?> TryLockConfiguredPoolAsync(
        NpgsqlTransaction transaction, AllocationRequest request, AllocationLimits limits, RelaxedDispatchTopology? topology,
        CancellationToken cancellationToken)
    {
        await using var check = Command(
            transaction,
            """
            SELECT last_workflow_tenant, last_workflow_position
            FROM strategos_allocation.pool AS p
            WHERE p.pool = $1 AND COALESCE(p.virtual_policy, '') = $6
                AND (p.relaxed_version, p.relaxed_sizing_input, p.relaxed_explicit, p.relaxed_stripes) = ($2, $3, $4, $5)
                AND coalesce(p.fairness_pending, 0) = $7 AND coalesce(p.fairness_concurrency, 0) = $8
            FOR UPDATE
            """,
            request.Pool, topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion,
            topology?.SizingInput ?? 0, topology?.ExplicitSizing ?? false, topology?.StripeCount ?? 0, limits.OrderingIdentity,
            limits.FairnessKey?.Pending ?? 0, limits.FairnessKey?.Concurrency ?? 0);
        await using var reader = await check.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        string? lastTenant = await reader.IsDBNullAsync(0, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(0);
        return new PoolRotationCursor(lastTenant, reader.GetInt64(1));
    }

    private static async Task<AdmissionResult?> TryDeferWithoutPoolLockAsync(
        NpgsqlTransaction transaction, AllocationRequest request, AllocationLimits limits, RelaxedDispatchTopology? topology,
        bool allowNewAllocation, CancellationToken cancellationToken)
    {
        if ((request.FairnessKey is null) != (limits.FairnessKey is null))
        {
            throw new ArgumentException("The request and its pool must agree on fairness keying.", nameof(request));
        }

        if (limits.FairnessKey is { } keyed)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(keyed.Pending);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(keyed.Concurrency);
        }

        await using var check = Command(
            transaction,
            """
            SELECT clock_timestamp() >= $9,
                   clock_timestamp() > $10,
                   $11 IS NOT NULL AND ($9 - clock_timestamp()) > $11,
                   NOT $12 OR (
                       SELECT count(*) >= $13
                           OR count(*) FILTER (WHERE i.tenant = $14) >= $15
                           OR ($16 IS NOT NULL AND count(*) FILTER (WHERE i.tenant = $14 AND i.fairness_key = $16) >= $8)
                       FROM strategos_allocation.intent AS i
                       WHERE i.pool = $1 AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL)
            FROM strategos_allocation.pool AS p
            WHERE p.pool = $1 AND COALESCE(p.virtual_policy, '') = $6
                AND (p.relaxed_version, p.relaxed_sizing_input, p.relaxed_explicit, p.relaxed_stripes) = ($2, $3, $4, $5)
                AND coalesce(p.fairness_pending, 0) = $7 AND coalesce(p.fairness_concurrency, 0) = $8
            """,
            request.Pool, topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion,
            topology?.SizingInput ?? 0, topology?.ExplicitSizing ?? false, topology?.StripeCount ?? 0, limits.OrderingIdentity,
            limits.FairnessKey?.Pending ?? 0, limits.FairnessKey?.Concurrency ?? 0,
            request.Deadline.ToUniversalTime(), request.LatestExternalAdmission);
        check.Parameters.AddWithValue(NpgsqlDbType.Interval, (object?)limits.MaximumAdmissionWindow ?? DBNull.Value);
        check.Parameters.AddWithValue(allowNewAllocation);
        check.Parameters.AddWithValue(limits.Pool);
        check.Parameters.AddWithValue(NpgsqlDbType.Text, request.Tenant);
        check.Parameters.AddWithValue(limits.PerTenant);
        AddFairnessKey(check, request.FairnessKey);
        await using var reader = await check.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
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
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limits.Pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limits.PerTenant);
        if (limits.ReceiptRetention is { } retention)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(retention, TimeSpan.FromMicroseconds(1));
        }

        if (limits.MaximumAdmissionWindow is { } window)
            ArgumentOutOfRangeException.ThrowIfLessThan(window, TimeSpan.FromMicroseconds(1));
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
        await using var capacity = Command(
            transaction,
            """
            SELECT count(*) < $3 AND count(*) FILTER (WHERE tenant = $2) < $4 AND
                       ($6 IS NULL OR count(*) FILTER (WHERE tenant = $2 AND fairness_key = $6) < $7),
                   clock_timestamp() >= $5, clock_timestamp() > $8,
                   $9 IS NOT NULL AND ($5 - clock_timestamp()) > $9
            FROM strategos_allocation.intent
            WHERE pool = $1 AND work_id IS NOT NULL AND outcome_kind IS NULL
            """,
            request.Pool, request.Tenant, limits.Pool, limits.PerTenant, request.Deadline.ToUniversalTime());
        AddFairnessKey(capacity, request.FairnessKey);
        capacity.Parameters.AddWithValue(limits.FairnessKey?.Concurrency ?? 0);
        capacity.Parameters.AddWithValue(request.LatestExternalAdmission);
        capacity.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Interval, (object?)limits.MaximumAdmissionWindow ?? DBNull.Value);
        bool tooLong;
        bool expired;
        bool invalidPolicy;
        bool available;
        await using (var reader = await capacity.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            expired = reader.GetBoolean(1);
            invalidPolicy = reader.GetBoolean(2);
            available = reader.GetBoolean(0);
            tooLong = reader.GetBoolean(3);
        }

        if (tooLong) return new(AdmissionStatus.ReplayWindowTooLong);

        if (expired || invalidPolicy)
        {
            if (turn != AdmissionTurn.Direct)
            {
                await ReleaseWorkflowPendingAsync(transaction, request, null, cancellationToken).ConfigureAwait(false);
            }

            return new(expired ? AdmissionStatus.Expired : AdmissionStatus.InvalidPolicy);
        }

        if (!allowNewAllocation || !available ||
            (turn == AdmissionTurn.NamedWorkflow && (await SelectNextWorkflowAsync(transaction, request.Pool, limits, topology,
                cursor, cancellationToken, request).ConfigureAwait(false))?.InvocationId != request.InvocationId))
        {
            return new(AdmissionStatus.Full);
        }

        var workId = Guid.NewGuid();
        await using var allocate = Command(
            transaction,
            """
            WITH timing AS MATERIALIZED (SELECT clock_timestamp() AS now),
            allocated AS (
                UPDATE strategos_allocation.intent AS i
                SET work_id = $3, admitted_at = timing.now, supervisor_waiting = false,
                    receipt_replay_until = CASE WHEN $4 > interval '0' THEN timing.now + $4 END
                FROM timing
                WHERE i.tenant = $1 AND i.invocation_id = $2 AND i.work_id IS NULL AND deadline > timing.now AND timing.now <= $5
                RETURNING admitted_at
            ),
            released AS (
                DELETE FROM strategos_allocation.workflow_pending AS p
                WHERE $6 AND p.tenant = $1 AND p.invocation_id = $2
                RETURNING p.position, p.dispatch_key
            ),
            rotated AS (
                UPDATE strategos_allocation.workflow_key_turn AS t
                SET last_turn = nextval(pg_get_serial_sequence('strategos_allocation.workflow_pending', 'position'))
                FROM allocated, released AS r
                WHERE $7 AND t.pool = $8 AND t.tenant = $1 AND t.key = r.dispatch_key
            ),
            advanced AS (
                UPDATE strategos_allocation.pool AS pool
                SET last_workflow_tenant = $1, last_workflow_position = r.position
                FROM allocated, released AS r
                WHERE pool.pool = $8
            )
            SELECT allocated.admitted_at, timing.now > $5
            FROM timing LEFT JOIN allocated ON true
            """,
            request.Tenant, request.InvocationId, workId, limits.ReceiptRetention ?? TimeSpan.Zero, request.LatestExternalAdmission,
            turn != AdmissionTurn.Direct, limits.RotatesFairnessKeys && request.FairnessKey is not null, request.Pool);
        DateTime? admissionTime;
        await using (var allocation = await allocate.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            await allocation.ReadAsync(cancellationToken).ConfigureAwait(false);
            admissionTime = await allocation.IsDBNullAsync(0, cancellationToken).ConfigureAwait(false) ? null : allocation.GetDateTime(0);
            invalidPolicy = allocation.GetBoolean(1);
        }

        if (admissionTime is not { } admittedAt)
        {
            return new(invalidPolicy ? AdmissionStatus.InvalidPolicy : AdmissionStatus.Expired);
        }

        await this.ObserveWriteAsync(ExecutionTransaction.Admit, request.InvocationId.ToString("N"), "receipt", cancellationToken)
            .ConfigureAwait(false);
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
        await using var command = ReadCommand(
            transaction,
            """
            SELECT invocation_id, work_id, admitted_at
            FROM strategos_allocation.intent
            WHERE tenant = $1 AND scope = $2 AND pool = $3 AND operation_key = $4 AND work_id IS NOT NULL AND pruned_at IS NULL
            """,
            tenant, scope, pool, operationKey);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        return await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ? ReadReceipt(reader) : null;
    }

    private static AllocationReceipt ReadReceipt(NpgsqlDataReader reader) =>
        new(reader.GetGuid(0), reader.GetGuid(1), AsUtc(reader.GetDateTime(2)));

    internal static async Task<long?> LockGenerationAsync(
        NpgsqlTransaction transaction, string tenant, string scope, CancellationToken cancellationToken)
    {
        await using var command = Command(
            transaction,
            "SELECT generation FROM strategos_allocation.generation WHERE tenant = $1 AND scope = $2 FOR UPDATE",
            tenant, scope);
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as long?;
    }

    private static async Task<long?> LockGenerationSharedAsync(
        NpgsqlTransaction transaction, string tenant, string scope, CancellationToken cancellationToken)
    {
        await using var command = Command(
            transaction,
            "SELECT generation FROM strategos_allocation.generation WHERE tenant = $1 AND scope = $2 FOR SHARE",
            tenant, scope);
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as long?;
    }

    private async Task LockPoolAsync(
        NpgsqlTransaction transaction, AllocationRequest request, CancellationToken cancellationToken)
    {
        await using (var existing = Command(
            transaction, "SELECT pool FROM strategos_allocation.pool WHERE pool = $1 FOR UPDATE", request.Pool))
        {
            if (await existing.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not null)
            {
                return;
            }
        }

        await using var create = Command(
            transaction, "INSERT INTO strategos_allocation.pool (pool) VALUES ($1) ON CONFLICT DO NOTHING", request.Pool);
        if (await create.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 1)
        {
            await this.ObserveWriteAsync(ExecutionTransaction.Admit, request.InvocationId.ToString("N"), "pool", cancellationToken)
                .ConfigureAwait(false);
        }

        await using var take = Command(
            transaction, "SELECT pool FROM strategos_allocation.pool WHERE pool = $1 FOR UPDATE", request.Pool);
        await take.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task<IntentSnapshot?> FindIntentAsync(
        NpgsqlTransaction transaction, AllocationRequest request, byte[] fingerprint, CancellationToken cancellationToken,
        bool lockRow = false)
    {
        await using var command = Command(
            transaction,
            $"""
            SELECT invocation_id, work_id, admitted_at,
                   invocation_id = $2 AND scope = $3 AND generation = $4 AND pool = $5
                       AND operation_key = $6 AND request_fingerprint = $7 AND deadline = $8
                       AND fairness_key IS NOT DISTINCT FROM $9 AND first_grant_after IS NOT DISTINCT FROM $10,
                pruned_at IS NOT NULL
            FROM strategos_allocation.intent
            WHERE tenant = $1 AND (invocation_id = $2 OR (scope = $3 AND pool = $5 AND operation_key = $6))
            ORDER BY (invocation_id = $2) DESC
            LIMIT 1
            {(lockRow ? "FOR NO KEY UPDATE" : string.Empty)}
            """,
            request.Tenant, request.InvocationId, request.Scope, request.Generation, request.Pool, request.OperationKey,
            fingerprint, request.Deadline.ToUniversalTime());
        AddFairnessKey(command, request.FairnessKey);
        command.Parameters.AddWithValue(NpgsqlDbType.TimestampTz, (object?)request.FirstGrantAfter?.ToUniversalTime() ?? DBNull.Value);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        bool matches = reader.GetBoolean(3);
        bool pruned = reader.GetBoolean(4);
        return new(matches, matches && pruned, matches && !pruned &&
            !await reader.IsDBNullAsync(1, cancellationToken).ConfigureAwait(false)
            ? ReadReceipt(reader)
            : null);
    }

    private static byte[] Fingerprint(AllocationRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        ValidateKey(request.Tenant, nameof(request.Tenant));
        ValidateKey(request.Scope, nameof(request.Scope));
        ValidateKey(request.Pool, nameof(request.Pool));
        ValidateKey(request.OperationKey, nameof(request.OperationKey));
        if (request.FairnessKey is { } key && (key.Contains('\0') || Encoding.UTF8.GetByteCount(key) > 512))
        {
            throw new ArgumentException("Allocations require a bounded fairness key without NUL characters.", nameof(request));
        }

        ArgumentException.ThrowIfNullOrEmpty(request.Payload);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(request.Generation);
        ValidateId(request.InvocationId, nameof(request.InvocationId));
        if (request.Deadline == default || request.Deadline == DateTimeOffset.MaxValue)
        {
            throw new ArgumentOutOfRangeException(nameof(request), "An explicit admission deadline is required.");
        }

        return SHA256.HashData(Encoding.UTF8.GetBytes(request.Payload));
    }

    private static void AddFairnessKey(NpgsqlCommand command, string? key) =>
        command.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)key ?? DBNull.Value);

    private static void ValidateKey(string value, string parameter)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value, parameter);
        if (Encoding.UTF8.GetByteCount(value) > 512)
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

    private static DateTimeOffset AsUtc(DateTime value) => new(value, TimeSpan.Zero);

    private static NpgsqlCommand Command(NpgsqlTransaction transaction, string sql, params object[] parameters)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var connection = transaction.Connection ?? throw new InvalidOperationException("The transaction must be active.");
        if (transaction.IsolationLevel != IsolationLevel.ReadCommitted)
        {
            throw new InvalidOperationException("Allocation requires a read-committed transaction.");
        }

        return CreateCommand(transaction, connection, sql, parameters);
    }

    private static NpgsqlCommand ReadCommand(NpgsqlTransaction transaction, string sql, params object[] parameters)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var connection = transaction.Connection ?? throw new InvalidOperationException("The transaction must be active.");
        if (transaction.IsolationLevel is not (IsolationLevel.ReadCommitted or IsolationLevel.RepeatableRead))
        {
            throw new InvalidOperationException("Allocation reads require a read-committed or repeatable-read transaction.");
        }

        return CreateCommand(transaction, connection, sql, parameters);
    }

    private static NpgsqlCommand CreateCommand(NpgsqlTransaction transaction, NpgsqlConnection connection, string sql, object[] parameters)
    {
        var command = new NpgsqlCommand(sql, connection, transaction);
        foreach (var parameter in parameters)
        {
            command.Parameters.AddWithValue(parameter);
        }

        return command;
    }

    private ValueTask ObserveWriteAsync(
        ExecutionTransaction transaction, string invocation, string write, CancellationToken cancellationToken) =>
        observer?.ReachAsync(new(transaction, TransactionMoment.AfterWrite, invocation, write), cancellationToken) ?? ValueTask.CompletedTask;

    private sealed record IntentSnapshot(bool Matches, bool Pruned, AllocationReceipt? Receipt);
}
