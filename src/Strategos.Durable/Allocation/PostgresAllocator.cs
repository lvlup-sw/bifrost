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
    private const int CurrentSchemaVersion = 14;

    /// <summary>Creates the allocation schema during host migration.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="cancellationToken">Cancellation for the migration.</param>
    /// <returns>The asynchronous schema operation.</returns>
    public async Task InitializeAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken = default)
    {
        if (await HasCurrentSchemaAsync(transaction, cancellationToken).ConfigureAwait(false))
        {
            return;
        }

        await using var migrationLock = Command(transaction, "SELECT pg_advisory_xact_lock(879029934981130682)");
        await migrationLock.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        await using var versions = Command(transaction, """
            CREATE SCHEMA IF NOT EXISTS strategos_allocation;
            CREATE TABLE IF NOT EXISTS strategos_allocation.migration (version integer PRIMARY KEY);
            """);
        await versions.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        if (await ClaimMigrationAsync(transaction, 2, cancellationToken).ConfigureAwait(false))
        {
            await ApplyMigrationAsync(transaction, "001_Allocation", cancellationToken).ConfigureAwait(false);
            await ApplyMigrationAsync(transaction, "002_RetentionAndSupersession", cancellationToken).ConfigureAwait(false);
        }

        if (await ClaimMigrationAsync(transaction, 3, cancellationToken).ConfigureAwait(false))
        {
            await ApplyMigrationAsync(transaction, "003_WorkflowPending", cancellationToken).ConfigureAwait(false);
        }

        if (await ClaimMigrationAsync(transaction, 4, cancellationToken).ConfigureAwait(false))
        {
            await ApplyMigrationAsync(transaction, "004_RecoveryIngress", cancellationToken).ConfigureAwait(false);
        }

        if (await ClaimMigrationAsync(transaction, 5, cancellationToken).ConfigureAwait(false))
        {
            await ApplyMigrationAsync(transaction, "005_RecoveryWorkload", cancellationToken).ConfigureAwait(false);
        }

        if (await ClaimMigrationAsync(transaction, 6, cancellationToken).ConfigureAwait(false))
        {
            await ApplyMigrationAsync(transaction, "006_FairnessKey", cancellationToken).ConfigureAwait(false);
        }

        if (await ClaimMigrationAsync(transaction, 7, cancellationToken).ConfigureAwait(false))
        {
            await ApplyMigrationAsync(transaction, "007_RelaxedPriority", cancellationToken).ConfigureAwait(false);
        }

        if (await ClaimMigrationAsync(transaction, 8, cancellationToken).ConfigureAwait(false))
        {
            await ApplyMigrationAsync(transaction, "008_AttemptHistory", cancellationToken).ConfigureAwait(false);
        }

        if (await ClaimMigrationAsync(transaction, 9, cancellationToken).ConfigureAwait(false))
        {
            await ApplyMigrationAsync(transaction, "009_WorkSearch", cancellationToken).ConfigureAwait(false);
        }

        if (await ClaimMigrationAsync(transaction, 10, cancellationToken).ConfigureAwait(false))
        {
            await ApplyMigrationAsync(transaction, "010_AttemptCompletion", cancellationToken).ConfigureAwait(false);
        }

        if (await ClaimMigrationAsync(transaction, 11, cancellationToken).ConfigureAwait(false))
        {
            await ApplyMigrationAsync(transaction, "011_WorkPoolSearch", cancellationToken).ConfigureAwait(false);
        }

        if (await ClaimMigrationAsync(transaction, 12, cancellationToken).ConfigureAwait(false))
        {
            await ApplyMigrationAsync(transaction, "012_ExternalRecheck", cancellationToken).ConfigureAwait(false);
        }

        if (await ClaimMigrationAsync(transaction, 13, cancellationToken).ConfigureAwait(false))
        {
            await ApplyMigrationAsync(transaction, "013_SupervisionCounts", cancellationToken).ConfigureAwait(false);
        }

        if (await ClaimMigrationAsync(transaction, CurrentSchemaVersion, cancellationToken).ConfigureAwait(false))
        {
            await ApplyMigrationAsync(transaction, "014_LeaseProvenance", cancellationToken).ConfigureAwait(false);
        }
    }

    private static async Task<bool> ClaimMigrationAsync(
        NpgsqlTransaction transaction, int version, CancellationToken cancellationToken)
    {
        await using var claim = Command(transaction, """
            INSERT INTO strategos_allocation.migration (version) VALUES ($1)
            ON CONFLICT DO NOTHING RETURNING version
            """, version);
        return await claim.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is int;
    }

    private static async Task<bool> HasCurrentSchemaAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        await using var table = Command(transaction, "SELECT to_regclass('strategos_allocation.migration') IS NOT NULL");
        if (await table.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not true)
        {
            return false;
        }

        await using var version = Command(transaction, "SELECT EXISTS (SELECT 1 FROM strategos_allocation.migration WHERE version = $1)",
            CurrentSchemaVersion);
        return await version.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
    }

    private static async Task ApplyMigrationAsync(NpgsqlTransaction transaction, string name, CancellationToken cancellationToken)
    {
        await using var script = typeof(PostgresAllocator).Assembly.GetManifestResourceStream(
            $"Strategos.Durable.Allocation.{name}.sql")
            ?? throw new InvalidOperationException("The allocation migration resource is missing.");
        using var reader = new StreamReader(script);
        var sql = await reader.ReadToEndAsync(cancellationToken).ConfigureAwait(false);
        await using var migration = Command(transaction, sql);
        await migration.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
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
        var generation = await LockGenerationAsync(transaction, request.Tenant, request.Scope, cancellationToken)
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
                (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline, fairness_key)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT DO NOTHING
            """,
            request.Tenant, request.InvocationId, request.Scope, request.Generation, request.Pool, request.OperationKey,
            fingerprint, request.Payload, request.Deadline.ToUniversalTime());
        AddFairnessKey(command, request.FairnessKey);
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
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limits.Pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limits.PerTenant);
        if (limits.ReceiptRetention is { } retention)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(retention, TimeSpan.FromMicroseconds(1));
        }

        var fingerprint = Fingerprint(request);
        var generation = await LockGenerationAsync(transaction, request.Tenant, request.Scope, cancellationToken)
            .ConfigureAwait(false);
        var existing = await FindIntentAsync(transaction, request, fingerprint, cancellationToken).ConfigureAwait(false);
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

        await this.LockPoolAsync(transaction, request, cancellationToken).ConfigureAwait(false);
        await CheckFairnessPolicyAsync(transaction, request, limits.FairnessKey, cancellationToken).ConfigureAwait(false);
        var topology = limits.RelaxedPriority?.Bind();
        if (!workflow && topology is not null)
        {
            throw new ArgumentException("Relaxed priority requires a recorded workflow reservation.", nameof(limits));
        }

        long lastPosition = await CheckWorkflowTopologyAsync(transaction, request.Pool, topology, cancellationToken)
            .ConfigureAwait(false);
        await using var capacity = Command(
            transaction,
            """
            SELECT count(*) < $3 AND count(*) FILTER (WHERE tenant = $2) < $4 AND
                       ($6 IS NULL OR count(*) FILTER (WHERE tenant = $2 AND fairness_key = $6) < $7),
                   clock_timestamp() >= $5
            FROM strategos_allocation.intent
            WHERE pool = $1 AND work_id IS NOT NULL AND outcome_kind IS NULL
            """,
            request.Pool, request.Tenant, limits.Pool, limits.PerTenant, request.Deadline.ToUniversalTime());
        AddFairnessKey(capacity, request.FairnessKey);
        capacity.Parameters.AddWithValue(limits.FairnessKey?.Concurrency ?? 0);
        bool expired;
        bool available;
        await using (var reader = await capacity.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            expired = reader.GetBoolean(1);
            available = reader.GetBoolean(0);
        }

        if (expired)
        {
            if (workflow)
            {
                await ReleaseWorkflowPendingAsync(transaction, request, false, cancellationToken).ConfigureAwait(false);
            }

            return new(AdmissionStatus.Expired);
        }

        if (!allowNewAllocation || !available ||
            (workflow && !await IsNextWorkflowAsync(transaction, request, limits, topology, lastPosition, cancellationToken).ConfigureAwait(false)))
        {
            return new(AdmissionStatus.Full);
        }

        var workId = Guid.NewGuid();
        await using var allocate = Command(
            transaction,
            """
            WITH timing AS MATERIALIZED (SELECT clock_timestamp() AS now)
            UPDATE strategos_allocation.intent i SET work_id = $3, admitted_at = timing.now, supervisor_waiting = false,
                receipt_replay_until = CASE WHEN $4 > interval '0' THEN timing.now + $4 END
            FROM timing
            WHERE i.tenant = $1 AND i.invocation_id = $2 AND i.work_id IS NULL AND deadline > timing.now
            RETURNING admitted_at
            """,
            request.Tenant, request.InvocationId, workId, limits.ReceiptRetention ?? TimeSpan.Zero);
        if (await allocate.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not DateTime admittedAt)
        {
            if (workflow)
            {
                await ReleaseWorkflowPendingAsync(transaction, request, false, cancellationToken).ConfigureAwait(false);
            }

            return new(AdmissionStatus.Expired);
        }

        if (workflow)
        {
            await ReleaseWorkflowPendingAsync(transaction, request, true, cancellationToken).ConfigureAwait(false);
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

    private async Task LockPoolAsync(
        NpgsqlTransaction transaction, AllocationRequest request, CancellationToken cancellationToken)
    {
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
        NpgsqlTransaction transaction, AllocationRequest request, byte[] fingerprint, CancellationToken cancellationToken)
    {
        await using var command = Command(
            transaction,
            """
            SELECT invocation_id, work_id, admitted_at,
                   invocation_id = $2 AND scope = $3 AND generation = $4 AND pool = $5
                       AND operation_key = $6 AND request_fingerprint = $7 AND deadline = $8
                       AND fairness_key IS NOT DISTINCT FROM $9,
                pruned_at IS NOT NULL
            FROM strategos_allocation.intent
            WHERE tenant = $1 AND (invocation_id = $2 OR (scope = $3 AND pool = $5 AND operation_key = $6))
            ORDER BY (invocation_id = $2) DESC
            LIMIT 1
            """,
            request.Tenant, request.InvocationId, request.Scope, request.Generation, request.Pool, request.OperationKey,
            fingerprint, request.Deadline.ToUniversalTime());
        AddFairnessKey(command, request.FairnessKey);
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
