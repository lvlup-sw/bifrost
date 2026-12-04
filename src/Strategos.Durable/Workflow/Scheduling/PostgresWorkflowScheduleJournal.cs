using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Npgsql;
using NpgsqlTypes;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution;
using Strategos.Execution.Scheduling;
using Strategos.Services.Scheduling;

namespace Strategos.Durable.Workflow.Scheduling;

/// <summary>Persists one authoritative schedule cursor and immutable occurrence journal.</summary>
/// <param name="dataSource">The same private database used by the allocation store.</param>
/// <param name="allocator">The shared allocator for scheduled work.</param>
/// <param name="observer">The optional test fault observer.</param>
/// <param name="recovery">The independently issued epoch when this journal runs in a protected host.</param>
/// <param name="limits">The deployment's schedule capacity shared by all schedule hosts.</param>
/// <param name="cadences">The exact custom calendar bindings available to this journal.</param>
public sealed partial class PostgresWorkflowScheduleJournal(
    NpgsqlDataSource dataSource, PostgresAllocator? allocator, ITransactionObserver? observer,
    RecoveryRuntimeSession? recovery, WorkflowScheduleLimits limits, WorkflowScheduleCadences? cadences)
    : IBatchedWorkflowScheduleJournal, IWorkflowScheduleOperations, IWorkflowScheduleHistory, IWorkflowScheduleArchive
{
    private const string Schema = """
        CREATE TABLE IF NOT EXISTS strategos_schedule.schedule (
            service text COLLATE "C" NOT NULL,
            tenant text COLLATE "C" NOT NULL,
            schedule_key text COLLATE "C" NOT NULL,
            generation bigint NOT NULL CHECK (generation > 0),
            fingerprint text NOT NULL,
            next_at timestamptz,
            body jsonb NOT NULL,
            PRIMARY KEY (service, tenant, schedule_key)
        );

        CREATE INDEX IF NOT EXISTS schedule_due ON strategos_schedule.schedule (service, next_at, tenant, schedule_key)
            WHERE next_at IS NOT NULL;

        CREATE TABLE IF NOT EXISTS strategos_schedule.occurrence (
            id text COLLATE "C" PRIMARY KEY,
            service text COLLATE "C" NOT NULL,
            tenant text COLLATE "C" NOT NULL,
            schedule_key text COLLATE "C" NOT NULL,
            generation bigint NOT NULL CHECK (generation > 0),
            nominal_at timestamptz NOT NULL,
            deadline timestamptz NOT NULL,
            available_at timestamptz NOT NULL,
            body jsonb NOT NULL,
            disposition smallint NOT NULL DEFAULT 0 CHECK (disposition BETWEEN 0 AND 3),
            lease_token uuid,
            lease_expires_at timestamptz,
            work_id uuid,
            UNIQUE (service, tenant, schedule_key, generation, nominal_at),
            FOREIGN KEY (service, tenant, schedule_key) REFERENCES strategos_schedule.schedule (service, tenant, schedule_key),
            CHECK ((lease_token IS NULL) = (lease_expires_at IS NULL)),
            CHECK (lease_token IS NULL OR disposition = 0),
            CHECK (work_id IS NULL OR disposition = 1)
        );

        CREATE INDEX IF NOT EXISTS occurrences_pending ON strategos_schedule.occurrence
            (service, nominal_at, tenant, schedule_key, id) WHERE disposition = 0;
        """;

    private const string ManualOccurrenceSchema = """
        ALTER TABLE strategos_schedule.occurrence
            ADD COLUMN is_manual boolean NOT NULL DEFAULT false,
            DROP CONSTRAINT occurrence_disposition_check,
            ADD CONSTRAINT occurrence_disposition_check CHECK (disposition BETWEEN 0 AND 4);
        DO $migration$
        DECLARE
            old_constraint text;
        BEGIN
            SELECT conname INTO STRICT old_constraint FROM pg_constraint
            WHERE conrelid = 'strategos_schedule.occurrence'::regclass AND contype = 'u'
              AND pg_get_constraintdef(oid) = 'UNIQUE (service, tenant, schedule_key, generation, nominal_at)';
            EXECUTE format('ALTER TABLE strategos_schedule.occurrence DROP CONSTRAINT %I', old_constraint);
        END;
        $migration$;
        CREATE UNIQUE INDEX occurrences_calendar_identity ON strategos_schedule.occurrence
            (service, tenant, schedule_key, generation, nominal_at) WHERE NOT is_manual;
        CREATE INDEX occurrences_manual_pending ON strategos_schedule.occurrence (service)
            WHERE is_manual AND disposition = 0;
        """;

    private const string ScheduleCapacitySchema = """
        ALTER TABLE strategos_schedule.occurrence
            DROP CONSTRAINT occurrence_disposition_check,
            ADD CONSTRAINT occurrence_disposition_check CHECK (disposition BETWEEN 0 AND 5);
        CREATE TABLE IF NOT EXISTS strategos_schedule.capacity (
            service text COLLATE "C" PRIMARY KEY,
            schedules_per_tenant integer NOT NULL CHECK (schedules_per_tenant > 0),
            schedules_per_service integer NOT NULL CHECK (schedules_per_service > 0),
            pending_per_tenant integer NOT NULL CHECK (pending_per_tenant > 0),
            pending_per_service integer NOT NULL CHECK (pending_per_service > 0),
            manual_slots_per_service integer NOT NULL CHECK (manual_slots_per_service > 0)
        );
        """;

    private const string OccurrenceHistorySchema = """
        CREATE INDEX occurrence_history ON strategos_schedule.occurrence
            (service, tenant, schedule_key, nominal_at, id);
        """;

    private const string OccurrenceArchiveSchema = """
        ALTER TABLE strategos_schedule.occurrence ADD COLUMN archived boolean NOT NULL DEFAULT false;
        ALTER TABLE strategos_schedule.occurrence ADD CONSTRAINT occurrence_archive_marker
            CHECK (NOT archived OR (disposition = 1 AND work_id IS NOT NULL AND body = '{}'::jsonb));
        CREATE TABLE strategos_schedule.archived_occurrence (
            id text COLLATE "C" PRIMARY KEY REFERENCES strategos_schedule.occurrence (id),
            body jsonb NOT NULL
        );
        """;

    private const string OccurrenceRetentionSchema = """
        ALTER TABLE strategos_schedule.occurrence ADD COLUMN delivered_at timestamptz;
        ALTER TABLE strategos_schedule.occurrence ADD CONSTRAINT occurrence_delivered_at
            CHECK (delivered_at IS NULL OR (disposition = 1 AND work_id IS NOT NULL));
        CREATE INDEX occurrence_hot_delivery_history ON strategos_schedule.occurrence
            (service, tenant, schedule_key, is_manual, delivered_at, id) INCLUDE (deadline)
            WHERE disposition = 1 AND work_id IS NOT NULL AND delivered_at IS NOT NULL AND NOT archived;
        """;

    private readonly WorkflowScheduleLimits limits = ValidateLimits(limits);
    private readonly NpgsqlDataSource dataSource = dataSource ?? throw new ArgumentNullException(nameof(dataSource));
    private readonly PostgresAllocator allocator = allocator ?? new PostgresAllocator();

    /// <summary>Creates a durable journal using the deployment's schedule capacity.</summary>
    public PostgresWorkflowScheduleJournal(NpgsqlDataSource dataSource, PostgresAllocator? allocator,
        ITransactionObserver? observer, RecoveryRuntimeSession? recovery, WorkflowScheduleLimits limits)
        : this(dataSource, allocator, observer, recovery, limits, null)
    {
    }

    /// <summary>Creates the durable journal with the default schedule limits.</summary>
    /// <param name="dataSource">The same private database used by the allocation store.</param>
    /// <param name="allocator">The shared allocator for scheduled work.</param>
    /// <param name="observer">The optional test fault observer.</param>
    /// <param name="recovery">The independently issued epoch when this journal runs in a protected host.</param>
    public PostgresWorkflowScheduleJournal(NpgsqlDataSource dataSource, PostgresAllocator? allocator = null,
        ITransactionObserver? observer = null, RecoveryRuntimeSession? recovery = null)
        : this(dataSource, allocator, observer, recovery, new WorkflowScheduleLimits())
    {
    }

    internal NpgsqlDataSource Database => this.dataSource;

    private bool RecoveryEnabled => recovery is not null;

    internal bool UsesRecoverySession(RecoveryRuntimeSession? session) => ReferenceEquals(recovery, session);

    /// <summary>Applies the allocation and schedule schemas before the role starts.</summary>
    /// <param name="cancellationToken">Cancellation for migration.</param>
    /// <returns>A task completing when both schemas are committed.</returns>
    public async Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await this.allocator.InitializeAsync(transaction, cancellationToken).ConfigureAwait(false);
        await using var gate = new NpgsqlCommand("SELECT pg_advisory_xact_lock(811573072998744127)", connection, transaction);
        await gate.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        await using var existing = new NpgsqlCommand(
            "SELECT to_regclass('strategos_schedule.migration') IS NOT NULL", connection, transaction);
        if (await existing.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true)
        {
            await using var version = new NpgsqlCommand(
                "SELECT EXISTS (SELECT 1 FROM strategos_schedule.migration WHERE version = 9)", connection, transaction);
            if (await version.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true)
            {
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return;
            }
        }

        await using var versions = new NpgsqlCommand("""
            CREATE SCHEMA IF NOT EXISTS strategos_schedule;
            CREATE TABLE IF NOT EXISTS strategos_schedule.migration (version integer PRIMARY KEY);
            """, connection, transaction);
        await versions.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        await ApplyMigrationAsync(connection, transaction, 1, Schema, cancellationToken).ConfigureAwait(false);
        await ApplyMigrationAsync(connection, transaction, 2, ManualOccurrenceSchema, cancellationToken).ConfigureAwait(false);
        await ApplyMigrationAsync(connection, transaction, 3, ScheduleCapacitySchema, cancellationToken).ConfigureAwait(false);
        await ApplyMigrationAsync(connection, transaction, 4, OccurrenceHistorySchema, cancellationToken).ConfigureAwait(false);
        await ApplyMigrationAsync(connection, transaction, 5, OccurrenceArchiveSchema, cancellationToken).ConfigureAwait(false);
        await ApplyMigrationAsync(connection, transaction, 6, OccurrenceRetentionSchema, cancellationToken).ConfigureAwait(false);
        await ApplyMigrationAsync(connection, transaction, 7, """
            CREATE TABLE strategos_schedule.portable_handover (
                source_key text COLLATE "C" PRIMARY KEY, decision uuid UNIQUE NOT NULL,
                request_digest text COLLATE "C" NOT NULL, service text COLLATE "C" NOT NULL,
                tenant text COLLATE "C" NOT NULL, schedule_key text COLLATE "C" NOT NULL,
                UNIQUE (service, tenant, schedule_key)
            );
            CREATE TABLE strategos_schedule.portable_manual_receipt (
                service text COLLATE "C" NOT NULL, tenant text COLLATE "C" NOT NULL, schedule_key text COLLATE "C" NOT NULL,
                request_id text COLLATE "C" NOT NULL, original_id text COLLATE "C" NOT NULL,
                PRIMARY KEY (service, tenant, schedule_key, request_id),
                FOREIGN KEY (service, tenant, schedule_key) REFERENCES strategos_schedule.portable_handover (service, tenant, schedule_key)
            )
            """, cancellationToken).ConfigureAwait(false);
        await ApplyMigrationAsync(connection, transaction, 8, """
            CREATE FUNCTION strategos_schedule.retain_transferred_schedule() RETURNS trigger
            LANGUAGE plpgsql AS $body$
            BEGIN
                RAISE EXCEPTION 'The transferred schedule is read-only' USING ERRCODE = '23514';
            END;
            $body$
            """, cancellationToken).ConfigureAwait(false);
        await ApplyMigrationAsync(connection, transaction, 9, """
            ALTER TABLE strategos_schedule.portable_handover ADD COLUMN cleanup_fenced boolean NOT NULL DEFAULT false
            """, cancellationToken).ConfigureAwait(false);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task ApplyMigrationAsync(NpgsqlConnection connection, NpgsqlTransaction transaction,
        int version, string sql, CancellationToken cancellationToken)
    {
        await using var claim = new NpgsqlCommand("""
            INSERT INTO strategos_schedule.migration (version) VALUES ($1)
            ON CONFLICT DO NOTHING RETURNING version
            """, connection, transaction);
        claim.Parameters.AddWithValue(version);
        if (await claim.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not null)
        {
            await using var command = new NpgsqlCommand(sql, connection, transaction);
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public ValueTask<ScheduleRegistrationOutcome> RegisterAsync(
        WorkflowSchedule schedule, CancellationToken cancellationToken = default) => this.RegisterCoreAsync(schedule, null, cancellationToken);

    /// <inheritdoc />
    public ValueTask<ScheduleRegistrationOutcome> ReplaceAsync(ScheduleVersion expected, WorkflowSchedule replacement,
        CancellationToken cancellationToken = default)
    {
        ScheduleOccurrenceCalculator.ValidateReplacement(replacement, expected);
        return this.RegisterCoreAsync(replacement, expected, cancellationToken);
    }

    internal sealed record ScheduleImport(string SourceKey, Guid Decision, string RequestDigest,
        Func<NpgsqlTransaction, CancellationToken, Task<WorkflowScheduleState?>> FenceAndPrepare,
        Func<NpgsqlTransaction, CancellationToken, Task<bool>> FenceLegacyCleanup);

    internal ValueTask<ScheduleRegistrationOutcome> ImportAsync(WorkflowSchedule schedule, ScheduleImport import, CancellationToken ct) =>
        this.RegisterCoreAsync(schedule, null, ct, import);

    private async ValueTask<ScheduleRegistrationOutcome> RegisterCoreAsync(WorkflowSchedule schedule, ScheduleVersion? expected,
        CancellationToken cancellationToken, ScheduleImport? import = null)
    {
        var proposed = cadences?.Initialize(schedule) ?? ScheduleOccurrenceCalculator.Initialize(schedule);
        var scope = proposed.Schedule.Scope;
        long generation = proposed.Schedule.Definition.Generation;
        var fingerprint = ScheduleOccurrenceCalculator.RegistrationFingerprint(proposed.Schedule);
        var recoveryScope = GetRecoveryScope(scope);
        await using var permit = await this.EnterRecoveryAsync(recoveryScope, RecoveryMutation.Ingress,
            import?.Decision ?? OperationId(fingerprint), cancellationToken).ConfigureAwait(false);
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await this.LockScheduleCapacityAsync(connection, transaction, scope.Service, permit, cancellationToken).ConfigureAwait(false);
        var current = await ReadScheduleAsync(connection, transaction, scope, cancellationToken).ConfigureAwait(false);
        if (import is not null)
        {
            await using var reserve = new NpgsqlCommand("""
                INSERT INTO strategos_schedule.portable_handover (service, tenant, schedule_key, source_key, decision, request_digest, cleanup_fenced)
                VALUES ($1, $2, $3, $4, $5, $6, true) ON CONFLICT DO NOTHING
                """, connection, transaction);
            BindScope(reserve, scope);
            reserve.Parameters.AddWithValue(import.SourceKey);
            reserve.Parameters.AddWithValue(import.Decision);
            reserve.Parameters.AddWithValue(import.RequestDigest);
            if (await reserve.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 0)
            {
                await using var replay = new NpgsqlCommand("""
                    SELECT cleanup_fenced FROM strategos_schedule.portable_handover WHERE source_key = $1 AND decision = $2 AND request_digest = $3
                    """, connection, transaction);
                replay.Parameters.AddWithValue(import.SourceKey);
                replay.Parameters.AddWithValue(import.Decision);
                replay.Parameters.AddWithValue(import.RequestDigest);
                var fenced = await replay.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                if (fenced is false && await import.FenceLegacyCleanup(transaction, cancellationToken).ConfigureAwait(false))
                {
                    await using var mark = new NpgsqlCommand("UPDATE strategos_schedule.portable_handover SET cleanup_fenced = true WHERE source_key = $1", connection, transaction);
                    mark.Parameters.AddWithValue(import.SourceKey);
                    await mark.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    await CommitProtectedAsync(transaction, permit, cancellationToken).ConfigureAwait(false);
                    return ScheduleRegistrationOutcome.Duplicate;
                }

                await RecordNoMutationAsync(permit).ConfigureAwait(false);
                return fenced is true ? ScheduleRegistrationOutcome.Duplicate : ScheduleRegistrationOutcome.Conflict;
            }

            var frozen = current is null ? await import.FenceAndPrepare(transaction, cancellationToken).ConfigureAwait(false) : null;
            if (frozen is null)
            {
                await RecordNoMutationAsync(permit).ConfigureAwait(false);
                return ScheduleRegistrationOutcome.Conflict;
            }

            proposed = frozen;
        }

        if (expected is { } version)
        {
            if (ScheduleOccurrenceCalculator.CheckReplacement(current, version) is { } rejection)
            {
                await RecordNoMutationAsync(permit).ConfigureAwait(false);
                return rejection;
            }

            proposed = proposed with { Lifecycle = current!.Lifecycle };
        }

        if ((current is null || (current.Lifecycle == ScheduleLifecycle.Removed && current.Schedule.Definition.Generation < generation)) &&
            !await this.HasCalendarRoomAsync(connection, transaction, scope, cancellationToken).ConfigureAwait(false))
        {
            await RecordNoMutationAsync(permit).ConfigureAwait(false);
            return ScheduleRegistrationOutcome.Capacity;
        }

        await using var register = new NpgsqlCommand(
            """
            INSERT INTO strategos_schedule.schedule AS s
                (service, tenant, schedule_key, generation, fingerprint, next_at, body)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (service, tenant, schedule_key) DO UPDATE SET
                generation = EXCLUDED.generation, fingerprint = EXCLUDED.fingerprint, next_at = EXCLUDED.next_at, body = EXCLUDED.body
            WHERE s.generation < EXCLUDED.generation
            """, connection, transaction);
        BindScope(register, scope);
        register.Parameters.AddWithValue(generation);
        register.Parameters.AddWithValue(fingerprint);
        Timestamp(register, proposed.Wake?.DueAt);
        Json(register, JsonSerializer.Serialize(proposed, ScheduleJsonContext.Default.WorkflowScheduleState));
        if (await register.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 0)
        {
            await using var select = new NpgsqlCommand(
                "SELECT generation, fingerprint FROM strategos_schedule.schedule WHERE service = $1 AND tenant = $2 AND schedule_key = $3",
                connection, transaction);
            BindScope(select, scope);
            await using var row = await select.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (!await row.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                throw new InvalidOperationException("The conflicting schedule generation disappeared.");
            }

            var outcome = row.GetInt64(0) > generation
                ? ScheduleRegistrationOutcome.Superseded
                : row.GetString(1) == fingerprint ? ScheduleRegistrationOutcome.Duplicate : ScheduleRegistrationOutcome.Conflict;
            await RecordNoMutationAsync(permit).ConfigureAwait(false);
            return outcome;
        }

        await using var retire = new NpgsqlCommand(
            """
            UPDATE strategos_schedule.occurrence SET disposition = 3, lease_token = NULL, lease_expires_at = NULL
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3 AND generation < $4 AND disposition = 0
            """, connection, transaction);
        BindScope(retire, scope);
        retire.Parameters.AddWithValue(generation);
        await retire.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        var active = await this.allocator.AdvanceGenerationAsync(transaction, recoveryScope.Tenant, recoveryScope.Scope, generation,
            cancellationToken).ConfigureAwait(false);
        if (!active.Active)
        {
            throw new InvalidOperationException("The allocation store already owns a newer schedule generation.");
        }

        await CommitProtectedAsync(transaction, permit, cancellationToken).ConfigureAwait(false);
        return ScheduleRegistrationOutcome.Registered;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<ScheduleWake>> ReadDueAsync(
        string service, DateTimeOffset now, int limit, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        return await this.ReadDuePageAsync(service, now, null, limit, cancellationToken).ConfigureAwait(false);
    }

    private async Task<List<ScheduleWake>> ReadDuePageAsync(
        string service, DateTimeOffset now, ScheduleWake? after, int limit, CancellationToken cancellationToken)
    {
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(
            """
            SELECT tenant, schedule_key, generation, next_at, COALESCE((body->>'Revision')::bigint, 0)
            FROM strategos_schedule.schedule
            WHERE service = $1 AND next_at <= $2
              AND ($3 IS NULL OR (next_at, tenant, schedule_key) > ($3, $4, $5))
            ORDER BY next_at, tenant, schedule_key LIMIT $6
            """, connection);
        command.Parameters.AddWithValue(service);
        Timestamp(command, now);
        Timestamp(command, after?.DueAt);
        command.Parameters.AddWithValue(after?.Scope.Tenant ?? string.Empty);
        command.Parameters.AddWithValue(after?.Scope.Key ?? string.Empty);
        command.Parameters.AddWithValue(limit);
        await using var row = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var result = new List<ScheduleWake>();
        while (await row.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            result.Add(new(new(service, row.GetString(0), row.GetString(1)), row.GetInt64(2), ReadUtc(row, 3))
            {
                Revision = row.GetInt64(4),
            });
        }

        return result;
    }

    /// <inheritdoc />
    public async ValueTask<int> ReconcileAsync(ScheduleWake wake, DateTimeOffset now, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(wake);
        now = ScheduleOccurrenceCalculator.CanonicalUtc(now);
        if (wake.DueAt > now || wake.DueAt != ScheduleOccurrenceCalculator.CanonicalUtc(wake.DueAt))
        {
            return 0;
        }

        var id = ScheduleOccurrenceCalculator.OccurrenceId(wake.Scope, wake.Generation, wake.DueAt);
        await using var permit = await this.EnterRecoveryAsync(GetRecoveryScope(wake.Scope), RecoveryMutation.WorkflowWrite,
            OperationId(id), cancellationToken).ConfigureAwait(false);
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await this.LockScheduleCapacityAsync(connection, transaction, wake.Scope.Service, permit, cancellationToken).ConfigureAwait(false);
        await using var select = new NpgsqlCommand(
            """
            SELECT body FROM strategos_schedule.schedule
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3 AND generation = $4 AND next_at = $5
            FOR NO KEY UPDATE
            """, connection, transaction);
        BindScope(select, wake.Scope);
        select.Parameters.AddWithValue(wake.Generation);
        Timestamp(select, wake.DueAt);
        if (await select.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not string body)
        {
            await RecordNoMutationAsync(permit).ConfigureAwait(false);
            return 0;
        }

        var state = JsonSerializer.Deserialize(body, ScheduleJsonContext.Default.WorkflowScheduleState)!;
        if (state.Wake != wake)
        {
            await RecordNoMutationAsync(permit).ConfigureAwait(false);
            return 0;
        }

        var plan = cadences?.Reconcile(state, now) ?? ScheduleOccurrenceCalculator.Reconcile(state, now);
        int records = 0;
        if (!plan.Occurrences.IsEmpty)
        {
            var (capacity, _) = await this.ReadDeliveryCapacityAsync(connection, transaction, wake.Scope, cancellationToken).ConfigureAwait(false);
            records = await RecordOccurrencesAsync(connection, transaction, plan.Occurrences, now, false, capacity, cancellationToken)
                .ConfigureAwait(false);
        }

        if (records > 0)
        {
            await this.ObserveAsync(ExecutionTransaction.Request,
                id, "schedule-occurrences",
                cancellationToken).ConfigureAwait(false);
        }

        await UpdateScheduleStateAsync(connection, transaction, plan.State, cancellationToken).ConfigureAwait(false);
        await CommitProtectedAsync(transaction, permit, cancellationToken).ConfigureAwait(false);
        return records;
    }

    private static async Task<int> RecordOccurrencesAsync(NpgsqlConnection connection, NpgsqlTransaction transaction,
        IReadOnlyList<WorkflowOccurrence> occurrences, DateTimeOffset now, bool isManual, int capacity, CancellationToken cancellationToken)
    {
        if (occurrences.Count == 0)
        {
            return 0;
        }

        await using var batch = new NpgsqlBatch(connection, transaction);
        for (var index = 0; index < occurrences.Count; index++)
        {
            var occurrence = occurrences[index];
            var command = new NpgsqlBatchCommand(
                """
                INSERT INTO strategos_schedule.occurrence
                    (service, tenant, schedule_key, id, generation, nominal_at, deadline, available_at, body, is_manual, disposition)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) ON CONFLICT DO NOTHING
                """);
            command.Parameters.AddWithValue(occurrence.Scope.Service);
            command.Parameters.AddWithValue(occurrence.Scope.Tenant);
            command.Parameters.AddWithValue(occurrence.Scope.Key);
            command.Parameters.AddWithValue(occurrence.Id);
            command.Parameters.AddWithValue(occurrence.Generation);
            command.Parameters.AddWithValue(occurrence.NominalAt);
            command.Parameters.AddWithValue(occurrence.AdmissionDeadline);
            command.Parameters.AddWithValue(now);
            command.Parameters.AddWithValue(NpgsqlDbType.Jsonb, JsonSerializer.Serialize(occurrence, ScheduleJsonContext.Default.WorkflowOccurrence));
            command.Parameters.AddWithValue(isManual);
            command.Parameters.AddWithValue(index < capacity ? (short)0 : (short)5);
            batch.BatchCommands.Add(command);
        }

        return await batch.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static WorkflowScheduleLimits ValidateLimits(WorkflowScheduleLimits limits)
    {
        ArgumentNullException.ThrowIfNull(limits);
        limits.Validate();
        return limits;
    }

    private async Task LockScheduleCapacityAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string service,
        IRecoveryMutationPermit? permit, CancellationToken cancellationToken)
    {
        await using var gate = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended($1, 801147))", connection, transaction);
        gate.Parameters.AddWithValue(service);
        await gate.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

        await using var policy = new NpgsqlCommand("""
            WITH installed AS (
                INSERT INTO strategos_schedule.capacity
                    (service, schedules_per_tenant, schedules_per_service, pending_per_tenant, pending_per_service, manual_slots_per_service)
                VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING RETURNING 1
            )
            SELECT EXISTS (SELECT 1 FROM installed) OR EXISTS (
                SELECT 1 FROM strategos_schedule.capacity WHERE service = $1
                    AND (schedules_per_tenant, schedules_per_service, pending_per_tenant, pending_per_service, manual_slots_per_service)
                      = ($2, $3, $4, $5, $6)
            )
            """, connection, transaction);
        policy.Parameters.AddWithValue(service);
        policy.Parameters.AddWithValue(this.limits.SchedulesPerTenant);
        policy.Parameters.AddWithValue(this.limits.SchedulesPerService);
        policy.Parameters.AddWithValue(this.limits.PendingPerTenant);
        policy.Parameters.AddWithValue(this.limits.PendingPerService);
        policy.Parameters.AddWithValue(this.limits.ManualSlotsPerService);
        if (await policy.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not true)
        {
            await RecordNoMutationAsync(permit).ConfigureAwait(false);
            throw new InvalidOperationException("The configured limits do not match the stored service schedule capacity.");
        }
    }

    private async Task<bool> HasCalendarRoomAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, ScheduleScope scope,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            SELECT count(*), count(*) FILTER (WHERE tenant = $2)
            FROM strategos_schedule.schedule WHERE service = $1 AND COALESCE((body->>'Lifecycle')::integer, 0) <> $3
            """, connection, transaction);
        command.Parameters.AddWithValue(scope.Service);
        command.Parameters.AddWithValue(scope.Tenant);
        command.Parameters.AddWithValue((int)ScheduleLifecycle.Removed);
        await using var row = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await row.ReadAsync(cancellationToken).ConfigureAwait(false);
        return row.GetInt64(0) < this.limits.SchedulesPerService && row.GetInt64(1) < this.limits.SchedulesPerTenant;
    }

    private async Task<(int Available, long ManualPending)> ReadDeliveryCapacityAsync(NpgsqlConnection connection,
        NpgsqlTransaction transaction, ScheduleScope scope, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            SELECT count(*), count(*) FILTER (WHERE tenant = $2), count(*) FILTER (WHERE is_manual)
            FROM strategos_schedule.occurrence WHERE service = $1 AND disposition = 0
            """, connection, transaction);
        command.Parameters.AddWithValue(scope.Service);
        command.Parameters.AddWithValue(scope.Tenant);
        await using var row = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await row.ReadAsync(cancellationToken).ConfigureAwait(false);
        return (ScheduleDeliveryRules.AvailableDeliveries(this.limits, row.GetInt64(0), row.GetInt64(1)), row.GetInt64(2));
    }

    /// <summary>Identifies the independent recovery scope used by this schedule and its allocated work.</summary>
    public static RecoveryScope GetRecoveryScope(ScheduleScope scope)
    {
        ArgumentNullException.ThrowIfNull(scope);
        return new(scope.Tenant, "schedule-" + Convert.ToHexStringLower(
            SHA256.HashData(Encoding.UTF8.GetBytes($"{scope.Service}\0{scope.Tenant}\0{scope.Key}"))));
    }

    private static Guid OperationId(string digest) => new(Convert.FromHexString(digest.AsSpan(0, 32)));

    private async ValueTask<IRecoveryMutationPermit?> EnterRecoveryAsync(RecoveryScope scope,
        RecoveryMutation mutation, Guid operation, CancellationToken cancellationToken) =>
        recovery is null ? null : await recovery.EnterWorkloadAsync(scope, mutation, operation, cancellationToken).ConfigureAwait(false);

    private static ValueTask RecordNoMutationAsync(IRecoveryMutationPermit? permit) =>
        permit?.RecordNoMutationAsync(CancellationToken.None) ?? ValueTask.CompletedTask;

    private static async Task CommitProtectedAsync(NpgsqlTransaction transaction, IRecoveryMutationPermit? permit,
        CancellationToken cancellationToken)
    {
        await PostgresRecoveryRuntimeGate.StageWorkloadReceiptAsync(transaction, permit, cancellationToken).ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();
        await transaction.CommitAsync(permit is null ? cancellationToken : CancellationToken.None).ConfigureAwait(false);
        if (permit is not null)
        {
            await permit.RecordCommittedAsync(CancellationToken.None).ConfigureAwait(false);
        }
    }

    private static void BindScope(NpgsqlCommand command, ScheduleScope scope)
    {
        command.Parameters.AddWithValue(scope.Service);
        command.Parameters.AddWithValue(scope.Tenant);
        command.Parameters.AddWithValue(scope.Key);
    }

    private static void Timestamp(NpgsqlCommand command, DateTimeOffset? value) =>
        command.Parameters.AddWithValue(NpgsqlDbType.TimestampTz,
            value is { } instant ? ScheduleOccurrenceCalculator.CanonicalUtc(instant) : DBNull.Value);

    private static void Json(NpgsqlCommand command, string body) => command.Parameters.AddWithValue(NpgsqlDbType.Jsonb, body);

    private static DateTimeOffset ReadUtc(NpgsqlDataReader reader, int column) => new(reader.GetDateTime(column), TimeSpan.Zero);

    private ValueTask ObserveAsync(ExecutionTransaction step, string id, string write, CancellationToken cancellationToken) =>
        observer?.ReachAsync(new(step, TransactionMoment.AfterWrite, id, write), cancellationToken) ?? ValueTask.CompletedTask;
}
