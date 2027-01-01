using Bifrost.Schema;

using System.Text.Json;

using Npgsql;

using Bifrost.Buffers;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Postgres;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Workflow.Scheduling;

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
    : IBatchedWorkflowScheduleJournal, IWorkflowScheduleAdministration, IWorkflowScheduleHistory, IWorkflowScheduleArchive
{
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
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        await using var transaction = await connectionScope.Connection.BeginTransactionAsync(cancellationToken);
        await this.allocator.InitializeAsync(transaction, cancellationToken);
        await SchemaMigrator.ApplyAsync("scheduler", SchemaMigrator.CurrentTarget("scheduler"), transaction, cancellationToken);
        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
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
        Func<NpgsqlTransaction, CancellationToken, Task<bool>> FenceImportedCleanup);

    internal ValueTask<ScheduleRegistrationOutcome> ImportAsync(WorkflowSchedule schedule, ScheduleImport import, CancellationToken cancellationToken) =>
        this.RegisterCoreAsync(schedule, null, cancellationToken, import);

    /// <inheritdoc />
    public ValueTask<ScheduleRegistrationOutcome> CreateAsync(WorkflowSchedule schedule, CancellationToken cancellationToken = default) =>
        this.RegisterCoreAsync(schedule, null, cancellationToken, createOnly: true);

    private async ValueTask<ScheduleRegistrationOutcome> RegisterCoreAsync(WorkflowSchedule schedule, ScheduleVersion? expected,
        CancellationToken cancellationToken, ScheduleImport? import = null, bool createOnly = false)
    {
        var proposed = cadences?.Initialize(schedule) ?? ScheduleOccurrenceCalculator.Initialize(schedule);
        if (proposed.Schedule.ExecutionTimeout is not null || proposed.Schedule.AttemptRetry is not null)
        {
            (VisitIssuer ?? throw new NotSupportedException("Calendar attempt policies require supervised durable jobs."))
                .ValidatePolicy(proposed.Schedule);
        }

        this.limits.ValidateInterval(proposed.Schedule.Definition.Cadence);
        var scope = proposed.Schedule.Scope;
        long generation = proposed.Schedule.Definition.Generation;
        var fingerprint = ScheduleOccurrenceCalculator.RegistrationFingerprint(proposed.Schedule);
        var recoveryScope = GetRecoveryScope(scope);
        await using var permit = await this.EnterRecoveryAsync(recoveryScope, RecoveryMutation.Ingress,
            import?.Decision ?? OperationId(fingerprint), cancellationToken);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await this.LockScheduleCapacityAsync(connection, transaction, scope.Service, permit, cancellationToken);
        var current = await ReadScheduleAsync(connection, transaction, scope, cancellationToken);
        if (createOnly && current is not null && (current.Lifecycle == ScheduleLifecycle.Removed
            ? current.Schedule.Definition.Generation >= generation : current.Schedule.Definition.Generation != generation))
        {
            await RecordNoMutationAsync(permit);
            return ScheduleRegistrationOutcome.Conflict;
        }

        if (import is not null)
        {
            var (completed, importOutcome, frozen) = await TryReserveImportAsync(
                connection, transaction, scope, import, current, permit, cancellationToken);
            if (completed)
            {
                return importOutcome;
            }

            proposed = frozen!;
        }

        if (expected is { } version)
        {
            if (ScheduleOccurrenceCalculator.CheckReplacement(current, version) is { } rejection)
            {
                await RecordNoMutationAsync(permit);
                return rejection;
            }

            var prior = await this.DiscoverCoreAsync(connection, transaction, scope.Service, scope.Tenant, scope.Key, null, 1,
                cancellationToken);
            proposed = proposed with { Lifecycle = current!.Lifecycle, PreviousGenerationCheckpoint = prior.Single().LastFiredAt };
        }

        if ((current is null || (current.Lifecycle == ScheduleLifecycle.Removed && current.Schedule.Definition.Generation < generation)) &&
            !await this.HasCalendarRoomAsync(connection, transaction, scope, cancellationToken))
        {
            await RecordNoMutationAsync(permit);
            return ScheduleRegistrationOutcome.Capacity;
        }

        if (!await UpsertCalendarAsync(transaction, proposed, fingerprint, cancellationToken))
        {
            return await ResolveUpsertConflictAsync(
                connection, transaction, scope, generation, expected, import, fingerprint, proposed.Schedule, permit, cancellationToken);
        }

        await this.AdvanceCalendarAsync(transaction, scope, generation, cancellationToken);
        await CommitProtectedAsync(transaction, permit, cancellationToken);
        return ScheduleRegistrationOutcome.Registered;
    }

    private static async Task<(bool Completed, ScheduleRegistrationOutcome Outcome, WorkflowScheduleState? Frozen)> TryReserveImportAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        ScheduleScope scope,
        ScheduleImport import,
        WorkflowScheduleState? current,
        IRecoveryMutationPermit? permit,
        CancellationToken cancellationToken)
    {
        await using var reserve = new NpgsqlCommand("""
            INSERT INTO bifrost_schedule.portable_handover (service, tenant, schedule_key, source_key, decision, request_digest, cleanup_fenced)
            VALUES ($1, $2, $3, $4, $5, $6, true) ON CONFLICT DO NOTHING
            """, connection, transaction);
        BindScope(reserve, scope);
        PgParamBuilder.For(reserve.Parameters)
            .Text(import.SourceKey)
            .Uuid(import.Decision)
            .Text(import.RequestDigest);
        if (await reserve.ExecuteNonQueryAsync(cancellationToken) == 0)
        {
            await using var replay = new NpgsqlCommand("""
                SELECT cleanup_fenced FROM bifrost_schedule.portable_handover WHERE source_key = $1 AND decision = $2 AND request_digest = $3
                """, connection, transaction);
            PgParamBuilder.For(replay.Parameters)
                .Text(import.SourceKey)
                .Uuid(import.Decision)
                .Text(import.RequestDigest);
            var fenced = await replay.ExecuteScalarAsync(cancellationToken);
            if (fenced is false && await import.FenceImportedCleanup(transaction, cancellationToken))
            {
                await using var mark = new NpgsqlCommand("UPDATE bifrost_schedule.portable_handover SET cleanup_fenced = true WHERE source_key = $1", connection, transaction);
                PgParamBuilder.For(mark.Parameters).Text(import.SourceKey);
                await mark.ExecuteNonQueryAsync(cancellationToken);
                await CommitProtectedAsync(transaction, permit, cancellationToken);
                return (true, ScheduleRegistrationOutcome.Duplicate, null);
            }

            await RecordNoMutationAsync(permit);
            var replayOutcome = fenced is true ? ScheduleRegistrationOutcome.Duplicate : ScheduleRegistrationOutcome.Conflict;
            return (true, replayOutcome, null);
        }

        var frozen = current is null ? await import.FenceAndPrepare(transaction, cancellationToken) : null;
        if (frozen is null)
        {
            await RecordNoMutationAsync(permit);
            return (true, ScheduleRegistrationOutcome.Conflict, null);
        }

        return (false, default, frozen);
    }

    private static async Task<ScheduleRegistrationOutcome> ResolveUpsertConflictAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        ScheduleScope scope,
        long generation,
        ScheduleVersion? expected,
        ScheduleImport? import,
        string fingerprint,
        WorkflowSchedule proposedSchedule,
        IRecoveryMutationPermit? permit,
        CancellationToken cancellationToken)
    {
        await using var select = new NpgsqlCommand(
            """
            SELECT generation, fingerprint, body->'Schedule'->>'GraphDigest'
            FROM bifrost_schedule.schedule WHERE service = $1 AND tenant = $2 AND schedule_key = $3
            """, connection, transaction);
        BindScope(select, scope);
        long storedGeneration;
        string storedFingerprint;
        string? storedDigest;
        await using (var row = await select.ExecuteReaderAsync(cancellationToken))
        {
            if (!await row.ReadAsync(cancellationToken))
            {
                throw new InvalidOperationException("The conflicting schedule generation disappeared.");
            }

            var pg = PgRowReader.Over(row);
            storedGeneration = pg.Int64(0);
            storedFingerprint = pg.String(1);
            storedDigest = pg.StringOrNull(2);
        }

        if (storedGeneration == generation && expected is null && import is null && storedDigest is not null &&
            ScheduleOccurrenceCalculator.DiffersOnlyInGraphDigest(storedFingerprint, storedDigest, proposedSchedule))
        {
            await RebindAsync(connection, transaction, scope, generation, storedFingerprint, fingerprint, proposedSchedule.GraphDigest,
                cancellationToken);
            await CommitProtectedAsync(transaction, permit, cancellationToken);
            return ScheduleRegistrationOutcome.Rebound;
        }

        ScheduleRegistrationOutcome outcome;
        if (storedGeneration > generation)
        {
            outcome = ScheduleRegistrationOutcome.Superseded;
        }
        else
        {
            outcome = storedFingerprint == fingerprint ? ScheduleRegistrationOutcome.Duplicate : ScheduleRegistrationOutcome.Conflict;
        }

        await RecordNoMutationAsync(permit);
        return outcome;
    }

    private static async Task<bool> UpsertCalendarAsync(NpgsqlTransaction transaction, WorkflowScheduleState proposed,
        string fingerprint, CancellationToken cancellationToken)
    {
        var scope = proposed.Schedule.Scope;
        long generation = proposed.Schedule.Definition.Generation;
        var connection = transaction.Connection!;
        await using var register = new NpgsqlCommand(
            """
            INSERT INTO bifrost_schedule.schedule AS s
                (service, tenant, schedule_key, generation, fingerprint, next_at, body)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (service, tenant, schedule_key) DO UPDATE SET
                generation = EXCLUDED.generation, fingerprint = EXCLUDED.fingerprint, next_at = EXCLUDED.next_at, body = EXCLUDED.body
            WHERE s.generation < EXCLUDED.generation
            """, connection, transaction);
        BindScope(register, scope);
        PgParamBuilder.For(register.Parameters)
            .BigInt(generation)
            .Text(fingerprint);
        Timestamp(register, proposed.Wake?.DueAt);
        Json(register, JsonSerializer.Serialize(proposed, ScheduleJsonContext.Default.WorkflowScheduleState));
        return await register.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    // Replacing a calendar must not supersede the running job. The old generation
    // remains authoritative until RefreshOwnerAsync observes its terminal outcome.
    private async Task AdvanceCalendarAsync(NpgsqlTransaction transaction, ScheduleScope scope, long generation,
        CancellationToken cancellationToken)
    {
        var recoveryScope = GetRecoveryScope(scope);
        var connection = transaction.Connection!;
        await using var retire = new NpgsqlCommand(
            """
            UPDATE bifrost_schedule.occurrence SET disposition = 3, lease_token = NULL, lease_expires_at = NULL
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3 AND generation < $4 AND disposition = 0
            """, connection, transaction);
        BindScope(retire, scope);
        PgParamBuilder.For(retire.Parameters).BigInt(generation);
        await retire.ExecuteNonQueryAsync(cancellationToken);
        await using var held = new NpgsqlCommand("""
            SELECT EXISTS(SELECT 1 FROM bifrost_schedule.occurrence
                WHERE service=$1 AND tenant=$2 AND schedule_key=$3 AND workflow_owner=false AND disposition=1)
            """, connection, transaction);
        BindScope(held, scope);
        if (await held.ExecuteScalarAsync(cancellationToken) is true)
        {
            return;
        }

        var active = await this.allocator.AdvanceGenerationAsync(transaction, recoveryScope.Tenant, recoveryScope.Scope, generation,
            cancellationToken);
        if (!active.Active)
        {
            throw new InvalidOperationException("The allocation store already owns a newer schedule generation.");
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<ScheduleWake>> ReadDueAsync(
        string service, DateTimeOffset now, int limit, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        return await this.ReadDuePageAsync(service, now, null, limit, cancellationToken);
    }

    private async Task<List<ScheduleWake>> ReadDuePageAsync(
        string service, DateTimeOffset now, ScheduleWake? after, int limit, CancellationToken cancellationToken)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        await using var command = new NpgsqlCommand(
            """
            SELECT tenant, schedule_key, generation, next_at, COALESCE((body->>'Revision')::bigint, 0)
            FROM bifrost_schedule.schedule
            WHERE service = $1 AND next_at <= $2
              AND ($3 IS NULL OR (next_at, tenant, schedule_key) > ($3, $4, $5))
            ORDER BY next_at, tenant, schedule_key LIMIT $6
            """, connectionScope.Connection);
        PgParamBuilder.For(command.Parameters).Text(service);
        Timestamp(command, now);
        Timestamp(command, after?.DueAt);
        PgParamBuilder.For(command.Parameters)
            .Text(after?.Scope.Tenant ?? string.Empty)
            .Text(after?.Scope.Key ?? string.Empty)
            .Int(limit);
        await using var row = await command.ExecuteReaderAsync(cancellationToken);
        var result = new List<ScheduleWake>();
        while (await row.ReadAsync(cancellationToken))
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
            OperationId(id), cancellationToken);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await this.LockScheduleCapacityAsync(connection, transaction, wake.Scope.Service, permit, cancellationToken);
        await using var select = new NpgsqlCommand(
            """
            SELECT body FROM bifrost_schedule.schedule
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3 AND generation = $4 AND next_at = $5
            FOR NO KEY UPDATE
            """, connection, transaction);
        BindScope(select, wake.Scope);
        PgParamBuilder.For(select.Parameters).BigInt(wake.Generation);
        Timestamp(select, wake.DueAt);
        if (await select.ExecuteScalarAsync(cancellationToken) is not string body)
        {
            await RecordNoMutationAsync(permit);
            return 0;
        }

        var state = JsonSerializer.Deserialize(body, ScheduleJsonContext.Default.WorkflowScheduleState)!;
        if (state.Wake != wake)
        {
            await RecordNoMutationAsync(permit);
            return 0;
        }

        var plan = cadences?.Reconcile(state, now) ?? ScheduleOccurrenceCalculator.Reconcile(state, now);
        int records = 0;
        if (!plan.Occurrences.IsEmpty)
        {
            var (capacity, _) = await this.ReadDeliveryCapacityAsync(connection, transaction, wake.Scope, cancellationToken);
            records = await this.RecordOccurrencesAsync(connection, transaction, state, plan.Occurrences, now, false, capacity, cancellationToken);
        }

        if (records > 0)
        {
            await this.ObserveAsync(ExecutionTransaction.Request,
                id, "schedule-occurrences",
                cancellationToken);
        }

        if (plan.NewlyMissed > 0)
        {
            await using var missed = new NpgsqlCommand("""
                SELECT bifrost_schedule.record_change($1,$2,$3,'Missed',$4,$5,missed => $6,policy => $7)
                """, connection, transaction);
            BindScope(missed, wake.Scope);
            PgParamBuilder.For(missed.Parameters)
                .BigInt(wake.Generation)
                .BigInt(wake.Revision)
                .BigInt(plan.NewlyMissed)
                .Text(state.Schedule.Definition.Missed.ToString());
            await missed.ExecuteNonQueryAsync(cancellationToken);
        }

        await UpdateScheduleStateAsync(connection, transaction, plan.State, cancellationToken);
        await CommitProtectedAsync(transaction, permit, cancellationToken);
        return records;
    }

    private async Task<int> RecordOccurrencesAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, WorkflowScheduleState state,
        IReadOnlyList<WorkflowOccurrence> occurrences, DateTimeOffset now, bool isManual, int capacity, CancellationToken cancellationToken)
    {
        if (occurrences.Count == 0)
        {
            return 0;
        }

        var policy = state.Schedule.Overlap;
        var (busy, waiting) = await this.RefreshOwnerAsync(transaction, state, now, cancellationToken);
        await using var batch = new NpgsqlBatch(connection, transaction);
        for (var index = 0; index < occurrences.Count; index++)
        {
            var occurrence = occurrences[index];
            bool defer = busy && policy == ScheduleOverlapPolicy.KeepOnePending && !waiting;
            bool skip = busy && !defer;
            bool reserve = !skip && capacity > 0;
            bool own = reserve && !busy && policy != ScheduleOverlapPolicy.QueueAll;
            bool hold = reserve && defer;
            if (reserve)
            {
                --capacity;
                busy |= own;
                waiting |= hold;
            }

            var command = new NpgsqlBatchCommand(
                """
                INSERT INTO bifrost_schedule.occurrence
                    (service, tenant, schedule_key, id, generation, nominal_at, deadline, available_at, body, is_manual, disposition, workflow_owner, reason, observed_at, scheduler)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, statement_timestamp(), nullif(current_setting('application_name'),'')) ON CONFLICT (id) DO NOTHING
                """);
            bool? workflowOwner = own ? state.Schedule.Definition.Target == Bifrost.Services.ScheduleTargetKind.Workflow : null;
            PgParamBuilder.For(command.Parameters)
                .Text(occurrence.Scope.Service)
                .Text(occurrence.Scope.Tenant)
                .Text(occurrence.Scope.Key)
                .Text(occurrence.Id)
                .BigInt(occurrence.Generation)
                .TimestampTz(occurrence.NominalAt)
                .TimestampTz(hold ? DateTimeOffset.MaxValue : occurrence.AdmissionDeadline)
                .TimestampTz(hold ? DateTimeOffset.MaxValue : now)
                .Jsonb(JsonSerializer.Serialize(occurrence, ScheduleJsonContext.Default.WorkflowOccurrence))
                .Bool(isManual)
                .SmallInt((short)ResolveRecordedStatus(skip, reserve))
                .Bool(workflowOwner)
                .Text(ResolveOverlapReason(skip, hold));
            batch.BatchCommands.Add(command);
        }

        return await batch.ExecuteNonQueryAsync(cancellationToken);
    }

    private static WorkflowOccurrenceStatus ResolveRecordedStatus(bool skip, bool reserve)
    {
        if (skip)
        {
            return WorkflowOccurrenceStatus.Rejected;
        }

        return reserve ? WorkflowOccurrenceStatus.Pending : WorkflowOccurrenceStatus.Throttled;
    }

    private static string? ResolveOverlapReason(bool skip, bool hold)
    {
        if (skip)
        {
            return "OverlapSkipped";
        }

        return hold ? "OverlapPending" : null;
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
        PgParamBuilder.For(gate.Parameters).Text(service);
        await gate.ExecuteNonQueryAsync(cancellationToken);

        await using var policy = new NpgsqlCommand("""
            WITH installed AS (
                INSERT INTO bifrost_schedule.capacity
                    (service, schedules_per_tenant, schedules_per_service, pending_per_tenant, pending_per_service, manual_slots_per_service)
                VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING RETURNING 1
            )
            SELECT EXISTS (SELECT 1 FROM installed) OR EXISTS (
                SELECT 1 FROM bifrost_schedule.capacity WHERE service = $1
                    AND (schedules_per_tenant, schedules_per_service, pending_per_tenant, pending_per_service, manual_slots_per_service)
                      = ($2, $3, $4, $5, $6)
            )
            """, connection, transaction);
        PgParamBuilder.For(policy.Parameters)
            .Text(service)
            .Int(this.limits.SchedulesPerTenant)
            .Int(this.limits.SchedulesPerService)
            .Int(this.limits.PendingPerTenant)
            .Int(this.limits.PendingPerService)
            .Int(this.limits.ManualSlotsPerService);
        if (await policy.ExecuteScalarAsync(cancellationToken) is true)
        {
            return;
        }

        await RecordNoMutationAsync(permit);
        throw new InvalidOperationException("The configured limits do not match the stored service schedule capacity.");
    }

    private async Task<bool> HasCalendarRoomAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, ScheduleScope scope,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            SELECT count(*), count(*) FILTER (WHERE tenant = $2)
            FROM bifrost_schedule.schedule WHERE service = $1 AND COALESCE((body->>'Lifecycle')::integer, 0) <> $3
            """, connection, transaction);
        PgParamBuilder.For(command.Parameters)
            .Text(scope.Service)
            .Text(scope.Tenant)
            .Int((int)ScheduleLifecycle.Removed);
        await using var row = await command.ExecuteReaderAsync(cancellationToken);
        await row.ReadAsync(cancellationToken);
        return row.GetInt64(0) < this.limits.SchedulesPerService && row.GetInt64(1) < this.limits.SchedulesPerTenant;
    }

    private async Task<(int Available, long ManualPending)> ReadDeliveryCapacityAsync(NpgsqlConnection connection,
        NpgsqlTransaction transaction, ScheduleScope scope, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            SELECT count(*), count(*) FILTER (WHERE tenant = $2), count(*) FILTER (WHERE is_manual)
            FROM bifrost_schedule.occurrence WHERE service = $1 AND disposition = 0
            """, connection, transaction);
        PgParamBuilder.For(command.Parameters)
            .Text(scope.Service)
            .Text(scope.Tenant);
        await using var row = await command.ExecuteReaderAsync(cancellationToken);
        await row.ReadAsync(cancellationToken);
        return (ScheduleDeliveryRules.AvailableDeliveries(this.limits, row.GetInt64(0), row.GetInt64(1)), row.GetInt64(2));
    }

    /// <summary>Identifies the independent recovery scope used by this schedule and its allocated work.</summary>
    public static RecoveryScope GetRecoveryScope(ScheduleScope scope)
    {
        ArgumentNullException.ThrowIfNull(scope);
        return new(scope.Tenant, "schedule-" + Utf8Sha256.HexLower($"{scope.Service}\0{scope.Tenant}\0{scope.Key}"));
    }

    // Moves the stored schedule and its undelivered occurrences to the new digest; the cursor, wake and revision stay as they were.
    // A live claim names the old occurrence and can no longer settle, so its lease is released in the same statement; otherwise
    // the occurrence would wait out that lease and could pass its deadline undelivered. The schedule row lock taken here
    // serializes with every in-flight delivery, which holds that row from its first lease check to its commit.
    private static async Task RebindAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, ScheduleScope scope, long generation,
        string storedFingerprint, string fingerprint, string graphDigest, CancellationToken cancellationToken)
    {
        await using var schedule = new NpgsqlCommand(
            """
            UPDATE bifrost_schedule.schedule SET fingerprint = $5, body = jsonb_set(body, '{Schedule,GraphDigest}', to_jsonb($6::text))
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3 AND generation = $4 AND fingerprint = $7
            """, connection, transaction);
        BindScope(schedule, scope);
        PgParamBuilder.For(schedule.Parameters)
            .BigInt(generation)
            .Text(fingerprint)
            .Text(graphDigest)
            .Text(storedFingerprint);
        if (await schedule.ExecuteNonQueryAsync(cancellationToken) != 1)
        {
            throw new InvalidOperationException("The schedule changed while it was being rebound.");
        }

        await using var occurrences = new NpgsqlCommand(
            """
            UPDATE bifrost_schedule.occurrence
            SET body = jsonb_set(body, '{GraphDigest}', to_jsonb($5::text)), lease_token = NULL, lease_expires_at = NULL
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3 AND generation = $4 AND disposition = 0
            """, connection, transaction);
        BindScope(occurrences, scope);
        PgParamBuilder.For(occurrences.Parameters)
            .BigInt(generation)
            .Text(graphDigest);
        await occurrences.ExecuteNonQueryAsync(cancellationToken);
    }

    private static Guid OperationId(string digest) => new(Convert.FromHexString(digest.AsSpan(0, 32)));

    private async ValueTask<IRecoveryMutationPermit?> EnterRecoveryAsync(RecoveryScope scope,
        RecoveryMutation mutation, Guid operation, CancellationToken cancellationToken) =>
        recovery is null ? null : await recovery.EnterWorkloadAsync(scope, mutation, operation, cancellationToken);

    private static ValueTask RecordNoMutationAsync(IRecoveryMutationPermit? permit) =>
        permit?.RecordNoMutationAsync(CancellationToken.None) ?? ValueTask.CompletedTask;

    private static async Task CommitProtectedAsync(NpgsqlTransaction transaction, IRecoveryMutationPermit? permit,
        CancellationToken cancellationToken)
    {
        await PostgresRecoveryRuntimeGate.StageWorkloadReceiptAsync(transaction, permit, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        await FencedCommit.CommitOnceAsync(transaction, permit is null ? cancellationToken : CancellationToken.None);
        if (permit is not null)
        {
            await permit.RecordCommittedAsync(CancellationToken.None);
        }
    }

    private static void BindScope(NpgsqlCommand command, ScheduleScope scope) =>
        PgParamBuilder.For(command.Parameters)
            .Text(scope.Service)
            .Text(scope.Tenant)
            .Text(scope.Key);

    private static void Timestamp(NpgsqlCommand command, DateTimeOffset? value) =>
        PgParamBuilder.For(command.Parameters)
            .TimestampTz(value is { } instant ? ScheduleOccurrenceCalculator.CanonicalUtc(instant) : null);

    private static void Json(NpgsqlCommand command, string body) =>
        PgParamBuilder.For(command.Parameters).Jsonb(body);

    private static DateTimeOffset ReadUtc(NpgsqlDataReader reader, int column) => new(reader.GetDateTime(column), TimeSpan.Zero);

    private ValueTask ObserveAsync(ExecutionTransaction step, string id, string write, CancellationToken cancellationToken) =>
        observer?.ReachAsync(new(step, TransactionMoment.AfterWrite, id, write), cancellationToken) ?? ValueTask.CompletedTask;
}
