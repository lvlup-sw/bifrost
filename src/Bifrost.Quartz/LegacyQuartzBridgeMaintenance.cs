using Npgsql;

namespace Strategos.Quartz;

/// <summary>The scope independently authorized by the host for legacy Quartz maintenance.</summary>
public sealed record LegacyQuartzMaintenanceScope(string SchedulerName, string Tenant, string Pool);

/// <summary>The permanent identity and admission cutoff of one legacy payload selected for compaction.</summary>
public sealed record LegacyQuartzCompactionMarker(
    long Id, string ScheduleId, Guid Generation, DateTimeOffset ScheduledAt, Guid? WorkId, DateTimeOffset AdmissionDeadline);

/// <summary>Original occurrence markers inspected or compacted in one bounded batch.</summary>
public sealed record LegacyQuartzCompactionResult(
    LegacyQuartzMaintenanceScope Scope, bool ScopeKnown, bool Preview, IReadOnlyList<LegacyQuartzCompactionMarker> Markers);

/// <summary>Maintains settled legacy rows using a separately authorized, caller-owned connection.</summary>
/// <remarks>The trusted host authorizes the scope and actor. The API never starts the bridge or alters its schema.</remarks>
public sealed class LegacyQuartzBridgeMaintenance
{
    private readonly NpgsqlDataSource source;

    /// <summary>Creates a maintenance client for an existing legacy bridge database.</summary>
    public LegacyQuartzBridgeMaintenance(NpgsqlDataSource source) =>
        this.source = source ?? throw new ArgumentNullException(nameof(source));

    /// <summary>Closes one rejected occurrence using its exact original identity and the authorized operator's decision.</summary>
    /// <returns>Whether the decision was committed or already exists with the same actor and reason.</returns>
    public async Task<bool> CloseReviewAsync(LegacyQuartzMaintenanceScope scope, LegacyQuartzOccurrence occurrence,
        string actor, string reason, CancellationToken cancellationToken = default)
    {
        ValidateScope(scope);
        ArgumentNullException.ThrowIfNull(occurrence);
        LegacyQuartzBridgeSchema.ValidateIdentity(actor, 512, nameof(actor));
        LegacyQuartzBridgeSchema.ValidateIdentity(reason, 1024, nameof(reason));
        if (occurrence.SchedulerName != scope.SchedulerName || occurrence.Tenant != scope.Tenant || occurrence.Pool != scope.Pool ||
            occurrence.Id <= 0 || occurrence.Generation == Guid.Empty || occurrence.ScheduledAt.Offset != TimeSpan.Zero ||
            occurrence.ScheduledAt.UtcTicks % TimeSpan.TicksPerMicrosecond != 0)
        {
            return false;
        }

        await using var command = this.source.CreateCommand($"""
            WITH matched AS MATERIALIZED (
                SELECT id, reviewed_by, review_reason, {LegacyQuartzBridgeSchema.StateExpression} AS state
                FROM bifrost_quartz.occurrence
                WHERE scheduler_name = $1 AND tenant = $2 AND pool = $3 AND id = $4
                  AND schedule_id = $5 AND generation = $6 AND scheduled_at = $7 AND delivery_token IS NULL
                  AND ({LegacyQuartzBridgeSchema.Supported})
                FOR UPDATE
            ), closed AS (
                UPDATE bifrost_quartz.occurrence AS target
                SET reviewed_by = $8, review_reason = $9, reviewed_at = statement_timestamp()
                FROM matched WHERE target.id = matched.id AND matched.state = 2
                RETURNING target.id
            )
            SELECT EXISTS (SELECT 1 FROM closed)
                OR EXISTS (SELECT 1 FROM matched WHERE state = 4 AND reviewed_by = $8 AND review_reason = $9)
            """);
        BindScope(command, scope);
        command.Parameters.AddWithValue(occurrence.Id);
        command.Parameters.AddWithValue(occurrence.ScheduleId);
        command.Parameters.AddWithValue(occurrence.Generation);
        command.Parameters.AddWithValue(occurrence.ScheduledAt);
        command.Parameters.AddWithValue(actor);
        command.Parameters.AddWithValue(reason);
        try
        {
            return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
        }
        catch (PostgresException error) when (UnknownSchema(error))
        {
            return false;
        }
    }

    /// <summary>Previews or removes only the payload bytes of settled occurrences past their original admission cutoff.</summary>
    /// <remarks>Pending, open review and ambiguous rows are ineligible. Permanent occurrence and work identities remain.</remarks>
    public async Task<LegacyQuartzCompactionResult> CompactAsync(LegacyQuartzMaintenanceScope scope, int limit = 100,
        bool dryRun = true, CancellationToken cancellationToken = default)
    {
        ValidateScope(scope);
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 1000);

        string batch = $"""
            WITH scope_evidence AS (
                SELECT ({LegacyQuartzBridgeSchema.Supported}) AND (
                    EXISTS (SELECT 1 FROM bifrost_quartz.occurrence WHERE scheduler_name = $1 AND tenant = $2 AND pool = $3)
                    OR EXISTS (SELECT 1 FROM bifrost_quartz.schedule WHERE scheduler_name = $1 AND tenant = $2 AND pool = $3)
                ) AS known
            ), batch AS (
                SELECT id, schedule_id, generation, scheduled_at, work_id, last_admit_at
                FROM bifrost_quartz.occurrence
                WHERE scheduler_name = $1 AND tenant = $2 AND pool = $3
                    AND (SELECT known FROM scope_evidence)
                    AND payload IS NOT NULL AND delivery_token IS NULL AND last_admit_at <= statement_timestamp()
                    AND ({LegacyQuartzBridgeSchema.StateExpression}) IN (3, 4)
                ORDER BY last_admit_at, id LIMIT $4

            """;
        string selected;
        if (dryRun)
        {
            batch += ")";
            selected = "batch";
        }
        else
        {
            batch += """
                    FOR UPDATE SKIP LOCKED
                ), compacted AS (
                    UPDATE bifrost_quartz.occurrence AS target SET payload = NULL, payload_text = NULL
                    FROM batch WHERE target.id = batch.id
                    RETURNING target.id, target.schedule_id, target.generation, target.scheduled_at, target.work_id, target.last_admit_at
                )
                """;
            selected = "compacted";
        }

        await using var command = this.source.CreateCommand(batch + "\n" + $"""
            SELECT scope_evidence.known, selected.id, selected.schedule_id, selected.generation, selected.scheduled_at,
                selected.work_id, selected.last_admit_at
            FROM scope_evidence LEFT JOIN {selected} AS selected ON TRUE
            ORDER BY selected.last_admit_at, selected.id
            """);
        BindScope(command, scope);
        command.Parameters.AddWithValue(limit);
        try
        {
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            var markers = new List<LegacyQuartzCompactionMarker>(limit);
            bool known = false;
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                known = reader.GetBoolean(0);
                if (!await reader.IsDBNullAsync(1, cancellationToken).ConfigureAwait(false))
                {
                    markers.Add(new(reader.GetInt64(1), reader.GetString(2), reader.GetGuid(3),
                        await reader.GetFieldValueAsync<DateTimeOffset>(4, cancellationToken).ConfigureAwait(false),
                        await reader.IsDBNullAsync(5, cancellationToken).ConfigureAwait(false) ? null : reader.GetGuid(5),
                        await reader.GetFieldValueAsync<DateTimeOffset>(6, cancellationToken).ConfigureAwait(false)));
                }
            }

            return new(scope, known, dryRun, markers.AsReadOnly());
        }
        catch (PostgresException error) when (UnknownSchema(error))
        {
            return new(scope, false, dryRun, []);
        }
    }

    private static void ValidateScope(LegacyQuartzMaintenanceScope scope)
    {
        ArgumentNullException.ThrowIfNull(scope);
        LegacyQuartzBridgeSchema.ValidateIdentity(scope.SchedulerName, 120, nameof(scope.SchedulerName));
        LegacyQuartzBridgeSchema.ValidateIdentity(scope.Tenant, 256, nameof(scope.Tenant));
        LegacyQuartzBridgeSchema.ValidateIdentity(scope.Pool, 128, nameof(scope.Pool));
    }

    private static void BindScope(NpgsqlCommand command, LegacyQuartzMaintenanceScope scope)
    {
        command.Parameters.AddWithValue(scope.SchedulerName);
        command.Parameters.AddWithValue(scope.Tenant);
        command.Parameters.AddWithValue(scope.Pool);
    }

    private static bool UnknownSchema(PostgresException error) =>
        error.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.UndefinedColumn;
}
