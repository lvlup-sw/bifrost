using System.Data;

using Npgsql;

namespace Strategos.Quartz;

/// <summary>The delivery state of an occurrence retained by the legacy Bifrost Quartz bridge.</summary>
public enum LegacyQuartzOccurrenceState
{
    /// <summary>An inconsistent combination of legacy delivery markers.</summary>
    Unknown = 0,

    /// <summary>The relay still owes delivery, including work in backoff or under a delivery lease.</summary>
    Pending = 1,

    /// <summary>Delivery was rejected and awaits an operator decision.</summary>
    Rejected = 2,

    /// <summary>The bridge retained the admitted work ID.</summary>
    Delivered = 3,

    /// <summary>A rejected occurrence was closed by an operator.</summary>
    Reviewed = 4,
}

/// <summary>The state supported by one source snapshot of the old bridge.</summary>
public enum LegacyQuartzDrainState
{
    /// <summary>The snapshot lacks known bridge evidence or contains inconsistent occurrence state.</summary>
    Unknown,

    /// <summary>The source has an active schedule or an unsettled delivery.</summary>
    Outstanding,

    /// <summary>The known source has no active schedules or unsettled occurrence rows at this snapshot.</summary>
    NoOutstanding,
}

/// <summary>Preserved identifiers and delivery evidence from the legacy occurrence row.</summary>
public sealed record LegacyQuartzOccurrence(
    long Id, string SchedulerName, string Tenant, string ScheduleId, Guid Generation, DateTimeOffset ScheduledAt,
    string Pool, LegacyQuartzOccurrenceState State, Guid? WorkId, long DeliveryAttempts,
    DateTimeOffset NextAttemptAt, string? LastError, DateTimeOffset? ReviewedAt)
{
    /// <summary>The exact request ID used when the legacy relay submitted the occurrence to the inbox.</summary>
    public string RequestId => FormattableString.Invariant($"{this.ScheduleId}:{this.Generation:N}:{this.ScheduledAt.UtcTicks}");
}

/// <summary>Delivery counts for the selected scheduler across all pages of the snapshot.</summary>
public sealed record LegacyQuartzDeliveryStatus(
    long Pending, long Rejected, long Delivered, long Reviewed, long Unclassified,
    DateTimeOffset? OldestPendingAt, long ActiveSchedules);

/// <summary>Read-side evidence for one named legacy scheduler.</summary>
/// <remarks>NoOutstanding describes the observed rows. An external authority must verify former writers have stopped before handover.</remarks>
public sealed record LegacyQuartzBridgeSnapshot(
    string SchedulerName, LegacyQuartzDrainState DrainState, LegacyQuartzDeliveryStatus? Delivery,
    IReadOnlyList<LegacyQuartzOccurrence> Occurrences, long? NextAfterId);

/// <summary>Inspects the legacy Bifrost Quartz bridge using a caller-owned, trusted diagnostic connection.</summary>
/// <remarks>The inspector neither starts Quartz nor provisions, migrates, or settles legacy bridge rows.</remarks>
public sealed class LegacyQuartzBridgeReader
{
    private readonly NpgsqlDataSource source;

    /// <summary>Creates a reader for the existing legacy scheduler database.</summary>
    public LegacyQuartzBridgeReader(NpgsqlDataSource source) =>
        this.source = source ?? throw new ArgumentNullException(nameof(source));

    /// <summary>Reads the scheduler's aggregate status and a page in original occurrence ID order.</summary>
    /// <remarks>Each call samples a new read-only snapshot. Use the same scheduler name when continuing page traversal.</remarks>
    public async Task<LegacyQuartzBridgeSnapshot> ReadAsync(
        string schedulerName, long afterId = 0, int limit = 100, CancellationToken cancellationToken = default)
    {
        LegacyQuartzBridgeSchema.ValidateIdentity(schedulerName, 120, nameof(schedulerName));
        ArgumentOutOfRangeException.ThrowIfNegative(afterId);
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 200);
        await using var connection = await this.source.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken).ConfigureAwait(false);
        await using var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, transaction);
        await readOnly.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await using var migrations = new NpgsqlCommand(LegacyQuartzBridgeSchema.Supported, connection, transaction);
            if (await migrations.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not true)
            {
                return Unknown(schedulerName);
            }

            var delivery = await ReadDeliveryAsync(transaction, schedulerName, cancellationToken).ConfigureAwait(false);
            if (delivery is null)
            {
                return Unknown(schedulerName);
            }

            var occurrences = await ReadPageAsync(transaction, schedulerName, afterId, limit + 1, cancellationToken).ConfigureAwait(false);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            long? next = occurrences.Count > limit ? occurrences[limit - 1].Id : null;
            if (next.HasValue)
            {
                occurrences.RemoveAt(limit);
            }

            var drain = delivery.Unclassified > 0 ? LegacyQuartzDrainState.Unknown
                : delivery.ActiveSchedules > 0 || delivery.Pending > 0 || delivery.Rejected > 0
                    ? LegacyQuartzDrainState.Outstanding : LegacyQuartzDrainState.NoOutstanding;
            return new(schedulerName, drain, delivery, occurrences.AsReadOnly(), next);
        }
        catch (PostgresException error) when (error.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.UndefinedColumn)
        {
            return Unknown(schedulerName);
        }
    }

    private static LegacyQuartzBridgeSnapshot Unknown(string schedulerName) =>
        new(schedulerName, LegacyQuartzDrainState.Unknown, null, [], null);

    private static async Task<LegacyQuartzDeliveryStatus?> ReadDeliveryAsync(
        NpgsqlTransaction transaction, string schedulerName, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $"""
            WITH schedules AS (
                SELECT count(*) AS known, count(*) FILTER (WHERE trigger_name IS NOT NULL) AS active
                FROM bifrost_quartz.schedule WHERE scheduler_name = $1
            ), occurrences AS (
                SELECT scheduled_at, {LegacyQuartzBridgeSchema.StateExpression} AS delivery_state
                FROM bifrost_quartz.occurrence WHERE scheduler_name = $1
            )
            SELECT count(*) FILTER (WHERE delivery_state = 1), count(*) FILTER (WHERE delivery_state = 2),
                   count(*) FILTER (WHERE delivery_state = 3), count(*) FILTER (WHERE delivery_state = 4),
                   count(*) FILTER (WHERE delivery_state = 0), min(scheduled_at) FILTER (WHERE delivery_state = 1),
                   (SELECT active FROM schedules)
            FROM occurrences
            HAVING count(*) > 0 OR (SELECT known FROM schedules) > 0
            """, transaction.Connection, transaction);
        command.Parameters.AddWithValue(schedulerName);
        await using var row = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await row.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new(row.GetInt64(0), row.GetInt64(1), row.GetInt64(2), row.GetInt64(3), row.GetInt64(4),
            await ReadTimestampAsync(row, 5, ct).ConfigureAwait(false), row.GetInt64(6));
    }

    private static async Task<List<LegacyQuartzOccurrence>> ReadPageAsync(
        NpgsqlTransaction transaction, string schedulerName, long afterId, int limit, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $"""
            SELECT id, tenant, schedule_id, generation, scheduled_at, pool, {LegacyQuartzBridgeSchema.StateExpression},
                   work_id, delivery_attempts, next_attempt_at, last_error, reviewed_at
            FROM bifrost_quartz.occurrence WHERE scheduler_name = $1 AND id > $2 ORDER BY id LIMIT $3
            """, transaction.Connection, transaction);
        command.Parameters.AddWithValue(schedulerName);
        command.Parameters.AddWithValue(afterId);
        command.Parameters.AddWithValue(limit);
        await using var rows = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        var occurrences = new List<LegacyQuartzOccurrence>(limit);
        while (await rows.ReadAsync(ct).ConfigureAwait(false))
        {
            occurrences.Add(new(rows.GetInt64(0), schedulerName, rows.GetString(1), rows.GetString(2), rows.GetGuid(3),
                await rows.GetFieldValueAsync<DateTimeOffset>(4, ct).ConfigureAwait(false),
                rows.GetString(5), (LegacyQuartzOccurrenceState)rows.GetInt32(6),
                await rows.IsDBNullAsync(7, ct).ConfigureAwait(false) ? null : rows.GetGuid(7), rows.GetInt64(8),
                await rows.GetFieldValueAsync<DateTimeOffset>(9, ct).ConfigureAwait(false),
                await rows.IsDBNullAsync(10, ct).ConfigureAwait(false) ? null : rows.GetString(10),
                await ReadTimestampAsync(rows, 11, ct).ConfigureAwait(false)));
        }

        return occurrences;
    }

    private static async Task<DateTimeOffset?> ReadTimestampAsync(NpgsqlDataReader row, int ordinal, CancellationToken ct) =>
        await row.IsDBNullAsync(ordinal, ct).ConfigureAwait(false)
            ? null : await row.GetFieldValueAsync<DateTimeOffset>(ordinal, ct).ConfigureAwait(false);
}
