using System.Data;
using System.Globalization;

using Npgsql;
using NpgsqlTypes;

namespace Strategos.Quartz;

/// <summary>Identifies one authorized legacy inbox and scheduler generation.</summary>
/// <remarks>The caller verifies the original scheduler-to-inbox mapping. The legacy inbox has no scheduler-name field.</remarks>
public sealed record LegacyQuartzAdmissionScope(string SchedulerName, string Tenant, string Pool, string ScheduleId, Guid Generation);

/// <summary>Continues a retained admission page in the same legacy scope.</summary>
public sealed record LegacyQuartzAdmissionCursor(LegacyQuartzAdmissionScope Scope, string RequestId);

/// <summary>The state of an admitted work item in the original legacy inbox.</summary>
public enum LegacyQuartzInboxWorkState
{
    /// <summary>The retained receipt has no consistent work state.</summary>
    Unknown = -1,
    /// <summary>The work is pending.</summary>
    Pending = 0,
    /// <summary>A worker has claimed the work.</summary>
    Running = 1,
    /// <summary>The work is waiting for retry.</summary>
    RetryDue = 2,
    /// <summary>The work succeeded.</summary>
    Succeeded = 3,
    /// <summary>The work ended with a known failure.</summary>
    Failed = 4,
    /// <summary>The work requires review.</summary>
    NeedsReview = 5,
    /// <summary>The work was cancelled.</summary>
    Cancelled = 6,
}

/// <summary>Describes the evidence joining a retained admission to the legacy Quartz outbox.</summary>
public enum LegacyQuartzAdmissionLink
{
    /// <summary>A required source observation is unknown or inconsistent.</summary>
    Unknown = 0,
    /// <summary>The outbox records the same accepted work ID and deadline.</summary>
    MatchedDelivery = 1,
    /// <summary>The inbox has a receipt while the matching outbox occurrence still appears pending.</summary>
    OutboxPending = 2,
    /// <summary>No outbox row was observed, consistent with the legacy deletion of acknowledged unbounded deliveries.</summary>
    UnboundedInboxOnly = 3,
    /// <summary>No outbox row was observed for a deadline-bound inbox admission.</summary>
    BoundedOutboxMissing = 4,
    /// <summary>The observed outbox contains a different work identity, deadline, or terminal disposition.</summary>
    Conflict = 5,
}

/// <summary>Preserves the original request and work identity with the observed inbox and outbox states.</summary>
public sealed record LegacyQuartzAdmissionEvidence(
    string RequestId, Guid WorkId, DateTimeOffset? ScheduledAt, DateTimeOffset? LastAdmitAt,
    LegacyQuartzInboxWorkState WorkState, long? OutboxOccurrenceId, LegacyQuartzAdmissionLink Link);

/// <summary>A bounded page of retained legacy admissions, including inbox-only work.</summary>
/// <remarks>The two stores are observed separately. An empty or matched page gives no writer-fencing or drain guarantee.</remarks>
public sealed record LegacyQuartzAdmissionPage(LegacyQuartzAdmissionScope Scope, bool InboxKnown, bool OutboxKnown,
    IReadOnlyList<LegacyQuartzAdmissionEvidence> Admissions, LegacyQuartzAdmissionCursor? Next);

/// <summary>Reads original Bifrost Quartz admissions before an operator reconciles a handover.</summary>
/// <param name="inbox">The caller's authorized read-only connection to the original legacy inbox.</param>
/// <param name="outbox">The caller's authorized read-only connection to the original legacy Quartz bridge.</param>
public sealed class LegacyQuartzAdmissionReader(NpgsqlDataSource inbox, NpgsqlDataSource outbox)
{
    private const string SupportedInbox = """
        SELECT count(*) = 2
        FROM bifrost_durable.migration WHERE name IN ('001_Inbox.sql', '008_Retention.sql')
        """;

    private const string SupportedOutboxIdentity = """
        SELECT EXISTS (SELECT 1 FROM bifrost_quartz.schedule WHERE scheduler_name COLLATE pg_catalog."C" = $1)
            OR EXISTS (SELECT 1 FROM bifrost_quartz.occurrence WHERE scheduler_name COLLATE pg_catalog."C" = $1)
        """;

    private readonly NpgsqlDataSource inbox = inbox ?? throw new ArgumentNullException(nameof(inbox));
    private readonly NpgsqlDataSource outbox = outbox ?? throw new ArgumentNullException(nameof(outbox));

    /// <summary>Reads original scheduled-source receipts and matches surviving outbox rows for one exact generation.</summary>
    public async Task<LegacyQuartzAdmissionPage> ReadAsync(LegacyQuartzAdmissionScope scope,
        LegacyQuartzAdmissionCursor? after = null, int limit = 100, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        LegacyQuartzBridgeSchema.ValidateIdentity(scope.SchedulerName, 120, nameof(scope.SchedulerName));
        LegacyQuartzBridgeSchema.ValidateIdentity(scope.Tenant, 256, nameof(scope.Tenant));
        LegacyQuartzBridgeSchema.ValidateIdentity(scope.Pool, 128, nameof(scope.Pool));
        LegacyQuartzBridgeSchema.ValidateIdentity(scope.ScheduleId, 128, nameof(scope.ScheduleId));
        ArgumentOutOfRangeException.ThrowIfEqual(scope.Generation, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 200);

        string key = FormattableString.Invariant($"{scope.ScheduleId}:{scope.Generation:N}");
        string prefix = key + ":";
        if (after is not null && (after.Scope != scope || after.RequestId is not { Length: <= 512 } request ||
            !request.StartsWith(prefix, StringComparison.Ordinal) || request.Contains('\0')))
        {
            throw new ArgumentException("Continue a retained admission read with its original scope and request position.", nameof(after));
        }

        var receipts = await ReadKnownAsync(this.inbox, SupportedInbox,
            (transaction, token) => ReadReceiptsAsync(transaction, scope, prefix, key + ";", after?.RequestId, limit + 1, token),
            cancellationToken).ConfigureAwait(false);
        if (receipts is null)
        {
            return new(scope, false, false, [], null);
        }

        LegacyQuartzAdmissionCursor? next = null;
        if (receipts.Count > limit)
        {
            receipts.RemoveAt(limit);
            next = new(scope, receipts[^1].RequestId);
        }

        var markers = await ReadKnownAsync(this.outbox, LegacyQuartzBridgeSchema.Supported, (transaction, token) =>
            ReadMarkersAsync(transaction, scope, [.. receipts.Select(receipt => receipt.ScheduledAt).OfType<DateTimeOffset>().Distinct()],
                token), cancellationToken).ConfigureAwait(false);
        var admissions = receipts.Select(receipt => WithLink(receipt, markers)).ToArray();
        return new(scope, true, markers is not null, Array.AsReadOnly(admissions), next);
    }

    private static async Task<TResult?> ReadKnownAsync<TResult>(NpgsqlDataSource source, string schema,
        Func<NpgsqlTransaction, CancellationToken, Task<TResult?>> read, CancellationToken cancellationToken) where TResult : class
    {
        await using var connection = await source.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken).ConfigureAwait(false);
        await using var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, transaction);
        await readOnly.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await using var check = new NpgsqlCommand(schema, connection, transaction);
            if (await check.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not true)
            {
                return null;
            }

            var result = await read(transaction, cancellationToken).ConfigureAwait(false);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            return result;
        }
        catch (PostgresException error) when (error.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.UndefinedColumn)
        {
            return null;
        }
    }

    private static async Task<List<LegacyQuartzAdmissionEvidence>?> ReadReceiptsAsync(NpgsqlTransaction transaction,
        LegacyQuartzAdmissionScope scope, string prefix, string upper, string? after, int limit, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("""
            SELECT r.request_id, r.work_id, w.state, w.last_admit_at
            FROM bifrost_durable.receipt r
            LEFT JOIN bifrost_durable.work w ON w.work_id = r.work_id
                AND w.pool COLLATE pg_catalog."C" = r.pool COLLATE pg_catalog."C" AND w.tenant COLLATE pg_catalog."C" = r.tenant COLLATE pg_catalog."C"
                AND w.source = r.source AND w.request_id COLLATE pg_catalog."C" = r.request_id COLLATE pg_catalog."C"
            WHERE r.pool COLLATE pg_catalog."C" = $1 AND r.tenant COLLATE pg_catalog."C" = $2 AND r.source = 1
                AND r.request_id COLLATE pg_catalog."C" >= $3 AND r.request_id COLLATE pg_catalog."C" < $4 AND r.request_id COLLATE pg_catalog."C" > $5
            ORDER BY r.request_id COLLATE pg_catalog."C" LIMIT $6
            """, transaction.Connection, transaction);
        command.Parameters.AddWithValue(scope.Pool);
        command.Parameters.AddWithValue(scope.Tenant);
        command.Parameters.AddWithValue(prefix);
        command.Parameters.AddWithValue(upper);
        command.Parameters.AddWithValue(after ?? string.Empty);
        command.Parameters.AddWithValue(limit);
        await using var rows = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        var result = new List<LegacyQuartzAdmissionEvidence>(limit);
        while (await rows.ReadAsync(ct).ConfigureAwait(false))
        {
            string request = rows.GetString(0);
            var workId = rows.GetGuid(1);
            var workState = await rows.IsDBNullAsync(2, ct).ConfigureAwait(false)
                ? LegacyQuartzInboxWorkState.Unknown : (LegacyQuartzInboxWorkState)rows.GetInt32(2);
            var instant = request.StartsWith(prefix, StringComparison.Ordinal)
                ? ReadScheduledAt(request.AsSpan(prefix.Length)) : null;
            var deadline = await ReadTimestampAsync(rows, 3, ct).ConfigureAwait(false);
            if (instant is null || workId == Guid.Empty || !Enum.IsDefined(workState))
            {
                workState = LegacyQuartzInboxWorkState.Unknown;
            }

            result.Add(new(request, workId, instant, deadline, workState, null, LegacyQuartzAdmissionLink.Unknown));
        }

        return result;
    }

    private static DateTimeOffset? ReadScheduledAt(ReadOnlySpan<char> text)
    {
        if (text.IsEmpty || (text.Length > 1 && text[0] == '0') ||
            !long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out long ticks) ||
            ticks > DateTimeOffset.MaxValue.UtcTicks || ticks % TimeSpan.TicksPerMicrosecond != 0)
        {
            return null;
        }

        return new DateTimeOffset(ticks, TimeSpan.Zero);
    }

    private static async Task<Dictionary<DateTimeOffset, OutboxMarker>?> ReadMarkersAsync(
        NpgsqlTransaction transaction, LegacyQuartzAdmissionScope scope, DateTimeOffset[] times, CancellationToken ct)
    {
        await using var identity = new NpgsqlCommand(SupportedOutboxIdentity, transaction.Connection, transaction);
        identity.Parameters.AddWithValue(scope.SchedulerName);
        if (await identity.ExecuteScalarAsync(ct).ConfigureAwait(false) is not true)
        {
            return null;
        }

        await using var command = new NpgsqlCommand($"""
            SELECT scheduled_at, id, {LegacyQuartzBridgeSchema.StateExpression}, work_id, last_admit_at, pool COLLATE pg_catalog."C" = $3
            FROM bifrost_quartz.occurrence
            WHERE scheduler_name COLLATE pg_catalog."C" = $1 AND tenant COLLATE pg_catalog."C" = $2 AND schedule_id COLLATE pg_catalog."C" = $4 AND generation = $5
                AND scheduled_at = ANY($6)
            """, transaction.Connection, transaction);
        command.Parameters.AddWithValue(scope.SchedulerName);
        command.Parameters.AddWithValue(scope.Tenant);
        command.Parameters.AddWithValue(scope.Pool);
        command.Parameters.AddWithValue(scope.ScheduleId);
        command.Parameters.AddWithValue(scope.Generation);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, times);
        await using var rows = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        var result = new Dictionary<DateTimeOffset, OutboxMarker>(times.Length);
        while (await rows.ReadAsync(ct).ConfigureAwait(false))
        {
            var time = await rows.GetFieldValueAsync<DateTimeOffset>(0, ct).ConfigureAwait(false);
            var marker = new OutboxMarker(rows.GetInt64(1), (LegacyQuartzOccurrenceState)rows.GetInt32(2),
                await rows.IsDBNullAsync(3, ct).ConfigureAwait(false) ? null : rows.GetGuid(3),
                await ReadTimestampAsync(rows, 4, ct).ConfigureAwait(false), rows.GetBoolean(5));
            if (!result.TryAdd(time, marker))
            {
                return null;
            }
        }

        return result;
    }

    private static async Task<DateTimeOffset?> ReadTimestampAsync(NpgsqlDataReader rows, int column, CancellationToken ct) =>
        await rows.IsDBNullAsync(column, ct).ConfigureAwait(false) ? null
            : await rows.GetFieldValueAsync<DateTimeOffset>(column, ct).ConfigureAwait(false);

    private static LegacyQuartzAdmissionEvidence WithLink(LegacyQuartzAdmissionEvidence receipt,
        Dictionary<DateTimeOffset, OutboxMarker>? markers)
    {
        if (receipt.WorkState == LegacyQuartzInboxWorkState.Unknown || receipt.ScheduledAt is not { } scheduled || markers is null)
        {
            return receipt;
        }

        if (!markers.TryGetValue(scheduled, out var marker))
        {
            return receipt with
            {
                Link = receipt.LastAdmitAt is null ? LegacyQuartzAdmissionLink.UnboundedInboxOnly : LegacyQuartzAdmissionLink.BoundedOutboxMissing,
            };
        }

        if (!marker.SamePool)
        {
            return receipt with { Link = LegacyQuartzAdmissionLink.Conflict };
        }

        var link = marker.State switch
        {
            LegacyQuartzOccurrenceState.Unknown => LegacyQuartzAdmissionLink.Unknown,
            _ when marker.LastAdmitAt != receipt.LastAdmitAt => LegacyQuartzAdmissionLink.Conflict,
            LegacyQuartzOccurrenceState.Pending => LegacyQuartzAdmissionLink.OutboxPending,
            LegacyQuartzOccurrenceState.Delivered when marker.WorkId == receipt.WorkId => LegacyQuartzAdmissionLink.MatchedDelivery,
            _ => LegacyQuartzAdmissionLink.Conflict,
        };
        return receipt with { OutboxOccurrenceId = marker.Id, Link = link };
    }

    private sealed record OutboxMarker(
        long Id, LegacyQuartzOccurrenceState State, Guid? WorkId, DateTimeOffset? LastAdmitAt, bool SamePool);
}
