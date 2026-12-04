using Npgsql;

namespace Strategos.Quartz;

/// <summary>Reads original portable Bifrost deliveries and inbox identity evidence in a single PostgreSQL snapshot.</summary>
/// <remarks>Authorize the exact original scope on each call. Read every required immutable revision separately.
/// Pages can observe different snapshots, and settled automatic occurrences may have been trimmed.</remarks>
public sealed class PortableScheduleDeliveryReader(NpgsqlDataSource source)
{
    private readonly NpgsqlDataSource source = source ?? throw new ArgumentNullException(nameof(source));

    /// <summary>Reads a bounded page for one immutable source revision, including compacted manual receipts.</summary>
    public Task<PortableScheduleDeliveryPage> ReadAsync(PortableScheduleSource identity, PortableScheduleDeliveryCursor? after = null,
        int limit = 100, CancellationToken cancellationToken = default) =>
        this.ReadAsync(identity, after, limit, null, cancellationToken);

    internal async Task<PortableScheduleDeliveryPage> ReadAsync(PortableScheduleSource identity, PortableScheduleDeliveryCursor? after,
        int limit, NpgsqlTransaction? transaction, CancellationToken cancellationToken)
    {
        PortableScheduleSourceIdentity.Validate(identity);
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 200);
        if (after is not null && (after.Source != identity || !ValidId(after.OccurrenceId)))
        {
            throw new ArgumentException("Continue a read with its exact original portable schedule revision and occurrence identity.", nameof(after));
        }

        try
        {
            await using var command = this.CreateRead(identity, after?.OccurrenceId ?? string.Empty, limit + 1, transaction);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false) || !reader.GetBoolean(0))
            {
                return Unknown(identity);
            }

            var observedAt = await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken).ConfigureAwait(false);
            if (await reader.IsDBNullAsync(2, cancellationToken).ConfigureAwait(false))
            {
                return new(identity, true, observedAt, [], null);
            }

            var rows = new List<PortableScheduleDeliveryEvidence>(limit + 1);
            do
            {
                var row = ReadRow(reader, identity);
                if (rows.Count > 0 && StringComparer.Ordinal.Compare(rows[^1].OccurrenceId, row.OccurrenceId) >= 0)
                {
                    return Unknown(identity);
                }

                rows.Add(row);
            }
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false));

            if (rows.Count <= limit)
            {
                return new(identity, true, observedAt, rows.AsReadOnly(), null);
            }

            rows.RemoveAt(limit);
            return new(identity, true, observedAt, rows.AsReadOnly(), new(identity, rows[^1].OccurrenceId));
        }
        catch (PostgresException e) when (e.SqlState is PostgresErrorCodes.InvalidSchemaName or PostgresErrorCodes.UndefinedTable
            or PostgresErrorCodes.UndefinedColumn)
        {
            return Unknown(identity);
        }
    }

    private static PortableScheduleDeliveryPage Unknown(PortableScheduleSource identity) => new(identity, false, null, [], null);

    private static bool ValidId(string id) => id is { Length: 64 } && !id.AsSpan().ContainsAnyExcept("0123456789abcdef");

    private static PortableScheduleDeliveryEvidence ReadRow(NpgsqlDataReader reader, PortableScheduleSource identity)
    {
        var pin = reader.IsDBNull(13) ? null : new PortableScheduleDeliveryPin(OptionalId(reader, 14),
            reader.IsDBNull(15) ? null : reader.GetString(15), reader.GetFieldValue<DateTimeOffset>(13));
        var inbox = reader.IsDBNull(16) ? null : new PortableScheduleInboxEvidence(reader.GetGuid(16), OptionalTime(reader, 17),
            reader.IsDBNull(18) ? null : (LegacyQuartzInboxWorkState)reader.GetInt32(18));
        var row = new PortableScheduleDeliveryEvidence(reader.GetString(2), reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4), reader.GetBoolean(5), OptionalTime(reader, 6), OptionalTime(reader, 7),
            reader.GetFieldValue<DateTimeOffset>(8), reader.GetFieldValue<DateTimeOffset>(9),
            (PortableScheduleDeliveryState)reader.GetInt16(10), OptionalId(reader, 11), OptionalTime(reader, 12),
            pin, inbox, PortableScheduleDeliveryLink.Inconsistent);
        return row with { Link = reader.GetBoolean(20) ? Classify(row, identity, reader.IsDBNull(19) ? null : reader.GetInt16(19))
            : PortableScheduleDeliveryLink.Inconsistent };
    }

    private static DateTimeOffset? OptionalTime(NpgsqlDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : reader.GetFieldValue<DateTimeOffset>(ordinal);

    private static Guid? OptionalId(NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetGuid(ordinal);

    private static PortableScheduleDeliveryLink Classify(PortableScheduleDeliveryEvidence row, PortableScheduleSource identity, short? pinOutcome)
    {
        if ((row.NominalAt is null && row.ManualRequestId is null) || row.RecordedAt >= row.AdmissionDeadline ||
            row.OccurrenceId != PortableScheduleSourceIdentity.OccurrenceId(identity, row.NominalAt, row.ManualRequestId) ||
            (row.Inbox is { } inbox && (inbox.AdmissionDeadline != row.AdmissionDeadline ||
                inbox.WorkState is null or <= LegacyQuartzInboxWorkState.Unknown or > LegacyQuartzInboxWorkState.Cancelled)))
        {
            return PortableScheduleDeliveryLink.Inconsistent;
        }

        return row switch
        {
            { State: PortableScheduleDeliveryState.Pending, SettledWorkId: null, Pin: null, Inbox: null } =>
                PortableScheduleDeliveryLink.AwaitingAdmission,
            { State: PortableScheduleDeliveryState.Pending, Pin.WorkId: { } pinId, Inbox.WorkId: var admittedId }
                when pinOutcome == 1 && pinId == admittedId && row.SettledWorkId is null && row.Pin.RejectionCode is null =>
                PortableScheduleDeliveryLink.PinnedAdmission,
            { State: PortableScheduleDeliveryState.Pending, Pin.RejectionCode.Length: > 0, Inbox: null }
                when pinOutcome == 2 && row.SettledWorkId is null && row.Pin.WorkId is null =>
                PortableScheduleDeliveryLink.PinnedRejection,
            { State: PortableScheduleDeliveryState.Admitted, Pin: null, SettledWorkId: { } settledId, Inbox.WorkId: var receiptId }
                when settledId == receiptId =>
                PortableScheduleDeliveryLink.SettledAdmission,
            { State: PortableScheduleDeliveryState.Admitted, Pin: null, SettledWorkId: not null, Inbox: null } =>
                PortableScheduleDeliveryLink.AdmissionEvidenceUnavailable,
            { Pin: null, SettledWorkId: null, Inbox: null } when row.State is PortableScheduleDeliveryState.Rejected
                or PortableScheduleDeliveryState.ExpiredNeedsReview or PortableScheduleDeliveryState.Throttled =>
                PortableScheduleDeliveryLink.RecordedWithoutAdmission,
            _ => PortableScheduleDeliveryLink.Inconsistent,
        };
    }

    private NpgsqlCommand CreateRead(PortableScheduleSource identity, string after, int take, NpgsqlTransaction? transaction)
    {
        string schema = identity.RuntimeNamespace;
        string sql = $"""
            WITH binding AS (
                SELECT 1 FROM "{schema}".runtime_namespace rt
                JOIN "{schema}".schedule_namespace sn ON sn.singleton AND sn.runtime_generation = rt.generation
                WHERE rt.singleton AND rt.schema_version = 4 AND rt.generation = $2
                    AND rt.namespace_name COLLATE pg_catalog."C" = $1 AND sn.scheduler_name COLLATE pg_catalog."C" = $1
                    AND rt.provider COLLATE pg_catalog."C" = 'postgresql' AND sn.provider COLLATE pg_catalog."C" = 'postgresql'
                LIMIT 2
            ), revision AS (
                SELECT pool FROM "{schema}".schedule_revision
                WHERE (SELECT count(*) FROM binding) = 1 AND tenant COLLATE pg_catalog."C" = $3
                    AND schedule_id COLLATE pg_catalog."C" = $4 AND generation = $5 AND version = $6
                LIMIT 2
            ), known AS (
                SELECT count(*) = 1 AS found FROM revision
            ), page AS MATERIALIZED (
                SELECT * FROM (
                    SELECT o.occurrence_id, o.pool, o.manual_request_id, false AS archived, o.nominal_at, o.due_at,
                        o.recorded_at, o.admission_deadline, o.state, o.work_id, o.delivery_lease_until,
                        o.pool COLLATE pg_catalog."C" = rev.pool AS revision_pool_matches
                    FROM "{schema}".occurrence o CROSS JOIN revision rev
                    WHERE (SELECT found FROM known) AND o.tenant COLLATE pg_catalog."C" = $3 AND o.schedule_id COLLATE pg_catalog."C" = $4
                        AND o.generation = $5 AND o.schedule_version = $6 AND o.occurrence_id COLLATE pg_catalog."C" > $7
                    UNION ALL
                    SELECT m.occurrence_id, rev.pool, m.manual_request_id, true, NULL, NULL,
                        m.recorded_at, m.admission_deadline, m.state, m.work_id, NULL, true
                    FROM "{schema}".schedule_manual_receipt m CROSS JOIN revision rev
                    WHERE (SELECT found FROM known) AND m.tenant COLLATE pg_catalog."C" = $3 AND m.schedule_id COLLATE pg_catalog."C" = $4
                        AND m.generation = $5 AND m.schedule_version = $6 AND m.occurrence_id COLLATE pg_catalog."C" > $7
                ) AS candidates ORDER BY occurrence_id COLLATE pg_catalog."C" LIMIT $8
            )
            SELECT known.found, statement_timestamp(), q.occurrence_id, q.pool, q.manual_request_id, q.archived, q.nominal_at, q.due_at,
                q.recorded_at, q.admission_deadline, q.state, q.work_id, q.delivery_lease_until,
                p.recorded_at, p.work_id, p.rejection_code, r.work_id, r.last_admit_at, w.state, p.outcome, q.revision_pool_matches
            FROM known LEFT JOIN page q ON known.found
            LEFT JOIN "{schema}".occurrence_receipt_pin p
                ON q.revision_pool_matches AND p.occurrence_id COLLATE pg_catalog."C" = q.occurrence_id AND p.pool COLLATE pg_catalog."C" = q.pool
                    AND p.tenant COLLATE pg_catalog."C" = $3
            LEFT JOIN "{schema}".receipt r ON q.revision_pool_matches AND r.request_id COLLATE pg_catalog."C" = q.occurrence_id AND r.pool COLLATE pg_catalog."C" = q.pool
                AND r.tenant COLLATE pg_catalog."C" = $3 AND r.source = 1
            LEFT JOIN "{schema}".work w ON w.work_id = r.work_id AND w.tenant COLLATE pg_catalog."C" = r.tenant
                AND w.pool COLLATE pg_catalog."C" = r.pool AND w.source = 1 AND w.request_id COLLATE pg_catalog."C" = r.request_id
                AND w.last_admit_at IS NOT DISTINCT FROM r.last_admit_at
            ORDER BY q.occurrence_id COLLATE pg_catalog."C" LIMIT $8
            """;
        var command = transaction is null ? this.source.CreateCommand(sql) : new NpgsqlCommand(sql, transaction.Connection, transaction);
        command.Parameters.AddWithValue(schema);
        command.Parameters.AddWithValue(identity.RuntimeGeneration);
        command.Parameters.AddWithValue(identity.Tenant);
        command.Parameters.AddWithValue(identity.ScheduleId);
        command.Parameters.AddWithValue(identity.Generation);
        command.Parameters.AddWithValue(identity.Version);
        command.Parameters.AddWithValue(after);
        command.Parameters.AddWithValue(take);
        return command;
    }
}
