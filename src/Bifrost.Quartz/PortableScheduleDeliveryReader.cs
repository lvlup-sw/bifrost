using System.Globalization;

using Bifrost.Concurrency;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Quartz;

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
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken) || !reader.GetBoolean(0))
            {
                return Unknown(identity);
            }

            var observedAt = await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
            if (PgRowReader.Over(reader).IsNull(2))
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
            while (await reader.ReadAsync(cancellationToken));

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
        var pin = PgRowReader.Over(reader).IsNull(13) ? null : new PortableScheduleDeliveryPin(OptionalId(reader, 14),
            PgRowReader.Over(reader).StringOrNull(15), reader.GetFieldValue<DateTimeOffset>(13));
        var inbox = PgRowReader.Over(reader).IsNull(16) ? null : new PortableScheduleInboxEvidence(reader.GetGuid(16), OptionalTime(reader, 17),
            PgRowReader.Over(reader).IsNull(18) ? null : (PortableScheduleInboxWorkState)reader.GetInt32(18));
        var row = new PortableScheduleDeliveryEvidence(reader.GetString(2), reader.GetString(3),
            PgRowReader.Over(reader).StringOrNull(4), reader.GetBoolean(5), OptionalTime(reader, 6), OptionalTime(reader, 7),
            reader.GetFieldValue<DateTimeOffset>(8), reader.GetFieldValue<DateTimeOffset>(9),
            (PortableScheduleDeliveryState)reader.GetInt16(10), OptionalId(reader, 11), OptionalTime(reader, 12),
            pin, inbox, PortableScheduleDeliveryLink.Inconsistent)
        {
            SettlementReason = PgRowReader.Over(reader).StringOrNull(21),
            Rejection = ReadRejection(reader),
        };
        return row with { Link = reader.GetBoolean(20) ? Classify(row, identity, PgRowReader.Over(reader).Int16OrNull(19))
            : PortableScheduleDeliveryLink.Inconsistent };
    }

    private static PortableScheduleRejectionEvidence? ReadRejection(NpgsqlDataReader reader)
    {
        if (PgRowReader.Over(reader).IsNull(22))
        {
            return null;
        }

        bool matches = reader.GetBoolean(23) && !PgRowReader.Over(reader).IsNull(24) &&
            DateTimeOffset.TryParseExact(reader.GetString(24), "O", CultureInfo.InvariantCulture, DateTimeStyles.None, out var deadline) &&
            deadline.Offset == TimeSpan.Zero && deadline == reader.GetFieldValue<DateTimeOffset>(9);
        return new((PortableScheduleRejectionOutcome)reader.GetInt32(22), matches);
    }

    private static DateTimeOffset? OptionalTime(NpgsqlDataReader reader, int ordinal) =>
        PgRowReader.Over(reader).DateTimeOffsetOrNull(ordinal);

    private static Guid? OptionalId(NpgsqlDataReader reader, int ordinal) => PgRowReader.Over(reader).GuidOrNull(ordinal);

    private static PortableScheduleDeliveryLink Classify(PortableScheduleDeliveryEvidence row, PortableScheduleSource identity, short? pinOutcome)
    {
        if ((row.NominalAt is null && row.ManualRequestId is null) || row.RecordedAt >= row.AdmissionDeadline ||
            row.OccurrenceId != PortableScheduleSourceIdentity.OccurrenceId(identity, row.NominalAt, row.ManualRequestId) ||
            (row.Inbox is { } inbox && (inbox.AdmissionDeadline != row.AdmissionDeadline ||
                inbox.WorkState is null or < PortableScheduleInboxWorkState.Pending or > PortableScheduleInboxWorkState.Waiting)))
        {
            return PortableScheduleDeliveryLink.Inconsistent;
        }

        if (row.Rejection is { } rejection)
        {
            return ClassifyRejection(row, rejection, pinOutcome);
        }

        return row switch
        {
            { State: PortableScheduleDeliveryState.Pending, SettledWorkId: null, Pin: null, Inbox: null } =>
                PortableScheduleDeliveryLink.AwaitingAdmission,
            { State: PortableScheduleDeliveryState.Pending, Pin.WorkId: { } pinId, Inbox.WorkId: var admittedId }
                when pinOutcome == 1 && pinId == admittedId && row.SettledWorkId is null && row.Pin.RejectionCode is null =>
                PortableScheduleDeliveryLink.PinnedAdmission,
            { State: PortableScheduleDeliveryState.Pending, Pin.RejectionCode.Length: > 0, Inbox: null }
                when pinOutcome == 2 && row.SettledWorkId is null && row.Pin.WorkId is null &&
                    row.Pin.RejectionCode is nameof(PortableScheduleRejectionOutcome.Full) or nameof(PortableScheduleRejectionOutcome.DeadlineElapsed) =>
                PortableScheduleDeliveryLink.RejectionEvidenceUnavailable,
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

    private static PortableScheduleDeliveryLink ClassifyRejection(PortableScheduleDeliveryEvidence row,
        PortableScheduleRejectionEvidence rejection, short? pinOutcome)
    {
        if (!rejection.InputMatches || row.Inbox is not null || row.SettledWorkId is not null || row.ArchivedManualReceipt)
        {
            return PortableScheduleDeliveryLink.Inconsistent;
        }

        var settled = rejection.Outcome switch
        {
            PortableScheduleRejectionOutcome.Full => PortableScheduleDeliveryState.Rejected,
            PortableScheduleRejectionOutcome.DeadlineElapsed => PortableScheduleDeliveryState.ExpiredNeedsReview,
            _ => (PortableScheduleDeliveryState?)null,
        };
        return row switch
        {
            { State: PortableScheduleDeliveryState.Pending, Pin: { WorkId: null, RejectionCode: { } code } }
                when pinOutcome == 2 && settled is not null && code == rejection.Outcome.ToString() =>
                PortableScheduleDeliveryLink.PinnedRejection,
            { Pin: null } when row.State == settled && row.SettlementReason == rejection.Outcome.ToString() =>
                PortableScheduleDeliveryLink.SettledRejection,
            _ => PortableScheduleDeliveryLink.Inconsistent,
        };
    }

    private NpgsqlCommand CreateRead(PortableScheduleSource identity, string after, int take, NpgsqlTransaction? transaction)
    {
        string schema = identity.RuntimeNamespace;
        string sql = $"""
            WITH binding AS (
                SELECT 1 FROM {PgIdentifier.Quote(schema)}.runtime_namespace rt
                JOIN {PgIdentifier.Quote(schema)}.schedule_namespace sn ON sn.singleton AND sn.runtime_generation = rt.generation
                WHERE rt.singleton AND rt.schema_version = 4 AND rt.generation = $2
                    AND rt.namespace_name COLLATE pg_catalog."C" = $1 AND sn.scheduler_name COLLATE pg_catalog."C" = $1
                    AND rt.provider COLLATE pg_catalog."C" = 'postgresql' AND sn.provider COLLATE pg_catalog."C" = 'postgresql'
                LIMIT 2
            ), revision AS (
                SELECT pool, definition FROM {PgIdentifier.Quote(schema)}.schedule_revision
                WHERE (SELECT count(*) FROM binding) = 1 AND tenant COLLATE pg_catalog."C" = $3
                    AND schedule_id COLLATE pg_catalog."C" = $4 AND generation = $5 AND version = $6
                LIMIT 2
            ), known AS (
                SELECT count(*) = 1 AS found FROM revision
            ), page AS MATERIALIZED (
                SELECT * FROM (
                    SELECT o.occurrence_id, o.pool, o.manual_request_id, false AS archived, o.nominal_at, o.due_at,
                        o.recorded_at, o.admission_deadline, o.state, o.work_id, o.delivery_lease_until,
                        o.pool COLLATE pg_catalog."C" = rev.pool AS revision_pool_matches, o.reason, o.delivery
                    FROM {PgIdentifier.Quote(schema)}.occurrence o CROSS JOIN revision rev
                    WHERE (SELECT found FROM known) AND o.tenant COLLATE pg_catalog."C" = $3 AND o.schedule_id COLLATE pg_catalog."C" = $4
                        AND o.generation = $5 AND o.schedule_version = $6 AND o.occurrence_id COLLATE pg_catalog."C" > $7
                    UNION ALL
                    SELECT m.occurrence_id, rev.pool, m.manual_request_id, true, NULL, NULL,
                        m.recorded_at, m.admission_deadline, m.state, m.work_id, NULL, true, m.reason, NULL
                    FROM {PgIdentifier.Quote(schema)}.schedule_manual_receipt m CROSS JOIN revision rev
                    WHERE (SELECT found FROM known) AND m.tenant COLLATE pg_catalog."C" = $3 AND m.schedule_id COLLATE pg_catalog."C" = $4
                        AND m.generation = $5 AND m.schedule_version = $6 AND m.occurrence_id COLLATE pg_catalog."C" > $7
                ) AS candidates ORDER BY occurrence_id COLLATE pg_catalog."C" LIMIT $8
            )
            SELECT known.found, statement_timestamp(), q.occurrence_id, q.pool, q.manual_request_id, q.archived, q.nominal_at, q.due_at,
                q.recorded_at, q.admission_deadline, q.state, q.work_id, q.delivery_lease_until,
                p.recorded_at, p.work_id, p.rejection_code, r.work_id, r.last_admit_at, w.state, p.outcome, q.revision_pool_matches,
                q.reason, reject.outcome, COALESCE(
                    CASE WHEN jsonb_typeof(reject.portable_input) = 'array'
                        THEN jsonb_array_length(reject.portable_input) = 9 ELSE false END
                    AND reject.portable_input -> 0 = 'null'::jsonb
                    AND reject.portable_input -> 1 = rev.definition -> 'Handler' -> 'Id'
                    AND reject.portable_input -> 2 = rev.definition -> 'Handler' -> 'Version'
                    AND reject.portable_input -> 3 = rev.definition -> 'Class'
                    AND reject.portable_input -> 5 = to_jsonb(q.delivery = 1)
                    AND (reject.outcome <> 4 OR q.delivery = 1)
                    AND reject.portable_input -> 6 = 'null'::jsonb
                    AND reject.portable_input -> 7 = 'null'::jsonb
                    AND reject.portable_input -> 8 = rev.definition -> 'Payload'
                    AND q.delivery IN (0, 1) AND to_jsonb(q.delivery) = rev.definition -> 'Delivery', false),
                reject.portable_input ->> 4
            FROM known LEFT JOIN page q ON known.found
            LEFT JOIN revision rev ON known.found
            LEFT JOIN {PgIdentifier.Quote(schema)}.occurrence_receipt_pin p
                ON q.revision_pool_matches AND p.occurrence_id COLLATE pg_catalog."C" = q.occurrence_id AND p.pool COLLATE pg_catalog."C" = q.pool
                    AND p.tenant COLLATE pg_catalog."C" = $3
            LEFT JOIN {PgIdentifier.Quote(schema)}.receipt r ON q.revision_pool_matches AND r.request_id COLLATE pg_catalog."C" = q.occurrence_id AND r.pool COLLATE pg_catalog."C" = q.pool
                AND r.tenant COLLATE pg_catalog."C" = $3 AND r.source = 1
            LEFT JOIN {PgIdentifier.Quote(schema)}.work w ON w.work_id = r.work_id AND w.tenant COLLATE pg_catalog."C" = r.tenant
                AND w.pool COLLATE pg_catalog."C" = r.pool AND w.source = 1 AND w.request_id COLLATE pg_catalog."C" = r.request_id
                AND w.last_admit_at IS NOT DISTINCT FROM r.last_admit_at
            LEFT JOIN {PgIdentifier.Quote(schema)}.scheduled_admission_rejection reject
                ON q.revision_pool_matches AND reject.occurrence_id COLLATE pg_catalog."C" = q.occurrence_id
                    AND reject.pool COLLATE pg_catalog."C" = q.pool AND reject.tenant COLLATE pg_catalog."C" = $3
            ORDER BY q.occurrence_id COLLATE pg_catalog."C" LIMIT $8
            """;
        using var setup = ResourceAcquisition.Own(transaction is null ? this.source.CreateCommand(sql) : new NpgsqlCommand(sql, transaction.Connection, transaction));
        var command = setup.Value;
        PgParamBuilder.For(command.Parameters)
            .Text(schema)
            .Uuid(identity.RuntimeGeneration)
            .Text(identity.Tenant)
            .Text(identity.ScheduleId)
            .Uuid(identity.Generation)
            .BigInt(identity.Version)
            .Text(after)
            .Int(take);
        return setup.Transfer();
    }
}
