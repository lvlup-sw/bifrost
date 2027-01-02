using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Services.Scheduling;

namespace Bifrost.Quartz;

/// <summary>Identifies a reviewed transfer from the precise legacy wake to a compiled target.</summary>
public sealed record PortableScheduleTransfer(Guid Decision, PortableScheduleSource Source, Guid WakeRevision,
    PortableScheduleSourceSettings Settings, WorkflowSchedule Target, string EvidenceId, ImmutableArray<string> PreviousWriterRoles);

/// <summary>Verifies independent ingress, destination, effect, and historical coverage for the exact proposed transfer.</summary>
public interface IPortableScheduleTransferAuthority
{
    /// <summary>Checks the immutable reviewed mapping and the scope of the decision before the writer locks are taken.</summary>
    ValueTask<bool> AuthorizesAsync(PortableScheduleTransfer transfer, CancellationToken cancellationToken);

    /// <summary>Verifies the pinned evidence through the supplied transaction. It must cover prior revisions, compacted rows,
    /// manual replay keys, delayed ingress, external effects, and every late-window selection. Return false for unknown scope.</summary>
    ValueTask<bool> CoversAsync(PortableScheduleTransfer transfer, PortableScheduleHandoverSnapshot snapshot,
        NpgsqlTransaction transaction, CancellationToken cancellationToken);
}

/// <summary>Moves one co-located PostgreSQL calendar to the compiled journal with a single atomic writer handover.</summary>
public sealed class PortableScheduleHandoverInstaller(PostgresWorkflowScheduleJournal destination,
    IPortableScheduleTransferAuthority authority)
{
    private readonly PortableScheduleHandoverSnapshotReader snapshots = new(destination.Database);

    /// <summary>Revalidates the source under writer locks and commits the old writer fence, decision receipt and native cursor together.</summary>
    public async Task<ScheduleRegistrationOutcome> ApplyAsync(PortableScheduleTransfer transfer, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transfer);
        PortableScheduleSourceIdentity.Validate(transfer.Source);
        ArgumentOutOfRangeException.ThrowIfEqual(transfer.Decision, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(transfer.WakeRevision, Guid.Empty);
        ArgumentException.ThrowIfNullOrWhiteSpace(transfer.EvidenceId);
        if (transfer.PreviousWriterRoles.IsDefault || transfer.PreviousWriterRoles.Any(string.IsNullOrWhiteSpace) ||
            transfer.PreviousWriterRoles.Distinct(StringComparer.Ordinal).Count() != transfer.PreviousWriterRoles.Length)
        {
            throw new ArgumentException("Supply the independently inventoried set of original writer roles.", nameof(transfer));
        }

        if (transfer.Source.Tenant != transfer.Target.Scope.Tenant || !await authority.AuthorizesAsync(transfer, cancellationToken))
        {
            return ScheduleRegistrationOutcome.Conflict;
        }

        var source = transfer.Source;
        string sourceKey = Digest(new[] { source.RuntimeNamespace, source.RuntimeGeneration.ToString("N"), source.Tenant, source.ScheduleId });
        string request = Digest([sourceKey, source.Generation.ToString("N"), source.Version.ToString(System.Globalization.CultureInfo.InvariantCulture),
            Digest(transfer.PreviousWriterRoles.Order(StringComparer.Ordinal).ToArray()),
            transfer.WakeRevision.ToString("N"), transfer.EvidenceId, ScheduleOccurrenceCalculator.RegistrationFingerprint(transfer.Target),
            transfer.Settings.MinimumCadence.ToString("c"), transfer.Settings.LateThreshold.ToString("c"), transfer.Settings.DefaultAdmissionWindow.ToString("c")]);
        return await destination.ImportAsync(transfer.Target, new(sourceKey, transfer.Decision, request,
            (tx, cancellationToken) => this.PrepareAsync(transfer, sourceKey, tx, cancellationToken),
            (tx, cancellationToken) => FenceCleanupAsync(transfer, sourceKey, tx, cancellationToken)), cancellationToken);
    }

    private async Task<WorkflowScheduleState?> PrepareAsync(PortableScheduleTransfer transfer, string sourceKey,
        NpgsqlTransaction tx, CancellationToken cancellationToken)
    {
        var source = transfer.Source;
        string schema = source.RuntimeNamespace;
        await using var gate = new NpgsqlCommand($"""
            LOCK TABLE {PgIdentifier.Quote(schema)}.schedule_revision, {PgIdentifier.Quote(schema)}.schedule, {PgIdentifier.Quote(schema)}.occurrence,
                {PgIdentifier.Quote(schema)}.schedule_manual_receipt IN ACCESS EXCLUSIVE MODE;
            LOCK TABLE {PgIdentifier.Quote(schema)}.runtime_namespace, {PgIdentifier.Quote(schema)}.schedule_namespace,
                {PgIdentifier.Quote(schema)}.occurrence_receipt_pin, {PgIdentifier.Quote(schema)}.scheduled_admission_rejection, {PgIdentifier.Quote(schema)}.receipt,
                {PgIdentifier.Quote(schema)}.work IN SHARE ROW EXCLUSIVE MODE
            """, tx.Connection, tx);
        await gate.ExecuteNonQueryAsync(cancellationToken);
        using (var roles = PooledUnnestColumn<string>.CopyFrom(transfer.PreviousWriterRoles.AsSpan()))
        {
            if (!await WritersAreRestrictedAsync(schema, roles, tx, cancellationToken))
            {
                return null;
            }
        }

        var snapshot = await this.snapshots.CaptureAsync(source, transfer.Settings, transfer.Target, 200, tx, cancellationToken);
        var timing = snapshot.Timing;
        if (snapshot.Coverage == PortableScheduleSnapshotCoverage.Unknown || timing.Source is not { } observed ||
            observed.WakeRevision != transfer.WakeRevision ||
            snapshot.Deliveries!.Deliveries.Any(row => row.Link == PortableScheduleDeliveryLink.Inconsistent) ||
            timing.Compatibility is not (PortableScheduleCompatibility.EquivalentTiming or PortableScheduleCompatibility.NoSourceWake) ||
            observed.LateRange is not null && timing.LateRangeEvidence is null)
        {
            return null;
        }

        await using var outstanding = new NpgsqlCommand($"""
            SELECT EXISTS (SELECT 1 FROM {PgIdentifier.Quote(schema)}.occurrence WHERE tenant COLLATE pg_catalog."C" = $1
                AND schedule_id COLLATE pg_catalog."C" = $2 AND state IN (0, 4))
            """, tx.Connection, tx);
        PgParamBuilder.For(outstanding.Parameters)
            .Text(source.Tenant)
            .Text(source.ScheduleId);
        if (await outstanding.ExecuteScalarAsync(cancellationToken) is true ||
            !await this.ValidateRetainedDeliveriesAsync(source, tx, cancellationToken) ||
            !await authority.CoversAsync(transfer, snapshot, tx, cancellationToken))
        {
            return null;
        }

        await using var manual = new NpgsqlCommand($"""
            INSERT INTO bifrost_schedule.portable_manual_receipt (service, tenant, schedule_key, request_id, original_id)
            SELECT $3, $1, $4, manual_request_id, occurrence_id FROM {PgIdentifier.Quote(schema)}.occurrence
            WHERE tenant COLLATE pg_catalog."C" = $1 AND schedule_id COLLATE pg_catalog."C" = $2 AND manual_request_id IS NOT NULL
            UNION
            SELECT $3, $1, $4, manual_request_id, occurrence_id FROM {PgIdentifier.Quote(schema)}.schedule_manual_receipt
            WHERE tenant COLLATE pg_catalog."C" = $1 AND schedule_id COLLATE pg_catalog."C" = $2
            """, tx.Connection, tx);
        PgParamBuilder.For(manual.Parameters)
            .Text(source.Tenant)
            .Text(source.ScheduleId)
            .Text(transfer.Target.Scope.Service)
            .Text(transfer.Target.Scope.Key);
        await manual.ExecuteNonQueryAsync(cancellationToken);

        await using var retire = new NpgsqlCommand($"""
            UPDATE {PgIdentifier.Quote(schema)}.schedule SET lifecycle = 3, nominal_at = NULL, due_at = NULL, ordinal = NULL, late_range = NULL
            WHERE tenant COLLATE pg_catalog."C" = $1 AND schedule_id COLLATE pg_catalog."C" = $2 AND generation = $3 AND version = $4 AND wake_revision = $5
            """, tx.Connection, tx);
        PgParamBuilder.For(retire.Parameters)
            .Text(source.Tenant)
            .Text(source.ScheduleId)
            .Uuid(source.Generation)
            .BigInt(source.Version)
            .Uuid(transfer.WakeRevision);
        if (await retire.ExecuteNonQueryAsync(cancellationToken) != 1)
        {
            return null;
        }

        await FenceSourceTablesAsync(source, sourceKey, tx, cancellationToken);

        if (!await FenceCleanupAsync(transfer, sourceKey, tx, cancellationToken))
        {
            return null;
        }

        return new(transfer.Target, observed.Cursor?.DueAt, timing.LateRangeEvidence?.ProposedWindow)
        {
            Lifecycle = observed.Lifecycle switch
            {
                PortableScheduleLifecycle.Paused => ScheduleLifecycle.Paused,
                PortableScheduleLifecycle.Removed => ScheduleLifecycle.Removed,
                _ => ScheduleLifecycle.Active,
            },
        };
    }

    /// <summary>
    /// PostgreSQL utility statements cannot bind parameters. Format complete statements on the server,
    /// with identifier and literal placeholders kept separate from the transfer data.
    /// </summary>
    private static async Task FenceSourceTablesAsync(
        PortableScheduleSource source, string sourceKey, NpgsqlTransaction tx, CancellationToken cancellationToken)
    {
        await using var format = new NpgsqlCommand("""
            SELECT pg_catalog.format($fence$
                ALTER TABLE %1$I.%2$I ADD CONSTRAINT %3$I
                    CHECK (tenant COLLATE pg_catalog."C" <> %4$L OR schedule_id COLLATE pg_catalog."C" <> %5$L) NOT VALID;
                CREATE TRIGGER %3$I BEFORE UPDATE OR DELETE ON %1$I.%2$I
                    FOR EACH ROW WHEN (OLD.tenant COLLATE pg_catalog."C" = %4$L AND OLD.schedule_id COLLATE pg_catalog."C" = %5$L)
                    EXECUTE FUNCTION bifrost_schedule.retain_transferred_schedule();
                ALTER TABLE %1$I.%2$I ENABLE ALWAYS TRIGGER %3$I
                $fence$, $1::text, tables.name, $2::text, $3::text, $4::text)
            FROM unnest($5::text[]) WITH ORDINALITY AS tables(name, position)
            ORDER BY tables.position
            """, tx.Connection, tx);
        using var tables = PooledUnnestColumn<string>.Rent(4);
        tables[0] = "schedule";
        tables[1] = "schedule_revision";
        tables[2] = "occurrence";
        tables[3] = "schedule_manual_receipt";
        PgParamBuilder.For(format.Parameters)
            .Text(source.RuntimeNamespace)
            .Text("transferred_" + sourceKey[..48])
            .Text(source.Tenant)
            .Text(source.ScheduleId)
            .Array(NpgsqlDbType.Text, tables);
        var statements = new List<string>(tables.Count);
        await using (var reader = await format.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                statements.Add(reader.GetString(0));
            }
        }

        foreach (var statement in statements)
        {
            await using var fence = new NpgsqlCommand(statement, tx.Connection, tx);
            await fence.ExecuteNonQueryAsync(cancellationToken);
        }
    }

    // Scope legacy writer cleanup to unrelated calendars while preserving existing application policies.
    private static async Task<bool> FenceCleanupAsync(PortableScheduleTransfer transfer, string sourceKey, NpgsqlTransaction tx, CancellationToken cancellationToken)
    {
        if (transfer.PreviousWriterRoles.IsEmpty)
        {
            return true;
        }

        string schema = transfer.Source.RuntimeNamespace;
        await using var gate = new NpgsqlCommand($"""LOCK TABLE {PgIdentifier.Quote(schema)}.occurrence IN ACCESS EXCLUSIVE MODE""", tx.Connection, tx);
        await gate.ExecuteNonQueryAsync(cancellationToken);
        using var roles = PooledUnnestColumn<string>.CopyFrom(transfer.PreviousWriterRoles.AsSpan());
        if (!await WritersAreRestrictedAsync(schema, roles, tx, cancellationToken))
        {
            return false;
        }

        await using var shape = new NpgsqlCommand("""
            SELECT c.relrowsecurity, EXISTS (SELECT 1 FROM pg_catalog.pg_policy p WHERE p.polrelid = c.oid),
                pg_catalog.format($policy$
                    CREATE POLICY %1$I ON %2$I.occurrence AS RESTRICTIVE FOR SELECT USING (
                        tenant COLLATE pg_catalog."C" <> %3$L OR schedule_id COLLATE pg_catalog."C" <> %4$L OR NOT EXISTS (
                            SELECT 1 FROM pg_catalog.pg_roles w WHERE w.rolname = ANY(%5$L::text[])
                            AND (pg_catalog.pg_has_role(w.oid, CURRENT_USER, 'MEMBER') OR pg_catalog.pg_has_role(CURRENT_USER, w.oid, 'MEMBER'))))
                    $policy$, $5::text, $1::text, $2::text, $3::text, $4::text[])
            FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = 'occurrence'
            """, tx.Connection, tx);
        PgParamBuilder.For(shape.Parameters)
            .Text(schema)
            .Text(transfer.Source.Tenant)
            .Text(transfer.Source.ScheduleId)
            .Array(NpgsqlDbType.Text, roles)
            .Text("cleanup_" + sourceKey[..48]);
        bool enabled;
        string policySql;
        await using (var reader = await shape.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken))
            {
                return false;
            }

            enabled = reader.GetBoolean(0);
            if (!enabled && reader.GetBoolean(1))
            {
                return false;
            }

            policySql = reader.GetString(2);
        }

        if (!enabled)
        {
            await using var baseline = new NpgsqlCommand($"""
                CREATE POLICY bifrost_original_visibility ON {PgIdentifier.Quote(schema)}.occurrence USING (true) WITH CHECK (true);
                ALTER TABLE {PgIdentifier.Quote(schema)}.occurrence ENABLE ROW LEVEL SECURITY
                """, tx.Connection, tx);
            await baseline.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var policy = new NpgsqlCommand(policySql, tx.Connection, tx);
        await policy.ExecuteNonQueryAsync(cancellationToken);
        return true;
    }

    private static async Task<bool> WritersAreRestrictedAsync(
        string schema, PooledUnnestColumn<string> roles, NpgsqlTransaction tx, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            WITH declared AS (SELECT unnest($1::text[]) AS name),
            reachable AS (
                SELECT DISTINCT effective.* FROM declared d JOIN pg_roles login ON login.rolname = d.name
                JOIN pg_roles effective ON pg_has_role(login.oid, effective.oid, 'MEMBER')
            )
            SELECT NOT EXISTS (SELECT 1 FROM declared d LEFT JOIN pg_roles r ON r.rolname = d.name WHERE r.oid IS NULL)
                AND NOT EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = $2 AND c.relkind IN ('r','p') AND pg_catalog.row_security_active(c.oid))
                AND NOT EXISTS (SELECT 1 FROM pg_class table_def JOIN pg_namespace ns ON ns.oid = table_def.relnamespace
                    JOIN pg_attribute a ON a.attrelid = table_def.oid
                    WHERE ns.nspname = $2 AND table_def.relname IN ('schedule','schedule_revision','occurrence','schedule_manual_receipt')
                        AND a.attname IN ('tenant','schedule_id') AND a.attcollation <> 'pg_catalog."C"'::regcollation)
                AND NOT EXISTS (
                    SELECT 1 FROM reachable r WHERE r.rolsuper OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls
                      OR r.rolname IN ('pg_execute_server_program', 'pg_read_server_files', 'pg_write_server_files')
                      OR r.oid = (SELECT datdba FROM pg_database WHERE datname = current_database())
                      OR EXISTS (SELECT 1 FROM pg_namespace n WHERE n.nspname IN ($2, 'bifrost_schedule', 'bifrost_allocation')
                          AND (r.oid = n.nspowner OR has_schema_privilege(r.oid, n.oid, 'CREATE')))
                      OR EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                          WHERE c.relkind IN ('r','p') AND (
                              (n.nspname = $2 AND (r.oid = c.relowner OR has_table_privilege(r.oid, c.oid, 'TRUNCATE,TRIGGER')))
                              OR (n.nspname IN ('bifrost_schedule','bifrost_allocation') AND
                                  (r.oid = c.relowner OR has_table_privilege(r.oid, c.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER')
                                      OR has_any_column_privilege(r.oid, c.oid, 'INSERT,UPDATE'))))))
            """, tx.Connection, tx);
        PgParamBuilder.For(command.Parameters)
            .Array(NpgsqlDbType.Text, roles)
            .Text(schema);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    private async Task<bool> ValidateRetainedDeliveriesAsync(PortableScheduleSource source, NpgsqlTransaction tx, CancellationToken cancellationToken)
    {
        var deliveries = new PortableScheduleDeliveryReader(destination.Database);
        Guid priorGeneration = Guid.Empty;
        long priorVersion = 0;
        while (true)
        {
            var revisions = new List<PortableScheduleSource>();
            await using (var query = new NpgsqlCommand($"""
                SELECT generation, version FROM {PgIdentifier.Quote(source.RuntimeNamespace)}.schedule_revision
                WHERE tenant COLLATE pg_catalog."C" = $1 AND schedule_id COLLATE pg_catalog."C" = $2
                    AND (generation, version) > ($3, $4)
                ORDER BY generation, version LIMIT 100
                """, tx.Connection, tx))
            {
                PgParamBuilder.For(query.Parameters)
                    .Text(source.Tenant)
                    .Text(source.ScheduleId)
                    .Uuid(priorGeneration)
                    .BigInt(priorVersion);
                await using var rows = await query.ExecuteReaderAsync(cancellationToken);
                await ReadRevisionsAsync(source, cancellationToken, revisions, rows);
            }

            foreach (var revision in revisions)
            {
                if (!await ValidateRevisionAsync(deliveries, revision, tx, cancellationToken))
                {
                    return false;
                }
            }

            if (revisions.Count < 100)
            {
                return true;
            }

            priorGeneration = revisions[^1].Generation;
            priorVersion = revisions[^1].Version;
        }

        static async ValueTask<bool> ValidateRevisionAsync(
            PortableScheduleDeliveryReader deliveries,
            PortableScheduleSource revision,
            NpgsqlTransaction tx,
            CancellationToken cancellationToken)
        {
            PortableScheduleDeliveryCursor? cursor = null;
            do
            {
                var page = await deliveries.ReadAsync(revision, cursor, 200, tx, cancellationToken);
                if (!page.SourceKnown || page.Deliveries.Any(static row => row.Link == PortableScheduleDeliveryLink.Inconsistent ||
                    row.Inbox?.WorkState is PortableScheduleInboxWorkState.Pending or PortableScheduleInboxWorkState.Running or
                        PortableScheduleInboxWorkState.RetryDue or PortableScheduleInboxWorkState.Waiting or PortableScheduleInboxWorkState.NeedsReview))
                {
                    return false;
                }

                cursor = page.Next;
            }
            while (cursor is not null);

            return true;
        }

        static async ValueTask ReadRevisionsAsync(
            PortableScheduleSource source,
            CancellationToken cancellationToken,
            List<PortableScheduleSource> revisions,
            NpgsqlDataReader rows)
        {
            while (await rows.ReadAsync(cancellationToken))
            {
                var row = PgRowReader.Over(rows);
                revisions.Add(source with { Generation = row.Guid(0), Version = row.Int64(1) });
            }
        }
    }

    private static string Digest(string[] parts)
    {
        using var writer = Bifrost.Buffers.PooledJsonWriterScope.RentDefaultEscaping();
        JsonSerializer.Serialize(writer.Writer, parts);
        return Bifrost.Buffers.Utf8Sha256.HexLower(writer.WrittenSpan);
    }
}
