using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text.Json;

using Npgsql;

using Strategos.Durable.Workflow.Scheduling;
using Strategos.Services.Scheduling;

namespace Strategos.Quartz;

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

        if (transfer.Source.Tenant != transfer.Target.Scope.Tenant || !await authority.AuthorizesAsync(transfer, cancellationToken).ConfigureAwait(false))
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
            (tx, ct) => this.PrepareAsync(transfer, sourceKey, tx, ct),
            (tx, ct) => FenceCleanupAsync(transfer, sourceKey, tx, ct)), cancellationToken).ConfigureAwait(false);
    }

    private async Task<WorkflowScheduleState?> PrepareAsync(PortableScheduleTransfer transfer, string sourceKey,
        NpgsqlTransaction tx, CancellationToken ct)
    {
        var source = transfer.Source;
        string schema = source.RuntimeNamespace;
        await using var gate = new NpgsqlCommand($"""
            LOCK TABLE "{schema}".schedule_revision, "{schema}".schedule, "{schema}".occurrence,
                "{schema}".schedule_manual_receipt IN ACCESS EXCLUSIVE MODE;
            LOCK TABLE "{schema}".runtime_namespace, "{schema}".schedule_namespace,
                "{schema}".occurrence_receipt_pin, "{schema}".scheduled_admission_rejection, "{schema}".receipt,
                "{schema}".work IN SHARE ROW EXCLUSIVE MODE
            """, tx.Connection, tx);
        await gate.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        if (!await WritersAreRestrictedAsync(transfer, tx, ct).ConfigureAwait(false))
        {
            return null;
        }

        var snapshot = await this.snapshots.CaptureAsync(source, transfer.Settings, transfer.Target, 200, tx, ct).ConfigureAwait(false);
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
            SELECT EXISTS (SELECT 1 FROM "{schema}".occurrence WHERE tenant COLLATE pg_catalog."C" = $1
                AND schedule_id COLLATE pg_catalog."C" = $2 AND state IN (0, 4))
            """, tx.Connection, tx);
        outstanding.Parameters.AddWithValue(source.Tenant);
        outstanding.Parameters.AddWithValue(source.ScheduleId);
        if (await outstanding.ExecuteScalarAsync(ct).ConfigureAwait(false) is true ||
            !await this.ValidateRetainedDeliveriesAsync(source, tx, ct).ConfigureAwait(false) ||
            !await authority.CoversAsync(transfer, snapshot, tx, ct).ConfigureAwait(false))
        {
            return null;
        }

        await using var manual = new NpgsqlCommand($"""
            INSERT INTO strategos_schedule.portable_manual_receipt (service, tenant, schedule_key, request_id, original_id)
            SELECT $3, $1, $4, manual_request_id, occurrence_id FROM "{schema}".occurrence
            WHERE tenant COLLATE pg_catalog."C" = $1 AND schedule_id COLLATE pg_catalog."C" = $2 AND manual_request_id IS NOT NULL
            UNION
            SELECT $3, $1, $4, manual_request_id, occurrence_id FROM "{schema}".schedule_manual_receipt
            WHERE tenant COLLATE pg_catalog."C" = $1 AND schedule_id COLLATE pg_catalog."C" = $2
            """, tx.Connection, tx);
        manual.Parameters.AddWithValue(source.Tenant);
        manual.Parameters.AddWithValue(source.ScheduleId);
        manual.Parameters.AddWithValue(transfer.Target.Scope.Service);
        manual.Parameters.AddWithValue(transfer.Target.Scope.Key);
        await manual.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

        await using var retire = new NpgsqlCommand($"""
            UPDATE "{schema}".schedule SET lifecycle = 3, nominal_at = NULL, due_at = NULL, ordinal = NULL, late_range = NULL
            WHERE tenant COLLATE pg_catalog."C" = $1 AND schedule_id COLLATE pg_catalog."C" = $2 AND generation = $3 AND version = $4 AND wake_revision = $5
            """, tx.Connection, tx);
        retire.Parameters.AddWithValue(source.Tenant);
        retire.Parameters.AddWithValue(source.ScheduleId);
        retire.Parameters.AddWithValue(source.Generation);
        retire.Parameters.AddWithValue(source.Version);
        retire.Parameters.AddWithValue(transfer.WakeRevision);
        if (await retire.ExecuteNonQueryAsync(ct).ConfigureAwait(false) != 1)
        {
            return null;
        }

        await using var format = new NpgsqlCommand("""
            SELECT format('CHECK (tenant COLLATE pg_catalog."C" <> %L OR schedule_id COLLATE pg_catalog."C" <> %L) NOT VALID', $1::text, $2::text),
                format('OLD.tenant COLLATE pg_catalog."C" = %L AND OLD.schedule_id COLLATE pg_catalog."C" = %L', $1::text, $2::text)
            """, tx.Connection, tx);
        format.Parameters.AddWithValue(source.Tenant);
        format.Parameters.AddWithValue(source.ScheduleId);
        string check, originalScope;
        await using (var predicates = await format.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            await predicates.ReadAsync(ct).ConfigureAwait(false);
            check = predicates.GetString(0);
            originalScope = predicates.GetString(1);
        }

        var name = "transferred_" + sourceKey[..48];
        foreach (var table in new[] { "schedule", "schedule_revision", "occurrence", "schedule_manual_receipt" })
        {
            await using var fence = new NpgsqlCommand($"""
                ALTER TABLE "{schema}"."{table}" ADD CONSTRAINT "{name}" {check};
                CREATE TRIGGER "{name}" BEFORE UPDATE OR DELETE ON "{schema}"."{table}"
                    FOR EACH ROW WHEN ({originalScope}) EXECUTE FUNCTION strategos_schedule.retain_transferred_schedule();
                ALTER TABLE "{schema}"."{table}" ENABLE ALWAYS TRIGGER "{name}"
                """, tx.Connection, tx);
            await fence.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (!await FenceCleanupAsync(transfer, sourceKey, tx, ct).ConfigureAwait(false))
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

    private static async Task<bool> FenceCleanupAsync(PortableScheduleTransfer transfer, string sourceKey, NpgsqlTransaction tx, CancellationToken ct)
    {
        if (transfer.PreviousWriterRoles.IsEmpty)
        {
            return true;
        }

        string schema = transfer.Source.RuntimeNamespace;
        await using var gate = new NpgsqlCommand($"""LOCK TABLE "{schema}".occurrence IN ACCESS EXCLUSIVE MODE""", tx.Connection, tx);
        await gate.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        if (!await WritersAreRestrictedAsync(transfer, tx, ct).ConfigureAwait(false))
        {
            return false;
        }

        // Never activate dormant application policies or widen an existing row-security configuration.
        await using var shape = new NpgsqlCommand("""
            SELECT c.relrowsecurity, EXISTS (SELECT 1 FROM pg_catalog.pg_policy p WHERE p.polrelid = c.oid),
                format('tenant COLLATE pg_catalog."C" <> %L OR schedule_id COLLATE pg_catalog."C" <> %L', $2::text, $3::text),
                format('%L::text[]', $4::text[])
            FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = 'occurrence'
            """, tx.Connection, tx);
        shape.Parameters.AddWithValue(schema);
        shape.Parameters.AddWithValue(transfer.Source.Tenant);
        shape.Parameters.AddWithValue(transfer.Source.ScheduleId);
        shape.Parameters.AddWithValue(transfer.PreviousWriterRoles.ToArray());
        bool enabled;
        string unrelated, roles;
        await using (var reader = await shape.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            if (!await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                return false;
            }

            enabled = reader.GetBoolean(0);
            if (!enabled && reader.GetBoolean(1))
            {
                return false;
            }

            unrelated = reader.GetString(2);
            roles = reader.GetString(3);
        }

        if (!enabled)
        {
            await using var baseline = new NpgsqlCommand($"""
                CREATE POLICY strategos_original_visibility ON "{schema}".occurrence USING (true) WITH CHECK (true);
                ALTER TABLE "{schema}".occurrence ENABLE ROW LEVEL SECURITY
                """, tx.Connection, tx);
            await baseline.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        // The old trimmer's SELECT chooses rows globally before its bounded DELETE. Hide the
        // transferred scope from those writers, including their SET ROLE and inherited grants.
        await using var policy = new NpgsqlCommand($"""
            CREATE POLICY "cleanup_{sourceKey[..48]}" ON "{schema}".occurrence AS RESTRICTIVE FOR SELECT USING (
                {unrelated} OR NOT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_roles w WHERE w.rolname = ANY({roles})
                    AND (pg_catalog.pg_has_role(w.oid, CURRENT_USER, 'MEMBER') OR pg_catalog.pg_has_role(CURRENT_USER, w.oid, 'MEMBER'))))
            """, tx.Connection, tx);
        await policy.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return true;
    }

    private static async Task<bool> WritersAreRestrictedAsync(PortableScheduleTransfer transfer, NpgsqlTransaction tx, CancellationToken ct)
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
                      OR EXISTS (SELECT 1 FROM pg_namespace n WHERE n.nspname IN ($2, 'strategos_schedule', 'strategos_allocation')
                          AND (r.oid = n.nspowner OR has_schema_privilege(r.oid, n.oid, 'CREATE')))
                      OR EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                          WHERE c.relkind IN ('r','p') AND (
                              (n.nspname = $2 AND (r.oid = c.relowner OR has_table_privilege(r.oid, c.oid, 'TRUNCATE,TRIGGER')))
                              OR (n.nspname IN ('strategos_schedule','strategos_allocation') AND
                                  (r.oid = c.relowner OR has_table_privilege(r.oid, c.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER')
                                      OR has_any_column_privilege(r.oid, c.oid, 'INSERT,UPDATE'))))))
            """, tx.Connection, tx);
        command.Parameters.AddWithValue(transfer.PreviousWriterRoles.ToArray());
        command.Parameters.AddWithValue(transfer.Source.RuntimeNamespace);
        return await command.ExecuteScalarAsync(ct).ConfigureAwait(false) is true;
    }

    private async Task<bool> ValidateRetainedDeliveriesAsync(PortableScheduleSource source, NpgsqlTransaction tx, CancellationToken ct)
    {
        var deliveries = new PortableScheduleDeliveryReader(destination.Database);
        Guid priorGeneration = Guid.Empty;
        long priorVersion = 0;
        while (true)
        {
            var revisions = new List<PortableScheduleSource>();
            await using (var query = new NpgsqlCommand($"""
                SELECT generation, version FROM "{source.RuntimeNamespace}".schedule_revision
                WHERE tenant COLLATE pg_catalog."C" = $1 AND schedule_id COLLATE pg_catalog."C" = $2
                    AND (generation, version) > ($3, $4)
                ORDER BY generation, version LIMIT 100
                """, tx.Connection, tx))
            {
                query.Parameters.AddWithValue(source.Tenant);
                query.Parameters.AddWithValue(source.ScheduleId);
                query.Parameters.AddWithValue(priorGeneration);
                query.Parameters.AddWithValue(priorVersion);
                await using var rows = await query.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await rows.ReadAsync(ct).ConfigureAwait(false))
                {
                    revisions.Add(source with { Generation = rows.GetGuid(0), Version = rows.GetInt64(1) });
                }
            }

            foreach (var revision in revisions)
            {
                PortableScheduleDeliveryCursor? cursor = null;
                do
                {
                    var page = await deliveries.ReadAsync(revision, cursor, 200, tx, ct).ConfigureAwait(false);
                    if (!page.SourceKnown || page.Deliveries.Any(row => row.Link == PortableScheduleDeliveryLink.Inconsistent ||
                        row.Inbox?.WorkState is PortableScheduleInboxWorkState.Pending or PortableScheduleInboxWorkState.Running or
                            PortableScheduleInboxWorkState.RetryDue or PortableScheduleInboxWorkState.Waiting or PortableScheduleInboxWorkState.NeedsReview))
                    {
                        return false;
                    }

                    cursor = page.Next;
                }
                while (cursor is not null);
            }

            if (revisions.Count < 100)
            {
                return true;
            }

            priorGeneration = revisions[^1].Generation;
            priorVersion = revisions[^1].Version;
        }
    }

    private static string Digest(string[] parts) => Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(parts)));
}
