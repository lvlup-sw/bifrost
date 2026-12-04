using System.Security.Cryptography;
using System.Text.Json;

using Npgsql;

using Strategos.Durable.Workflow.Scheduling;
using Strategos.Services.Scheduling;

namespace Strategos.Quartz;

/// <summary>Identifies a reviewed transfer from the precise legacy wake to a compiled target.</summary>
public sealed record PortableScheduleTransfer(Guid Decision, PortableScheduleSource Source, Guid WakeRevision,
    PortableScheduleSourceSettings Settings, WorkflowSchedule Target, string EvidenceId);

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
        if (transfer.Source.Tenant != transfer.Target.Scope.Tenant || !await authority.AuthorizesAsync(transfer, cancellationToken).ConfigureAwait(false))
        {
            return ScheduleRegistrationOutcome.Conflict;
        }

        var source = transfer.Source;
        string sourceKey = Digest(new[] { source.RuntimeNamespace, source.RuntimeGeneration.ToString("N"), source.Tenant, source.ScheduleId });
        string request = Digest([sourceKey, source.Generation.ToString("N"), source.Version.ToString(System.Globalization.CultureInfo.InvariantCulture),
            transfer.WakeRevision.ToString("N"), transfer.EvidenceId, ScheduleOccurrenceCalculator.RegistrationFingerprint(transfer.Target),
            transfer.Settings.MinimumCadence.ToString("c"), transfer.Settings.LateThreshold.ToString("c"), transfer.Settings.DefaultAdmissionWindow.ToString("c")]);
        return await destination.ImportAsync(transfer.Target, new(sourceKey, transfer.Decision, request,
            (tx, ct) => this.PrepareAsync(transfer, sourceKey, tx, ct)), cancellationToken).ConfigureAwait(false);
    }

    private async Task<WorkflowScheduleState?> PrepareAsync(PortableScheduleTransfer transfer, string sourceKey,
        NpgsqlTransaction tx, CancellationToken ct)
    {
        var source = transfer.Source;
        string schema = source.RuntimeNamespace;
        await using var gate = new NpgsqlCommand($"""
            LOCK TABLE "{schema}".runtime_namespace, "{schema}".schedule_namespace, "{schema}".schedule_revision,
                "{schema}".schedule, "{schema}".occurrence, "{schema}".schedule_manual_receipt,
                "{schema}".occurrence_receipt_pin, "{schema}".scheduled_admission_rejection, "{schema}".receipt,
                "{schema}".work IN SHARE ROW EXCLUSIVE MODE
            """, tx.Connection, tx);
        await gate.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        var snapshot = await this.snapshots.CaptureAsync(source, transfer.Settings, transfer.Target, 200, tx, ct).ConfigureAwait(false);
        var timing = snapshot.Timing;
        if (snapshot.Coverage != PortableScheduleSnapshotCoverage.RetainedCurrentRevision || timing.Source is not { } observed ||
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

        // NOT VALID preserves the retired rows for lookup while PostgreSQL enforces the fence on new writes, including legacy binaries.
        await using var format = new NpgsqlCommand("""
            SELECT format('CHECK (tenant COLLATE pg_catalog."C" <> %L OR schedule_id COLLATE pg_catalog."C" <> %L) NOT VALID', $1::text, $2::text)
            """, tx.Connection, tx);
        format.Parameters.AddWithValue(source.Tenant);
        format.Parameters.AddWithValue(source.ScheduleId);
        var check = (string)(await format.ExecuteScalarAsync(ct).ConfigureAwait(false))!;
        var name = "transferred_" + sourceKey[..48];
        foreach (var table in new[] { "schedule", "schedule_revision", "occurrence", "schedule_manual_receipt" })
        {
            await using var fence = new NpgsqlCommand($"""ALTER TABLE "{schema}"."{table}" ADD CONSTRAINT "{name}" {check}""", tx.Connection, tx);
            await fence.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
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

    private static string Digest(string[] parts) => Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(parts)));
}
