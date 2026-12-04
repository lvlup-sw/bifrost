using System.Globalization;

using Npgsql;
using NpgsqlTypes;

using Strategos.Durable.Workflow.Effects;

namespace Strategos.PrAssurance;

internal enum PublicationDisposition
{
    Published,
    Paused,
    Stale,
    MissingEvidence,
    Reconcile,
    Busy,
}

internal sealed class AssuranceControls
{
    private int admissions;
    private int publisher;

    internal bool AdmissionsPaused
    {
        get => Volatile.Read(ref this.admissions) != 0;
        set => Volatile.Write(ref this.admissions, value ? 1 : 0);
    }

    internal bool PublicationPaused
    {
        get => Volatile.Read(ref this.publisher) != 0;
        set => Volatile.Write(ref this.publisher, value ? 1 : 0);
    }
}

internal sealed class AdvisoryPublisher(
    AssuranceStateReader states,
    PrivateEvidence evidence,
    AdvisorySlots slots,
    WorkflowEffectJournal effects,
    GitHubAdvisories github,
    AssuranceControls controls)
{
    internal const string Grant = "assurance.publish";

    internal static WorkflowEffectProtection Protection(AssuranceAuthority authority, string repository) =>
        new(authority.Tenant, Destination(authority.Installation, authority.RequireRepository(repository, Grant)),
            TimeSpan.Zero, new GitHubPublicationEvidence());

    internal async Task<PublicationDisposition> PublishAsync(
        AssuranceAuthority authority, ReviewSnapshot review, CancellationToken cancellationToken = default)
    {
        var repository = authority.RequireRepository(review.Repository, Grant);
        if (authority.Tenant != review.Tenant || authority.Installation != review.Installation || repository != review.Repository)
        {
            throw new UnauthorizedAccessException("The publisher's trusted installation does not match the advisory scope.");
        }

        if (controls.PublicationPaused)
        {
            return PublicationDisposition.Paused;
        }

        var state = await states.ReadPublicationAsync(review, cancellationToken).ConfigureAwait(false);
        if (state is not { } saved || saved.State.Evidence is not { } artifact ||
            await effects.ReadPublicationAnchorAsync(saved.Run, cancellationToken).ConfigureAwait(false) is not { } anchor)
        {
            return PublicationDisposition.MissingEvidence;
        }

        var report = await evidence.ReadAsync(artifact, cancellationToken).ConfigureAwait(false);
        if (report.Snapshot != review)
        {
            return PublicationDisposition.Stale;
        }

        var slotKey = Slot(review);
        var fingerprint = AssuranceIdentity.Digest(review.Scope, review.Generation.ToString(CultureInfo.InvariantCulture),
            review.Head, review.Base, review.Policy, artifact.Sha256);
        var intent = new WorkflowEffectIntent(new(anchor.Outcome.Address.InvocationId, slotKey),
            Destination(review.Installation, review.Repository), fingerprint, TimeSpan.Zero);
        if (!await this.EligibleAsync(review, cancellationToken).ConfigureAwait(false))
        {
            if (await effects.ReadPublicationCaseAsync(anchor, intent.Key, cancellationToken).ConfigureAwait(false) is { } previous)
            {
                await this.ObservePriorAsync(review, previous, cancellationToken).ConfigureAwait(false);
            }

            return PublicationDisposition.Stale;
        }

        var lease = await slots.ClaimAsync(slotKey, cancellationToken).ConfigureAwait(false);
        if (lease is null)
        {
            return PublicationDisposition.Busy;
        }

        try
        {
            var existing = await github.FindAsync(review, slotKey, cancellationToken).ConfigureAwait(false);
            if (existing.Count > 1 || existing.Count == 0 && lease.CheckId is not null ||
                existing.Count == 1 && lease.CheckId is { } known && known != existing[0].Id)
            {
                return PublicationDisposition.Reconcile;
            }

            var check = existing.SingleOrDefault();
            if (await effects.ReadPublicationCaseAsync(anchor, intent.Key, cancellationToken).ConfigureAwait(false) is { } recorded)
            {
                if (check is null || !await this.ObserveCheckAsync(anchor, recorded, check, cancellationToken).ConfigureAwait(false) ||
                    !await slots.ObserveAsync(lease, check.Id, cancellationToken).ConfigureAwait(false))
                {
                    return PublicationDisposition.Reconcile;
                }

                return await this.EligibleAsync(review, cancellationToken).ConfigureAwait(false)
                    ? PublicationDisposition.Published : PublicationDisposition.Stale;
            }

            if (lease.Pending is not null &&
                !await this.SettlePredecessorSlotAsync(anchor, review, lease, check, cancellationToken).ConfigureAwait(false))
            {
                return PublicationDisposition.Reconcile;
            }

            if (check?.Fingerprint == fingerprint)
            {
                return PublicationDisposition.Reconcile;
            }

            if (controls.PublicationPaused)
            {
                return PublicationDisposition.Paused;
            }

            if (!await this.EligibleAsync(review, cancellationToken).ConfigureAwait(false))
            {
                return PublicationDisposition.Stale;
            }

            var grant = await effects.AuthorizePublicationAsync(anchor, intent, cancellationToken).ConfigureAwait(false);
            if (grant is { Disposition: WorkflowEffectDisposition.BlockedByPriorPublication, Case: { } prior } &&
                await this.ObservePriorAsync(review, prior, cancellationToken).ConfigureAwait(false) &&
                await this.EligibleAsync(review, cancellationToken).ConfigureAwait(false))
            {
                grant = await effects.AuthorizePublicationAsync(anchor, intent, cancellationToken).ConfigureAwait(false);
            }

            if (grant is not { Disposition: WorkflowEffectDisposition.SendAuthorized, Case: { } authorized } ||
                !await slots.BeginWriteAsync(lease, review, fingerprint, check?.Id, cancellationToken).ConfigureAwait(false))
            {
                return PublicationDisposition.Reconcile;
            }

            var returnedId = await github.WriteAsync(review, slotKey, fingerprint, report, check?.Id, cancellationToken).ConfigureAwait(false);
            if (!await slots.RecordWriteReceiptAsync(lease, returnedId, cancellationToken).ConfigureAwait(false))
            {
                return PublicationDisposition.Reconcile;
            }

            var published = await github.FindAsync(review, slotKey, cancellationToken).ConfigureAwait(false);
            if (published.Count != 1 || published[0].Id != returnedId || published[0].Fingerprint != fingerprint ||
                !await this.ObserveCheckAsync(anchor, authorized, published[0], cancellationToken).ConfigureAwait(false) ||
                !await slots.ObserveAsync(lease, published[0].Id, cancellationToken).ConfigureAwait(false))
            {
                return PublicationDisposition.Reconcile;
            }

            return await this.EligibleAsync(review, cancellationToken).ConfigureAwait(false)
                ? PublicationDisposition.Published : PublicationDisposition.Stale;
        }
        catch (Exception error) when (error is HttpRequestException or System.Text.Json.JsonException ||
            error is OperationCanceledException && !cancellationToken.IsCancellationRequested)
        {
            return PublicationDisposition.Reconcile;
        }
        finally
        {
            await slots.ReleaseAsync(lease).ConfigureAwait(false);
        }
    }

    private async Task<bool> SettlePredecessorSlotAsync(WorkflowPublicationAnchor current, ReviewSnapshot review,
        AdvisorySlots.SlotLease lease, ExistingCheck? check, CancellationToken cancellationToken)
    {
        if (check is null || check.Fingerprint != lease.Pending || lease.Generation is not { } generation ||
            generation >= review.Generation)
        {
            return false;
        }

        var original = await states.ReadPredecessorAsync(current.Run, generation, review.Head, cancellationToken).ConfigureAwait(false);
        if (original is null || await effects.ReadPublicationAnchorAsync(original, cancellationToken).ConfigureAwait(false) is not { } anchor)
        {
            return false;
        }

        var prior = await effects.ReadPublicationCaseAsync(anchor, new(anchor.Outcome.Address.InvocationId, lease.Key),
            cancellationToken).ConfigureAwait(false);
        return prior is not null && await this.ObserveCheckAsync(anchor, prior, check, cancellationToken).ConfigureAwait(false) &&
            await slots.ObserveAsync(lease, check.Id, cancellationToken).ConfigureAwait(false);
    }

    private async Task<bool> ObservePriorAsync(ReviewSnapshot current, WorkflowEffectCase prior, CancellationToken cancellationToken)
    {
        if (await effects.ReadPublicationAnchorAsync(prior.Address, prior.Id, cancellationToken).ConfigureAwait(false) is not { } anchor ||
            await states.ReadPinnedSnapshotAsync(anchor.Run, cancellationToken).ConfigureAwait(false) is not { } original ||
            original.Scope != current.Scope || original.Tenant != current.Tenant || original.Installation != current.Installation ||
            original.Repository != current.Repository || prior.Intent?.Key.ItemKey != Slot(original))
        {
            return false;
        }

        var matches = await github.FindAsync(original, Slot(original), cancellationToken).ConfigureAwait(false);
        return matches is [{ } check] && await this.ObserveCheckAsync(anchor, prior, check, cancellationToken).ConfigureAwait(false);
    }

    private async Task<bool> ObserveCheckAsync(WorkflowPublicationAnchor anchor, WorkflowEffectCase record, ExistingCheck check,
        CancellationToken cancellationToken)
    {
        if (record.Intent is not { } intent || check.Fingerprint != intent.PayloadDigest)
        {
            return false;
        }

        var receipt = FormattableString.Invariant($"{check.Id}:{intent.Key.ItemKey}:{check.Fingerprint}");
        if (record.Observation is WorkflowEffectObservation.Applied applied)
        {
            return applied.Receipt == receipt;
        }

        var committed = await effects.ObservePublicationAsync(anchor, record.Id, record.Revision,
            new WorkflowEffectObservation.Applied(receipt), cancellationToken).ConfigureAwait(false);
        return committed.Case?.Observation is WorkflowEffectObservation.Applied saved && saved.Receipt == receipt;
    }

    private static WorkflowEffectDestination Destination(long installation, string repository) =>
        new("github-check", FormattableString.Invariant($"{installation}:{repository}"), "pr-assurance-v1");

    private static string Slot(ReviewSnapshot review) => "bifrost-advisory." + AssuranceIdentity.Digest(review.Scope, review.Head);

    private sealed class GitHubPublicationEvidence : IWorkflowEffectEvidenceVerifier
    {
        public bool Accepts(WorkflowEffectCase effect, WorkflowEffectObservation observation) =>
            effect.Intent is { } intent && observation is WorkflowEffectObservation.Applied applied &&
            applied.Receipt.Split(':') is [var id, var slot, var fingerprint] &&
            long.TryParse(id, NumberStyles.None, CultureInfo.InvariantCulture, out long check) && check > 0 &&
            slot == intent.Key.ItemKey && fingerprint == intent.PayloadDigest;
    }

    private async Task<bool> EligibleAsync(ReviewSnapshot review, CancellationToken cancellationToken)
    {
        var current = await github.ReadVersionAsync(review, cancellationToken).ConfigureAwait(false);
        return current.Head == review.Head && current.Base == review.Base &&
            await states.IsCurrentAsync(review, cancellationToken).ConfigureAwait(false);
    }
}

internal sealed class AdvisorySlots(NpgsqlDataSource database)
{
    internal async Task MigrateAsync()
    {
        await using var command = database.CreateCommand(
            """
            CREATE SCHEMA IF NOT EXISTS assurance_private;
            CREATE TABLE IF NOT EXISTS assurance_private.advisory_slot (
                slot text COLLATE "C" PRIMARY KEY,
                owner uuid,
                until_at timestamptz,
                pending text,
                check_id bigint,
                reviewed_head text,
                reviewed_generation bigint
            );
            ALTER TABLE assurance_private.advisory_slot
                ADD COLUMN IF NOT EXISTS reviewed_head text,
                ADD COLUMN IF NOT EXISTS reviewed_generation bigint;
            """);
        await command.ExecuteNonQueryAsync().ConfigureAwait(false);
    }

    internal async Task<SlotLease?> ClaimAsync(string slot, CancellationToken cancellationToken)
    {
        var owner = Guid.NewGuid();
        await using var command = database.CreateCommand(
            """
            INSERT INTO assurance_private.advisory_slot(slot,owner,until_at)
            VALUES ($1,$2,statement_timestamp()+interval '1 minute')
            ON CONFLICT(slot) DO UPDATE SET owner = excluded.owner, until_at = excluded.until_at
                WHERE advisory_slot.owner IS NULL OR advisory_slot.until_at <= statement_timestamp()
            RETURNING pending, check_id, reviewed_generation
            """);
        command.Parameters.AddWithValue(slot);
        command.Parameters.AddWithValue(owner);
        await using var result = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await result.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return new(slot, owner, await result.IsDBNullAsync(0, cancellationToken).ConfigureAwait(false) ? null : result.GetString(0),
            await result.IsDBNullAsync(1, cancellationToken).ConfigureAwait(false) ? null : result.GetInt64(1),
            await result.IsDBNullAsync(2, cancellationToken).ConfigureAwait(false) ? null : result.GetInt64(2));
    }

    internal async Task<bool> BeginWriteAsync(
        SlotLease lease, ReviewSnapshot review, string pending, long? knownCheck, CancellationToken cancellationToken)
    {
        await using var command = database.CreateCommand(
            """
            UPDATE assurance_private.advisory_slot SET pending = $3, check_id = coalesce(check_id, $4),
                reviewed_head = $5, reviewed_generation = $6
            WHERE slot = $1 AND owner = $2 AND until_at > statement_timestamp() AND pending IS NULL
            """);
        Scope(command, lease);
        command.Parameters.AddWithValue(pending);
        command.Parameters.AddWithValue(NpgsqlDbType.Bigint, (object?)knownCheck ?? DBNull.Value);
        command.Parameters.AddWithValue(review.Head);
        command.Parameters.AddWithValue(review.Generation);
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 1;
    }

    internal async Task<bool> RecordWriteReceiptAsync(SlotLease lease, long checkId, CancellationToken cancellationToken)
    {
        await using var command = database.CreateCommand(
            """
            UPDATE assurance_private.advisory_slot SET check_id = $3
            WHERE slot = $1 AND owner = $2 AND until_at > statement_timestamp() AND pending IS NOT NULL
              AND (check_id IS NULL OR check_id = $3)
            """);
        Scope(command, lease);
        command.Parameters.AddWithValue(checkId);
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 1;
    }

    internal async Task<bool> ObserveAsync(SlotLease lease, long knownCheck, CancellationToken cancellationToken)
    {
        await using var command = database.CreateCommand(
            """
            UPDATE assurance_private.advisory_slot SET pending = NULL, check_id = $3
            WHERE slot = $1 AND owner = $2 AND until_at > statement_timestamp()
              AND (check_id IS NULL OR check_id = $3)
            """);
        Scope(command, lease);
        command.Parameters.AddWithValue(knownCheck);
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 1;
    }

    internal async Task ReleaseAsync(SlotLease lease)
    {
        await using var command = database.CreateCommand(
            "UPDATE assurance_private.advisory_slot SET owner = NULL, until_at = NULL WHERE slot = $1 AND owner = $2");
        Scope(command, lease);
        await command.ExecuteNonQueryAsync().ConfigureAwait(false);
    }

    private static void Scope(NpgsqlCommand command, SlotLease lease)
    {
        command.Parameters.AddWithValue(lease.Key);
        command.Parameters.AddWithValue(lease.Owner);
    }

    internal sealed record SlotLease(string Key, Guid Owner, string? Pending, long? CheckId, long? Generation);
}
