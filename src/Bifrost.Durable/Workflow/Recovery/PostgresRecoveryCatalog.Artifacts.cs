using System.Security.Cryptography;
using System.Text.Json;
using Npgsql;

namespace Strategos.Durable.Workflow.Recovery;

/// <summary>An independent artifact registration that a workload can reference after the catalog commits it.</summary>
/// <param name="Id">The stable receipt identifier for this workload, scope, and immutable version.</param>
/// <param name="Reference">The verified version, plaintext length, digest, and exact decryption key.</param>
/// <param name="RetainUntil">The committed minimum retention horizon.</param>
/// <param name="RegisteredAt">The catalog's time when it committed the receipt.</param>
public sealed record RecoveryArtifactRegistration(string Id, RecoveryReference Reference, DateTimeOffset RetainUntil, DateTimeOffset RegisteredAt);

/// <summary>The committed registration or the reason the artifact cannot be referenced safely.</summary>
public sealed record RecoveryArtifactRegistrationResult(RecoveryArtifactRegistration? Registration, RecoveryVerificationFailure? Failure);

/// <summary>Registers exact independently recoverable artifact versions.</summary>
public sealed partial class PostgresRecoveryCatalog
{
    /// <summary>Verifies and commits an immutable artifact reference before a workload can publish it.</summary>
    /// <param name="workload">The protected database system. It must differ from the catalog's system.</param>
    /// <param name="reference">The independently retained version and key to verify.</param>
    /// <param name="retainUntil">The verified minimum of the immutable version and key retention horizons.</param>
    /// <param name="cancellationToken">Cancels verification or registration.</param>
    /// <returns>The committed receipt or a scoped failure.</returns>
    public async Task<RecoveryArtifactRegistrationResult> RegisterArtifactAsync(RecoveryPosition workload, RecoveryReference reference,
        DateTimeOffset retainUntil, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workload);
        ArgumentNullException.ThrowIfNull(reference);
        var horizon = NormalizeCatalogTime(retainUntil);
        var verification = await this.verifier.VerifyReferenceAsync(reference, horizon, cancellationToken).ConfigureAwait(false);
        if (verification.Failure is { } failure)
        {
            return new(null, failure);
        }

        await using var connection = await this.catalog.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        if (await ReadCatalogSystemAsync(connection, cancellationToken).ConfigureAwait(false) == workload.SystemIdentifier)
        {
            return new(null, new("catalog-shares-workload-system", reference.Scope, reference.Kind));
        }

        var payload = JsonSerializer.SerializeToUtf8Bytes(reference);
        var id = ArtifactRegistrationId(workload, reference);
        await using (var command = new NpgsqlCommand("""
            WITH clock AS MATERIALIZED (SELECT clock_timestamp() AS now)
            INSERT INTO strategos_recovery.artifact_registration (id, reference, retain_until, registered_at)
            SELECT $1, $2, $3, clock.now FROM clock WHERE $3 > clock.now
            ON CONFLICT DO NOTHING
            RETURNING registered_at
            """, connection))
        {
            command.Parameters.AddWithValue(id);
            command.Parameters.AddWithValue(payload);
            command.Parameters.AddWithValue(horizon);
            if (await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is DateTime registeredAt)
            {
                return new(new(id, reference, horizon, registeredAt), null);
            }
        }

        await using var existing = new NpgsqlCommand("""
            SELECT reference, retain_until, registered_at FROM strategos_recovery.artifact_registration
            WHERE id = $1 AND retain_until > clock_timestamp()
            """, connection);
        existing.Parameters.AddWithValue(id);
        await using var row = await existing.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await row.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return new(null, new("artifact-retention-expired", reference.Scope, reference.Kind));
        }

        var savedReference = await row.GetFieldValueAsync<byte[]>(0, cancellationToken).ConfigureAwait(false);
        if (!payload.AsSpan().SequenceEqual(savedReference))
        {
            return new(null, new("artifact-registration-conflict", reference.Scope, reference.Kind));
        }

        DateTimeOffset retainedUntil = row.GetDateTime(1);
        if (retainedUntil < horizon || verification.RetainedThrough is not { } verifiedUntil || retainedUntil > verifiedUntil)
        {
            return new(null, new("artifact-retention-insufficient", reference.Scope, reference.Kind));
        }

        return new(new(id, reference, retainedUntil, row.GetDateTime(2)), null);
    }

    internal async Task<bool> MatchesSnapshotRegistrationAsync(RecoveryPosition workload, RecoveryArtifactRegistration expected,
        CancellationToken ct)
    {
        if (expected.Id != ArtifactRegistrationId(workload, expected.Reference))
        {
            return false;
        }

        await using var connection = await this.catalog.OpenConnectionAsync(ct).ConfigureAwait(false);
        if (await ReadCatalogSystemAsync(connection, ct).ConfigureAwait(false) == workload.SystemIdentifier)
        {
            return false;
        }

        await using var command = new NpgsqlCommand("""
            SELECT reference, retain_until, registered_at FROM strategos_recovery.artifact_registration
            WHERE id = $1 AND retain_until > clock_timestamp()
            """, connection);
        command.Parameters.AddWithValue(expected.Id);
        await using var row = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await row.ReadAsync(ct).ConfigureAwait(false))
        {
            return false;
        }

        var payload = await row.GetFieldValueAsync<byte[]>(0, ct).ConfigureAwait(false);
        return payload.AsSpan().SequenceEqual(JsonSerializer.SerializeToUtf8Bytes(expected.Reference))
            && row.GetDateTime(1) == expected.RetainUntil.UtcDateTime && row.GetDateTime(2) == expected.RegisteredAt.UtcDateTime;
    }

    internal async Task<bool> VerifySavedArtifactAsync(RecoveryPosition workload, RecoveryArtifactRegistration registration,
        bool recentlyVerified, CancellationToken ct)
    {
        if (!await this.MatchesSnapshotRegistrationAsync(workload, registration, ct).ConfigureAwait(false))
        {
            return false;
        }

        if (recentlyVerified)
        {
            return true;
        }

        var verified = await this.verifier.VerifyReferenceAsync(registration.Reference, registration.RetainUntil, ct).ConfigureAwait(false);
        return verified.Failure is null
            && await this.MatchesSnapshotRegistrationAsync(workload, registration, ct).ConfigureAwait(false);
    }

    private static string ArtifactRegistrationId(RecoveryPosition workload, RecoveryReference reference)
    {
        var identity = JsonSerializer.SerializeToUtf8Bytes(new
        {
            workload.SystemIdentifier,
            reference.Scope,
            reference.Kind,
            reference.Location,
            reference.Version,
        });
        return Convert.ToHexStringLower(SHA256.HashData(identity));
    }
}
