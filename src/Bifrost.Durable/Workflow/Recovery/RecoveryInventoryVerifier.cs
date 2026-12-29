using System.Buffers;
using System.Collections.Immutable;
using System.Security.Cryptography;
using Bifrost.Buffers;

namespace Bifrost.Durable.Workflow.Recovery;

/// <summary>Catalog evidence from a successful independent backup verification and an isolated, paused restore.</summary>
/// <param name="BackupId">The immutable base backup used for the restore.</param>
/// <param name="BackupManifestSha256">The actual base backup manifest digest verified by the restore operator.</param>
/// <param name="ArchivedThrough">The last continuously archived WAL position verified for that backup's target lineage.</param>
/// <param name="RestoredAt">The actual position where the isolated standby paused replay.</param>
/// <param name="NamedPoint">The restore point label used by the recovery target, when applicable.</param>
/// <param name="References">The complete inventory obtained from the restored database.</param>
public sealed record IsolatedRecoveryInventory(string BackupId, string BackupManifestSha256, RecoveryPosition ArchivedThrough,
    RecoveryPosition RestoredAt, string? NamedPoint, ImmutableArray<RecoveryReference> References);

/// <summary>An independent reader for off-site artifact versions and the keys retained with them.</summary>
public interface IRecoveryArtifactReader
{
    /// <summary>Opens the exact location and version using the required recoverable decryption key.</summary>
    /// <remarks>Never fetch a mutable alias. Supply provider-attested retention for catalog operations.
    /// The caller disposes an available stream.</remarks>
    ValueTask<RecoveryArtifactRead> OpenVerifiedVersionAsync(RecoveryReference reference, CancellationToken cancellationToken);
}

/// <summary>Provider-attested retention for the exact artifact version and its decryption key.</summary>
/// <remarks>The key horizon is required for an encrypted reference.</remarks>
public sealed record RecoveryArtifactRetention(RecoveryReference Reference, DateTimeOffset VersionRetainUntil, DateTimeOffset? KeyRetainUntil = null);

/// <summary>The result of opening the exact retained artifact version.</summary>
public abstract record RecoveryArtifactRead
{
    private RecoveryArtifactRead()
    {
    }

    /// <summary>The independently restored bytes, decrypted with the requested key if applicable.</summary>
    public sealed record Available(Stream Content) : RecoveryArtifactRead
    {
        /// <summary>Retention independently verified by the reader for the opened version and key.</summary>
        public RecoveryArtifactRetention? Retention { get; init; }
    }

    /// <summary>The exact immutable object or executable version cannot be recovered.</summary>
    public sealed record VersionUnavailable : RecoveryArtifactRead;

    /// <summary>The required immutable decryption key version cannot be recovered.</summary>
    public sealed record KeyUnavailable : RecoveryArtifactRead;

#if NET11_0_OR_GREATER
    /// <summary>Creates a zero-copy <see cref="Available"/> artifact read backed by <see cref="ReadOnlySequenceStream"/>.</summary>
    public static Available FromSequence(ReadOnlySequence<byte> content, RecoveryArtifactRetention? retention = null) =>
        new(new ReadOnlySequenceStream(content)) { Retention = retention };
#endif
}

/// <summary>A failed recovery check, optionally limited to the scope of an artifact reference.</summary>
public sealed record RecoveryVerificationFailure(string Code, string? Scope = null, RecoveryReferenceKind? Kind = null);

/// <summary>Checks that the isolated restore and independent artifact versions agree at the proposed point.</summary>
public sealed class RecoveryInventoryVerifier(IRecoveryArtifactReader artifacts)
{
    private readonly IRecoveryArtifactReader artifacts = artifacts ?? throw new ArgumentNullException(nameof(artifacts));

    /// <summary>Returns all failures that prevent treating the proposed inventory as recoverable.</summary>
    public Task<ImmutableArray<RecoveryVerificationFailure>> VerifyAsync(RecoveryInventory proposed,
        IsolatedRecoveryInventory isolated, CancellationToken cancellationToken = default) =>
        this.VerifyAsync(proposed, isolated, requiredRetention: null, cancellationToken);

    internal async Task<ImmutableArray<RecoveryVerificationFailure>> VerifyAsync(RecoveryInventory proposed,
        IsolatedRecoveryInventory isolated, DateTimeOffset? requiredRetention, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(proposed);
        ArgumentNullException.ThrowIfNull(isolated);
        cancellationToken.ThrowIfCancellationRequested();
        if (string.IsNullOrWhiteSpace(proposed.BackupId) || proposed.RecordedAt == default
            || !RecoveryReference.IsSha256(proposed.BackupManifestSha256) || !RecoveryReference.IsSha256(isolated.BackupManifestSha256)
            || proposed.Target is null || isolated.ArchivedThrough is null || isolated.RestoredAt is null
            || proposed.References.IsDefault || isolated.References.IsDefault)
        {
            return [new("inventory-incomplete")];
        }

        if (proposed.BackupId != isolated.BackupId || proposed.NamedPoint != isolated.NamedPoint
            || proposed.Target != isolated.RestoredAt)
        {
            return [new("restore-target-mismatch")];
        }

        if (proposed.BackupManifestSha256 != isolated.BackupManifestSha256)
        {
            return [new("backup-manifest-mismatch")];
        }

        if (!isolated.ArchivedThrough.IsAtLeast(proposed.Target))
        {
            return [new("wal-coverage-incomplete")];
        }

        var references = isolated.References.ToHashSet();
        if (references.Contains(null!) || !references.SetEquals(proposed.References))
        {
            return [new("restored-references-mismatch")];
        }

        var ordered = new RecoveryReference[references.Count];
        references.CopyTo(ordered);
        Array.Sort(ordered, CompareReferences);

        var failures = ImmutableArray.CreateBuilder<RecoveryVerificationFailure>();
        using var lease = PooledArrayLease<byte>.Rent(64 * 1024);
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        for (int index = 0; index < ordered.Length; index++)
        {
            var verification = await this.VerifyReferenceAsync(ordered[index], lease.RawArray, hash, requiredRetention, cancellationToken);
            if (verification.Failure is { } failure)
            {
                failures.Add(failure);
            }
        }

        return failures.ToImmutable();
    }

    internal async Task<(RecoveryVerificationFailure? Failure, DateTimeOffset? RetainedThrough)> VerifyReferenceAsync(
        RecoveryReference reference, DateTimeOffset requiredRetention, CancellationToken cancellationToken)
    {
        using var lease = PooledArrayLease<byte>.Rent(64 * 1024);
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        return await this.VerifyReferenceAsync(reference, lease.RawArray, hash, requiredRetention, cancellationToken);
    }

    private async Task<(RecoveryVerificationFailure? Failure, DateTimeOffset? RetainedThrough)> VerifyReferenceAsync(
        RecoveryReference reference, byte[] buffer, IncrementalHash hash, DateTimeOffset? requiredRetention, CancellationToken cancellationToken)
    {
        try
        {
            var read = await this.artifacts.OpenVerifiedVersionAsync(reference, cancellationToken);
            return read switch
            {
                RecoveryArtifactRead.Available { Content: not null } available =>
                    await VerifyAvailableArtifactAsync(reference, available, buffer, hash, requiredRetention, cancellationToken),
                RecoveryArtifactRead.VersionUnavailable => ReferenceFailure(reference, "artifact-version-unavailable"),
                RecoveryArtifactRead.KeyUnavailable => ReferenceFailure(reference, "artifact-key-unavailable"),
                _ => ReferenceFailure(reference, "artifact-reader-invalid"),
            };
        }
        catch (Exception error) when (error is IOException or CryptographicException)
        {
            ResetHash(hash);
            return ReferenceFailure(reference, "artifact-unreadable");
        }
    }

    private static async ValueTask<(RecoveryVerificationFailure? Failure, DateTimeOffset? RetainedThrough)> VerifyAvailableArtifactAsync(
        RecoveryReference reference,
        RecoveryArtifactRead.Available available,
        byte[] buffer,
        IncrementalHash hash,
        DateTimeOffset? requiredRetention,
        CancellationToken cancellationToken)
    {
        await using var content = available.Content;
        DateTimeOffset? retainedThrough = null;
        if (requiredRetention is { } horizon)
        {
            var retention = VerifyRetention(reference, available.Retention, horizon);
            if (retention.Code is { } code)
            {
                return ReferenceFailure(reference, code);
            }

            retainedThrough = retention.RetainedThrough;
        }

        return await MatchesAsync(content, reference, buffer, hash, cancellationToken)
            ? (null, retainedThrough)
            : ReferenceFailure(reference, "artifact-integrity-mismatch");
    }

    private static (RecoveryVerificationFailure? Failure, DateTimeOffset? RetainedThrough) ReferenceFailure(
        RecoveryReference reference,
        string code) =>
        (new(code, reference.Scope, reference.Kind), null);

    private static (string? Code, DateTimeOffset? RetainedThrough) VerifyRetention(
        RecoveryReference reference, RecoveryArtifactRetention? retention, DateTimeOffset horizon)
    {
        if (retention is null)
        {
            return ("artifact-retention-unverified", null);
        }

        if (retention.Reference != reference)
        {
            return ("artifact-retention-mismatch", null);
        }

        if (retention.VersionRetainUntil < horizon)
        {
            return ("artifact-retention-insufficient", null);
        }

        if (reference.KeyVersion is null)
        {
            return (null, retention.VersionRetainUntil);
        }

        if (retention.KeyRetainUntil is not { } keyUntil || keyUntil < horizon)
        {
            return ("artifact-key-retention-insufficient", null);
        }

        return (null, keyUntil < retention.VersionRetainUntil ? keyUntil : retention.VersionRetainUntil);
    }

    private static int CompareReferences(RecoveryReference left, RecoveryReference right)
    {
        int cmp = string.CompareOrdinal(left.Scope, right.Scope);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = left.Kind.CompareTo(right.Kind);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = string.CompareOrdinal(left.Location, right.Location);
        return cmp != 0 ? cmp : string.CompareOrdinal(left.Version, right.Version);
    }

    private static async Task<bool> MatchesAsync(
        Stream content, RecoveryReference reference, byte[] buffer, IncrementalHash hash, CancellationToken cancellationToken)
    {
        long remaining = reference.Size;
        int count;
        while ((count = await content.ReadAsync(buffer.AsMemory(), cancellationToken)) != 0)
        {
            if (count > remaining)
            {
                ResetHash(hash);
                return false;
            }

            hash.AppendData(buffer, 0, count);
            remaining -= count;
        }

        Span<byte> digest = stackalloc byte[32];
        hash.GetHashAndReset(digest);
        return remaining == 0 && MatchesLowercaseHex(digest, reference.Sha256);
    }

    private static void ResetHash(IncrementalHash hash)
    {
        Span<byte> discard = stackalloc byte[32];
        _ = hash.TryGetHashAndReset(discard, out _);
    }

    private static bool MatchesLowercaseHex(ReadOnlySpan<byte> hash, string expectedHex)
    {
        if (expectedHex.Length != 64)
        {
            return false;
        }

        const string hexAlphabet = "0123456789abcdef";
        for (int i = 0; i < 32; i++)
        {
            byte b = hash[i];
            if (expectedHex[i * 2] != hexAlphabet[b >> 4]
                || expectedHex[(i * 2) + 1] != hexAlphabet[b & 0xF])
            {
                return false;
            }
        }

        return true;
    }
}
