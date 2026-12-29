using System.Collections.Immutable;
using Npgsql;

namespace Bifrost.Durable.Workflow.Recovery;

/// <summary>Builds and seals a recovery inventory from the protected workload and an independent isolated restore.</summary>
public sealed class RecoveryInventoryAssembly(NpgsqlDataSource protectedWorkload, NpgsqlDataSource isolatedWorkload,
    PostgresRecoveryCatalog catalog, IRecoveryInventoryAssemblyAuthority authority)
{
    private readonly NpgsqlDataSource protectedWorkload = protectedWorkload ?? throw new ArgumentNullException(nameof(protectedWorkload));
    private readonly NpgsqlDataSource isolatedWorkload = isolatedWorkload ?? throw new ArgumentNullException(nameof(isolatedWorkload));
    private readonly PostgresRecoveryCatalog catalog = catalog ?? throw new ArgumentNullException(nameof(catalog));
    private readonly IRecoveryInventoryAssemblyAuthority authority = authority ?? throw new ArgumentNullException(nameof(authority));

    /// <summary>Reads both exact snapshots, verifies all retained dependencies, and seals the joint recovery point.</summary>
    public async Task<RecoveryCatalogResult> SealAsync(RecoveryAssemblyTarget target, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        if (!RecoveryReference.IsSha256(target.BackupManifestSha256) || string.IsNullOrWhiteSpace(target.BackupId)
            || target.RecordedAt == default || target.Position is null)
        {
            return new(null, [new("assembly-target-incomplete")]);
        }

        try
        {
            var source = await this.WitnessAsync(target, RecoverySnapshotRole.Protected, cancellationToken);
            var isolated = await this.WitnessAsync(target, RecoverySnapshotRole.Isolated, cancellationToken);
            if (source.Instance == isolated.Instance || source.EvidenceId == isolated.EvidenceId ||
                !EnrollmentsMatch(source.Enrollment, isolated.Enrollment))
            {
                throw new RecoveryAssemblyFailure("snapshot-enrollment-mismatch");
            }

            var proposed = await this.ReadReferencesAsync(this.protectedWorkload, source, cancellationToken);
            var restored = await this.ReadReferencesAsync(this.isolatedWorkload, isolated, cancellationToken);
            var retainUntil = MinRetainUntil(
                source.RetainUntil <= isolated.RetainUntil ? source.RetainUntil : isolated.RetainUntil,
                proposed,
                restored);

            return await this.catalog.SealAsync(new(target.BackupId, target.BackupManifestSha256, target.Position, target.NamedPoint,
                target.RecordedAt, [.. proposed.Select(value => value.Reference)]), new(target.BackupId, target.BackupManifestSha256,
                isolated.ArchivedThrough, target.Position, target.NamedPoint, [.. restored.Select(value => value.Reference)]),
                retainUntil, cancellationToken);
        }
        catch (RecoveryAssemblyFailure error)
        {
            return new(null, [error.Failure]);
        }
        catch (PostgresException error) when (error.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.UndefinedColumn
            or PostgresErrorCodes.InsufficientPrivilege or PostgresErrorCodes.InvalidSchemaName)
        {
            return new(null, [new("snapshot-schema-unavailable")]);
        }
    }

    private static DateTimeOffset MinRetainUntil(
        DateTimeOffset retainUntil,
        ImmutableArray<RecoveryRetainedReference> proposed,
        ImmutableArray<RecoveryRetainedReference> restored)
    {
        foreach (var retained in proposed.Concat(restored))
        {
            if (retained.RetainUntil < retainUntil)
            {
                retainUntil = retained.RetainUntil;
            }
        }

        return retainUntil;
    }

    private static bool EnrollmentsMatch(RecoverySnapshotEnrollment left, RecoverySnapshotEnrollment right) =>
        left.DocumentSchema == right.DocumentSchema && left.InventorySchemas.ToHashSet(StringComparer.Ordinal).SetEquals(right.InventorySchemas)
        && left.ApplicationReferenceDomains.ToHashSet(StringComparer.Ordinal).SetEquals(right.ApplicationReferenceDomains);

    private async Task<RecoverySnapshotWitness> WitnessAsync(RecoveryAssemblyTarget target, RecoverySnapshotRole role, CancellationToken cancellationToken)
    {
        var witness = await this.authority.VerifySnapshotAsync(target, role, cancellationToken);
        if (witness is null || witness.Target != target || witness.Role != role || string.IsNullOrWhiteSpace(witness.Instance)
            || string.IsNullOrWhiteSpace(witness.EvidenceId) || witness.RetainUntil <= target.RecordedAt || witness.ArchivedThrough is null
            || !witness.ArchivedThrough.IsAtLeast(target.Position) || witness.Enrollment is null
            || !witness.WorkloadWritesSettled || (role == RecoverySnapshotRole.Isolated && !witness.SourceDenied))
        {
            throw new RecoveryAssemblyFailure("snapshot-witness-incomplete");
        }

        RecoveryPostgresSnapshot.ValidateEnrollment(witness.Enrollment);
        return witness;
    }

    private async Task<ImmutableArray<RecoveryRetainedReference>> ReadReferencesAsync(NpgsqlDataSource database, RecoverySnapshotWitness witness,
        CancellationToken cancellationToken)
    {
        var snapshot = await RecoveryPostgresSnapshot.ReadAsync(database, witness, this.authority, cancellationToken);
        var retained = ImmutableArray.CreateBuilder<RecoveryRetainedReference>();
        foreach (var requirement in snapshot.Components)
        {
            var artifact = await this.authority.ResolveComponentAsync(requirement, cancellationToken);
            if (artifact?.Reference is not { } reference || reference.Scope != requirement.Scope || reference.Kind != requirement.Kind
                || reference.Sha256 != requirement.Sha256)
            {
                throw new RecoveryAssemblyFailure("component-version-missing-or-redirected", requirement.Scope, requirement.Kind);
            }

            retained.Add(artifact);
        }

        foreach (var registration in snapshot.ArtifactRegistrations)
        {
            if (!await this.catalog.MatchesSnapshotRegistrationAsync(witness.Target.Position, registration, cancellationToken))
            {
                throw new RecoveryAssemblyFailure("artifact-registration-unverified", registration.Reference.Scope, RecoveryReferenceKind.Object);
            }

            retained.Add(new(registration.Reference, registration.RetainUntil));
        }

        return retained.ToImmutable();
    }
}

internal sealed class RecoveryAssemblyFailure(string code, string? scope = null, RecoveryReferenceKind? kind = null) : Exception(code)
{
    internal RecoveryVerificationFailure Failure { get; } = new(code, scope, kind);
}
