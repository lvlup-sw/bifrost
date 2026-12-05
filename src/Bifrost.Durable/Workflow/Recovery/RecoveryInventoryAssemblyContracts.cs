using System.Collections.Immutable;
using Npgsql;

namespace Strategos.Durable.Workflow.Recovery;

/// <summary>Selects a physical backup and the exact certified WAL target to assemble.</summary>
public sealed record RecoveryAssemblyTarget(string BackupId, string BackupManifestSha256, RecoveryPosition Position, string? NamedPoint,
    DateTimeOffset RecordedAt);

/// <summary>The two independently observed instances used to assemble the proposed and restored inventories.</summary>
public enum RecoverySnapshotRole
{
    /// <summary>The protected writer with writes externally fenced and settled at the target.</summary>
    Protected,

    /// <summary>The source-denied instance paused in physical recovery at the target.</summary>
    Isolated,
}

/// <summary>The enrolled schemas and application reference authorities for one installation.</summary>
public sealed record RecoverySnapshotEnrollment(string DocumentSchema, ImmutableArray<string> InventorySchemas,
    ImmutableArray<string> ApplicationReferenceDomains);

/// <summary>Independent controller evidence that binds an enrolled instance to an exact snapshot.</summary>
public sealed record RecoverySnapshotWitness(RecoveryAssemblyTarget Target, RecoverySnapshotRole Role, string Instance,
    string EvidenceId, RecoveryPosition ArchivedThrough, DateTimeOffset RetainUntil, RecoverySnapshotEnrollment Enrollment,
    bool WorkloadWritesSettled, bool SourceDenied);

/// <summary>One exact digest the deployment must supply from independently retained media.</summary>
/// <remarks>CanonicalJson is present for the canonical activation and the observed database migration state.</remarks>
public sealed record RecoveryComponentRequirement(string Scope, RecoveryReferenceKind Kind, string Component, string Sha256,
    string? CanonicalJson = null);

/// <summary>An immutable component or application artifact and its independently confirmed minimum retention.</summary>
public sealed record RecoveryRetainedReference(RecoveryReference Reference, DateTimeOffset RetainUntil);

/// <summary>Completed reference enumeration for one enrolled application domain and this snapshot.</summary>
public sealed record RecoveryApplicationReferenceEvidence(string Domain, RecoveryAssemblyTarget Target, RecoverySnapshotRole Role,
    string EvidenceId, ImmutableArray<RecoveryArtifactRegistration> References, ImmutableArray<string> CoveredResultSchemas);

/// <summary>The open read-only snapshot supplied to an enrolled schema-aware reference reader.</summary>
/// <remarks>The reader can use the transaction to inspect result or application reference rows. It must exhaust its
/// assigned domain and leave the supplied transaction and connection open.</remarks>
public sealed record RecoveryApplicationReferenceContext(RecoverySnapshotWitness Witness, NpgsqlTransaction Snapshot,
    ImmutableArray<string> ResultSchemas);

/// <summary>Supplies independently attested snapshot, immutable component and application reference evidence.</summary>
public interface IRecoveryInventoryAssemblyAuthority
{
    /// <summary>Resolves the exact instance, protected-write or isolation proof, and enrolled required coverage.</summary>
    ValueTask<RecoverySnapshotWitness?> VerifySnapshotAsync(RecoveryAssemblyTarget target, RecoverySnapshotRole role,
        CancellationToken cancellationToken);

    /// <summary>Returns the pre-enrolled exact artifact version and minimum version/key retention for this digest.</summary>
    ValueTask<RecoveryRetainedReference?> ResolveComponentAsync(RecoveryComponentRequirement component, CancellationToken cancellationToken);

    /// <summary>Returns complete, schema-aware coverage of the named domain at the supplied read-only snapshot.</summary>
    ValueTask<RecoveryApplicationReferenceEvidence?> EnumerateApplicationReferencesAsync(string domain,
        RecoveryApplicationReferenceContext snapshot, CancellationToken cancellationToken);
}
