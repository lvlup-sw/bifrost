using System.Collections.Immutable;

namespace Bifrost.Durable.Workflow.Recovery;

/// <summary>The role of an immutable reference in a recoverable database snapshot.</summary>
public enum RecoveryReferenceKind
{
    /// <summary>No role. The default value; never stored.</summary>
    None = 0,

    /// <summary>The canonical manifest selecting a workflow activation.</summary>
    ActivationManifest = 1,

    /// <summary>The coordinator executable for a retained activation.</summary>
    CoordinatorExecutable,

    /// <summary>The worker executable for a retained job.</summary>
    WorkerExecutable,

    /// <summary>A reader for a retained request, result, or workflow state.</summary>
    SchemaReader,

    /// <summary>The database migration manifest at the selected point.</summary>
    MigrationManifest,

    /// <summary>An application artifact referenced by a restored record.</summary>
    Object,

    /// <summary>A coordinator binding or reducer pinned by an activation.</summary>
    CoordinatorBinding,

    /// <summary>A worker handler implementation pinned inside an executable.</summary>
    WorkerHandler,

    /// <summary>The exact bytes of a published portable program that a pointer selects or a run pins.</summary>
    PublishedProgram,
}

/// <summary>An immutable, scoped reference to the exact recoverable artifact and its decryption key.</summary>
public sealed record RecoveryReference
{
    /// <summary>Constructs a reference without resolving mutable aliases.</summary>
    public RecoveryReference(string scope, RecoveryReferenceKind kind, string location, string version,
        long size, string sha256, string? keyVersion = null)
    {
        ArgumentNullException.ThrowIfNull(sha256);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        ArgumentException.ThrowIfNullOrWhiteSpace(location);
        ArgumentException.ThrowIfNullOrWhiteSpace(version);
        ArgumentOutOfRangeException.ThrowIfNegative(size);
        if (kind == RecoveryReferenceKind.None || !Enum.IsDefined(kind))
        {
            throw new ArgumentOutOfRangeException(nameof(kind));
        }

        if (!IsSha256(sha256))
        {
            throw new ArgumentException("Use a lowercase SHA-256 digest of the recoverable bytes.", nameof(sha256));
        }

        if (keyVersion is not null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(keyVersion);
        }

        this.Scope = scope;
        this.Kind = kind;
        this.Location = location;
        this.Version = version;
        this.Size = size;
        this.Sha256 = sha256;
        this.KeyVersion = keyVersion;
    }

    /// <summary>The independently quarantinable scope that references this artifact.</summary>
    public string Scope { get; }

    /// <summary>The role of this reference at the recovery point.</summary>
    public RecoveryReferenceKind Kind { get; }

    /// <summary>The artifact store's stable, opaque location.</summary>
    public string Location { get; }

    /// <summary>The exact immutable version at the location.</summary>
    public string Version { get; }

    /// <summary>The verified length, in bytes, after decryption if required.</summary>
    public long Size { get; }

    /// <summary>The SHA-256 digest of the recoverable bytes.</summary>
    public string Sha256 { get; }

    /// <summary>The exact decryption key version when encryption applies.</summary>
    public string? KeyVersion { get; }

    internal static bool IsSha256(string? value)
    {
        if (value is not { Length: 64 })
        {
            return false;
        }

        for (int i = 0; i < 64; i++)
        {
            if (value[i] is not (>= '0' and <= '9' or >= 'a' and <= 'f'))
            {
                return false;
            }
        }

        return true;
    }
}

/// <summary>A proposed joint recovery point and the complete inventory recorded at that exact point.</summary>
/// <param name="BackupId">The immutable identifier of the independent physical base backup.</param>
/// <param name="BackupManifestSha256">The digest of the independently verified PostgreSQL base backup manifest.</param>
/// <param name="Target">The exact WAL point to which the database must be restored.</param>
/// <param name="NamedPoint">The PostgreSQL named restore point if one was recorded.</param>
/// <param name="RecordedAt">The independently observed recording time of the recovery point.</param>
/// <param name="References">The artifact versions and readers required at the target.</param>
public sealed record RecoveryInventory(string BackupId, string BackupManifestSha256, RecoveryPosition Target, string? NamedPoint,
    DateTimeOffset RecordedAt, ImmutableArray<RecoveryReference> References);
