using Bifrost.Compression;
using Bifrost.Configuration;
using Bifrost.Postgres;
using Bifrost.Schema;

using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text.Json;
using Npgsql;

namespace Bifrost.Durable.Workflow.Recovery;

/// <summary>A verified recovery point recorded in a catalog outside the workload cluster.</summary>
/// <param name="Inventory">The exact inventory of the verified point.</param>
/// <param name="ArchivedThrough">The continuous archive coverage observed by the independent restore.</param>
/// <param name="RetainUntil">The earliest expiry of the backup, WAL, artifact, and key retention commitments.</param>
/// <param name="SealedAt">The catalog's database time when the point was sealed.</param>
/// <param name="Sha256">The digest of the persisted inventory and retention evidence.</param>
public sealed record SealedRecoveryPoint(RecoveryInventory Inventory, RecoveryPosition ArchivedThrough, DateTimeOffset RetainUntil,
    DateTimeOffset SealedAt, string Sha256);

/// <summary>The sealed point or the verification failures that prevented sealing it.</summary>
public sealed record RecoveryCatalogResult(SealedRecoveryPoint? Point, ImmutableArray<RecoveryVerificationFailure> Failures);

/// <summary>Stores immutable recovery points on a PostgreSQL cluster independent of the protected workload.</summary>
public sealed partial class PostgresRecoveryCatalog
{
    private readonly NpgsqlDataSource catalog;
    private readonly RecoveryInventoryVerifier verifier;
    private readonly BlobCompressionOptions compression;

    /// <summary>Initializes a new instance of the <see cref="PostgresRecoveryCatalog"/> class.</summary>
    public PostgresRecoveryCatalog(NpgsqlDataSource catalog, RecoveryInventoryVerifier verifier)
        : this(catalog, verifier, options: null)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="PostgresRecoveryCatalog"/> class with configuration options.</summary>
    public PostgresRecoveryCatalog(
        NpgsqlDataSource catalog,
        RecoveryInventoryVerifier verifier,
        PostgresRecoveryCatalogOptions? options)
    {
        this.catalog = catalog ?? throw new ArgumentNullException(nameof(catalog));
        this.verifier = verifier ?? throw new ArgumentNullException(nameof(verifier));
        this.compression = options?.Compression ?? new BlobCompressionOptions();
        VersionedBlobCodec.ValidateOptions(this.compression);
    }

    /// <summary>Creates the catalog tables using operator-authorized database credentials.</summary>
    public async Task InitializeAsync(RecoveryPosition workload, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workload);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.catalog, cancellationToken);
        var connection = connectionScope.Connection;
        if (await ReadCatalogSystemAsync(connection, cancellationToken) == workload.SystemIdentifier)
        {
            throw new InvalidOperationException("The catalog shares the protected PostgreSQL system identifier.");
        }

        await using var tx = await connection.BeginTransactionAsync(cancellationToken);
        await SchemaMigrator.ApplyAsync("catalog", SchemaMigrator.CurrentTarget("catalog"), tx, cancellationToken);
        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
    }

    /// <summary>Verifies safe access to the provisioned artifact and joint-point catalog from a recovery-enabled host.</summary>
    public async Task VerifyIndependentAsync(RecoveryPosition workload, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workload);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.catalog, cancellationToken);
        var connection = connectionScope.Connection;
        if (await ReadCatalogSystemAsync(connection, cancellationToken) == workload.SystemIdentifier)
        {
            throw new RecoveryGateException("The catalog shares the protected PostgreSQL system identifier.");
        }

        await using var probe = new NpgsqlCommand("""
            SELECT pg_catalog.to_regclass('bifrost_recovery.point') IS NOT NULL
                AND pg_catalog.to_regclass('bifrost_recovery.artifact_registration') IS NOT NULL
            """, connection);
        if (await probe.ExecuteScalarAsync(cancellationToken) is not true)
        {
            throw new RecoveryGateException("The independent recovery catalog has not been provisioned.");
        }

        await using var access = new NpgsqlCommand("""
            SELECT pg_catalog.has_schema_privilege(current_user, 'bifrost_recovery', 'USAGE')
                AND pg_catalog.has_table_privilege(current_user, 'bifrost_recovery.point', 'SELECT')
                AND pg_catalog.has_table_privilege(current_user, 'bifrost_recovery.artifact_registration', 'SELECT')
                AND pg_catalog.has_table_privilege(current_user, 'bifrost_recovery.artifact_registration', 'INSERT')
            """, connection);
        if (await access.ExecuteScalarAsync(cancellationToken) is not true)
        {
            throw new RecoveryGateException("The supervisor's catalog credential cannot read points and register artifact versions.");
        }
    }

    /// <summary>Verifies independent restore evidence before recording the immutable point and its retention horizon.</summary>
    /// <remarks>Supply the minimum verified retention horizon across the backup, WAL, artifact versions, and keys.</remarks>
    public async Task<RecoveryCatalogResult> SealAsync(RecoveryInventory proposed, IsolatedRecoveryInventory isolated,
        DateTimeOffset retainUntil, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(proposed);
        ArgumentNullException.ThrowIfNull(isolated);
        var horizon = NormalizeCatalogTime(retainUntil);
        var failures = await this.verifier.VerifyAsync(proposed, isolated, horizon, cancellationToken);
        if (!failures.IsEmpty)
        {
            return new(null, failures);
        }

        var references = proposed.References.Distinct().OrderBy(reference => reference.Scope, StringComparer.Ordinal)
            .ThenBy(reference => reference.Kind).ThenBy(reference => reference.Location, StringComparer.Ordinal)
            .ThenBy(reference => reference.Version, StringComparer.Ordinal).ThenBy(reference => reference.Size)
            .ThenBy(reference => reference.Sha256, StringComparer.Ordinal).ThenBy(reference => reference.KeyVersion, StringComparer.Ordinal);
        var normalized = proposed with { RecordedAt = proposed.RecordedAt.ToUniversalTime(), References = [.. references] };
        var persisted = new CatalogPayload(normalized, isolated.ArchivedThrough, horizon);
        var rawPayload = JsonSerializer.SerializeToUtf8Bytes(
            persisted, DurableDefaultJsonContext.Default.CatalogPayload);
        var digest = Convert.ToHexStringLower(SHA256.HashData(rawPayload));
        if (this.ExceedsReadLimit(rawPayload.Length))
        {
            return Failure("recovery-payload-too-large");
        }

        var storedPayload = this.EncodeCatalogBlob(rawPayload);

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.catalog, cancellationToken);
        var connection = connectionScope.Connection;
        var system = await ReadCatalogSystemAsync(connection, cancellationToken);
        if (system == proposed.Target.SystemIdentifier)
        {
            return Failure("catalog-shares-workload-system");
        }

        await using (var command = new NpgsqlCommand("""
            WITH clock AS MATERIALIZED (SELECT clock_timestamp() AS now)
            INSERT INTO bifrost_recovery.point (system_identifier, timeline, position, payload, sha256, retain_until, sealed_at)
            SELECT $1, $2, $3::pg_lsn, $4, $5, $6, clock.now FROM clock
            WHERE $6 > clock.now AND $7 <= clock.now
            ON CONFLICT DO NOTHING
            RETURNING sealed_at
            """, connection))
        {
            AddPosition(command, proposed.Target);
            PgParamBuilder.For(command.Parameters)
                .Bytea(storedPayload)
                .Text(digest)
                .TimestampTz(persisted.RetainUntil)
                .TimestampTz(normalized.RecordedAt);
            if (await command.ExecuteScalarAsync(cancellationToken) is DateTime sealedAt)
            {
                return new(new(normalized, isolated.ArchivedThrough, persisted.RetainUntil, sealedAt, digest), []);
            }
        }

        await using var existing = new NpgsqlCommand("""
            SELECT payload, sha256, retain_until, sealed_at, system_identifier, timeline, position::text
            FROM bifrost_recovery.point
            WHERE system_identifier = $1 AND timeline = $2 AND position = $3::pg_lsn AND retain_until > clock_timestamp()
            """, connection);
        AddPosition(existing, proposed.Target);
        var point = await this.ReadAsync(existing, cancellationToken);
        if (point is null)
        {
            return Failure("invalid-catalog-retention-or-recording-time");
        }

        return point.Sha256 == digest ? new(point, []) : Failure("recovery-point-conflict");
    }

    /// <summary>Finds the highest sealed, unexpired WAL point at or before the cutoff on the requested lineage.</summary>
    /// <remarks>A saved seal is historical evidence. Reverify current archive, key, and artifact availability before using it to resume work.</remarks>
    public async Task<SealedRecoveryPoint?> FindLatestAsync(RecoveryPosition cutoff, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(cutoff);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.catalog, cancellationToken);
        var connection = connectionScope.Connection;
        if (await ReadCatalogSystemAsync(connection, cancellationToken) == cutoff.SystemIdentifier)
        {
            throw new InvalidOperationException("The catalog shares the protected PostgreSQL system identifier.");
        }

        await using var command = new NpgsqlCommand("""
            SELECT payload, sha256, retain_until, sealed_at, system_identifier, timeline, position::text
            FROM bifrost_recovery.point
            WHERE system_identifier = $1 AND timeline = $2 AND position <= $3::pg_lsn AND retain_until > clock_timestamp()
            ORDER BY position DESC LIMIT 1
            """, connection);
        AddPosition(command, cutoff);
        return await this.ReadAsync(command, cancellationToken);
    }

    internal byte[] EncodeCatalogBlob(byte[] rawPayload) =>
        this.compression.Enabled
            ? VersionedBlobCodec.Encode(rawPayload, this.compression)
            : VersionedBlobCodec.EncodeRaw(rawPayload);

    internal byte[] EncodeCatalogBlob(ReadOnlySpan<byte> rawPayload) =>
        this.compression.Enabled
            ? VersionedBlobCodec.Encode(rawPayload, this.compression)
            : VersionedBlobCodec.EncodeRaw(rawPayload);

    internal byte[] DecodeCatalogBlob(ReadOnlySpan<byte> storedPayload) =>
        VersionedBlobCodec.DecodeCatalogBlob(storedPayload, this.compression);

    /// <summary>Decodes a stored blob, reporting a corrupt or unsupported encoding as <see langword="null"/>.</summary>
    internal byte[]? TryDecodeCatalogBlob(ReadOnlySpan<byte> storedPayload)
    {
        try
        {
            return this.DecodeCatalogBlob(storedPayload);
        }
        catch (Exception error) when (error is InvalidDataException or NotSupportedException)
        {
            return null;
        }
    }

    /// <summary>Whether a raw payload is larger than the configured decoded-size limit readers enforce.</summary>
    internal bool ExceedsReadLimit(int rawLength) =>
        this.compression.Enabled && rawLength > this.compression.MaxDecompressedBytes;

    private static RecoveryCatalogResult Failure(string code) => new(null, [new(code)]);

    private static DateTimeOffset NormalizeCatalogTime(DateTimeOffset time) => new(time.UtcTicks - (time.UtcTicks % 10), TimeSpan.Zero);

    private static void AddPosition(NpgsqlCommand command, RecoveryPosition position) =>
        PgParamBuilder.For(command.Parameters)
            .Text(position.SystemIdentifier)
            .BigInt((long)position.Timeline)
            .Text(position.LogSequenceNumber);

    private static async Task<string> ReadCatalogSystemAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT system_identifier::text FROM pg_catalog.pg_control_system()", connection);
        return await command.ExecuteScalarAsync(cancellationToken) as string
            ?? throw new InvalidOperationException("The catalog PostgreSQL system identifier is unavailable.");
    }

    private async Task<SealedRecoveryPoint?> ReadAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        await using var row = await command.ExecuteReaderAsync(cancellationToken);
        if (!await row.ReadAsync(cancellationToken))
        {
            return null;
        }

        var storedBytes = await row.GetFieldValueAsync<byte[]>(0, cancellationToken);
        var bytes = this.DecodeCatalogBlob(storedBytes);
        var digest = row.GetString(1);
        if (digest != Convert.ToHexStringLower(SHA256.HashData(bytes)))
        {
            throw new InvalidDataException("The sealed recovery inventory digest does not match the stored bytes.");
        }

        var payload = JsonSerializer.Deserialize(bytes, DurableDefaultJsonContext.Default.CatalogPayload)
            ?? throw new InvalidDataException("The sealed recovery inventory is unreadable.");
        var storedTarget = new RecoveryPosition(row.GetString(4), checked((uint)row.GetInt64(5)), row.GetString(6));
        if (payload.Inventory.Target != storedTarget || payload.RetainUntil != row.GetDateTime(2))
        {
            throw new InvalidDataException("The recovery inventory disagrees with the catalog index.");
        }

        return new(payload.Inventory, payload.ArchivedThrough, payload.RetainUntil, row.GetDateTime(3), digest);
    }

    internal sealed record CatalogPayload(RecoveryInventory Inventory, RecoveryPosition ArchivedThrough, DateTimeOffset RetainUntil);
}
