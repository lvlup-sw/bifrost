// =============================================================================
// <copyright file="WorkflowKernel.BucketMoves.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Cryptography;
using System.Text;
using Npgsql;

namespace Bifrost.Durable.Workflow.Kernel;

internal enum BucketMovePhase : short
{
    Active = 0,
    Preparing = 1,
    Sealed = 2,
    Copied = 3,
    Decided = 4,
}

internal sealed record BucketDirectoryEntry(
    string BucketId,
    string OwnerCell,
    long Epoch,
    BucketMovePhase Phase,
    string? TargetCell,
    string? SnapshotDigest,
    string? ProtectedLsn);

internal sealed record BucketSnapshotBundle(
    string BucketId,
    long SourceEpoch,
    string StateJson,
    int UncertainWorkCharges,
    IReadOnlyList<(Guid WriteId, long Epoch, string Payload)> Writes,
    string SnapshotDigest);

internal sealed record BucketFencedWriteResult(
    bool Accepted,
    long CurrentEpoch,
    bool Duplicate);

internal sealed record BucketRecoveryResult(
    bool Promoted,
    long ActiveEpoch,
    int UncertainWorkChargesRemaining,
    string? RefusalReason);

internal abstract partial class WorkflowKernel
{
    internal static string ComputeBucketSnapshotDigest(
        string bucketId,
        long sourceEpoch,
        string stateJson,
        int uncertainWorkCharges,
        IReadOnlyList<(Guid WriteId, long Epoch, string Payload)> writes)
    {
        var sb = new StringBuilder();
        sb.Append(bucketId).Append('|').Append(sourceEpoch).Append('|').Append(uncertainWorkCharges).Append('|').Append(stateJson);
        foreach ((Guid writeId, long epoch, string payload) in writes.OrderBy(w => w.WriteId))
        {
            sb.Append('|').Append(writeId.ToString("N")).Append(':').Append(epoch).Append(':').Append(payload);
        }

        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(sb.ToString())));
    }

    internal static async Task InitializeBucketAsync(
        NpgsqlTransaction tx,
        string bucketId,
        string ownerCell,
        string initialStateJson = "{}",
        int uncertainWorkCharges = 0,
        CancellationToken ct = default)
    {
        await using (var dir = new NpgsqlCommand(
            """
            INSERT INTO bifrost_recovery_control.bucket_directory (bucket_id, owner_cell, epoch, phase)
            VALUES ($1, $2, 1, 0)
            ON CONFLICT (bucket_id) DO NOTHING
            """,
            tx.Connection!,
            tx))
        {
            dir.Parameters.AddWithValue(bucketId);
            dir.Parameters.AddWithValue(ownerCell);
            await dir.ExecuteNonQueryAsync(ct);
        }

        await using var gate = new NpgsqlCommand(
            """
            INSERT INTO bifrost_recovery_control.local_bucket_gate
                (cell_id, bucket_id, epoch, accepting_writes, state_payload, uncertain_work_charges)
            VALUES ($1, $2, 1, true, $3::jsonb, $4)
            ON CONFLICT (cell_id, bucket_id) DO NOTHING
            """,
            tx.Connection!,
            tx);
        gate.Parameters.AddWithValue(ownerCell);
        gate.Parameters.AddWithValue(bucketId);
        gate.Parameters.AddWithValue(initialStateJson);
        gate.Parameters.AddWithValue(uncertainWorkCharges);
        await gate.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<BucketDirectoryEntry?> ReadBucketDirectoryAsync(
        NpgsqlTransaction tx,
        string bucketId,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT bucket_id, owner_cell, epoch, phase, target_cell, snapshot_digest, protected_lsn
            FROM bifrost_recovery_control.bucket_directory
            WHERE bucket_id = $1
            """,
            tx.Connection!,
            tx);
        cmd.Parameters.AddWithValue(bucketId);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        if (!await r.ReadAsync(ct))
        {
            return null;
        }

        return new BucketDirectoryEntry(
            r.GetString(0),
            r.GetString(1),
            r.GetInt64(2),
            (BucketMovePhase)r.GetInt16(3),
            await r.IsDBNullAsync(4, ct) ? null : r.GetString(4),
            await r.IsDBNullAsync(5, ct) ? null : r.GetString(5),
            await r.IsDBNullAsync(6, ct) ? null : r.GetString(6));
    }

    internal static async Task<BucketFencedWriteResult> BucketFencedWriteAsync(
        NpgsqlTransaction tx,
        string cellId,
        string bucketId,
        long expectedEpoch,
        Guid writeId,
        string payload,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT o_accepted, o_current_epoch, o_duplicate FROM bifrost_recovery_control.bucket_fenced_write($1, $2, $3, $4, $5)",
            tx.Connection!,
            tx);
        cmd.Parameters.AddWithValue(cellId);
        cmd.Parameters.AddWithValue(bucketId);
        cmd.Parameters.AddWithValue(expectedEpoch);
        cmd.Parameters.AddWithValue(writeId);
        cmd.Parameters.AddWithValue(payload);

        await using var r = await cmd.ExecuteReaderAsync(ct);
        await r.ReadAsync(ct);
        return new BucketFencedWriteResult(r.GetBoolean(0), r.GetInt64(1), r.GetBoolean(2));
    }

    internal static async Task<bool> PrepareBucketMoveAsync(
        NpgsqlTransaction tx,
        string bucketId,
        long expectedEpoch,
        string targetCell,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_recovery_control.bucket_directory
            SET phase = 1, target_cell = $3, snapshot_digest = NULL, updated_at = clock_timestamp()
            WHERE bucket_id = $1 AND epoch = $2 AND (phase = 0 OR (phase = 1 AND target_cell = $3))
            """,
            tx.Connection!,
            tx);
        cmd.Parameters.AddWithValue(bucketId);
        cmd.Parameters.AddWithValue(expectedEpoch);
        cmd.Parameters.AddWithValue(targetCell);
        return await cmd.ExecuteNonQueryAsync(ct) == 1;
    }

    /// <summary>
    /// Fences the old owner's local write gate (<c>accepting_writes = false</c>) and marks the move Sealed.
    /// </summary>
    internal static async Task<BucketSnapshotBundle> SealBucketSourceAsync(
        NpgsqlTransaction tx,
        string bucketId,
        string sourceCell,
        long expectedEpoch,
        CancellationToken ct = default)
    {
        await using (var fence = new NpgsqlCommand(
            """
            UPDATE bifrost_recovery_control.local_bucket_gate
            SET accepting_writes = false, updated_at = clock_timestamp()
            WHERE cell_id = $1 AND bucket_id = $2 AND epoch = $3
            """,
            tx.Connection!,
            tx))
        {
            fence.Parameters.AddWithValue(sourceCell);
            fence.Parameters.AddWithValue(bucketId);
            fence.Parameters.AddWithValue(expectedEpoch);
            if (await fence.ExecuteNonQueryAsync(ct) != 1)
            {
                throw new InvalidOperationException($"Cannot seal source gate for '{bucketId}' at epoch {expectedEpoch}.");
            }
        }

        string stateJson;
        int uncertainCharges;
        await using (var readGate = new NpgsqlCommand(
            """
            SELECT state_payload::text, uncertain_work_charges
            FROM bifrost_recovery_control.local_bucket_gate
            WHERE cell_id = $1 AND bucket_id = $2
            """,
            tx.Connection!,
            tx))
        {
            readGate.Parameters.AddWithValue(sourceCell);
            readGate.Parameters.AddWithValue(bucketId);
            await using var r = await readGate.ExecuteReaderAsync(ct);
            await r.ReadAsync(ct);
            stateJson = r.GetString(0);
            uncertainCharges = r.GetInt32(1);
        }

        var writes = new List<(Guid, long, string)>();
        await using (var readLog = new NpgsqlCommand(
            """
            SELECT write_id, epoch, payload
            FROM bifrost_recovery_control.bucket_write_log
            WHERE bucket_id = $1
            ORDER BY write_id ASC
            """,
            tx.Connection!,
            tx))
        {
            readLog.Parameters.AddWithValue(bucketId);
            await using var r = await readLog.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                writes.Add((r.GetGuid(0), r.GetInt64(1), r.GetString(2)));
            }
        }

        string digest = ComputeBucketSnapshotDigest(bucketId, expectedEpoch, stateJson, uncertainCharges, writes);

        await using (var updDir = new NpgsqlCommand(
            """
            UPDATE bifrost_recovery_control.bucket_directory
            SET phase = 2, snapshot_digest = $3, updated_at = clock_timestamp()
            WHERE bucket_id = $1 AND epoch = $2 AND phase IN (1, 2)
            """,
            tx.Connection!,
            tx))
        {
            updDir.Parameters.AddWithValue(bucketId);
            updDir.Parameters.AddWithValue(expectedEpoch);
            updDir.Parameters.AddWithValue(digest);
            await updDir.ExecuteNonQueryAsync(ct);
        }

        return new BucketSnapshotBundle(bucketId, expectedEpoch, stateJson, uncertainCharges, writes, digest);
    }

    /// <summary>
    /// Copies the verified snapshot bundle onto the target cell (still disabled until Decide + Enable)
    /// and advances the directory to <see cref="BucketMovePhase.Copied"/>.
    /// </summary>
    internal static async Task CopyVerifiedBucketSnapshotAsync(
        NpgsqlTransaction targetTx,
        NpgsqlTransaction directoryTx,
        string targetCell,
        BucketSnapshotBundle bundle,
        CancellationToken ct = default)
    {
        string recomputed = ComputeBucketSnapshotDigest(
            bundle.BucketId,
            bundle.SourceEpoch,
            bundle.StateJson,
            bundle.UncertainWorkCharges,
            bundle.Writes);
        if (!string.Equals(recomputed, bundle.SnapshotDigest, StringComparison.Ordinal))
        {
            throw new InvalidOperationException("Bucket snapshot digest verification failed during Copy.");
        }

        await using (var upsertGate = new NpgsqlCommand(
            """
            INSERT INTO bifrost_recovery_control.local_bucket_gate
                (cell_id, bucket_id, epoch, accepting_writes, snapshot_digest, state_payload, uncertain_work_charges)
            VALUES ($1, $2, $3, false, $4, $5::jsonb, $6)
            ON CONFLICT (cell_id, bucket_id) DO UPDATE
                SET epoch = EXCLUDED.epoch,
                    accepting_writes = false,
                    snapshot_digest = EXCLUDED.snapshot_digest,
                    state_payload = EXCLUDED.state_payload,
                    uncertain_work_charges = EXCLUDED.uncertain_work_charges,
                    updated_at = clock_timestamp()
            """,
            targetTx.Connection!,
            targetTx))
        {
            upsertGate.Parameters.AddWithValue(targetCell);
            upsertGate.Parameters.AddWithValue(bundle.BucketId);
            upsertGate.Parameters.AddWithValue(bundle.SourceEpoch + 1);
            upsertGate.Parameters.AddWithValue(bundle.SnapshotDigest);
            upsertGate.Parameters.AddWithValue(bundle.StateJson);
            upsertGate.Parameters.AddWithValue(bundle.UncertainWorkCharges);
            await upsertGate.ExecuteNonQueryAsync(ct);
        }

        foreach ((Guid writeId, long epoch, string payload) in bundle.Writes)
        {
            await using var insLog = new NpgsqlCommand(
                """
                INSERT INTO bifrost_recovery_control.bucket_write_log (bucket_id, write_id, cell_id, epoch, payload)
                VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (bucket_id, write_id) DO NOTHING
                """,
                targetTx.Connection!,
                targetTx);
            insLog.Parameters.AddWithValue(bundle.BucketId);
            insLog.Parameters.AddWithValue(writeId);
            insLog.Parameters.AddWithValue(targetCell);
            insLog.Parameters.AddWithValue(epoch);
            insLog.Parameters.AddWithValue(payload);
            await insLog.ExecuteNonQueryAsync(ct);
        }

        await using var updDir = new NpgsqlCommand(
            """
            UPDATE bifrost_recovery_control.bucket_directory
            SET phase = 3, updated_at = clock_timestamp()
            WHERE bucket_id = $1 AND epoch = $2 AND phase IN (2, 3) AND snapshot_digest = $3
            """,
            directoryTx.Connection!,
            directoryTx);
        updDir.Parameters.AddWithValue(bundle.BucketId);
        updDir.Parameters.AddWithValue(bundle.SourceEpoch);
        updDir.Parameters.AddWithValue(bundle.SnapshotDigest);
        await updDir.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Executes the single atomic CAS flipping ownership from epoch <c>e</c> to <c>e + 1</c>.
    /// </summary>
    internal static async Task<(bool Decided, long Epoch, string Owner)> DecideBucketMoveCasAsync(
        NpgsqlTransaction directoryTx,
        string bucketId,
        long expectedEpoch,
        string expectedTargetCell,
        string snapshotDigest,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT o_decided, o_epoch, o_owner FROM bifrost_recovery_control.bucket_move_cas_decide($1, $2, $3, $4)",
            directoryTx.Connection!,
            directoryTx);
        cmd.Parameters.AddWithValue(bucketId);
        cmd.Parameters.AddWithValue(expectedEpoch);
        cmd.Parameters.AddWithValue(expectedTargetCell);
        cmd.Parameters.AddWithValue(snapshotDigest);

        await using var r = await cmd.ExecuteReaderAsync(ct);
        await r.ReadAsync(ct);
        return (r.GetBoolean(0), r.GetInt64(1), r.GetString(2));
    }

    internal static async Task EnableBucketTargetAsync(
        NpgsqlTransaction targetTx,
        NpgsqlTransaction directoryTx,
        string bucketId,
        string targetCell,
        long newEpoch,
        CancellationToken ct = default)
    {
        await using (var open = new NpgsqlCommand(
            """
            UPDATE bifrost_recovery_control.local_bucket_gate
            SET accepting_writes = true, updated_at = clock_timestamp()
            WHERE cell_id = $1 AND bucket_id = $2 AND epoch = $3
            """,
            targetTx.Connection!,
            targetTx))
        {
            open.Parameters.AddWithValue(targetCell);
            open.Parameters.AddWithValue(bucketId);
            open.Parameters.AddWithValue(newEpoch);
            if (await open.ExecuteNonQueryAsync(ct) != 1)
            {
                throw new InvalidOperationException($"Cannot enable target gate for '{bucketId}' at epoch {newEpoch}.");
            }
        }

        await using var updDir = new NpgsqlCommand(
            """
            UPDATE bifrost_recovery_control.bucket_directory
            SET phase = 0, updated_at = clock_timestamp()
            WHERE bucket_id = $1 AND owner_cell = $2 AND epoch = $3 AND phase IN (4, 0)
            """,
            directoryTx.Connection!,
            directoryTx);
        updDir.Parameters.AddWithValue(bucketId);
        updDir.Parameters.AddWithValue(targetCell);
        updDir.Parameters.AddWithValue(newEpoch);
        await updDir.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Recovers a bucket from a promoted PostgreSQL replica's protected prefix.
    /// Refuses promotion when <paramref name="authorityPromotedReplica"/> is false (connectivity loss alone
    /// never starts a second writer!). Keeps <c>uncertain_work_charges</c> charged until reconciliation.
    /// </summary>
    internal static async Task<BucketRecoveryResult> RecoverBucketFromProtectedPrefixAsync(
        NpgsqlTransaction promotedDbTx,
        string bucketId,
        string promotedCell,
        bool authorityPromotedReplica,
        int uncertainPhysicalWorkCount,
        CancellationToken ct = default)
    {
        if (!authorityPromotedReplica)
        {
            return new BucketRecoveryResult(
                false,
                0,
                uncertainPhysicalWorkCount,
                "Connectivity loss alone never starts a second writer without durable replica promotion.");
        }

        bool inRecovery;
        string currentLsn;
        await using (var recCheck = new NpgsqlCommand(
            "SELECT pg_is_in_recovery(), CASE WHEN pg_is_in_recovery() THEN COALESCE(pg_last_wal_replay_lsn()::text, '') ELSE pg_current_wal_lsn()::text END",
            promotedDbTx.Connection!,
            promotedDbTx))
        {
            await using var r = await recCheck.ExecuteReaderAsync(ct);
            await r.ReadAsync(ct);
            inRecovery = r.GetBoolean(0);
            currentLsn = r.GetString(1);
        }

        if (inRecovery)
        {
            return new BucketRecoveryResult(false, 0, uncertainPhysicalWorkCount, "Database is still a read-only standby in recovery.");
        }

        long nextEpoch;
        await using (var bumpDir = new NpgsqlCommand(
            """
            UPDATE bifrost_recovery_control.bucket_directory
            SET owner_cell = $2,
                epoch = epoch + 1,
                phase = 0,
                target_cell = NULL,
                protected_lsn = $3,
                updated_at = clock_timestamp()
            WHERE bucket_id = $1
            RETURNING epoch
            """,
            promotedDbTx.Connection!,
            promotedDbTx))
        {
            bumpDir.Parameters.AddWithValue(bucketId);
            bumpDir.Parameters.AddWithValue(promotedCell);
            bumpDir.Parameters.AddWithValue(currentLsn);
            nextEpoch = Convert.ToInt64(await bumpDir.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
        }

        await using (var fenceOld = new NpgsqlCommand(
            """
            UPDATE bifrost_recovery_control.local_bucket_gate
            SET accepting_writes = false, updated_at = clock_timestamp()
            WHERE bucket_id = $1
            """,
            promotedDbTx.Connection!,
            promotedDbTx))
        {
            fenceOld.Parameters.AddWithValue(bucketId);
            await fenceOld.ExecuteNonQueryAsync(ct);
        }

        await using (var openPromoted = new NpgsqlCommand(
            """
            INSERT INTO bifrost_recovery_control.local_bucket_gate
                (cell_id, bucket_id, epoch, accepting_writes, state_payload, uncertain_work_charges)
            VALUES ($1, $2, $3, true, '{}'::jsonb, $4)
            ON CONFLICT (cell_id, bucket_id) DO UPDATE
                SET epoch = EXCLUDED.epoch,
                    accepting_writes = true,
                    uncertain_work_charges = bifrost_recovery_control.local_bucket_gate.uncertain_work_charges + EXCLUDED.uncertain_work_charges,
                    updated_at = clock_timestamp()
            """,
            promotedDbTx.Connection!,
            promotedDbTx))
        {
            openPromoted.Parameters.AddWithValue(promotedCell);
            openPromoted.Parameters.AddWithValue(bucketId);
            openPromoted.Parameters.AddWithValue(nextEpoch);
            openPromoted.Parameters.AddWithValue(uncertainPhysicalWorkCount);
            await openPromoted.ExecuteNonQueryAsync(ct);
        }

        int remainingCharges;
        await using (var readCharges = new NpgsqlCommand(
            "SELECT uncertain_work_charges FROM bifrost_recovery_control.local_bucket_gate WHERE cell_id = $1 AND bucket_id = $2",
            promotedDbTx.Connection!,
            promotedDbTx))
        {
            readCharges.Parameters.AddWithValue(promotedCell);
            readCharges.Parameters.AddWithValue(bucketId);
            remainingCharges = Convert.ToInt32(await readCharges.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
        }

        return new BucketRecoveryResult(true, nextEpoch, remainingCharges, null);
    }

    internal static async Task<int> ReconcileUncertainBucketWorkAsync(
        NpgsqlTransaction tx,
        string cellId,
        string bucketId,
        int reconciledCount,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_recovery_control.local_bucket_gate
            SET uncertain_work_charges = greatest(0, uncertain_work_charges - $3),
                updated_at = clock_timestamp()
            WHERE cell_id = $1 AND bucket_id = $2
            RETURNING uncertain_work_charges
            """,
            tx.Connection!,
            tx);
        cmd.Parameters.AddWithValue(cellId);
        cmd.Parameters.AddWithValue(bucketId);
        cmd.Parameters.AddWithValue(reconciledCount);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    internal static async Task<int> ReadBucketWriteCountAsync(
        NpgsqlTransaction tx,
        string bucketId,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::integer FROM bifrost_recovery_control.bucket_write_log WHERE bucket_id = $1",
            tx.Connection!,
            tx);
        cmd.Parameters.AddWithValue(bucketId);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    internal static async Task<int> ReadBucketUncertainChargesAsync(
        NpgsqlTransaction tx,
        string cellId,
        string bucketId,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT uncertain_work_charges FROM bifrost_recovery_control.local_bucket_gate WHERE cell_id = $1 AND bucket_id = $2",
            tx.Connection!,
            tx);
        cmd.Parameters.AddWithValue(cellId);
        cmd.Parameters.AddWithValue(bucketId);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    internal static async Task<IReadOnlyList<BucketDirectoryEntry>> ReadAllBucketDirectoryEntriesAsync(
        NpgsqlTransaction tx,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT bucket_id, owner_cell, epoch, phase, target_cell, snapshot_digest, protected_lsn
            FROM bifrost_recovery_control.bucket_directory
            ORDER BY bucket_id
            """,
            tx.Connection!,
            tx);

        var entries = new List<BucketDirectoryEntry>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            entries.Add(new BucketDirectoryEntry(
                reader.GetString(0),
                reader.GetString(1),
                reader.GetInt64(2),
                (BucketMovePhase)reader.GetInt16(3),
                await reader.IsDBNullAsync(4, ct) ? null : reader.GetString(4),
                await reader.IsDBNullAsync(5, ct) ? null : reader.GetString(5),
                await reader.IsDBNullAsync(6, ct) ? null : reader.GetString(6)));
        }

        return entries;
    }

    /// <summary>
    /// Derives the canonical execution domain from a workflow scope (<c>"{domain}:{localScope}"</c>),
    /// falling back to <paramref name="defaultDomain"/> when unprefixed (Revision 14 Section 3.1).
    /// </summary>
    internal static string DeriveExecutionDomain(string scope, string defaultDomain = "default")
    {
        if (!string.IsNullOrEmpty(scope))
        {
            int colon = scope.IndexOf(':', StringComparison.Ordinal);
            if (colon > 0)
            {
                return scope[..colon];
            }
        }

        return defaultDomain;
    }

    /// <summary>
    /// Derives the canonical logical bucket identifier <c>"bkt-XXXX"</c> from length-prefixed UTF-8 SHA-256
    /// of <c>(tenant, domain)</c> modulo <paramref name="bucketCount"/> (Revision 14 Section 3.1).
    /// </summary>
    internal static string ComputeLogicalBucketId(string tenant, string domain, int bucketCount = 256)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenant);
        ArgumentException.ThrowIfNullOrEmpty(domain);
        ArgumentOutOfRangeException.ThrowIfLessThan(bucketCount, 1);

        int tenantBytes = Encoding.UTF8.GetByteCount(tenant);
        int domainBytes = Encoding.UTF8.GetByteCount(domain);
        string canonical = string.Create(
            System.Globalization.CultureInfo.InvariantCulture,
            $"{tenantBytes}:{tenant}|{domainBytes}:{domain}");
        Span<byte> digest = stackalloc byte[32];
        SHA256.HashData(Encoding.UTF8.GetBytes(canonical), digest);
        ulong value = System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(digest);
        ulong bucketIndex = value % (ulong)bucketCount;
        return string.Create(System.Globalization.CultureInfo.InvariantCulture, $"bkt-{bucketIndex:D4}");
    }
}

/// <summary>Immutable sorted bucket-epoch claim attached to fenced kernel SQL batches.</summary>
internal sealed record BucketEpochFenceClaim(
    string CellId,
    string[] BucketIds,
    long[] ExpectedEpochs);

/// <summary>Raised when PostgreSQL <c>require_bucket_epoch_v1</c> rejects a stale or sealed bucket writer (<c>BFR02</c>).</summary>
internal sealed class BucketEpochFenceException(string message, Exception? innerException = null)
    : InvalidOperationException(message, innerException);

/// <summary>
/// Lock-free in-memory cache of active bucket ownership directory entries, allowing HTTP endpoint
/// and <see cref="WorkflowKernel"/> batch epoch fencing to execute with zero extra database round-trips.
/// </summary>
internal sealed class BucketEpochDirectoryCache
{
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, BucketDirectoryEntry> entries =
        new(StringComparer.Ordinal);
    private CachedLocalClaim? cachedLocalClaim;

    internal int Count => this.entries.Count;

    internal bool TryGet(string bucketId, out BucketDirectoryEntry entry) =>
        this.entries.TryGetValue(bucketId, out entry!);

    internal void Upsert(BucketDirectoryEntry entry)
    {
        ArgumentNullException.ThrowIfNull(entry);
        this.entries[entry.BucketId] = entry;
        Volatile.Write(ref this.cachedLocalClaim, null);
    }

    internal bool TryRemove(string bucketId)
    {
        bool removed = this.entries.TryRemove(bucketId, out _);
        if (removed)
        {
            Volatile.Write(ref this.cachedLocalClaim, null);
        }

        return removed;
    }

    internal BucketEpochFenceClaim? GetActiveLocalFenceClaim(string localCellId)
    {
        if (this.entries.IsEmpty || string.IsNullOrEmpty(localCellId))
        {
            return null;
        }

        CachedLocalClaim? snapshot = Volatile.Read(ref this.cachedLocalClaim);
        if (snapshot is not null && string.Equals(snapshot.CellId, localCellId, StringComparison.Ordinal))
        {
            return snapshot.Claim;
        }

        var owned = new List<BucketDirectoryEntry>();
        foreach (BucketDirectoryEntry entry in this.entries.Values)
        {
            if (string.Equals(entry.OwnerCell, localCellId, StringComparison.Ordinal))
            {
                owned.Add(entry);
            }
        }

        BucketEpochFenceClaim? built = null;
        if (owned.Count > 0)
        {
            owned.Sort(static (a, b) => string.CompareOrdinal(a.BucketId, b.BucketId));
            var ids = new string[owned.Count];
            var epochs = new long[owned.Count];
            for (int i = 0; i < owned.Count; i++)
            {
                ids[i] = owned[i].BucketId;
                epochs[i] = owned[i].Epoch;
            }

            built = new BucketEpochFenceClaim(localCellId, ids, epochs);
        }

        Volatile.Write(ref this.cachedLocalClaim, new CachedLocalClaim(localCellId, built));
        return built;
    }

    internal async Task RefreshAsync(NpgsqlDataSource controlSource, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(controlSource);
        try
        {
            await using var conn = await controlSource.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);
            IReadOnlyList<BucketDirectoryEntry> all = await WorkflowKernel.ReadAllBucketDirectoryEntriesAsync(tx, ct);
            await tx.CommitAsync(ct);

            var live = new HashSet<string>(all.Count, StringComparer.Ordinal);
            for (int i = 0; i < all.Count; i++)
            {
                BucketDirectoryEntry entry = all[i];
                live.Add(entry.BucketId);
                this.entries[entry.BucketId] = entry;
            }

            foreach (string existing in this.entries.Keys)
            {
                if (!live.Contains(existing))
                {
                    this.entries.TryRemove(existing, out _);
                }
            }

            Volatile.Write(ref this.cachedLocalClaim, null);
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InvalidSchemaName)
        {
        }
    }

    private sealed record CachedLocalClaim(string CellId, BucketEpochFenceClaim? Claim);
}
