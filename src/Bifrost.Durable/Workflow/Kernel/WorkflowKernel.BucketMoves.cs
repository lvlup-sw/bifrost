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
    private protected static NpgsqlConnection RequireOpenConnection(NpgsqlTransaction tx)
    {
        ArgumentNullException.ThrowIfNull(tx);
        return tx.Connection ?? throw new InvalidOperationException("The kernel transaction has no active connection.");
    }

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
        NpgsqlConnection conn = RequireOpenConnection(tx);
        await using (var dir = new NpgsqlCommand(
            """
            INSERT INTO bifrost_recovery_control.bucket_directory (bucket_id, owner_cell, epoch, phase)
            VALUES ($1, $2, 1, 0)
            ON CONFLICT (bucket_id) DO NOTHING
            """,
            conn,
            tx))
        {
            dir.Parameters.AddWithValue(bucketId);
            dir.Parameters.AddWithValue(ownerCell);
            await dir.ExecuteNonQueryAsync(ct);
        }

        string? recordedOwner;
        await using (var checkDir = new NpgsqlCommand(
            """
            SELECT owner_cell
            FROM bifrost_recovery_control.bucket_directory
            WHERE bucket_id = $1
            FOR SHARE
            """,
            conn,
            tx))
        {
            checkDir.Parameters.AddWithValue(bucketId);
            recordedOwner = await checkDir.ExecuteScalarAsync(ct) as string;
        }

        if (recordedOwner is null || !string.Equals(recordedOwner, ownerCell, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"Bucket '{bucketId}' is already owned by '{recordedOwner ?? "<missing>"}'; cannot initialize writable gate for '{ownerCell}'.");
        }

        await using var gate = new NpgsqlCommand(
            """
            INSERT INTO bifrost_recovery_control.local_bucket_gate
                (cell_id, bucket_id, epoch, accepting_writes, state_payload, uncertain_work_charges)
            VALUES ($1, $2, 1, true, $3::jsonb, $4)
            ON CONFLICT (cell_id, bucket_id) DO NOTHING
            """,
            conn,
            tx);
        gate.Parameters.AddWithValue(recordedOwner);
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
            RequireOpenConnection(tx),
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
            RequireOpenConnection(tx),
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
            RequireOpenConnection(tx),
            tx);
        cmd.Parameters.AddWithValue(bucketId);
        cmd.Parameters.AddWithValue(expectedEpoch);
        cmd.Parameters.AddWithValue(targetCell);
        return await cmd.ExecuteNonQueryAsync(ct) == 1;
    }

    /// <summary>
    /// Fences the old owner's local write gate (<c>accepting_writes = false</c>) and marks the move Sealed
    /// in the authoritative bucket directory transaction.
    /// </summary>
    internal static Task<BucketSnapshotBundle> SealBucketSourceAsync(
        NpgsqlTransaction tx,
        string bucketId,
        string sourceCell,
        long expectedEpoch,
        CancellationToken ct = default) =>
        SealBucketSourceAsync(tx, tx, bucketId, sourceCell, expectedEpoch, ct);

    internal static async Task<BucketSnapshotBundle> SealBucketSourceAsync(
        NpgsqlTransaction sourceTx,
        NpgsqlTransaction directoryTx,
        string bucketId,
        string sourceCell,
        long expectedEpoch,
        CancellationToken ct = default)
    {
        NpgsqlConnection sourceConn = RequireOpenConnection(sourceTx);
        NpgsqlConnection dirConn = RequireOpenConnection(directoryTx);

        await using (var fence = new NpgsqlCommand(
            """
            UPDATE bifrost_recovery_control.local_bucket_gate
            SET accepting_writes = false, updated_at = clock_timestamp()
            WHERE cell_id = $1 AND bucket_id = $2 AND epoch = $3
            """,
            sourceConn,
            sourceTx))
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
            sourceConn,
            sourceTx))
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
            sourceConn,
            sourceTx))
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
            WHERE bucket_id = $1 AND owner_cell = $4 AND epoch = $2 AND phase IN (1, 2)
            """,
            dirConn,
            directoryTx))
        {
            updDir.Parameters.AddWithValue(bucketId);
            updDir.Parameters.AddWithValue(expectedEpoch);
            updDir.Parameters.AddWithValue(digest);
            updDir.Parameters.AddWithValue(sourceCell);
            if (await updDir.ExecuteNonQueryAsync(ct) != 1)
            {
                throw new InvalidOperationException($"Cannot transition bucket directory '{bucketId}' to Sealed at epoch {expectedEpoch}.");
            }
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
        NpgsqlConnection targetConn = RequireOpenConnection(targetTx);
        NpgsqlConnection dirConn = RequireOpenConnection(directoryTx);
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

        string dirOwner;
        long dirEpoch;
        BucketMovePhase dirPhase;
        string? dirTarget;
        string? dirDigest;
        await using (var lockDir = new NpgsqlCommand(
            """
            SELECT owner_cell, epoch, phase, target_cell, snapshot_digest
            FROM bifrost_recovery_control.bucket_directory
            WHERE bucket_id = $1
            FOR UPDATE
            """,
            dirConn,
            directoryTx))
        {
            lockDir.Parameters.AddWithValue(bundle.BucketId);
            await using var r = await lockDir.ExecuteReaderAsync(ct);
            if (!await r.ReadAsync(ct))
            {
                throw new InvalidOperationException($"Bucket '{bundle.BucketId}' does not exist in directory.");
            }

            dirOwner = r.GetString(0);
            dirEpoch = r.GetInt64(1);
            dirPhase = (BucketMovePhase)r.GetInt16(2);
            dirTarget = await r.IsDBNullAsync(3, ct) ? null : r.GetString(3);
            dirDigest = await r.IsDBNullAsync(4, ct) ? null : r.GetString(4);
        }

        long expectedTargetEpoch = bundle.SourceEpoch + 1;
        if (dirEpoch == expectedTargetEpoch &&
            string.Equals(dirOwner, targetCell, StringComparison.Ordinal) &&
            string.Equals(dirDigest, bundle.SnapshotDigest, StringComparison.Ordinal))
        {
            return;
        }

        if (dirEpoch != bundle.SourceEpoch ||
            dirPhase is not (BucketMovePhase.Sealed or BucketMovePhase.Copied) ||
            !string.Equals(dirTarget, targetCell, StringComparison.Ordinal) ||
            !string.Equals(dirDigest, bundle.SnapshotDigest, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"Stale or mismatched Copy for bucket '{bundle.BucketId}' at source epoch {bundle.SourceEpoch} (directory epoch {dirEpoch}, phase {dirPhase}).");
        }

        bool gateAlreadyCopied = false;
        await using (var lockGate = new NpgsqlCommand(
            """
            SELECT epoch, accepting_writes, snapshot_digest
            FROM bifrost_recovery_control.local_bucket_gate
            WHERE cell_id = $1 AND bucket_id = $2
            FOR UPDATE
            """,
            targetConn,
            targetTx))
        {
            lockGate.Parameters.AddWithValue(targetCell);
            lockGate.Parameters.AddWithValue(bundle.BucketId);
            await using var r = await lockGate.ExecuteReaderAsync(ct);
            if (await r.ReadAsync(ct))
            {
                long existingEpoch = r.GetInt64(0);
                bool existingOpen = r.GetBoolean(1);
                string? existingDigest = await r.IsDBNullAsync(2, ct) ? null : r.GetString(2);
                if (existingOpen || existingEpoch > expectedTargetEpoch)
                {
                    throw new InvalidOperationException(
                        $"Target gate for '{bundle.BucketId}' on '{targetCell}' is active or newer (epoch {existingEpoch}, accepting {existingOpen}).");
                }

                gateAlreadyCopied = dirPhase == BucketMovePhase.Copied &&
                    existingEpoch == expectedTargetEpoch &&
                    string.Equals(existingDigest, bundle.SnapshotDigest, StringComparison.Ordinal);
            }
        }

        if (!gateAlreadyCopied)
        {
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
                WHERE NOT bifrost_recovery_control.local_bucket_gate.accepting_writes
                  AND bifrost_recovery_control.local_bucket_gate.epoch <= EXCLUDED.epoch
                """,
                targetConn,
                targetTx))
            {
                upsertGate.Parameters.AddWithValue(targetCell);
                upsertGate.Parameters.AddWithValue(bundle.BucketId);
                upsertGate.Parameters.AddWithValue(expectedTargetEpoch);
                upsertGate.Parameters.AddWithValue(bundle.SnapshotDigest);
                upsertGate.Parameters.AddWithValue(bundle.StateJson);
                upsertGate.Parameters.AddWithValue(bundle.UncertainWorkCharges);
                if (await upsertGate.ExecuteNonQueryAsync(ct) != 1)
                {
                    throw new InvalidOperationException($"Refused to overwrite active or newer target gate for '{bundle.BucketId}'.");
                }
            }

            await using var clearLog = new NpgsqlCommand(
                "DELETE FROM bifrost_recovery_control.bucket_write_log WHERE bucket_id = $1",
                targetConn,
                targetTx);
            clearLog.Parameters.AddWithValue(bundle.BucketId);
            await clearLog.ExecuteNonQueryAsync(ct);
        }

        foreach ((Guid writeId, long epoch, string payload) in bundle.Writes)
        {
            await using var insLog = new NpgsqlCommand(
                """
                INSERT INTO bifrost_recovery_control.bucket_write_log (bucket_id, write_id, cell_id, epoch, payload)
                VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (bucket_id, write_id) DO NOTHING
                """,
                targetConn,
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
            WHERE bucket_id = $1 AND epoch = $2 AND phase IN (2, 3) AND target_cell = $4 AND snapshot_digest = $3
            """,
            dirConn,
            directoryTx);
        updDir.Parameters.AddWithValue(bundle.BucketId);
        updDir.Parameters.AddWithValue(bundle.SourceEpoch);
        updDir.Parameters.AddWithValue(bundle.SnapshotDigest);
        updDir.Parameters.AddWithValue(targetCell);
        if (await updDir.ExecuteNonQueryAsync(ct) != 1)
        {
            throw new InvalidOperationException($"Cannot transition bucket directory '{bundle.BucketId}' to Copied.");
        }
    }

    /// <summary>
    /// Executes the single atomic CAS flipping ownership from epoch <c>e</c> to <c>e + 1</c>.
    /// </summary>
    internal static async Task<(bool Decided, long Epoch, string Owner, CommittedMoveReceipt? Receipt)> DecideBucketMoveCasAsync(
        NpgsqlTransaction directoryTx,
        string bucketId,
        long expectedEpoch,
        string expectedTargetCell,
        string snapshotDigest,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT o_decided, o_epoch, o_owner FROM bifrost_recovery_control.bucket_move_cas_decide($1, $2, $3, $4)",
            RequireOpenConnection(directoryTx),
            directoryTx);
        cmd.Parameters.AddWithValue(bucketId);
        cmd.Parameters.AddWithValue(expectedEpoch);
        cmd.Parameters.AddWithValue(expectedTargetCell);
        cmd.Parameters.AddWithValue(snapshotDigest);

        await using var r = await cmd.ExecuteReaderAsync(ct);
        await r.ReadAsync(ct);
        bool decided = r.GetBoolean(0);
        long epoch = r.GetInt64(1);
        string owner = r.GetString(2);
        CommittedMoveReceipt? receipt = decided
            ? new CommittedMoveReceipt(bucketId, owner, epoch)
            : null;
        return (decided, epoch, owner, receipt);
    }

    internal static async Task EnableBucketTargetAsync(
        NpgsqlTransaction targetTx,
        NpgsqlTransaction directoryTx,
        CommittedMoveReceipt receipt,
        CancellationToken ct = default)
    {
        if (!receipt.IsValid)
        {
            throw new ArgumentException("CommittedMoveReceipt must be minted by DecideBucketMoveCasAsync or RehydrateDecided.", nameof(receipt));
        }

        string bucketId = receipt.BucketId;
        string targetCell = receipt.TargetCell;
        long newEpoch = receipt.TargetEpoch;
        NpgsqlConnection targetConn = RequireOpenConnection(targetTx);
        NpgsqlConnection dirConn = RequireOpenConnection(directoryTx);

        await using (var lockDir = new NpgsqlCommand(
            """
            SELECT owner_cell, epoch, phase
            FROM bifrost_recovery_control.bucket_directory
            WHERE bucket_id = $1
            FOR UPDATE
            """,
            dirConn,
            directoryTx))
        {
            lockDir.Parameters.AddWithValue(bucketId);
            await using var r = await lockDir.ExecuteReaderAsync(ct);
            if (!await r.ReadAsync(ct))
            {
                throw new InvalidOperationException($"Bucket '{bucketId}' does not exist in directory.");
            }

            string recordedOwner = r.GetString(0);
            long recordedEpoch = r.GetInt64(1);
            BucketMovePhase recordedPhase = (BucketMovePhase)r.GetInt16(2);
            if (!string.Equals(recordedOwner, targetCell, StringComparison.Ordinal) ||
                recordedEpoch != newEpoch ||
                recordedPhase is not (BucketMovePhase.Decided or BucketMovePhase.Active))
            {
                throw new InvalidOperationException(
                    $"Directory authority mismatch when enabling '{bucketId}' on '{targetCell}' at epoch {newEpoch} (owner '{recordedOwner}', epoch {recordedEpoch}, phase {recordedPhase}).");
            }
        }

        await using (var open = new NpgsqlCommand(
            """
            UPDATE bifrost_recovery_control.local_bucket_gate
            SET accepting_writes = true, updated_at = clock_timestamp()
            WHERE cell_id = $1 AND bucket_id = $2 AND epoch = $3
            """,
            targetConn,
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
            dirConn,
            directoryTx);
        updDir.Parameters.AddWithValue(bucketId);
        updDir.Parameters.AddWithValue(targetCell);
        updDir.Parameters.AddWithValue(newEpoch);
        if (await updDir.ExecuteNonQueryAsync(ct) != 1)
        {
            throw new InvalidOperationException($"Cannot finalize bucket directory '{bucketId}' to Active at epoch {newEpoch}.");
        }
    }

    /// <summary>
    /// Recovers a bucket from a promoted PostgreSQL replica's protected prefix.
    /// Refuses promotion when <paramref name="authorityPromotedReplica"/> is false (connectivity loss alone
    /// never starts a second writer!). Keeps <c>uncertain_work_charges</c> charged until reconciliation.
    /// </summary>
    internal static Task<BucketRecoveryResult> RecoverBucketFromProtectedPrefixAsync(
        NpgsqlTransaction promotedDbTx,
        string bucketId,
        string promotedCell,
        bool authorityPromotedReplica,
        int uncertainPhysicalWorkCount,
        CancellationToken ct = default,
        string? promotionId = null) =>
        RecoverBucketFromProtectedPrefixAsync(
            promotedDbTx,
            promotedDbTx,
            bucketId,
            promotedCell,
            authorityPromotedReplica,
            uncertainPhysicalWorkCount,
            ct,
            promotionId);

    internal static async Task<BucketRecoveryResult> RecoverBucketFromProtectedPrefixAsync(
        NpgsqlTransaction promotedDbTx,
        NpgsqlTransaction directoryTx,
        string bucketId,
        string promotedCell,
        bool authorityPromotedReplica,
        int uncertainPhysicalWorkCount,
        CancellationToken ct = default,
        string? promotionId = null)
    {
        if (!authorityPromotedReplica)
        {
            return new BucketRecoveryResult(
                false,
                0,
                uncertainPhysicalWorkCount,
                "Connectivity loss alone never starts a second writer without durable replica promotion.");
        }

        NpgsqlConnection promotedConn = RequireOpenConnection(promotedDbTx);
        NpgsqlConnection dirConn = RequireOpenConnection(directoryTx);

        bool inRecovery;
        string currentLsn;
        await using (var recCheck = new NpgsqlCommand(
            "SELECT pg_is_in_recovery(), CASE WHEN pg_is_in_recovery() THEN COALESCE(pg_last_wal_replay_lsn()::text, '') ELSE pg_current_wal_lsn()::text END",
            promotedConn,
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

        string previousOwner;
        long currentDirEpoch;
        await using (var lockDir = new NpgsqlCommand(
            """
            SELECT owner_cell, epoch
            FROM bifrost_recovery_control.bucket_directory
            WHERE bucket_id = $1
            FOR UPDATE
            """,
            dirConn,
            directoryTx))
        {
            lockDir.Parameters.AddWithValue(bucketId);
            await using var r = await lockDir.ExecuteReaderAsync(ct);
            if (!await r.ReadAsync(ct))
            {
                throw new InvalidOperationException($"Bucket '{bucketId}' does not exist in directory.");
            }

            previousOwner = r.GetString(0);
            currentDirEpoch = r.GetInt64(1);
        }

        if (promotionId is not null)
        {
            string? recordedCell = null;
            long recordedEpoch = 0;
            int recordedRemaining = 0;
            int recordedAdded = 0;
            string recordedStateJson = "{}";
            await using (var checkReceipt = new NpgsqlCommand(
                """
                SELECT promoted_cell, active_epoch, uncertain_work_charges_remaining, added_charges, preserved_state::text
                FROM bifrost_recovery_control.bucket_promotion_receipt
                WHERE bucket_id = $1 AND promotion_id = $2
                """,
                dirConn,
                directoryTx))
            {
                checkReceipt.Parameters.AddWithValue(bucketId);
                checkReceipt.Parameters.AddWithValue(promotionId);
                await using var r = await checkReceipt.ExecuteReaderAsync(ct);
                if (await r.ReadAsync(ct))
                {
                    recordedCell = r.GetString(0);
                    recordedEpoch = r.GetInt64(1);
                    recordedRemaining = r.GetInt32(2);
                    recordedAdded = r.GetInt32(3);
                    recordedStateJson = r.GetString(4);
                }
            }

            if (recordedCell is not null)
            {
                if (!string.Equals(recordedCell, promotedCell, StringComparison.Ordinal))
                {
                    throw new InvalidOperationException(
                        $"Promotion identity '{promotionId}' for bucket '{bucketId}' is already bound to '{recordedCell}'.");
                }

                if (recordedAdded != uncertainPhysicalWorkCount)
                {
                    throw new InvalidOperationException(
                        $"Promotion identity '{promotionId}' for bucket '{bucketId}' conflicts with uncertain charge count {uncertainPhysicalWorkCount} (recorded {recordedAdded}).");
                }

                await ConvergePromotedBucketGateAsync(
                    promotedConn,
                    promotedDbTx,
                    bucketId,
                    promotedCell,
                    recordedEpoch,
                    recordedStateJson,
                    recordedRemaining,
                    ct);
                return new BucketRecoveryResult(true, recordedEpoch, recordedRemaining, null);
            }
        }
        else if (string.Equals(previousOwner, promotedCell, StringComparison.Ordinal))
        {
            string autoPrefix = $"auto:{promotedCell}:{uncertainPhysicalWorkCount}:";
            long? autoEpoch = null;
            int autoRemaining = 0;
            string autoStateJson = "{}";
            await using (var checkAuto = new NpgsqlCommand(
                """
                SELECT active_epoch, uncertain_work_charges_remaining, preserved_state::text
                FROM bifrost_recovery_control.bucket_promotion_receipt
                WHERE bucket_id = $1
                  AND promoted_cell = $2
                  AND active_epoch = $3
                  AND starts_with(promotion_id, $4)
                LIMIT 1
                """,
                dirConn,
                directoryTx))
            {
                checkAuto.Parameters.AddWithValue(bucketId);
                checkAuto.Parameters.AddWithValue(promotedCell);
                checkAuto.Parameters.AddWithValue(currentDirEpoch);
                checkAuto.Parameters.AddWithValue(autoPrefix);
                await using var r = await checkAuto.ExecuteReaderAsync(ct);
                if (await r.ReadAsync(ct))
                {
                    autoEpoch = r.GetInt64(0);
                    autoRemaining = r.GetInt32(1);
                    autoStateJson = r.GetString(2);
                }
            }

            if (autoEpoch is { } recordedAutoEpoch)
            {
                await ConvergePromotedBucketGateAsync(
                    promotedConn,
                    promotedDbTx,
                    bucketId,
                    promotedCell,
                    recordedAutoEpoch,
                    autoStateJson,
                    autoRemaining,
                    ct);
                return new BucketRecoveryResult(true, recordedAutoEpoch, autoRemaining, null);
            }
        }

        string? preservedStateJson = null;
        int preservedCharges = 0;
        await using (var readPrevState = new NpgsqlCommand(
            """
            SELECT state_payload::text, uncertain_work_charges
            FROM bifrost_recovery_control.local_bucket_gate
            WHERE bucket_id = $1 AND cell_id IN ($2, $3)
            ORDER BY CASE WHEN cell_id = $2 THEN 0 ELSE 1 END
            LIMIT 1
            """,
            promotedConn,
            promotedDbTx))
        {
            readPrevState.Parameters.AddWithValue(bucketId);
            readPrevState.Parameters.AddWithValue(previousOwner);
            readPrevState.Parameters.AddWithValue(promotedCell);
            await using var prevReader = await readPrevState.ExecuteReaderAsync(ct);
            if (await prevReader.ReadAsync(ct))
            {
                preservedStateJson = await prevReader.IsDBNullAsync(0, ct) ? null : prevReader.GetString(0);
                preservedCharges = prevReader.GetInt32(1);
            }
        }

        int totalCharges = checked(preservedCharges + uncertainPhysicalWorkCount);
        string effectiveStateJson = preservedStateJson ?? "{}";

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
            dirConn,
            directoryTx))
        {
            bumpDir.Parameters.AddWithValue(bucketId);
            bumpDir.Parameters.AddWithValue(promotedCell);
            bumpDir.Parameters.AddWithValue(currentLsn);
            object? bumped = await bumpDir.ExecuteScalarAsync(ct)
                ?? throw new InvalidOperationException($"Failed to advance directory epoch for bucket '{bucketId}'.");
            nextEpoch = Convert.ToInt64(bumped, System.Globalization.CultureInfo.InvariantCulture);
        }

        await ConvergePromotedBucketGateAsync(
            promotedConn,
            promotedDbTx,
            bucketId,
            promotedCell,
            nextEpoch,
            effectiveStateJson,
            totalCharges,
            ct);

        int remainingCharges;
        await using (var readCharges = new NpgsqlCommand(
            "SELECT uncertain_work_charges FROM bifrost_recovery_control.local_bucket_gate WHERE cell_id = $1 AND bucket_id = $2",
            promotedConn,
            promotedDbTx))
        {
            readCharges.Parameters.AddWithValue(promotedCell);
            readCharges.Parameters.AddWithValue(bucketId);
            remainingCharges = Convert.ToInt32(await readCharges.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
        }

        string effectivePromotionId = promotionId ?? $"auto:{promotedCell}:{uncertainPhysicalWorkCount}:from:{previousOwner}:{currentDirEpoch}";
        await using (var recordReceipt = new NpgsqlCommand(
            """
            INSERT INTO bifrost_recovery_control.bucket_promotion_receipt
                (bucket_id, promotion_id, promoted_cell, active_epoch, uncertain_work_charges_remaining, added_charges, preserved_state)
            VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)
            """,
            dirConn,
            directoryTx))
        {
            recordReceipt.Parameters.AddWithValue(bucketId);
            recordReceipt.Parameters.AddWithValue(effectivePromotionId);
            recordReceipt.Parameters.AddWithValue(promotedCell);
            recordReceipt.Parameters.AddWithValue(nextEpoch);
            recordReceipt.Parameters.AddWithValue(remainingCharges);
            recordReceipt.Parameters.AddWithValue(uncertainPhysicalWorkCount);
            recordReceipt.Parameters.AddWithValue(effectiveStateJson);
            await recordReceipt.ExecuteNonQueryAsync(ct);
        }

        return new BucketRecoveryResult(true, nextEpoch, remainingCharges, null);
    }

    private static async Task ConvergePromotedBucketGateAsync(
        NpgsqlConnection promotedConn,
        NpgsqlTransaction promotedDbTx,
        string bucketId,
        string promotedCell,
        long targetEpoch,
        string stateJson,
        int totalCharges,
        CancellationToken ct)
    {
        await using (var fenceOld = new NpgsqlCommand(
            """
            UPDATE bifrost_recovery_control.local_bucket_gate
            SET accepting_writes = false, updated_at = clock_timestamp()
            WHERE bucket_id = $1 AND (cell_id <> $2 OR epoch < $3)
            """,
            promotedConn,
            promotedDbTx))
        {
            fenceOld.Parameters.AddWithValue(bucketId);
            fenceOld.Parameters.AddWithValue(promotedCell);
            fenceOld.Parameters.AddWithValue(targetEpoch);
            await fenceOld.ExecuteNonQueryAsync(ct);
        }

        await using var openPromoted = new NpgsqlCommand(
            """
            INSERT INTO bifrost_recovery_control.local_bucket_gate
                (cell_id, bucket_id, epoch, accepting_writes, state_payload, uncertain_work_charges)
            VALUES ($1, $2, $3, true, $4::jsonb, $5)
            ON CONFLICT (cell_id, bucket_id) DO UPDATE
                SET epoch = EXCLUDED.epoch,
                    accepting_writes = true,
                    state_payload = EXCLUDED.state_payload,
                    uncertain_work_charges = EXCLUDED.uncertain_work_charges,
                    updated_at = clock_timestamp()
            WHERE bifrost_recovery_control.local_bucket_gate.epoch < EXCLUDED.epoch
            """,
            promotedConn,
            promotedDbTx);
        openPromoted.Parameters.AddWithValue(promotedCell);
        openPromoted.Parameters.AddWithValue(bucketId);
        openPromoted.Parameters.AddWithValue(targetEpoch);
        openPromoted.Parameters.AddWithValue(stateJson);
        openPromoted.Parameters.AddWithValue(totalCharges);
        await openPromoted.ExecuteNonQueryAsync(ct);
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
            RequireOpenConnection(tx),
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
            RequireOpenConnection(tx),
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
            RequireOpenConnection(tx),
            tx);
        cmd.Parameters.AddWithValue(cellId);
        cmd.Parameters.AddWithValue(bucketId);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    internal static async Task<string?> ReadBucketGateStatePayloadAsync(
        NpgsqlTransaction tx,
        string cellId,
        string bucketId,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT state_payload::text FROM bifrost_recovery_control.local_bucket_gate WHERE cell_id = $1 AND bucket_id = $2",
            RequireOpenConnection(tx),
            tx);
        cmd.Parameters.AddWithValue(cellId);
        cmd.Parameters.AddWithValue(bucketId);
        return await cmd.ExecuteScalarAsync(ct) as string;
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
            RequireOpenConnection(tx),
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
    private CacheState state = new(null);

    internal int Count => this.entries.Count;

    internal bool TryGet(string bucketId, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out BucketDirectoryEntry? entry) =>
        this.entries.TryGetValue(bucketId, out entry);

    internal void Upsert(BucketDirectoryEntry entry)
    {
        ArgumentNullException.ThrowIfNull(entry);
        this.entries.AddOrUpdate(
            entry.BucketId,
            static (_, incoming) => incoming,
            static (_, existing, incoming) => incoming.Epoch >= existing.Epoch ? incoming : existing,
            entry);
        Volatile.Write(ref this.state, new CacheState(null));
    }

    internal bool TryRemove(string bucketId)
    {
        bool removed = this.entries.TryRemove(bucketId, out _);
        if (removed)
        {
            Volatile.Write(ref this.state, new CacheState(null));
        }

        return removed;
    }

    internal BucketEpochFenceClaim? GetActiveLocalFenceClaim(string localCellId)
    {
        if (string.IsNullOrEmpty(localCellId))
        {
            return null;
        }

        CacheState before = Volatile.Read(ref this.state);
        if (before.Cached is { } snapshot && string.Equals(snapshot.CellId, localCellId, StringComparison.Ordinal))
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

        Interlocked.CompareExchange(
            ref this.state,
            new CacheState(new CachedLocalClaim(localCellId, built)),
            before);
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
                this.entries.AddOrUpdate(
                    entry.BucketId,
                    static (_, incoming) => incoming,
                    static (_, existing, incoming) => incoming.Epoch >= existing.Epoch ? incoming : existing,
                    entry);
            }

            var dictCollection = (ICollection<KeyValuePair<string, BucketDirectoryEntry>>)this.entries;
            foreach (KeyValuePair<string, BucketDirectoryEntry> kv in this.entries)
            {
                if (!live.Contains(kv.Key))
                {
                    dictCollection.Remove(kv);
                }
            }

            Volatile.Write(ref this.state, new CacheState(null));
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InvalidSchemaName)
        {
        }
    }

    private sealed class CacheState(CachedLocalClaim? cached)
    {
        internal CachedLocalClaim? Cached { get; } = cached;
    }

    private sealed record CachedLocalClaim(string CellId, BucketEpochFenceClaim? Claim);
}
