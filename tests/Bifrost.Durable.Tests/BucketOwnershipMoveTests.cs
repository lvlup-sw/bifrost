// =============================================================================
// <copyright file="BucketOwnershipMoveTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Text.Json;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Schema;
using Npgsql;

namespace Bifrost.Durable.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed class BucketOwnershipMoveTests
{
    [Test]
    public async Task BucketOwnershipMovePreservesSingleWriterZeroLostWritesAndUncertainChargesAcrossInterruptions(CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")
            ?? Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_RECOVERY_CONTROL_TEST_CONN or BIFROST_ALLOCATION_TEST_CONN.");
        }

        string dbDir = $"bifrost_bdir_{Guid.NewGuid():N}"[..31];
        string dbTarget = $"bifrost_btgt_{Guid.NewGuid():N}"[..31];
        bool createdDir = false;
        bool createdTarget = false;
        NpgsqlDataSource? dsDir = null;
        NpgsqlDataSource? dsTarget = null;

        try
        {
            await CreateDatabaseAsync(baseConn, dbDir, ct);
            createdDir = true;
            await CreateDatabaseAsync(baseConn, dbTarget, ct);
            createdTarget = true;

            dsDir = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(baseConn) { Database = dbDir }.ConnectionString);
            dsTarget = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(baseConn) { Database = dbTarget }.ConnectionString);
            foreach (NpgsqlDataSource ds in new[] { dsDir, dsTarget })
            {
                await using var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct);
                var conn = connScope.Connection;
                await using var tx = await conn.BeginTransactionAsync(ct);
                await SchemaMigrator.ApplyAsync("control", SchemaMigrator.CurrentTarget("control"), tx, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            const string bucket = "bucket-07";
            const string cellA = "cell-a";
            const string cellB = "cell-b";
            var frames = new List<int[]>();

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsDir, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await WorkflowKernel.InitializeBucketAsync(tx, bucket, cellA, """{"cursor":10}""", uncertainWorkCharges: 2, ct);
                Guid w1Id = Guid.CreateVersion7();
                BucketFencedWriteResult w1 = await WorkflowKernel.BucketFencedWriteAsync(tx, cellA, bucket, 1, w1Id, "ack-1", ct);
                BucketFencedWriteResult w1Replay = await WorkflowKernel.BucketFencedWriteAsync(tx, cellA, bucket, 1, w1Id, "ack-1", ct);
                BucketFencedWriteResult w1Conflict = await WorkflowKernel.BucketFencedWriteAsync(tx, cellA, bucket, 1, w1Id, "ack-tampered", ct);
                BucketFencedWriteResult w2 = await WorkflowKernel.BucketFencedWriteAsync(tx, cellA, bucket, 1, Guid.CreateVersion7(), "ack-2", ct);
                await Assert.That(w1.Accepted).IsTrue();
                await Assert.That(w1Replay.Accepted).IsTrue();
                await Assert.That(w1Replay.Duplicate).IsTrue();
                await Assert.That(w1Conflict.Accepted).IsFalse();
                await Assert.That(w1Conflict.Duplicate).IsTrue();
                await Assert.That(w2.Accepted).IsTrue();
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            frames.Add([1, 0, 1, 0, 2, 2]);

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsDir, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await Assert.That(await WorkflowKernel.PrepareBucketMoveAsync(tx, bucket, 1, cellB, ct)).IsTrue();
                await Assert.That(await WorkflowKernel.PrepareBucketMoveAsync(tx, bucket, 1, cellB, ct)).IsTrue();
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            BucketSnapshotBundle snapshot;
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsDir, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                snapshot = await WorkflowKernel.SealBucketSourceAsync(tx, bucket, cellA, 1, ct);
                BucketFencedWriteResult delayedOld = await WorkflowKernel.BucketFencedWriteAsync(tx, cellA, bucket, 1, Guid.CreateVersion7(), "late-old", ct);
                await Assert.That(delayedOld.Accepted).IsFalse();
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            frames.Add([1, 2, 0, 0, snapshot.Writes.Count, snapshot.UncertainWorkCharges]);

            await using (var connTargetScope = await WorkflowConnectionScope.OpenAsync(dsTarget, ct))
            await using (var txTarget = await connTargetScope.Connection.BeginTransactionAsync(ct))
            await using (var connDirScope = await WorkflowConnectionScope.OpenAsync(dsDir, ct))
            await using (var txDir = await connDirScope.Connection.BeginTransactionAsync(ct))
            {
                await WorkflowKernel.CopyVerifiedBucketSnapshotAsync(txTarget, txDir, cellB, snapshot, ct);
                BucketFencedWriteResult prematureTarget = await WorkflowKernel.BucketFencedWriteAsync(txTarget, cellB, bucket, 2, Guid.CreateVersion7(), "too-early", ct);
                await Assert.That(prematureTarget.Accepted).IsFalse();
                await FencedCommit.CommitOnceAsync(txTarget, ct);
                await FencedCommit.CommitOnceAsync(txDir, ct);
            }

            frames.Add([1, 3, 0, 0, 2, 2]);

            CommittedMoveReceipt moveReceipt;
            await using (var connDirScope = await WorkflowConnectionScope.OpenAsync(dsDir, ct))
            await using (var txDir = await connDirScope.Connection.BeginTransactionAsync(ct))
            {
                (bool decided, long newEpoch, string newOwner, CommittedMoveReceipt? receipt) =
                    await WorkflowKernel.DecideBucketMoveCasAsync(txDir, bucket, 1, cellB, snapshot.SnapshotDigest, ct);
                await Assert.That(decided).IsTrue();
                await Assert.That(newEpoch).IsEqualTo(2L);
                await Assert.That(newOwner).IsEqualTo(cellB);
                await Assert.That(receipt.HasValue).IsTrue();
                moveReceipt = receipt!.Value;

                (bool staleReplay, long stillEpoch, _, CommittedMoveReceipt? staleReceipt) =
                    await WorkflowKernel.DecideBucketMoveCasAsync(txDir, bucket, 1, cellB, snapshot.SnapshotDigest, ct);
                await Assert.That(staleReplay).IsFalse();
                await Assert.That(stillEpoch).IsEqualTo(2L);
                await Assert.That(staleReceipt.HasValue).IsFalse();
                await FencedCommit.CommitOnceAsync(txDir, ct);
            }

            frames.Add([2, 4, 0, 0, 2, 2]);

            await using (var connTargetScope = await WorkflowConnectionScope.OpenAsync(dsTarget, ct))
            await using (var txTarget = await connTargetScope.Connection.BeginTransactionAsync(ct))
            await using (var connDirScope = await WorkflowConnectionScope.OpenAsync(dsDir, ct))
            await using (var txDir = await connDirScope.Connection.BeginTransactionAsync(ct))
            {
                await WorkflowKernel.EnableBucketTargetAsync(txTarget, txDir, moveReceipt, ct);

                BucketFencedWriteResult staleEpochOnTarget = await WorkflowKernel.BucketFencedWriteAsync(txTarget, cellB, bucket, 1, Guid.CreateVersion7(), "stale-e1", ct);
                await Assert.That(staleEpochOnTarget.Accepted).IsFalse();

                BucketFencedWriteResult freshWrite = await WorkflowKernel.BucketFencedWriteAsync(txTarget, cellB, bucket, 2, Guid.CreateVersion7(), "ack-3", ct);
                await Assert.That(freshWrite.Accepted).IsTrue();

                int targetWrites = await WorkflowKernel.ReadBucketWriteCountAsync(txTarget, bucket, ct);
                int remainingUncertain = await WorkflowKernel.ReadBucketUncertainChargesAsync(txTarget, cellB, bucket, ct);
                await Assert.That(targetWrites).IsEqualTo(3);
                await Assert.That(remainingUncertain).IsEqualTo(2);

                BucketRecoveryResult refusedSplit = await WorkflowKernel.RecoverBucketFromProtectedPrefixAsync(
                    txTarget,
                    txDir,
                    bucket,
                    "cell-c",
                    authorityPromotedReplica: false,
                    uncertainPhysicalWorkCount: 2,
                    ct);
                await Assert.That(refusedSplit.Promoted).IsFalse();

                int afterReconcile = await WorkflowKernel.ReconcileUncertainBucketWorkAsync(txTarget, cellB, bucket, 2, ct);
                await Assert.That(afterReconcile).IsEqualTo(0);

                await WorkflowKernel.CopyVerifiedBucketSnapshotAsync(txTarget, txDir, cellB, snapshot, ct);
                int stillReconciled = await WorkflowKernel.ReadBucketUncertainChargesAsync(txTarget, cellB, bucket, ct);
                await Assert.That(stillReconciled).IsEqualTo(0);
                BucketFencedWriteResult stillOpen = await WorkflowKernel.BucketFencedWriteAsync(txTarget, cellB, bucket, 2, Guid.CreateVersion7(), "ack-4", ct);
                await Assert.That(stillOpen.Accepted).IsTrue();

                await FencedCommit.CommitOnceAsync(txTarget, ct);
                await FencedCommit.CommitOnceAsync(txDir, ct);
            }

            frames.Add([2, 0, 0, 1, 3, 0]);

            string? captureDir = Environment.GetEnvironmentVariable("BIFROST_MODEL_CAPTURE");
            if (string.IsNullOrWhiteSpace(captureDir))
            {
                return;
            }

            Directory.CreateDirectory(captureDir);
            string json = JsonSerializer.Serialize(new { kind = "bucket_move_r14", frames });
            await File.WriteAllTextAsync(Path.Combine(captureDir, "bucket_move_r14.json"), json, ct);
        }
        finally
        {
            if (dsDir is not null)
            {
                await dsDir.DisposeAsync();
            }

            if (dsTarget is not null)
            {
                await dsTarget.DisposeAsync();
            }

            if (createdDir)
            {
                await DropDatabaseAsync(baseConn, dbDir);
            }

            if (createdTarget)
            {
                await DropDatabaseAsync(baseConn, dbTarget);
            }
        }
    }

    /// <summary>
    /// Separate real PostgreSQL 16 streaming-replication failover acceptance test:
    /// runs an actual primary + streaming replica (<c>pg_basebackup -R</c>), stops the primary,
    /// executes <c>pg_ctl promote</c>, and verifies acknowledged writes survive in the protected prefix
    /// while uncertain work remains charged until explicit reconciliation (Issue #652 Item 1).
    /// </summary>
    [Test]
    public async Task RealPostgresStreamingReplicationPromotionPreservesProtectedPrefixAndUncertainCharges(CancellationToken ct)
    {
        if (!await IsDockerAvailableAsync(ct))
        {
            Skip.Test("Docker daemon is unavailable for streaming-replication failover verification.");
        }

        string suffix = Guid.NewGuid().ToString("N")[..8];
        string netName = $"bifrost_repl_net_{suffix}";
        string primaryName = $"bifrost_repl_pri_{suffix}";
        string standbyName = $"bifrost_repl_stb_{suffix}";
        int primaryPort = 15441 + (Math.Abs(suffix.GetHashCode(StringComparison.Ordinal)) % 400);
        int standbyPort = primaryPort + 1;
        Exception? primaryFailure = null;

        try
        {
            await HandleRunDockerAsync(ct, netName, primaryName, standbyName, primaryPort, standbyPort);
        }
        catch (Exception ex)
        {
            primaryFailure = ex;
            throw;
        }
        finally
        {
            var cleanupFailures = new List<string>();
            await CleanupDockerResourceAsync($"rm -f -v {standbyName} {primaryName}", cleanupFailures);
            await CleanupDockerResourceAsync($"network rm {netName}", cleanupFailures);
            if (cleanupFailures.Count > 0)
            {
                string summary = string.Join("; ", cleanupFailures);
                await Console.Error.WriteLineAsync($"Docker cleanup diagnostics: {summary}");
                if (primaryFailure is null)
                {
                    throw new InvalidOperationException($"Docker cleanup failed: {summary}");
                }
            }
        }

        static async ValueTask HandleRunDockerAsync(
            CancellationToken ct,
            string netName,
            string primaryName,
            string standbyName,
            int primaryPort,
            int standbyPort)
        {
            await RunDockerAsync($"network create {netName}", ct);
            await RunDockerAsync(
                $"run -d --name {primaryName} --network {netName} -p 127.0.0.1:{primaryPort}:5432 " +
                "-e POSTGRES_PASSWORD=postgres -e POSTGRES_HOST_AUTH_METHOD=trust postgres:16 " +
                "-c wal_level=replica -c max_wal_senders=4 -c max_replication_slots=4 -c hot_standby=on",
                ct);
            await WaitForPostgresAsync(primaryPort, ct);

            await RunDockerAsync(
                $"exec {primaryName} bash -c \"echo 'host replication all all trust' >> /var/lib/postgresql/data/pg_hba.conf && gosu postgres /usr/lib/postgresql/16/bin/pg_ctl -D /var/lib/postgresql/data reload\"",
                ct);

            string priConn = $"Host=127.0.0.1;Port={primaryPort};Database=postgres;Username=postgres;Password=postgres";
            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(priConn, ct))
            {
                var conn = connScope.Connection;
                await using var tx = await conn.BeginTransactionAsync(ct);
                await SchemaMigrator.ApplyAsync("control", SchemaMigrator.CurrentTarget("control"), tx, ct);
                await WorkflowKernel.InitializeBucketAsync(tx, "repl-bucket", "cell-primary", """{"v":1}""", uncertainWorkCharges: 0, ct);
                await WorkflowKernel.BucketFencedWriteAsync(tx, "cell-primary", "repl-bucket", 1, Guid.CreateVersion7(), "before-backup", ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await RunDockerAsync(
                $"run -d --name {standbyName} --network {netName} -p 127.0.0.1:{standbyPort}:5432 " +
                "--entrypoint bash postgres:16 -c \"" +
                "mkdir -p /var/lib/postgresql/data && rm -rf /var/lib/postgresql/data/* && " +
                "chown -R postgres:postgres /var/lib/postgresql/data && chmod 700 /var/lib/postgresql/data && " +
                $"gosu postgres pg_basebackup -h {primaryName} -U postgres -D /var/lib/postgresql/data -Fp -Xs -P -R && " +
                "exec gosu postgres postgres -D /var/lib/postgresql/data -c hot_standby=on -c listen_addresses='*'\"",
                ct);
            await WaitForPostgresAsync(standbyPort, ct);

            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(priConn, ct))
            {
                var conn = connScope.Connection;
                await using var tx = await conn.BeginTransactionAsync(ct);
                await WorkflowKernel.BucketFencedWriteAsync(tx, "cell-primary", "repl-bucket", 1, Guid.CreateVersion7(), "streamed-ack", ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            string stbConn = $"Host=127.0.0.1;Port={standbyPort};Database=postgres;Username=postgres;Password=postgres";
            bool standbyCaughtUp = false;
            for (int i = 0; i < 40; i++)
            {
                await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(stbConn, ct);
                var conn = connScope.Connection;
                await using var cmd = new NpgsqlCommand("SELECT pg_is_in_recovery(), count(*)::integer FROM bifrost_recovery_control.bucket_write_log WHERE bucket_id = 'repl-bucket'", conn);
                await using var r = await cmd.ExecuteReaderAsync(ct);
                await r.ReadAsync(ct);
                bool inRecovery = r.GetBoolean(0);
                int count = r.GetInt32(1);
                if (inRecovery && count == 2)
                {
                    standbyCaughtUp = true;
                    break;
                }

                await Task.Delay(200, ct);
            }

            if (!standbyCaughtUp)
            {
                throw new TimeoutException("Standby did not replay the streamed write within the wait budget.");
            }

            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(stbConn, ct))
            {
                var conn = connScope.Connection;
                await using var tx = await conn.BeginTransactionAsync(ct);
                BucketRecoveryResult stillStandby = await WorkflowKernel.RecoverBucketFromProtectedPrefixAsync(
                    tx, "repl-bucket", "cell-standby", authorityPromotedReplica: true, uncertainPhysicalWorkCount: 3, ct);
                await Assert.That(stillStandby.Promoted).IsFalse();
                await tx.RollbackAsync(ct);
            }

            await RunDockerAsync($"stop -t 2 {primaryName}", ct);
            await RunDockerAsync($"exec -u postgres {standbyName} /usr/lib/postgresql/16/bin/pg_ctl -D /var/lib/postgresql/data promote", ct);

            bool promotionObserved = false;
            for (int i = 0; i < 40; i++)
            {
                await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(stbConn, ct);
                var conn = connScope.Connection;
                await using var cmd = new NpgsqlCommand("SELECT pg_is_in_recovery()", conn);
                bool inRecovery = await cmd.ExecuteScalarAsync(ct) is not false;
                if (!inRecovery)
                {
                    promotionObserved = true;
                    break;
                }

                await Task.Delay(200, ct);
            }

            if (!promotionObserved)
            {
                throw new TimeoutException("Standby did not leave recovery within the wait budget.");
            }

            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(stbConn, ct))
            {
                var conn = connScope.Connection;
                await using var tx = await conn.BeginTransactionAsync(ct);
                BucketRecoveryResult promoted = await WorkflowKernel.RecoverBucketFromProtectedPrefixAsync(
                    tx, "repl-bucket", "cell-standby", authorityPromotedReplica: true, uncertainPhysicalWorkCount: 3, ct);
                await Assert.That(promoted.Promoted).IsTrue();
                await Assert.That(promoted.ActiveEpoch).IsEqualTo(2L);
                await Assert.That(promoted.UncertainWorkChargesRemaining).IsEqualTo(3);

                BucketRecoveryResult replayedPromotion = await WorkflowKernel.RecoverBucketFromProtectedPrefixAsync(
                    tx, "repl-bucket", "cell-standby", authorityPromotedReplica: true, uncertainPhysicalWorkCount: 3, ct);
                await Assert.That(replayedPromotion.Promoted).IsTrue();
                await Assert.That(replayedPromotion.ActiveEpoch).IsEqualTo(2L);
                await Assert.That(replayedPromotion.UncertainWorkChargesRemaining).IsEqualTo(3);

                string promotedState = await WorkflowKernel.ReadBucketGateStatePayloadAsync(tx, "cell-standby", "repl-bucket", ct)
                    ?? throw new InvalidOperationException("Promoted bucket gate state_payload was null.");
                using var stateDoc = JsonDocument.Parse(promotedState);
                await Assert.That(JsonSerializer.Serialize(stateDoc.RootElement)).IsEqualTo("""{"v":1}""");

                int preservedWrites = await WorkflowKernel.ReadBucketWriteCountAsync(tx, "repl-bucket", ct);
                await Assert.That(preservedWrites).IsEqualTo(2);

                BucketFencedWriteResult fencedOld = await WorkflowKernel.BucketFencedWriteAsync(tx, "cell-primary", "repl-bucket", 1, Guid.CreateVersion7(), "zombie", ct);
                await Assert.That(fencedOld.Accepted).IsFalse();
                BucketFencedWriteResult freshNew = await WorkflowKernel.BucketFencedWriteAsync(tx, "cell-standby", "repl-bucket", 2, Guid.CreateVersion7(), "post-promote", ct);
                await Assert.That(freshNew.Accepted).IsTrue();
                await FencedCommit.CommitOnceAsync(tx, ct);
            }
        }
    }

    [Test]
    public async Task KernelBatchFenceRejectsStaleOrSealedBucketWriterWithZeroExtraRtts(CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        }

        await Assert.That(WorkflowKernel.DeriveExecutionDomain("billing:inv-77", "default")).IsEqualTo("billing");
        await Assert.That(WorkflowKernel.DeriveExecutionDomain("inv-77", "default")).IsEqualTo("default");
        string bucketId = WorkflowKernel.ComputeLogicalBucketId("tenant-1", "billing", 256);
        await Assert.That(bucketId.StartsWith("bkt-", StringComparison.Ordinal)).IsTrue();
        await Assert.That(WorkflowKernel.ComputeLogicalBucketId("tenant-1", "billing", 256)).IsEqualTo(bucketId);

        string dbName = $"bifrost_bktf_{Guid.NewGuid():N}"[..31];
        bool created = false;
        NpgsqlDataSource? ds = null;

        try
        {
            await CreateDatabaseAsync(baseConn, dbName, ct);
            created = true;
            string dbConn = new NpgsqlConnectionStringBuilder(baseConn) { Database = dbName }.ConnectionString;
            ds = BifrostNpgsqlDataSourceDefaults.CreatePooled(dbConn);
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await SchemaMigrator.ApplyAsync("control", SchemaMigrator.CurrentTarget("control"), tx, ct);
                await WorkflowKernel.InitializeBucketAsync(tx, bucketId, "cell-a", "{}", 0, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            var cache = new BucketEpochDirectoryCache();
            await cache.RefreshAsync(ds, ct);

            var kernelA = new BucketFencedTestKernel(ds, "default")
            {
                BucketDirectoryCache = cache,
                LocalCellId = "cell-a",
            };

            int acceptedValue = await kernelA.ExecuteFencedProbeAsync(42, ct);
            await Assert.That(acceptedValue).IsEqualTo(42);

            BucketSnapshotBundle snap;
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                _ = await WorkflowKernel.PrepareBucketMoveAsync(tx, bucketId, 1, "cell-b", ct);
                snap = await WorkflowKernel.SealBucketSourceAsync(tx, bucketId, "cell-a", 1, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            bool rejectedWithBucketFence = false;
            try
            {
                _ = await kernelA.ExecuteFencedProbeAsync(99, ct);
            }
            catch (BucketEpochFenceException)
            {
                rejectedWithBucketFence = true;
            }

            await Assert.That(rejectedWithBucketFence).IsTrue();

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await WorkflowKernel.CopyVerifiedBucketSnapshotAsync(tx, tx, "cell-b", snap, ct);
                var (_, _, _, receipt) = await WorkflowKernel.DecideBucketMoveCasAsync(tx, bucketId, 1, "cell-b", snap.SnapshotDigest, ct);
                await WorkflowKernel.EnableBucketTargetAsync(tx, tx, receipt ?? throw new InvalidOperationException("Expected non-null value."), ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await cache.RefreshAsync(ds, ct);
            await Assert.That(cache.GetActiveLocalFenceClaim("cell-a")).IsNull();

            bool rejectedWhenZeroBucketsOwned = false;
            try
            {
                _ = await kernelA.ExecuteFencedProbeAsync(101, ct);
            }
            catch (BucketEpochFenceException)
            {
                rejectedWhenZeroBucketsOwned = true;
            }

            await Assert.That(rejectedWhenZeroBucketsOwned).IsTrue();

            const string stayingBucketId = "bkt-0007";
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await WorkflowKernel.InitializeBucketAsync(tx, stayingBucketId, "cell-a", "{}", 0, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await cache.RefreshAsync(ds, ct);
            int stayingAccepted = await kernelA.ExecuteFencedProbeForBucketAsync(77, stayingBucketId, ct);
            await Assert.That(stayingAccepted).IsEqualTo(77);

            bool rejectedMovedBucketWhileOtherOwned = false;
            try
            {
                _ = await kernelA.ExecuteFencedProbeForBucketAsync(88, bucketId, ct);
            }
            catch (BucketEpochFenceException)
            {
                rejectedMovedBucketWhileOtherOwned = true;
            }

            await Assert.That(rejectedMovedBucketWhileOtherOwned).IsTrue();
        }
        finally
        {
            if (ds is not null)
            {
                await ds.DisposeAsync();
            }

            if (created)
            {
                await DropDatabaseAsync(baseConn, dbName);
            }
        }
    }

    [Test]
    public async Task PromotionPreservesPreviousOwnerUncertainChargesAndCacheInvalidationDropsStaleEpoch(CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        }

        string dbName = $"bifrost_bktchg_{Guid.NewGuid():N}"[..31];
        bool created = false;
        NpgsqlDataSource? ds = null;

        try
        {
            await CreateDatabaseAsync(baseConn, dbName, ct);
            created = true;
            ds = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(baseConn) { Database = dbName }.ConnectionString);
            const string bucketId = "bkt-0099";
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await SeedBucketMoveAsync(bucketId, ct, connScope, tx);
            }

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                BucketRecoveryResult promotedToExisting = await WorkflowKernel.RecoverBucketFromProtectedPrefixAsync(
                    tx,
                    tx,
                    bucketId,
                    "cell-b",
                    authorityPromotedReplica: true,
                    uncertainPhysicalWorkCount: 3,
                    ct,
                    promotionId: "promo-b");
                await Assert.That(promotedToExisting.Promoted).IsTrue();
                await Assert.That(promotedToExisting.UncertainWorkChargesRemaining).IsEqualTo(5);
                int storedB = await WorkflowKernel.ReadBucketUncertainChargesAsync(tx, "cell-b", bucketId, ct);
                await Assert.That(storedB).IsEqualTo(5);

                BucketRecoveryResult promotedToFresh = await WorkflowKernel.RecoverBucketFromProtectedPrefixAsync(
                    tx,
                    tx,
                    bucketId,
                    "cell-c",
                    authorityPromotedReplica: true,
                    uncertainPhysicalWorkCount: 1,
                    ct,
                    promotionId: "promo-c");
                await Assert.That(promotedToFresh.Promoted).IsTrue();
                await Assert.That(promotedToFresh.UncertainWorkChargesRemaining).IsEqualTo(6);
                int storedC = await WorkflowKernel.ReadBucketUncertainChargesAsync(tx, "cell-c", bucketId, ct);
                await Assert.That(storedC).IsEqualTo(6);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            var cache = new BucketEpochDirectoryCache();
            cache.Upsert(new BucketDirectoryEntry(bucketId, "cell-c", 1, BucketMovePhase.Active, null, null, null));
            BucketEpochFenceClaim? first = cache.GetActiveLocalFenceClaim("cell-c");
            await Assert.That(first).IsNotNull();
            await Assert.That(first!.ExpectedEpochs[0]).IsEqualTo(1L);

            cache.Upsert(new BucketDirectoryEntry(bucketId, "cell-c", 3, BucketMovePhase.Active, null, null, null));
            BucketEpochFenceClaim? updated = cache.GetActiveLocalFenceClaim("cell-c");
            await Assert.That(updated).IsNotNull();
            await Assert.That(updated!.ExpectedEpochs[0]).IsEqualTo(3L);
        }
        finally
        {
            if (ds is not null)
            {
                await ds.DisposeAsync();
            }

            if (created)
            {
                await DropDatabaseAsync(baseConn, dbName);
            }
        }

        static async ValueTask SeedBucketMoveAsync(
            string bucketId,
            CancellationToken ct,
            WorkflowConnectionScope connScope,
            NpgsqlTransaction tx)
        {
            var conn = connScope.Connection;
            await SchemaMigrator.ApplyAsync("control", SchemaMigrator.CurrentTarget("control"), tx, ct);
            await WorkflowKernel.InitializeBucketAsync(tx, bucketId, "cell-a", """{"seq":7}""", uncertainWorkCharges: 2, ct);
            await using (var seedStale = new NpgsqlCommand(
                """
                INSERT INTO bifrost_recovery_control.local_bucket_gate
                    (cell_id, bucket_id, epoch, accepting_writes, state_payload, uncertain_work_charges)
                VALUES ('cell-b', $1, 1, false, '{"seq":1}'::jsonb, 9)
                """,
                conn,
                tx))
            {
                PgParamBuilder.For(seedStale.Parameters).Text(bucketId);
                await seedStale.ExecuteNonQueryAsync(ct);
            }

            await FencedCommit.CommitOnceAsync(tx, ct);
        }
    }

    private static async Task<bool> IsDockerAvailableAsync(CancellationToken ct)
    {
        try
        {
            var psi = new ProcessStartInfo("docker", "info")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
            };
            using Process? proc = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(psi);
            if (proc is null)
            {
                return false;
            }

            await proc.WaitForExitAsync(ct);
            return proc.ExitCode == 0;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch
        {
            return false;
        }
    }

    private static async Task RunDockerAsync(string args, CancellationToken ct)
    {
        var psi = new ProcessStartInfo("docker", args)
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        using Process proc = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(psi) ?? throw new InvalidOperationException("Failed to start docker.");
        string stdout = await proc.StandardOutput.ReadToEndAsync(ct);
        string stderr = await proc.StandardError.ReadToEndAsync(ct);
        await proc.WaitForExitAsync(ct);
        if (proc.ExitCode != 0)
        {
            throw new InvalidOperationException($"docker {args} failed ({proc.ExitCode}): {stderr} {stdout}");
        }
    }

    private static async Task CleanupDockerResourceAsync(string args, List<string> failures)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        try
        {
            var psi = new ProcessStartInfo("docker", args)
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
            };
            using Process? proc = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(psi);
            if (proc is null)
            {
                failures.Add($"docker {args}: failed to start process");
                return;
            }

            string stdout = await proc.StandardOutput.ReadToEndAsync(cts.Token);
            string stderr = await proc.StandardError.ReadToEndAsync(cts.Token);
            await proc.WaitForExitAsync(cts.Token);
            if (proc.ExitCode != 0)
            {
                failures.Add($"docker {args} exited with {proc.ExitCode}: {stderr.Trim()} {stdout.Trim()}".Trim());
            }
        }
        catch (Exception ex)
        {
            failures.Add($"docker {args} threw {ex.GetType().Name}: {ex.Message}");
        }
    }

    private static async Task WaitForPostgresAsync(int port, CancellationToken ct)
    {
        string cs = $"Host=127.0.0.1;Port={port};Database=postgres;Username=postgres;Password=postgres;Timeout=2";
        for (int i = 0; i < 60; i++)
        {
            try
            {
                await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(cs, ct);
                var conn = connScope.Connection;
                await using var cmd = new NpgsqlCommand("SELECT 1", conn);
                await cmd.ExecuteScalarAsync(ct);
                return;
            }
            catch
            {
                await Task.Delay(300, ct);
            }
        }

        throw new TimeoutException($"Timed out waiting for PostgreSQL on port {port}.");
    }

    private static async Task CreateDatabaseAsync(string baseConn, string dbName, CancellationToken ct)
    {
        await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConn, ct);
        var admin = adminScope.Connection;
        await using var cmd = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName), admin);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task DropDatabaseAsync(string baseConn, string dbName)
    {
        await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConn);
        var admin = adminScope.Connection;
        await using var term = new NpgsqlCommand(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            admin);
        PgParamBuilder.For(term.Parameters).Text(dbName);
        await term.ExecuteNonQueryAsync();
        await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(dbName)}", admin);
        await drop.ExecuteNonQueryAsync();
    }

    private sealed class BucketFencedTestKernel(NpgsqlDataSource dataSource, string pool) : WorkflowKernel
    {
        protected override NpgsqlDataSource DataSource => dataSource;

        protected override string DefaultPool => pool;

        protected override TimeSpan StepLeaseDuration => TimeSpan.FromSeconds(10);

        protected override string SerializeCarrierStubPayload(string workflowName, int workflowVersion) => "{}";

        internal async Task<int> ExecuteFencedProbeAsync(int value, CancellationToken ct)
        {
            await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct);
            var conn = connScope.Connection;
            await using var call = await this.EnterFenceAsync(ct);
            await using var cmd = new NpgsqlCommand("SELECT $1::integer", conn);
            PgParamBuilder.For(cmd.Parameters).Int(value);
            object? res = await call.ScalarStatementAsync(cmd, ct);
            return Convert.ToInt32(res, System.Globalization.CultureInfo.InvariantCulture);
        }

        internal async Task<int> ExecuteFencedProbeForBucketAsync(int value, string bucketId, CancellationToken ct)
        {
            await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct);
            var conn = connScope.Connection;
            await using var call = await this.EnterFenceAsync(ct, [bucketId]);
            await using var cmd = new NpgsqlCommand("SELECT $1::integer", conn);
            PgParamBuilder.For(cmd.Parameters).Int(value);
            object? res = await call.ScalarStatementAsync(cmd, ct);
            return Convert.ToInt32(res, System.Globalization.CultureInfo.InvariantCulture);
        }
    }
}
