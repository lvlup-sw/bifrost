// =============================================================================
// <copyright file="PostgresAllocatorTests.RecoveryFloor.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Schema;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed class PostgresAllocatorRecoveryFloorTests
{
    [Test]
    public async Task ClaimMixedFloorBatchGuaranteesRecoveryBoundUnderOrdinaryFloodAndPreservesCursor(CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        }

        var adminBuilder = new NpgsqlConnectionStringBuilder(baseConn);
        string dbName = $"bifrost_rfloor_{Guid.NewGuid():N}"[..31];
        await using (var admin = new NpgsqlConnection(adminBuilder.ConnectionString))
        {
            await admin.OpenAsync(ct);
            await using var create = new NpgsqlCommand($"CREATE DATABASE \"{dbName}\"", admin);
            await create.ExecuteNonQueryAsync(ct);
        }

        var testBuilder = new NpgsqlConnectionStringBuilder(baseConn) { Database = dbName };
        var ds = NpgsqlDataSource.Create(testBuilder.ConnectionString);
        try
        {
            await using (var conn = await ds.OpenConnectionAsync(ct))
            await using (var tx = await conn.BeginTransactionAsync(ct))
            {
                await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
                await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), tx, ct);
                await tx.CommitAsync(ct);
            }

            const string pool = "mixed-floor-pool";
            const int batchCap = 8;
            const int recoveryFloor = 3;
            var allocator = new PostgresAllocator();

            var expectedRecoveryOrder = new List<Guid>(7);
            var seededOrdinaryOrder = new List<Guid>(40);
            await using (var conn = await ds.OpenConnectionAsync(ct))
            await using (var tx = await conn.BeginTransactionAsync(ct))
            {
                await using (var seedPool = new NpgsqlCommand("INSERT INTO bifrost_allocation.pool (pool, active_count) VALUES ($1, 7) ON CONFLICT (pool) DO NOTHING", conn, tx))
                {
                    seedPool.Parameters.AddWithValue(pool);
                    await seedPool.ExecuteNonQueryAsync(ct);
                }

                for (int k = 0; k < 7; k++)
                {
                    Guid invId = Guid.CreateVersion7();
                    Guid workId = Guid.CreateVersion7();
                    Guid leaseId = Guid.CreateVersion7();
                    expectedRecoveryOrder.Add(workId);
                    await using (var gen = new NpgsqlCommand(
                        "INSERT INTO bifrost_allocation.generation (tenant, scope, generation) VALUES ($1, $2, 1) ON CONFLICT (tenant, scope) DO NOTHING",
                        conn,
                        tx))
                    {
                        gen.Parameters.AddWithValue($"rec-t-{k}");
                        gen.Parameters.AddWithValue($"rec-scope-{k}");
                        await gen.ExecuteNonQueryAsync(ct);
                    }

                    await using var ins = new NpgsqlCommand(
                        """
                        INSERT INTO bifrost_allocation.intent
                            (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                             deadline, work_id, admitted_at, lease_id, fast_lease_id, fast_claim, lease_expires_at, ever_leased)
                        VALUES ($1, $2, $3, 1, $4, $5, $6, '{}',
                                clock_timestamp() + interval '1 hour', $7,
                                clock_timestamp() - make_interval(secs => 60 - $8),
                                $9, $9, true,
                                clock_timestamp() - make_interval(secs => 30 - $8),
                                true)
                        """,
                        conn,
                        tx);
                    ins.Parameters.AddWithValue($"rec-t-{k}");
                    ins.Parameters.AddWithValue(invId);
                    ins.Parameters.AddWithValue($"rec-scope-{k}");
                    ins.Parameters.AddWithValue(pool);
                    ins.Parameters.AddWithValue($"rec-op-{k}");
                    ins.Parameters.AddWithValue(new byte[32]);
                    ins.Parameters.AddWithValue(workId);
                    ins.Parameters.AddWithValue(k);
                    ins.Parameters.AddWithValue(leaseId);
                    await ins.ExecuteNonQueryAsync(ct);
                }

                for (int j = 0; j < 40; j++)
                {
                    Guid invId = Guid.CreateVersion7();
                    seededOrdinaryOrder.Add(invId);
                    string tenant = $"ord-t-{j % 4}";
                    string scope = $"ord-scope-{j}";
                    await using (var gen = new NpgsqlCommand(
                        "INSERT INTO bifrost_allocation.generation (tenant, scope, generation) VALUES ($1, $2, 1) ON CONFLICT (tenant, scope) DO NOTHING",
                        conn,
                        tx))
                    {
                        gen.Parameters.AddWithValue(tenant);
                        gen.Parameters.AddWithValue(scope);
                        await gen.ExecuteNonQueryAsync(ct);
                    }

                    await using (var ins = new NpgsqlCommand(
                        """
                        INSERT INTO bifrost_allocation.intent
                            (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline)
                        VALUES ($1, $2, $3, 1, $4, $5, $6, '{}', clock_timestamp() + interval '1 hour')
                        """,
                        conn,
                        tx))
                    {
                        ins.Parameters.AddWithValue(tenant);
                        ins.Parameters.AddWithValue(invId);
                        ins.Parameters.AddWithValue(scope);
                        ins.Parameters.AddWithValue(pool);
                        ins.Parameters.AddWithValue($"ord-op-{j}");
                        ins.Parameters.AddWithValue(new byte[32]);
                        await ins.ExecuteNonQueryAsync(ct);
                    }

                    await using var pend = new NpgsqlCommand(
                        """
                        INSERT INTO bifrost_allocation.workflow_pending
                            (tenant, invocation_id, pool, priority, virtual_time, dispatch_rank, dispatch_deadline)
                        VALUES ($1, $2, $3, 0, 0, 0, clock_timestamp() + interval '1 hour')
                        """,
                        conn,
                        tx);
                    pend.Parameters.AddWithValue(tenant);
                    pend.Parameters.AddWithValue(invId);
                    pend.Parameters.AddWithValue(pool);
                    await pend.ExecuteNonQueryAsync(ct);
                }

                await tx.CommitAsync(ct);
            }

            var reclaimedOrder = new List<Guid>();
            var reclaimedLeases = new List<(string Tenant, Guid WorkId, Guid LeaseId)>();
            var claimedOrdinaryOrder = new List<Guid>();
            var drainObserved = new Dictionary<Guid, int>();
            var capturedFrames = new List<int[]>();
            int totalOrdinary = 0;
            int remainingOrdinary = 40;
            int remainingRecovery = 7;

            for (int drain = 1; drain <= 3; drain++)
            {
                await using var conn = await ds.OpenConnectionAsync(ct);
                await using var tx = await conn.BeginTransactionAsync(ct);
                var batch = await allocator.ClaimMixedFloorBatchAsync(tx, pool, batchCap, recoveryFloor, TimeSpan.FromMinutes(5), ct);
                await tx.CommitAsync(ct);

                var rec = batch.Where(c => c.WorkClass == LaneWorkClass.Recovery).ToList();
                var ord = batch.Where(c => c.WorkClass == LaneWorkClass.Ordinary).ToList();
                await Assert.That(batch.Count).IsEqualTo(batchCap);
                capturedFrames.Add([batchCap, recoveryFloor, remainingOrdinary, remainingRecovery, ord.Count, rec.Count, 1]);
                remainingOrdinary -= ord.Count;
                remainingRecovery -= rec.Count;
                totalOrdinary += ord.Count;
                foreach (var item in ord)
                {
                    claimedOrdinaryOrder.Add(item.InvocationId);
                }

                foreach (var item in rec)
                {
                    reclaimedOrder.Add(item.WorkId);
                    reclaimedLeases.Add((item.Tenant, item.WorkId, item.LeaseId));
                    drainObserved[item.WorkId] = drain;
                }
            }

            await Assert.That(reclaimedOrder).IsEquivalentTo(expectedRecoveryOrder, TUnit.Assertions.Enums.CollectionOrdering.Matching);
            await Assert.That(totalOrdinary).IsEqualTo(17);
            await Assert.That(claimedOrdinaryOrder).IsEquivalentTo(seededOrdinaryOrder.Take(17), TUnit.Assertions.Enums.CollectionOrdering.Matching);
            await using (var verifyConn = await ds.OpenConnectionAsync(ct))
            {
                foreach (var (recTenant, recWorkId, recLeaseId) in reclaimedLeases)
                {
                    await using var journalCmd = new NpgsqlCommand(
                        """
                        SELECT string_agg(sequence || ':' || attempt || ':' || kind || ':' || COALESCE((lease_fingerprint = sha256(uuid_send($3)))::text, ''), ',' ORDER BY sequence)
                        FROM bifrost_allocation.attempt_event
                        WHERE tenant = $1 AND work_id = $2
                        """,
                        verifyConn);
                    journalCmd.Parameters.AddWithValue(recTenant);
                    journalCmd.Parameters.AddWithValue(recWorkId);
                    journalCmd.Parameters.AddWithValue(recLeaseId);
                    string? journal = (string?)await journalCmd.ExecuteScalarAsync(ct);
                    await Assert.That(journal).IsEqualTo("1:1:1:false,2:1:2:,3:2:1:true");
                }
            }

            for (int k = 0; k < expectedRecoveryOrder.Count; k++)
            {
                int bound = (k / recoveryFloor) + 1;
                await Assert.That(drainObserved[expectedRecoveryOrder[k]]).IsLessThanOrEqualTo(bound);
            }

            string? cursorBefore;
            await using (var conn = await ds.OpenConnectionAsync(ct))
            await using (var tx = await conn.BeginTransactionAsync(ct))
            {
                cursorBefore = await allocator.ReadOrdinaryCursorAsync(tx, pool, ct);
                await Assert.That(cursorBefore).IsNotNull();
                await using (var clearPending = new NpgsqlCommand("DELETE FROM bifrost_allocation.workflow_pending WHERE pool = $1", conn, tx))
                {
                    clearPending.Parameters.AddWithValue(pool);
                    await clearPending.ExecuteNonQueryAsync(ct);
                }

                await using (var expire = new NpgsqlCommand(
                    "UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '5 seconds' WHERE pool = $1 AND work_id = ANY($2)",
                    conn,
                    tx))
                {
                    expire.Parameters.AddWithValue(pool);
                    expire.Parameters.AddWithValue(expectedRecoveryOrder.Take(4).ToArray());
                    await expire.ExecuteNonQueryAsync(ct);
                }

                await tx.CommitAsync(ct);
            }

            await using (var conn = await ds.OpenConnectionAsync(ct))
            await using (var tx = await conn.BeginTransactionAsync(ct))
            {
                var recoveryOnly = await allocator.ClaimMixedFloorBatchAsync(tx, pool, batchCap, recoveryFloor, TimeSpan.FromMinutes(5), ct);
                string? cursorAfter = await allocator.ReadOrdinaryCursorAsync(tx, pool, ct);
                await tx.CommitAsync(ct);

                await Assert.That(recoveryOnly.Count).IsEqualTo(4);
                await Assert.That(recoveryOnly.All(c => c.WorkClass == LaneWorkClass.Recovery)).IsTrue();
                await Assert.That(cursorAfter).IsEqualTo(cursorBefore);
                capturedFrames.Add([batchCap, recoveryFloor, 0, 4, 0, recoveryOnly.Count, string.Equals(cursorBefore, cursorAfter, StringComparison.Ordinal) ? 1 : 0]);
            }

            string? captureDir = Environment.GetEnvironmentVariable("BIFROST_MODEL_CAPTURE");
            if (!string.IsNullOrWhiteSpace(captureDir))
            {
                Directory.CreateDirectory(captureDir);
                string json = System.Text.Json.JsonSerializer.Serialize(new
                {
                    kind = "recovery_floor_r14",
                    frames = capturedFrames,
                });
                await File.WriteAllTextAsync(Path.Combine(captureDir, "recovery_floor_r14.json"), json, ct);
            }
        }
        finally
        {
            await ds.DisposeAsync();
            await using var admin = new NpgsqlConnection(adminBuilder.ConnectionString);
            await admin.OpenAsync();
            await using var terminate = new NpgsqlCommand(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
                admin);
            terminate.Parameters.AddWithValue(dbName);
            await terminate.ExecuteNonQueryAsync();
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{dbName}\"", admin);
            await drop.ExecuteNonQueryAsync();
        }
    }

    [Test]
    public async Task PostgresWorkDispatcherReclaimsExpiredLeasesUnderOrdinarySaturationByDefault(CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        }

        var adminBuilder = new NpgsqlConnectionStringBuilder(baseConn);
        string dbName = $"bifrost_disp_rf_{Guid.NewGuid():N}"[..31];
        await using (var admin = new NpgsqlConnection(adminBuilder.ConnectionString))
        {
            await admin.OpenAsync(ct);
            await using var create = new NpgsqlCommand($"CREATE DATABASE \"{dbName}\"", admin);
            await create.ExecuteNonQueryAsync(ct);
        }

        var testBuilder = new NpgsqlConnectionStringBuilder(baseConn) { Database = dbName };
        var ds = NpgsqlDataSource.Create(testBuilder.ConnectionString);
        try
        {
            await using (var conn = await ds.OpenConnectionAsync(ct))
            await using (var tx = await conn.BeginTransactionAsync(ct))
            {
                await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
                await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), tx, ct);
                await tx.CommitAsync(ct);
            }

            const string pool = "dispatcher-recovery-floor-pool";
            var expiredWorkIds = new HashSet<Guid>();
            var ordinaryInvIds = new HashSet<Guid>();
            await using (var conn = await ds.OpenConnectionAsync(ct))
            await using (var tx = await conn.BeginTransactionAsync(ct))
            {
                await using (var seedPool = new NpgsqlCommand("INSERT INTO bifrost_allocation.pool (pool, active_count, virtual_policy) VALUES ($1, 5, 'fifo:1') ON CONFLICT (pool) DO NOTHING", conn, tx))
                {
                    seedPool.Parameters.AddWithValue(pool);
                    await seedPool.ExecuteNonQueryAsync(ct);
                }

                for (int k = 0; k < 5; k++)
                {
                    Guid invId = Guid.CreateVersion7();
                    Guid workId = Guid.CreateVersion7();
                    Guid leaseId = Guid.CreateVersion7();
                    expiredWorkIds.Add(workId);
                    await using (var gen = new NpgsqlCommand(
                        "INSERT INTO bifrost_allocation.generation (tenant, scope, generation) VALUES ($1, $2, 1) ON CONFLICT (tenant, scope) DO NOTHING",
                        conn,
                        tx))
                    {
                        gen.Parameters.AddWithValue($"disp-rec-t-{k}");
                        gen.Parameters.AddWithValue($"disp-rec-scope-{k}");
                        await gen.ExecuteNonQueryAsync(ct);
                    }

                    await using var ins = new NpgsqlCommand(
                        """
                        INSERT INTO bifrost_allocation.intent
                            (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                             deadline, work_id, admitted_at, lease_id, lease_expires_at, ever_leased)
                        VALUES ($1, $2, $3, 1, $4, $5, $6, '{"kind":"recovery"}',
                                clock_timestamp() + interval '1 hour', $7,
                                clock_timestamp() - make_interval(secs => 60 - $8),
                                $9,
                                clock_timestamp() - make_interval(secs => 30 - $8),
                                true)
                        """,
                        conn,
                        tx);
                    ins.Parameters.AddWithValue($"disp-rec-t-{k}");
                    ins.Parameters.AddWithValue(invId);
                    ins.Parameters.AddWithValue($"disp-rec-scope-{k}");
                    ins.Parameters.AddWithValue(pool);
                    ins.Parameters.AddWithValue($"disp-rec-op-{k}");
                    ins.Parameters.AddWithValue(new byte[32]);
                    ins.Parameters.AddWithValue(workId);
                    ins.Parameters.AddWithValue(k);
                    ins.Parameters.AddWithValue(leaseId);
                    await ins.ExecuteNonQueryAsync(ct);
                }

                for (int j = 0; j < 80; j++)
                {
                    Guid invId = Guid.CreateVersion7();
                    ordinaryInvIds.Add(invId);
                    string tenant = $"disp-ord-t-{j % 4}";
                    string scope = $"disp-ord-scope-{j}";
                    await using (var gen = new NpgsqlCommand(
                        "INSERT INTO bifrost_allocation.generation (tenant, scope, generation) VALUES ($1, $2, 1) ON CONFLICT (tenant, scope) DO NOTHING",
                        conn,
                        tx))
                    {
                        gen.Parameters.AddWithValue(tenant);
                        gen.Parameters.AddWithValue(scope);
                        await gen.ExecuteNonQueryAsync(ct);
                    }

                    await using (var ins = new NpgsqlCommand(
                        """
                        INSERT INTO bifrost_allocation.intent
                            (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline)
                        VALUES ($1, $2, $3, 1, $4, $5, $6, '{"kind":"ordinary"}', clock_timestamp() + interval '1 hour')
                        """,
                        conn,
                        tx))
                    {
                        ins.Parameters.AddWithValue(tenant);
                        ins.Parameters.AddWithValue(invId);
                        ins.Parameters.AddWithValue(scope);
                        ins.Parameters.AddWithValue(pool);
                        ins.Parameters.AddWithValue($"disp-ord-op-{j}");
                        ins.Parameters.AddWithValue(new byte[32]);
                        await ins.ExecuteNonQueryAsync(ct);
                    }

                    await using var pend = new NpgsqlCommand(
                        """
                        INSERT INTO bifrost_allocation.workflow_pending
                            (tenant, invocation_id, pool, priority, virtual_time, dispatch_rank, dispatch_scope, dispatch_generation, dispatch_deadline)
                        VALUES ($1, $2, $3, 0, 0, 0, $4, 1, clock_timestamp() + interval '1 hour')
                        """,
                        conn,
                        tx);
                    pend.Parameters.AddWithValue(tenant);
                    pend.Parameters.AddWithValue(invId);
                    pend.Parameters.AddWithValue(pool);
                    pend.Parameters.AddWithValue(scope);
                    await pend.ExecuteNonQueryAsync(ct);
                }

                await tx.CommitAsync(ct);
            }

            var executionOrder = new System.Collections.Concurrent.ConcurrentQueue<(bool IsRecovery, Guid Id)>();
            var reclaimed = new System.Collections.Concurrent.ConcurrentBag<Guid>();
            var ordinaryDone = new System.Collections.Concurrent.ConcurrentBag<Guid>();
            var limits = new AllocationLimits { Pool = 64, PerTenant = 64, FirstInFirstOut = true };
            await using var dispatcher = new PostgresWorkDispatcher(
                ds,
                pool,
                limits,
                async (grant, _) =>
                {
                    await Task.Yield();
                    if (grant.RecoveredAttempt > 0)
                    {
                        executionOrder.Enqueue((true, grant.WorkId));
                        reclaimed.Add(grant.WorkId);
                    }
                    else
                    {
                        executionOrder.Enqueue((false, grant.InvocationId));
                        ordinaryDone.Add(grant.InvocationId);
                    }

                    return new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: "ok");
                },
                new PostgresWorkDispatcherOptions
                {
                    WorkerCount = 4,
                    MaxGrantBatchSize = 8,
                    EnableListenNotifyWake = false,
                });

            await dispatcher.DrainAsync(ct);

            await Assert.That(reclaimed.ToHashSet()).IsEquivalentTo(expiredWorkIds);
            await Assert.That(ordinaryDone.ToHashSet()).IsEquivalentTo(ordinaryInvIds);
            var ordered = executionOrder.ToArray();
            int lastRecoveryIndex = Array.FindLastIndex(ordered, static entry => entry.IsRecovery);
            int lastOrdinaryIndex = Array.FindLastIndex(ordered, static entry => !entry.IsRecovery);
            await Assert.That(lastRecoveryIndex).IsGreaterThanOrEqualTo(0);
            await Assert.That(lastRecoveryIndex).IsLessThan(lastOrdinaryIndex);
        }
        finally
        {
            await ds.DisposeAsync();
            await using var admin = new NpgsqlConnection(adminBuilder.ConnectionString);
            await admin.OpenAsync();
            await using var terminate = new NpgsqlCommand(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
                admin);
            terminate.Parameters.AddWithValue(dbName);
            await terminate.ExecuteNonQueryAsync();
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{dbName}\"", admin);
            await drop.ExecuteNonQueryAsync();
        }
    }
}
