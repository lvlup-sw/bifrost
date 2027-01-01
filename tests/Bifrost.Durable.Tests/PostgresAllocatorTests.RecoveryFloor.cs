// =============================================================================
// <copyright file="PostgresAllocatorTests.RecoveryFloor.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Schema;
using Npgsql;
using NpgsqlTypes;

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

        var (dbName, testConnectionString, adminConnectionString) = await CreateRecoveryFloorDatabaseAsync(baseConn, "bifrost_rfloor", ct);
        var ds = BifrostNpgsqlDataSourceDefaults.CreatePooled(testConnectionString);
        try
        {
            if (await ProcessWorkflowConnectionScopeAsync(ct, ds))
            {
                return;
            }
        }
        finally
        {
            await ds.DisposeAsync();
            await DropRecoveryFloorDatabaseAsync(adminConnectionString, dbName);
        }

        static async ValueTask SeedMixedFloorAsync(
            string pool,
            CancellationToken ct,
            List<Guid> expectedRecoveryOrder,
            List<Guid> seededOrdinaryOrder,
            WorkflowConnectionScope connScope,
            NpgsqlTransaction tx)
        {
            var conn = connScope.Connection;
            await using (var seedPool = new NpgsqlCommand("INSERT INTO bifrost_allocation.pool (pool, active_count) VALUES ($1, 7) ON CONFLICT (pool) DO NOTHING", conn, tx))
            {
                PgParamBuilder.For(seedPool.Parameters).Text(pool);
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
                    PgParamBuilder.For(gen.Parameters)
                        .Text($"rec-t-{k}")
                        .Text($"rec-scope-{k}");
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
                PgParamBuilder.For(ins.Parameters)
                    .Text($"rec-t-{k}")
                    .Uuid(invId)
                    .Text($"rec-scope-{k}")
                    .Text(pool)
                    .Text($"rec-op-{k}")
                    .Bytea(new byte[32])
                    .Uuid(workId)
                    .Int(k)
                    .Uuid(leaseId);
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
                    PgParamBuilder.For(gen.Parameters)
                        .Text(tenant)
                        .Text(scope);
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
                    PgParamBuilder.For(ins.Parameters)
                        .Text(tenant)
                        .Uuid(invId)
                        .Text(scope)
                        .Text(pool)
                        .Text($"ord-op-{j}")
                        .Bytea(new byte[32]);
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
                PgParamBuilder.For(pend.Parameters)
                    .Text(tenant)
                    .Uuid(invId)
                    .Text(pool);
                await pend.ExecuteNonQueryAsync(ct);
            }

            await FencedCommit.CommitOnceAsync(tx, ct);
        }

        static async ValueTask<bool> ProcessWorkflowConnectionScopeAsync(CancellationToken ct, NpgsqlDataSource ds)
        {
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
                await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), tx, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            const string pool = "mixed-floor-pool";
            const int batchCap = 8;
            const int recoveryFloor = 3;

            var expectedRecoveryOrder = new List<Guid>(7);
            var seededOrdinaryOrder = new List<Guid>(40);
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await SeedMixedFloorAsync(pool, ct, expectedRecoveryOrder, seededOrdinaryOrder, connScope, tx);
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
                await using var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct);
                var conn = connScope.Connection;
                var batch = new List<AllocatedWorkGrant>(batchCap);
                await WorkflowKernel.ClaimMixedFloorGrantsCoreAsync(
                    conn,
                    pool,
                    batchCap,
                    recoveryFloor,
                    int.MaxValue,
                    int.MaxValue,
                    TimeSpan.FromMinutes(5),
                    batch,
                    excludedRecoveryScopePrefix: null,
                    ct);

                var rec = batch.Where(static c => c.RecoveredAttempt > 0).ToList();
                var ord = batch.Where(static c => c.RecoveredAttempt is null or 0).ToList();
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
                    var itemLease = item.Lease ?? throw new InvalidOperationException("Claimed recovery grant must carry an active lease.");
                    reclaimedLeases.Add((item.Tenant, item.WorkId, itemLease.LeaseId));
                    drainObserved[item.WorkId] = drain;
                }
            }

            await Assert.That(reclaimedOrder).IsEquivalentTo(expectedRecoveryOrder, TUnit.Assertions.Enums.CollectionOrdering.Matching);
            await Assert.That(totalOrdinary).IsEqualTo(17);
            await Assert.That(claimedOrdinaryOrder).IsEquivalentTo(seededOrdinaryOrder.Take(17), TUnit.Assertions.Enums.CollectionOrdering.Matching);
            await using (var verifyConnScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            {
                var verifyConn = verifyConnScope.Connection;
                foreach (var (recTenant, recWorkId, recLeaseId) in reclaimedLeases)
                {
                    await using var journalCmd = new NpgsqlCommand(
                        """
                        SELECT string_agg(sequence || ':' || attempt || ':' || kind || ':' || COALESCE((lease_fingerprint = sha256(uuid_send($3)))::text, ''), ',' ORDER BY sequence)
                        FROM bifrost_allocation.attempt_event
                        WHERE tenant = $1 AND work_id = $2
                        """,
                        verifyConn);
                    PgParamBuilder.For(journalCmd.Parameters)
                        .Text(recTenant)
                        .Uuid(recWorkId)
                        .Uuid(recLeaseId);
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
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                var conn = connScope.Connection;
                cursorBefore = await ReadOrdinaryCursorInTestAsync(conn, tx, pool, ct);
                await Assert.That(cursorBefore).IsNotNull();
                await using (var clearPending = new NpgsqlCommand("DELETE FROM bifrost_allocation.workflow_pending WHERE pool = $1", conn, tx))
                {
                    PgParamBuilder.For(clearPending.Parameters).Text(pool);
                    await clearPending.ExecuteNonQueryAsync(ct);
                }

                await using (var expire = new NpgsqlCommand(
                    "UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '5 seconds' WHERE pool = $1 AND work_id = ANY($2)",
                    conn,
                    tx))
                {
                    PgParamBuilder.For(expire.Parameters).Text(pool);
                    PgParamBuilder.For(expire.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(expectedRecoveryOrder.Take(4).ToArray()));
                    await expire.ExecuteNonQueryAsync(ct);
                }

                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            {
                var conn = connScope.Connection;
                var recoveryOnly = new List<AllocatedWorkGrant>(batchCap);
                await WorkflowKernel.ClaimMixedFloorGrantsCoreAsync(
                    conn,
                    pool,
                    batchCap,
                    recoveryFloor,
                    int.MaxValue,
                    int.MaxValue,
                    TimeSpan.FromMinutes(5),
                    recoveryOnly,
                    excludedRecoveryScopePrefix: null,
                    ct);
                await using var tx = await conn.BeginTransactionAsync(ct);
                string? cursorAfter = await ReadOrdinaryCursorInTestAsync(conn, tx, pool, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);

                await Assert.That(recoveryOnly.Count).IsEqualTo(4);
                await Assert.That(recoveryOnly.All(static c => c.RecoveredAttempt > 0)).IsTrue();
                await Assert.That(cursorAfter).IsEqualTo(cursorBefore);
                capturedFrames.Add([batchCap, recoveryFloor, 0, 4, 0, recoveryOnly.Count, string.Equals(cursorBefore, cursorAfter, StringComparison.Ordinal) ? 1 : 0]);
            }

            string? captureDir = Environment.GetEnvironmentVariable("BIFROST_MODEL_CAPTURE");
            if (string.IsNullOrWhiteSpace(captureDir))
            {
                return true;
            }

            Directory.CreateDirectory(captureDir);
            string json = System.Text.Json.JsonSerializer.Serialize(new
            {
                kind = "recovery_floor_r14",
                frames = capturedFrames,
            });
            await File.WriteAllTextAsync(Path.Combine(captureDir, "recovery_floor_r14.json"), json, ct);

            return false;
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task PostgresWorkDispatcherReclaimsExpiredLeasesUnderOrdinarySaturation(bool checkpointRecovery, CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        }

        var (dbName, testConnectionString, adminConnectionString) = await CreateRecoveryFloorDatabaseAsync(baseConn, "bifrost_disp_rf", ct);
        var ds = BifrostNpgsqlDataSourceDefaults.CreatePooled(testConnectionString);
        try
        {
            await ProcessWorkflowConnectionScopeAsync(checkpointRecovery, ct, ds);
        }
        finally
        {
            await ds.DisposeAsync();
            await DropRecoveryFloorDatabaseAsync(adminConnectionString, dbName);
        }

        static async ValueTask ProcessWorkflowConnectionScopeAsync(
            bool checkpointRecovery,
            CancellationToken ct,
            NpgsqlDataSource ds)
        {
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
                await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), tx, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            const string pool = "dispatcher-recovery-floor-pool";
            var expiredWorkIds = new HashSet<Guid>();
            var ordinaryInvIds = new HashSet<Guid>();
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await ProcessForAsync(checkpointRecovery, ct, expiredWorkIds, ordinaryInvIds, connScope, tx);
            }

            var executionOrder = new System.Collections.Concurrent.ConcurrentQueue<(bool IsRecovery, Guid Id)>();
            var reclaimed = new System.Collections.Concurrent.ConcurrentBag<Guid>();
            var ordinaryDone = new System.Collections.Concurrent.ConcurrentBag<Guid>();
            var limits = new AllocationLimits { Pool = 64, PerTenant = 64, FirstInFirstOut = true };
            // Force a single replacement before a mixed batch, independent of worker scheduling.
            // Roll back these claims so the dispatcher below sees the same saturated pool.
            await using (var scope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            await using (var tx = await scope.Connection.BeginTransactionAsync(ct))
            {
                await using var session = await PostgresWorkDispatcher.PreparedBatchSession.CreateAsync(
                    scope.Connection, pool, limits, topology: null, TimeSpan.FromSeconds(30), 4,
                    asynchronousGrantCommit: false, ct, excludedRecoveryScopePrefix: checkpointRecovery ? "wf:" : null);
                var grants = new List<AllocatedWorkGrant>();
                await session.ExecuteGrantAsync(2, grants, ct);
                var ordinary = grants.Single(g => ordinaryInvIds.Contains(g.InvocationId));
                var lease = ordinary.Lease ?? throw new InvalidOperationException("Expected an ordinary lease.");
                var completion = new AllocationCompletionItem(ordinary.Tenant, ordinary.WorkId, lease.LeaseId,
                    new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: "ok"));
                grants.Clear();
                int applied = await session.ExecuteHandoffAsync([completion], 1, replaceAcceptedOnly: false, grants, ct);
                await Assert.That(applied).IsEqualTo(1);
                await Assert.That(ordinaryInvIds.Contains(grants.Single().InvocationId)).IsTrue();
                grants.Clear();
                await session.ExecuteGrantAsync(2, grants, ct);
                await Assert.That(grants.Count(g => expiredWorkIds.Contains(g.WorkId))).IsEqualTo(1);
                await tx.RollbackAsync(ct);
            }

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
                    ExcludedRecoveryScopePrefix = checkpointRecovery ? "wf:" : null,
                });

            await dispatcher.DrainAsync(ct);

            await Assert.That(reclaimed.ToHashSet()).IsEquivalentTo(expiredWorkIds);
            await Assert.That(ordinaryDone.ToHashSet()).IsEquivalentTo(ordinaryInvIds);
            var ordered = executionOrder.ToArray();
            int lastRecoveryIndex = Array.FindLastIndex(ordered, static entry => entry.IsRecovery);
            int lastOrdinaryIndex = Array.FindLastIndex(ordered, static entry => !entry.IsRecovery);
            await Assert.That(lastRecoveryIndex).IsGreaterThanOrEqualTo(0);
            await Assert.That(lastRecoveryIndex).IsLessThan(lastOrdinaryIndex);

            static async ValueTask ProcessForAsync(
                bool checkpointRecovery,
                CancellationToken ct,
                HashSet<Guid> expiredWorkIds,
                HashSet<Guid> ordinaryInvIds,
                WorkflowConnectionScope connScope,
                NpgsqlTransaction tx)
            {
                var conn = connScope.Connection;
                await using (var seedPool = new NpgsqlCommand("INSERT INTO bifrost_allocation.pool (pool, active_count, virtual_policy) VALUES ($1, 5, 'fifo:1') ON CONFLICT (pool) DO NOTHING", conn, tx))
                {
                    PgParamBuilder.For(seedPool.Parameters).Text(pool);
                    await seedPool.ExecuteNonQueryAsync(ct);
                }

                for (int k = 0; k < 5; k++)
                {
                    Guid invId = Guid.CreateVersion7();
                    Guid workId = Guid.CreateVersion7();
                    Guid leaseId = Guid.CreateVersion7();
                    string scope = k == 0 ? "wf:chain@1:checkpoint" : $"disp-rec-scope-{k}";
                    if (!checkpointRecovery || k != 0)
                    {
                        expiredWorkIds.Add(workId);
                    }

                    await using (var gen = new NpgsqlCommand(
                        "INSERT INTO bifrost_allocation.generation (tenant, scope, generation) VALUES ($1, $2, 1) ON CONFLICT (tenant, scope) DO NOTHING",
                        conn,
                        tx))
                    {
                        PgParamBuilder.For(gen.Parameters)
                            .Text($"disp-rec-t-{k}")
                            .Text(scope);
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
                    PgParamBuilder.For(ins.Parameters)
                        .Text($"disp-rec-t-{k}")
                        .Uuid(invId)
                        .Text(scope)
                        .Text(pool)
                        .Text($"disp-rec-op-{k}")
                        .Bytea(new byte[32])
                        .Uuid(workId)
                        .Int(k)
                        .Uuid(leaseId);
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
                        PgParamBuilder.For(gen.Parameters)
                            .Text(tenant)
                            .Text(scope);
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
                        PgParamBuilder.For(ins.Parameters)
                            .Text(tenant)
                            .Uuid(invId)
                            .Text(scope)
                            .Text(pool)
                            .Text($"disp-ord-op-{j}")
                            .Bytea(new byte[32]);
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
                    PgParamBuilder.For(pend.Parameters)
                        .Text(tenant)
                        .Uuid(invId)
                        .Text(pool)
                        .Text(scope);
                    await pend.ExecuteNonQueryAsync(ct);
                }

                await FencedCommit.CommitOnceAsync(tx, ct);
            }
        }
    }

    [Test]
    public async Task ClaimMixedFloorBatchCountsOpenWorkAgainstPoolAndTenantCapsAndAdmitQueuedCarrierHandlesReservedRetry(CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        }

        var (dbName, testConnectionString, adminConnectionString) = await CreateRecoveryFloorDatabaseAsync(baseConn, "bifrost_rf_cap", ct);
        var ds = BifrostNpgsqlDataSourceDefaults.CreatePooled(testConnectionString);
        try
        {
            const string pool = "cap-floor-pool";
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await SeedCapFloorAsync(pool, ct, connScope, tx);
            }

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                var conn = connScope.Connection;
                await using var claimAtPoolCap = new NpgsqlCommand(
                    "SELECT count(*) FROM bifrost_allocation.claim_mixed_floor_batch($1, 4, 1, interval '5 minutes', 1, 2)",
                    conn,
                    tx);
                PgParamBuilder.For(claimAtPoolCap.Parameters).Text(pool);
                long poolCappedCount = (long)((await claimAtPoolCap.ExecuteScalarAsync(ct)) ?? throw new InvalidOperationException("Expected non-null value."));
                await Assert.That(poolCappedCount).IsEqualTo(0L);

                await using var claimAtTenantCap = new NpgsqlCommand(
                    "SELECT array_agg(o_tenant) FROM bifrost_allocation.claim_mixed_floor_batch($1, 4, 1, interval '5 minutes', 2, 1)",
                    conn,
                    tx);
                PgParamBuilder.For(claimAtTenantCap.Parameters).Text(pool);
                string[]? claimedTenants = (string[]?)await claimAtTenantCap.ExecuteScalarAsync(ct);
                await Assert.That(claimedTenants).IsNotNull();
                await Assert.That(claimedTenants!).IsEquivalentTo(["t-other"]);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await AdmitReservedCarrierAsync(pool, ct, connScope, tx);
            }
        }
        finally
        {
            await ds.DisposeAsync();
            await DropRecoveryFloorDatabaseAsync(adminConnectionString, dbName);
        }

        static async ValueTask SeedCapFloorAsync(string pool, CancellationToken ct, WorkflowConnectionScope connScope, NpgsqlTransaction tx)
        {
            var conn = connScope.Connection;
            await using (var seedPool = new NpgsqlCommand(
                """
                INSERT INTO bifrost_allocation.pool
                    (pool, active_count, virtual_policy, relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes,
                     fairness_pending, fairness_concurrency, workflow_capacity, workflow_tenant_capacity)
                VALUES ($1, 0, 'fifo:1', 0, 0, false, 0, NULL, NULL, 16, 16)
                """,
                conn,
                tx))
            {
                PgParamBuilder.For(seedPool.Parameters).Text(pool);
                await seedPool.ExecuteNonQueryAsync(ct);
            }

            await using (var gen = new NpgsqlCommand(
                "INSERT INTO bifrost_allocation.generation (tenant, scope, generation) VALUES ('t-open', 's-open', 1), ('t-other', 's-other', 1)",
                conn,
                tx))
            {
                await gen.ExecuteNonQueryAsync(ct);
            }

            Guid openInv = Guid.CreateVersion7();
            Guid openWork = Guid.CreateVersion7();
            Guid openLease = Guid.CreateVersion7();
            await using (var insOpen = new NpgsqlCommand(
                """
                INSERT INTO bifrost_allocation.intent
                    (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                     deadline, work_id, admitted_at, lease_id, fast_claim, lease_expires_at, ever_leased)
                VALUES ('t-open', $1, 's-open', 1, $2, 'op-open', $3, '{}',
                        clock_timestamp() + interval '1 hour', $4, clock_timestamp(), $5, false,
                        clock_timestamp() + interval '5 minutes', true)
                """,
                conn,
                tx))
            {
                PgParamBuilder.For(insOpen.Parameters)
                    .Uuid(openInv)
                    .Text(pool)
                    .Bytea(new byte[32])
                    .Uuid(openWork)
                    .Uuid(openLease);
                await insOpen.ExecuteNonQueryAsync(ct);
            }

            await using (var insOw = new NpgsqlCommand(
                "INSERT INTO bifrost_allocation.open_work (pool, tenant, work_id, invocation_id) VALUES ($1, 't-open', $2, $3) ON CONFLICT DO NOTHING",
                conn,
                tx))
            {
                PgParamBuilder.For(insOw.Parameters)
                    .Text(pool)
                    .Uuid(openWork)
                    .Uuid(openInv);
                await insOw.ExecuteNonQueryAsync(ct);
            }

            foreach (var (tenant, scope, op) in new[] { ("t-open", "s-open", "op-ord-1"), ("t-other", "s-other", "op-ord-2") })
            {
                Guid inv = Guid.CreateVersion7();
                await using (var ins = new NpgsqlCommand(
                    """
                    INSERT INTO bifrost_allocation.intent
                        (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline)
                    VALUES ($1, $2, $3, 1, $4, $5, $6, '{}', clock_timestamp() + interval '1 hour')
                    """,
                    conn,
                    tx))
                {
                    PgParamBuilder.For(ins.Parameters)
                        .Text(tenant)
                        .Uuid(inv)
                        .Text(scope)
                        .Text(pool)
                        .Text(op)
                        .Bytea(new byte[32]);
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
                PgParamBuilder.For(pend.Parameters)
                    .Text(tenant)
                    .Uuid(inv)
                    .Text(pool)
                    .Text(scope);
                await pend.ExecuteNonQueryAsync(ct);
            }

            await FencedCommit.CommitOnceAsync(tx, ct);
        }

        static async ValueTask AdmitReservedCarrierAsync(string pool, CancellationToken ct, WorkflowConnectionScope connScope, NpgsqlTransaction tx)
        {
            var conn = connScope.Connection;
            Guid runId = Guid.CreateVersion7();
            Guid qInv = Guid.CreateVersion7();
            Guid reservedWork = Guid.CreateVersion7();
            await using (var insGen = new NpgsqlCommand(
                "INSERT INTO bifrost_allocation.generation (tenant, scope, generation) VALUES ('t-car', 'wf:w@1:s1', 1)",
                conn,
                tx))
            {
                await insGen.ExecuteNonQueryAsync(ct);
            }

            await using (var insRun = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.workflow_run
                    (run_id, service_schema, tenant, workflow_name, workflow_version, scope, deployment_id, graph_digest,
                     status, generation, revision, current_node, current_effect_scope, run_origin, started_at, updated_at)
                VALUES ($1, '', 't-car', 'w', 1, 's1', 'dep-1', 'dig-1', 'Running', 1, 1, 'n1', 'n1', '{}'::jsonb, clock_timestamp(), clock_timestamp())
                """,
                conn,
                tx))
            {
                PgParamBuilder.For(insRun.Parameters).Uuid(runId);
                await insRun.ExecuteNonQueryAsync(ct);
            }

            await using (var insQueue = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.workflow_queue
                    (pool, queue_kind, tenant, workflow_name, workflow_version, scope, invocation_id, reserved_work_id, queued_at, not_before)
                VALUES ($1, 3, 't-car', 'w', 1, 's1', $2, $3, clock_timestamp(), clock_timestamp())
                """,
                conn,
                tx))
            {
                PgParamBuilder.For(insQueue.Parameters)
                    .Text(pool)
                    .Uuid(qInv)
                    .Uuid(reservedWork);
                await insQueue.ExecuteNonQueryAsync(ct);
            }

            string carrierJson = """
                {"s":"wf:w@1:s1","o":"op-car-1","p":"{}","d":60000000,"f":"0000000000000000000000000000000000000000000000000000000000000000","r":0,"k":"","t":-2,"c":false,"n":false,"cp":16,"ct":16,"fp":0,"fc":0,"vp":"fifo:1","rv":0,"rs":0,"re":false,"rn":0,"wc":16,"tc":16,"lp":4,"lt":4}
                """;
            await using var admitCmd = new NpgsqlCommand(
                "SELECT bifrost_server.admit_queued_carrier_v1('', $1, 't-car', 'w', 1, 's1', 1, 1, $2, $3::jsonb)",
                conn,
                tx);
            PgParamBuilder.For(admitCmd.Parameters)
                .Text(pool)
                .Uuid(qInv)
                .Text(carrierJson);
            short code = (short)((await admitCmd.ExecuteScalarAsync(ct)) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(code).IsEqualTo((short)1);
            await FencedCommit.CommitOnceAsync(tx, ct);
        }
    }

    private static Task<(string DatabaseName, string ConnectionString, string AdminConnectionString)> CreateRecoveryFloorDatabaseAsync(
        string baseConnection,
        string prefix,
        CancellationToken ct) =>
        Bifrost.Tests.Shared.PostgresTestTemplateDatabase.CreateFromTemplateAsync(
            baseConnection,
            "recovery-floor-stores-v1",
            prefix,
            InstallRecoveryFloorStoresAsync,
            ct);

    private static async Task InstallRecoveryFloorStoresAsync(string templateConnection, CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(templateConnection, ct);
        await using var tx = await connScope.Connection.BeginTransactionAsync(ct);
        await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
        await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), tx, ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
    }

    private static async Task<string?> ReadOrdinaryCursorInTestAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT last_tenant FROM bifrost_allocation.pool_ordinary_cursor WHERE pool = $1",
            conn,
            tx);
        PgParamBuilder.For(cmd.Parameters).Text(pool);
        var result = await cmd.ExecuteScalarAsync(ct);
        return result is string s ? s : null;
    }

    private static async Task DropRecoveryFloorDatabaseAsync(string adminConnection, string dbName)
    {
        await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(adminConnection);
        await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(dbName)} WITH (FORCE)", adminScope.Connection);
        await drop.ExecuteNonQueryAsync();
    }
}
