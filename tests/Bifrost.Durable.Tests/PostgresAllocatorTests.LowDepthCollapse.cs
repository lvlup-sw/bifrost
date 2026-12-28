using System.Globalization;

using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using NpgsqlTypes;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    private static readonly AllocationLimits CollapseLimits = new()
    {
        Pool = 32,
        PerTenant = 32,
        RelaxedPriority = new(4, 16),
    };

    /// <summary>A first lease cannot reuse a recovery entry pointing to another invocation.</summary>
    [Test]
    public async Task FirstLeaseRejectsConflictingRecoveryRow()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"conflict-{Guid.NewGuid():N}";
        await this.SeedCollapsePoolAsync(dataSource, connection, pool, 1);
        Guid work = Guid.CreateVersion7();
        await using (var transaction = await connection.BeginTransactionAsync())
        {
            await using var orphan = new NpgsqlCommand(
                """
                INSERT INTO bifrost_allocation.shard_held_work (pool, tenant, work_id, invocation_id)
                VALUES ($1, 'tenant-sole', $2, gen_random_uuid())
                """, connection, transaction);
            PgParamBuilder.For(orphan.Parameters)
                .Text(pool)
                .Uuid(work);
            await orphan.ExecuteNonQueryAsync();

            await using var claim = new NpgsqlCommand(
                """
                UPDATE bifrost_allocation.intent
                SET work_id = $2, admitted_at = clock_timestamp(), dispatch_shard = 0,
                    fast_claim = true, lease_id = $3, fast_lease_id = $3,
                    lease_expires_at = clock_timestamp() + interval '5 minutes'
                WHERE pool = $1
                """, connection, transaction);
            PgParamBuilder.For(claim.Parameters)
                .Text(pool)
                .Uuid(work)
                .Uuid(Guid.NewGuid());
            var conflict = await Assert.ThrowsAsync<PostgresException>(() => claim.ExecuteNonQueryAsync());
            await Assert.That(conflict!.SqlState).IsEqualTo(PostgresErrorCodes.UniqueViolation);
            await Assert.That(conflict.ConstraintName).IsEqualTo("shard_held_work_pkey");
            await transaction.RollbackAsync();
        }

        await SetCollapseAsync(connection, pool, collapsed: true);
        await Assert.That(await GrantShardZeroAsync(connection, pool, 1)).IsEqualTo(1);
        await SetCollapseAsync(connection, pool, collapsed: false);
        await using var recovered = new NpgsqlCommand(
            """
            SELECT count(*) FROM bifrost_allocation.shard_held_work h
            JOIN bifrost_allocation.intent i USING (tenant, pool, invocation_id, work_id)
            WHERE h.pool = $1 AND i.lease_id IS NOT NULL AND i.outcome_kind IS NULL
            """, connection);
        PgParamBuilder.For(recovered.Parameters).Text(pool);
        await Assert.That((long)(await recovered.ExecuteScalarAsync())!).IsEqualTo(1L);
    }

    /// <remarks>
    /// Change just the generation inside a savepoint. Public generation advancement would
    /// also supersede the intent and mask a missing generation check in the handoff.
    /// </remarks>
    [Test]
    public async Task RelaxedHandoffRequiresTheLockedGenerationBeforeAcceptingACompletion()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"fence-{Guid.NewGuid():N}";
        await this.SeedCollapsePoolAsync(dataSource, connection, pool, 2);
        await SetCollapseAsync(connection, pool, collapsed: true);
        await Assert.That(await GrantShardZeroAsync(connection, pool, 1)).IsEqualTo(1);

        await using var tx = await connection.BeginTransactionAsync();
        await tx.SaveAsync("current_generation");
        await using (var advance = new NpgsqlCommand(
            "UPDATE bifrost_allocation.generation SET generation = 2 WHERE tenant = 'tenant-sole' AND scope = $1", connection, tx))
        {
            PgParamBuilder.For(advance.Parameters).Text($"scope-{pool}");
            await Assert.That(await advance.ExecuteNonQueryAsync()).IsEqualTo(1);
        }

        await using var transfer = new NpgsqlCommand(
            """
            SELECT count(*) FILTER (WHERE h.finished)::integer, count(*) FILTER (WHERE NOT h.finished)::integer
            FROM bifrost_allocation.intent AS i
            CROSS JOIN LATERAL bifrost_allocation.handoff_relaxed_shard_batch(
                ARRAY[i.tenant], ARRAY[i.work_id], ARRAY[i.lease_id], ARRAY[1::smallint], ARRAY['result'::text], ARRAY[''::text],
                $1, 0, 1, true, 0, interval '0', NULL::interval, true, interval '5 minutes') AS h
            WHERE i.pool = $1 AND i.lease_id IS NOT NULL
            """, connection, tx);
        PgParamBuilder.For(transfer.Parameters).Text(pool);
        await using (var stale = await transfer.ExecuteReaderAsync())
        {
            await stale.ReadAsync();
            await Assert.That(stale.GetInt32(0)).IsEqualTo(0);
            await Assert.That(stale.GetInt32(1)).IsEqualTo(0);
        }

        await tx.RollbackAsync("current_generation");
        await using (var current = await transfer.ExecuteReaderAsync())
        {
            await current.ReadAsync();
            await Assert.That(current.GetInt32(0)).IsEqualTo(1);
            await Assert.That(current.GetInt32(1)).IsEqualTo(1);
        }

        await FencedCommit.CommitOnceAsync(tx);
        await SetCollapseAsync(connection, pool, collapsed: false);
    }

    /// <remarks>
    /// Six reservations sit on the first stripe of shard 0 and six on the last stripe of shard 1. With the session
    /// setting for this pool, one call on shard 0 grants all twelve and charges them to shard 0.
    /// </remarks>
    [Test]
    public async Task GrantRelaxedShardBatch_CollapsedSession_GrantsEveryStripeInOneCall()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"collapse-grant-{Guid.NewGuid():N}";
        await this.SeedCollapsePoolAsync(dataSource, connection, pool, 12);
        await using (var skew = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.workflow_pending AS p
            SET dispatch_stripe = CASE WHEN p.priority % 2 = 0 THEN s.lo ELSE s.hi END
            FROM (SELECT min(stripe_start) AS lo, max(stripe_end) AS hi FROM bifrost_allocation.pool_shard WHERE pool = $1) AS s
            WHERE p.pool = $1
            """,
            connection))
        {
            PgParamBuilder.For(skew.Parameters).Text(pool);
            await skew.ExecuteNonQueryAsync();
        }

        await SetCollapseAsync(connection, pool, collapsed: true);
        await Assert.That(await GrantShardZeroAsync(connection, pool, 12)).IsEqualTo(12);
        await SetCollapseAsync(connection, pool, collapsed: false);

        await using var census = new NpgsqlCommand(
            """
            SELECT
                (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1),
                (SELECT active_count FROM bifrost_allocation.pool_shard WHERE pool = $1 AND shard = 0),
                (SELECT active_count FROM bifrost_allocation.pool_shard WHERE pool = $1 AND shard = 1)
            """,
            connection);
        PgParamBuilder.For(census.Parameters).Text(pool);
        await using var reader = await census.ExecuteReaderAsync();
        await reader.ReadAsync();
        await Assert.That(reader.GetInt64(0)).IsEqualTo(0L);
        await Assert.That(reader.GetInt32(1)).IsEqualTo(12);
        await Assert.That(reader.GetInt32(2)).IsEqualTo(0);
    }

    /// <remarks>
    /// The same split pool, with the setting naming another pool and then cleared. Shard 0 grants only its own six in
    /// each case, as it did before the collapse existed.
    /// </remarks>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task GrantRelaxedShardBatch_SettingNotForThisPool_GrantsOwnStripesOnly(bool otherPoolSetting)
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"collapse-own-{Guid.NewGuid():N}";
        await this.SeedCollapsePoolAsync(dataSource, connection, pool, 12);
        await using (var skew = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.workflow_pending AS p
            SET dispatch_stripe = CASE WHEN p.priority % 2 = 0 THEN s.lo ELSE s.hi END
            FROM (SELECT min(stripe_start) AS lo, max(stripe_end) AS hi FROM bifrost_allocation.pool_shard WHERE pool = $1) AS s
            WHERE p.pool = $1
            """,
            connection))
        {
            PgParamBuilder.For(skew.Parameters).Text(pool);
            await skew.ExecuteNonQueryAsync();
        }

        await SetCollapseAsync(connection, pool, collapsed: true);
        if (otherPoolSetting)
        {
            await using var other = new NpgsqlCommand(
                "SELECT set_config('bifrost.relaxed_collapse', $1 || '|0|15', false)",
                connection);
            PgParamBuilder.For(other.Parameters).Text($"{pool}-other");
            await other.ExecuteNonQueryAsync();
        }
        else
        {
            await SetCollapseAsync(connection, pool, collapsed: false);
        }

        await Assert.That(await GrantShardZeroAsync(connection, pool, 12)).IsEqualTo(6);
    }

    [Test]
    public async Task RunUntilCompletedAsync_AnotherSessionHoldsShardZero_UsesOtherCapacity()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"collapse-full-{Guid.NewGuid():N}";
        await this.SeedCollapsePoolAsync(dataSource, connection, pool, 24);
        await SetCollapseAsync(connection, pool, collapsed: true);
        await Assert.That(await GrantShardZeroAsync(connection, pool, 16)).IsEqualTo(16);
        await SetCollapseAsync(connection, pool, collapsed: false);

        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            CollapseLimits,
            (_, _) => ValueTask.FromResult(Success),
            new PostgresWorkDispatcherOptions { WorkerCount = 4, MaxShardSessions = 2, EnableListenNotifyWake = false });
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        await Assert.That(await dispatcher.RunUntilCompletedAsync(8, timeout.Token)).IsEqualTo(8L);
        await Assert.That(dispatcher.LowDepthExpansions).IsGreaterThanOrEqualTo(1L);
    }

    [Test]
    [Arguments(12, 0)]
    [Arguments(16, 0)]
    [Arguments(17, 1)]
    public async Task RunUntilCompletedAsync_ExpandsOnlyWithPendingWorkAtShardCapacity(int jobs, int expansions)
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"collapse-window-{Guid.NewGuid():N}";
        await this.SeedCollapsePoolAsync(dataSource, connection, pool, jobs);
        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            CollapseLimits,
            (_, _) => ValueTask.FromResult(Success),
            new PostgresWorkDispatcherOptions { WorkerCount = 4, PrefetchPerWorker = 7, MaxShardSessions = 2 });
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));

        await Assert.That(await dispatcher.RunUntilCompletedAsync(jobs, timeout.Token)).IsEqualTo((long)jobs);
        await Assert.That(dispatcher.LowDepthExpansions).IsEqualTo((long)expansions);
    }

    /// <remarks>
    /// Jobs arrive two at a time with a wake, as admission sends them, so the run starts collapsed and stays at low
    /// depth. A deep backlog then lands at once, so a grant fills a shard window and the run fans out again. Every
    /// job completes once and the shard rows return to zero.
    /// </remarks>
    [Test]
    public async Task RunUntilCompletedAsync_LowDepthThenBacklog_CompletesEveryJobAndReleasesShards()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"collapse-run-{Guid.NewGuid():N}";
        string scope = $"scope-{pool}";
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, "tenant-sole", scope, 1);
            return true;
        });

        const int trickle = 40;
        const int backlog = 200;
        var handled = new System.Collections.Concurrent.ConcurrentDictionary<Guid, int>();
        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            CollapseLimits,
            (grant, _) =>
            {
                handled.AddOrUpdate(grant.InvocationId, 1, static (_, n) => n + 1);
                return ValueTask.FromResult(Success);
            },
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 4,
                PrefetchPerWorker = 15,
                MaxShardSessions = 2,
                PollDelay = TimeSpan.FromMilliseconds(50),
            });
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        Task<long> run = dispatcher.RunUntilCompletedAsync(trickle + backlog, timeout.Token);

        for (int i = 0; i < trickle; i += 2)
        {
            await this.RecordCollapseJobsAsync(connection, pool, scope, i, 2);
            await dispatcher.WaitForCompletedCountAsync(i + 2, timeout.Token);
        }

        await this.RecordCollapseJobsAsync(connection, pool, scope, trickle, backlog);
        long completed = await run;

        await Assert.That(completed).IsEqualTo((long)(trickle + backlog));
        await Assert.That(handled.Count).IsEqualTo(trickle + backlog);
        await Assert.That(handled.Values.All(static n => n == 1)).IsTrue();
        await Assert.That(dispatcher.LowDepthExpansions).IsGreaterThanOrEqualTo(1L);
        await using var census = new NpgsqlCommand(
            """
            SELECT
                (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1),
                (SELECT coalesce(sum(active_count), 0) FROM bifrost_allocation.pool_shard WHERE pool = $1),
                (SELECT count(*) FROM bifrost_allocation.pool_shard WHERE pool = $1)
            """,
            connection);
        PgParamBuilder.For(census.Parameters).Text(pool);
        await using var reader = await census.ExecuteReaderAsync();
        await reader.ReadAsync();
        await Assert.That(reader.GetInt64(0)).IsEqualTo(0L);
        await Assert.That(reader.GetInt64(1)).IsEqualTo(0L);
        await Assert.That(reader.GetInt64(2)).IsEqualTo(2L);
    }

    /// <remarks>
    /// Twelve reservations sit on the first stripe of shard 0 and twelve on the last stripe of shard 1. Shard 0 first
    /// grants its own twelve. A collapsed handoff that completes those twelve then grants the twelve of shard 1 and
    /// charges them to shard 0. Shard 1's row does not change.
    /// </remarks>
    [Test]
    public async Task HandoffRelaxedShardBatch_CollapsedSession_GrantsOtherShardStripesOnCallingShard()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"collapse-handoff-{Guid.NewGuid():N}";
        await this.SeedCollapsePoolAsync(dataSource, connection, pool, 24);
        await using (var skew = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.workflow_pending AS p
            SET dispatch_stripe = CASE WHEN p.priority % 2 = 0 THEN s.lo ELSE s.hi END
            FROM (SELECT min(stripe_start) AS lo, max(stripe_end) AS hi FROM bifrost_allocation.pool_shard WHERE pool = $1) AS s
            WHERE p.pool = $1
            """,
            connection))
        {
            PgParamBuilder.For(skew.Parameters).Text(pool);
            await skew.ExecuteNonQueryAsync();
        }

        var tenants = new List<string>();
        var workIds = new List<Guid>();
        var leaseIds = new List<Guid>();
        await using (var grant = new NpgsqlCommand(
            """
            SELECT tenant, work_id, lease_id FROM bifrost_allocation.grant_relaxed_shard_batch(
                $1, 0, 12, 0, interval '0', NULL::interval, true, interval '5 minutes')
            """,
            connection))
        {
            PgParamBuilder.For(grant.Parameters).Text(pool);
            await using var granted = await grant.ExecuteReaderAsync();
            while (await granted.ReadAsync())
            {
                tenants.Add(granted.GetString(0));
                workIds.Add(granted.GetGuid(1));
                leaseIds.Add(granted.GetGuid(2));
            }
        }

        await Assert.That(leaseIds.Count).IsEqualTo(12);
        await SetCollapseAsync(connection, pool, collapsed: true);
        int handedOff;
        await using (var handoff = new NpgsqlCommand(
            """
            SELECT count(*) FILTER (WHERE NOT h.finished)::integer
            FROM bifrost_allocation.handoff_relaxed_shard_batch(
                $2, $3, $4, array_fill(1::smallint, ARRAY[cardinality($2)]), array_fill('result'::text, ARRAY[cardinality($2)]),
                array_fill(''::text, ARRAY[cardinality($2)]), $1, 0, 12, false, 0, interval '0', NULL::interval, true,
                interval '5 minutes') AS h
            """,
            connection))
        {
            PgParamBuilder.For(handoff.Parameters)
                .Text(pool)
                .TextArray(tenants.ToArray());
            PgParamBuilder.For(handoff.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(workIds.ToArray()));
            PgParamBuilder.For(handoff.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(leaseIds.ToArray()));
            handedOff = (int)(await handoff.ExecuteScalarAsync())!;
        }

        await SetCollapseAsync(connection, pool, collapsed: false);
        await Assert.That(handedOff).IsEqualTo(12);

        await using var census = new NpgsqlCommand(
            """
            SELECT
                (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1),
                (SELECT active_count FROM bifrost_allocation.pool_shard WHERE pool = $1 AND shard = 0),
                (SELECT active_count FROM bifrost_allocation.pool_shard WHERE pool = $1 AND shard = 1),
                (SELECT count(*) FROM bifrost_allocation.shard_held_work WHERE pool = $1),
                (SELECT count(*) FROM bifrost_allocation.shard_held_work WHERE pool = $1 AND work_id = ANY($2)),
                (SELECT count(*) FROM bifrost_allocation.open_work WHERE pool = $1)
            """,
            connection);
        PgParamBuilder.For(census.Parameters).Text(pool);
        PgParamBuilder.For(census.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(workIds.ToArray()));
        await using var reader = await census.ExecuteReaderAsync();
        await reader.ReadAsync();
        await Assert.That(reader.GetInt64(0)).IsEqualTo(0L);
        await Assert.That(reader.GetInt32(1)).IsEqualTo(12);
        await Assert.That(reader.GetInt32(2)).IsEqualTo(0);
        await Assert.That(reader.GetInt64(3)).IsEqualTo(12L);
        await Assert.That(reader.GetInt64(4)).IsEqualTo(0L);
        await Assert.That(reader.GetInt64(5)).IsEqualTo(0L);
    }

    /// <remarks>
    /// The shards split tenant capacity, so a pool whose tenant limit is below the pool limit stays expanded. Keyed pools
    /// with pool-covering tenant capacity collapse to shard 0 with full key concurrency and restore per-shard key shares
    /// on expansion.
    /// </remarks>
    [Test]
    [Arguments(32, false, false, 2, 128, true)]
    [Arguments(31, false, false, 2, 128, false)]
    [Arguments(32, true, false, 2, 128, true)]
    [Arguments(31, true, false, 2, 128, false)]
    [Arguments(32, true, true, 2, 128, false)]
    [Arguments(32, false, true, 2, 128, false)]
    [Arguments(32, false, false, 1, 128, false)]
    [Arguments(32, false, false, 2, 1, false)]
    [Arguments(32, false, false, 2, 2, true)]
    public async Task CanCollapseLowDepth_PoolShape_CollapsesOnlyWithoutSplitLimits(
        int perTenant, bool keyed, bool drain, int shards, int maxGrantBatch, bool expected)
    {
        await using var dataSource = await this.StartAsync();
        var limits = CollapseLimits with
        {
            PerTenant = perTenant,
            FairnessKey = keyed ? new DurableFairnessLimits { Pending = 64, Concurrency = 4 } : null,
        };
        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            $"collapse-shape-{Guid.NewGuid():N}",
            limits,
            (_, _) => ValueTask.FromResult(Success),
            new PostgresWorkDispatcherOptions { WorkerCount = 4, PrefetchPerWorker = 7, MaxShardSessions = 2, MaxGrantBatchSize = maxGrantBatch });

        await Assert.That(dispatcher.CanCollapseLowDepth(drain, shards)).IsEqualTo(expected);
    }

    [Test]
    public async Task GrantAndHandoffRelaxedShardBatch_CollapsedKeyedPool_BoundsPoolWideKeyConcurrencyOnExpand()
    {
        await using var dataSource = await this.StartAsync();
        await using var conn0Scope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var conn0 = conn0Scope.Connection;
        await using var conn1Scope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var conn1 = conn1Scope.Connection;

        string pool = $"collapse-keyed-sql-{Guid.NewGuid():N}";
        string scope = $"scope-{pool}";
        var limits = new AllocationLimits
        {
            Pool = 128,
            PerTenant = 128,
            FairnessKey = new() { Pending = 512, Concurrency = 32 },
            RelaxedPriority = new(4, 16),
        };

        await InTransactionAsync(conn0, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, "tenant-sole", scope, 1);
            return true;
        });

        await this.RecordKeyedCollapseJobsAsync(conn0, pool, scope, limits, first: 0, count: 48, singleKey: "k0");
        await using (var warm = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            (_, _) => ValueTask.FromResult(Success),
            new PostgresWorkDispatcherOptions { WorkerCount = 8, PrefetchPerWorker = 15, MaxShardSessions = 2 }))
        {
            await warm.WarmAsync();
        }

        await SkewPendingAcrossOuterStripesAsync(conn0, pool);

        await SetCollapseAsync(conn0, pool, collapsed: true);
        var collapsedK0Leases = await GrantKeyedShardAsync(conn0, pool, shard: 0, wanted: 64, keyCap: 32);
        await Assert.That(collapsedK0Leases.Count).IsEqualTo(32);

        await this.RecordKeyedCollapseJobsAsync(conn0, pool, scope, limits, first: 48, count: 160, singleKey: null);
        await SkewPendingAcrossOuterStripesAsync(conn0, pool);
        await SetCollapseAsync(conn0, pool, collapsed: false);

        var shard1Expanded = await GrantKeyedShardAsync(conn1, pool, shard: 1, wanted: 32, keyCap: 16);
        await Assert.That(shard1Expanded.Count).IsEqualTo(32);
        await Assert.That(await ReadPoolKeyActiveAsync(conn0, pool, "k0")).IsEqualTo(32L);

        var releasedEight = collapsedK0Leases.GetRange(0, 8);
        await using (var completeEight = new NpgsqlCommand(
            """
            SELECT count(*)::integer
            FROM bifrost_allocation.complete_relaxed_shard_batch(
                $1, $2, $3,
                array_fill(1::smallint, ARRAY[cardinality($1)]),
                array_fill('res'::text, ARRAY[cardinality($1)]),
                array_fill(''::text, ARRAY[cardinality($1)]),
                $4)
            """,
            conn0))
        {
            PgParamBuilder.For(completeEight.Parameters).TextArray(releasedEight.Select(static x => x.Tenant).ToArray());
            PgParamBuilder.For(completeEight.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(releasedEight.Select(static x => x.WorkId).ToArray()));
            PgParamBuilder.For(completeEight.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(releasedEight.Select(static x => x.LeaseId).ToArray()));
            PgParamBuilder.For(completeEight.Parameters).Text(pool);
            int completed = (int)((await completeEight.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(completed).IsEqualTo(8);
        }

        await Assert.That(await ReadPoolKeyActiveAsync(conn0, pool, "k0")).IsEqualTo(24L);

        _ = await GrantKeyedShardAsync(conn0, pool, shard: 0, wanted: 16, keyCap: 16);
        await Assert.That(await ReadPoolKeyActiveAsync(conn0, pool, "k0")).IsEqualTo(24L);

        await using (var shard1Handoff = new NpgsqlCommand(
            """
            SELECT count(*) FILTER (WHERE NOT h.finished)::integer
            FROM bifrost_allocation.handoff_relaxed_shard_batch(
                $1, $2, $3,
                array_fill(1::smallint, ARRAY[cardinality($1)]),
                array_fill('res'::text, ARRAY[cardinality($1)]),
                array_fill(''::text, ARRAY[cardinality($1)]),
                $4, 1, 64, false, 16, interval '0', NULL::interval, true, interval '5 minutes') AS h
            """,
            conn1))
        {
            PgParamBuilder.For(shard1Handoff.Parameters).TextArray(shard1Expanded.Select(static x => x.Tenant).ToArray());
            PgParamBuilder.For(shard1Handoff.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(shard1Expanded.Select(static x => x.WorkId).ToArray()));
            PgParamBuilder.For(shard1Handoff.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(shard1Expanded.Select(static x => x.LeaseId).ToArray()));
            PgParamBuilder.For(shard1Handoff.Parameters).Text(pool);
            int handoffGranted = (int)((await shard1Handoff.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(handoffGranted).IsGreaterThanOrEqualTo(8);
        }

        await Assert.That(await ReadPoolKeyActiveAsync(conn0, pool, "k0")).IsEqualTo(32L);
    }

    [Test]
    public async Task RunUntilCompletedAsync_KeyedRelaxedLowDepthThenBurst_EnforcesKeyConcurrencyAndDrains()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;

        string pool = $"collapse-keyed-live-{Guid.NewGuid():N}";
        string scope = $"scope-{pool}";
        var limits = new AllocationLimits
        {
            Pool = 128,
            PerTenant = 128,
            FairnessKey = new() { Pending = 512, Concurrency = 32 },
            RelaxedPriority = new(4, 16),
        };

        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, "tenant-sole", scope, 1);
            return true;
        });

        const int trickle = 16;
        const int collapsedK0Wave = 32;
        const int burst = 200;
        const int totalExpected = trickle + collapsedK0Wave + burst;

        var keyByInvocation = new System.Collections.Concurrent.ConcurrentDictionary<Guid, string>();
        var handled = new System.Collections.Concurrent.ConcurrentDictionary<Guid, int>();
        var activeByKey = new System.Collections.Concurrent.ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var maxActiveByKey = new System.Collections.Concurrent.ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        using var k0AtFullConcurrency = new SemaphoreSlim(0, 1);
        using var releaseHeldK0 = new SemaphoreSlim(0, collapsedK0Wave);
        int signaledFullK0 = 0;

        async Task HoldUntilReleasedAsync(int nowActive, CancellationToken ct)
        {
            if (nowActive == 32 && Interlocked.Exchange(ref signaledFullK0, 1) == 0)
            {
                k0AtFullConcurrency.Release();
            }

            await releaseHeldK0.WaitAsync(ct);
        }

        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            async (grant, ct) =>
            {
                string key = keyByInvocation[grant.InvocationId];
                int nowActive = activeByKey.AddOrUpdate(key, 1, static (_, c) => c + 1);
                maxActiveByKey.AddOrUpdate(key, nowActive, (_, prev) => Math.Max(prev, nowActive));
                try
                {
                    if ((grant.Lease ?? throw new InvalidOperationException("Expected non-null value.")).Payload.Contains("\"hold\":true", StringComparison.Ordinal))
                    {
                        await HoldUntilReleasedAsync(nowActive, ct);
                    }

                    handled.AddOrUpdate(grant.InvocationId, 1, static (_, n) => n + 1);
                    return Success;
                }
                finally
                {
                    activeByKey.AddOrUpdate(key, 0, static (_, c) => c - 1);
                }
            },
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 64,
                PrefetchPerWorker = 1,
                MaxShardSessions = 2,
                PollDelay = TimeSpan.FromMilliseconds(50),
            });

        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        Task<long> run = dispatcher.RunUntilCompletedAsync(totalExpected, timeout.Token);

        for (int i = 0; i < trickle; i += 2)
        {
            await this.RecordKeyedCollapseJobsAsync(
                connection, pool, scope, limits, first: i, count: 2, singleKey: null, holdPayload: false, keyByInvocation);
            await dispatcher.WaitForCompletedCountAsync(i + 2, timeout.Token);
        }

        await Assert.That(dispatcher.LowDepthExpansions).IsEqualTo(0L);

        await this.RecordKeyedCollapseJobsAsync(
            connection, pool, scope, limits, first: trickle, count: collapsedK0Wave, singleKey: "k0", holdPayload: true, keyByInvocation);
        await k0AtFullConcurrency.WaitAsync(timeout.Token);
        await Assert.That(dispatcher.LowDepthExpansions).IsEqualTo(0L);

        await this.RecordKeyedCollapseJobsAsync(
            connection, pool, scope, limits, first: trickle + collapsedK0Wave, count: burst, singleKey: null, holdPayload: false, keyByInvocation);
        await dispatcher.WaitForCompletedCountAsync(trickle + 64, timeout.Token);
        await Assert.That(dispatcher.LowDepthExpansions).IsGreaterThanOrEqualTo(1L);

        releaseHeldK0.Release(collapsedK0Wave);
        long completed = await run;

        await Assert.That(completed).IsEqualTo((long)totalExpected);
        await Assert.That(handled.Count).IsEqualTo(totalExpected);
        await Assert.That(handled.Values.All(static n => n == 1)).IsTrue();
        await Assert.That(maxActiveByKey["k0"]).IsEqualTo(32);
        foreach (var pair in maxActiveByKey)
        {
            await Assert.That(pair.Value).IsLessThanOrEqualTo(32);
        }

        await using var census = new NpgsqlCommand(
            """
            SELECT
                (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1),
                (SELECT count(*) FROM bifrost_allocation.open_work WHERE pool = $1),
                (SELECT count(*) FROM bifrost_allocation.work_history AS h
                 JOIN bifrost_allocation.intent AS i USING (tenant, work_id) WHERE i.pool = $1),
                (SELECT count(*) FROM bifrost_allocation.shard_held_work WHERE pool = $1),
                (SELECT coalesce(sum(active_count), 0) FROM bifrost_allocation.pool_shard WHERE pool = $1),
                (SELECT coalesce(sum(active_count), 0) FROM bifrost_allocation.pool_shard_key WHERE pool = $1)
            """,
            connection);
        PgParamBuilder.For(census.Parameters).Text(pool);
        await using var reader = await census.ExecuteReaderAsync();
        await reader.ReadAsync();
        await Assert.That(reader.GetInt64(0)).IsEqualTo(0L);
        await Assert.That(reader.GetInt64(1)).IsEqualTo(0L);
        await Assert.That(reader.GetInt64(2)).IsEqualTo(0L);
        await Assert.That(reader.GetInt64(3)).IsEqualTo(0L);
        await Assert.That(reader.GetInt64(4)).IsEqualTo(0L);
        await Assert.That(reader.GetInt64(5)).IsEqualTo(0L);
    }

    private static async Task SkewPendingAcrossOuterStripesAsync(NpgsqlConnection connection, string pool)
    {
        await using var skew = new NpgsqlCommand(
            """
            WITH numbered AS (
                SELECT p.tenant,
                       p.invocation_id,
                       row_number() OVER (PARTITION BY p.dispatch_key ORDER BY p.position) AS rn
                FROM bifrost_allocation.workflow_pending AS p
                WHERE p.pool = $1
            ), bounds AS (
                SELECT min(stripe_start) AS lo, max(stripe_end) AS hi
                FROM bifrost_allocation.pool_shard
                WHERE pool = $1
            )
            UPDATE bifrost_allocation.workflow_pending AS p
            SET dispatch_stripe = CASE WHEN n.rn % 2 = 0 THEN b.lo ELSE b.hi END
            FROM numbered AS n
            CROSS JOIN bounds AS b
            WHERE p.tenant = n.tenant AND p.invocation_id = n.invocation_id
            """,
            connection);
        PgParamBuilder.For(skew.Parameters).Text(pool);
        await skew.ExecuteNonQueryAsync();
    }

    private static async Task<List<(string Tenant, Guid WorkId, Guid LeaseId)>> GrantKeyedShardAsync(
        NpgsqlConnection connection,
        string pool,
        int shard,
        int wanted,
        int keyCap)
    {
        await using var command = new NpgsqlCommand(
            """
            SELECT tenant, work_id, lease_id
            FROM bifrost_allocation.grant_relaxed_shard_batch(
                $1, $2, $3, $4, interval '0', NULL::interval, true, interval '5 minutes')
            """,
            connection);
        PgParamBuilder.For(command.Parameters)
            .Text(pool)
            .Int(shard)
            .Int(wanted)
            .Int(keyCap);
        var granted = new List<(string, Guid, Guid)>();
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            granted.Add((reader.GetString(0), reader.GetGuid(1), reader.GetGuid(2)));
        }

        return granted;
    }

    private static async Task<long> ReadPoolKeyActiveAsync(NpgsqlConnection connection, string pool, string key)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT coalesce(sum(active_count), 0)::bigint FROM bifrost_allocation.pool_shard_key WHERE pool = $1 AND key = $2",
            connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Text(key);
        return (long)((await cmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private async Task RecordKeyedCollapseJobsAsync(
        NpgsqlConnection connection,
        string pool,
        string scope,
        AllocationLimits limits,
        int first,
        int count,
        string? singleKey,
        bool holdPayload = false,
        System.Collections.Concurrent.ConcurrentDictionary<Guid, string>? keyMap = null)
    {
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
        string payload = holdPayload ? "{\"hold\":true}" : "{}";
        await InTransactionAsync(connection, async tx =>
        {
            for (int i = first; i < first + count; i++)
            {
                string key = singleKey ?? string.Create(CultureInfo.InvariantCulture, $"k{i % 8}");
                Guid invocationId = Guid.NewGuid();
                keyMap?.TryAdd(invocationId, key);
                var request = new AllocationRequest(
                    "tenant-sole",
                    scope,
                    1,
                    invocationId,
                    pool,
                    string.Create(CultureInfo.InvariantCulture, $"op-{pool}-{i}"),
                    payload,
                    deadline)
                {
                    FairnessKey = key,
                };
                var recorded = await this.allocator.RecordWorkflowIntentAsync(
                    tx, request, new() { Pool = 1024, PerTenant = 1024 }, i % 4, limits, default);
                await Assert.That(recorded).IsEqualTo(IntentStatus.Recorded);
            }

            await PostgresWakeNotifier.NotifyInTransactionAsync(tx, pool, CancellationToken.None);
            return true;
        });
    }

    private static async Task SetCollapseAsync(NpgsqlConnection connection, string pool, bool collapsed)
    {
        await using var command = new NpgsqlCommand(PostgresAllocator.SetRelaxedCollapseSql, connection);
        PgParamBuilder.For(command.Parameters)
            .Text(pool)
            .Bool(collapsed);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<int> GrantShardZeroAsync(NpgsqlConnection connection, string pool, int wanted)
    {
        await using var command = new NpgsqlCommand(
            """
            SELECT count(*)::integer FROM bifrost_allocation.grant_relaxed_shard_batch(
                $1, 0, $2, 0, interval '0', NULL::interval, true, interval '5 minutes')
            """,
            connection);
        PgParamBuilder.For(command.Parameters)
            .Text(pool)
            .Int(wanted);
        return (int)((await command.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private async Task SeedCollapsePoolAsync(NpgsqlDataSource dataSource, NpgsqlConnection connection, string pool, int jobs)
    {
        string scope = $"scope-{pool}";
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, "tenant-sole", scope, 1);
            return true;
        });
        await this.RecordCollapseJobsAsync(connection, pool, scope, 0, jobs);
        await using var warm = new PostgresWorkDispatcher(
            dataSource,
            pool,
            CollapseLimits,
            (_, _) => ValueTask.FromResult(Success),
            new PostgresWorkDispatcherOptions { WorkerCount = 4, PrefetchPerWorker = 7, MaxShardSessions = 2 });
        await warm.WarmAsync();
    }

    private async Task RecordCollapseJobsAsync(NpgsqlConnection connection, string pool, string scope, int first, int count)
    {
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
        await InTransactionAsync(connection, async tx =>
        {
            for (int i = first; i < first + count; i++)
            {
                var request = new AllocationRequest(
                    "tenant-sole",
                    scope,
                    1,
                    Guid.NewGuid(),
                    pool,
                    string.Create(CultureInfo.InvariantCulture, $"op-{pool}-{i}"),
                    "{}",
                    deadline);
                var recorded = await this.allocator.RecordWorkflowIntentAsync(
                    tx, request, new() { Pool = 512, PerTenant = 512 }, i % 4, CollapseLimits, default);
                await Assert.That(recorded).IsEqualTo(IntentStatus.Recorded);
            }

            await PostgresWakeNotifier.NotifyInTransactionAsync(tx, pool, CancellationToken.None);
            return true;
        });
    }
}
