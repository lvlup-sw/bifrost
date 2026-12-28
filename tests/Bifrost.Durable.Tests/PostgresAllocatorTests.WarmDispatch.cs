using System.Collections.Concurrent;

using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Schema;

using TUnit.Core;

namespace Bifrost.Durable.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class PostgresAllocatorTests
{
    [Test]
    public async Task DispatchUpgradePreservesWorkQueuedUnderBothPredecessors()
    {
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(DatabaseVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        await using var admin = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
        string database = $"dispatch_{Guid.NewGuid():N}";
        await using (var create = admin.CreateCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(database)))
        {
            await create.ExecuteNonQueryAsync();
        }

        try
        {
            settings.Database = database;
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
            var connection = connectionScope.Connection;
            async Task MigrateAsync(string target)
            {
                await using var tx = await connection.BeginTransactionAsync();
                var plan = await SchemaMigrator.ApplyAsync("allocator", target, tx);
                await Assert.That(plan.Apply.Last()).IsEqualTo(target);
                await FencedCommit.CommitOnceAsync(tx);
            }

            await MigrateAsync("20261204000034_GenericPlanFifoClaims");
            await SeedPredecessorAsync(connection, "fifo34", WarmLimits("Fifo"), 9);
            await MigrateAsync("20261204000035_LowDepthRelaxedCollapse");
            await SeedPredecessorAsync(connection, "relaxed35", WarmLimits("Relaxed"), 17);
            await MigrateAsync("20261204000036_FastDispatchTransitions");
            await MigrateAsync("20261204000037_CompactHotLeaseAndPoolCounts");
            await MigrateAsync("20261204000038_HeapLocalCompletions");
            await MigrateAsync("20261204000039_NewShardRecoveryRows");
            await MigrateAsync("20261204000040_ReuseHandoffScopes");
            await MigrateAsync("20261217000050_OperatorQueues");
            await HandleWarmLimitsAsync(source, connection);
        }
        finally
        {
            await using var drop = admin.CreateCommand($"DROP DATABASE {PgIdentifier.Quote(database)}");
            await drop.ExecuteNonQueryAsync();
        }

        static async ValueTask HandleWarmLimitsAsync(NpgsqlDataSource source, NpgsqlConnection connection)
        {
            foreach (var (pool, policy, expected) in new[] { ("fifo34", "Fifo", 9), ("relaxed35", "Relaxed", 17) })
            {
                await using var dispatcher = new PostgresWorkDispatcher(
                    source, pool, WarmLimits(policy), (_, _) => ValueTask.FromResult(Success));
                await dispatcher.WarmAsync();
                await Assert.That(await dispatcher.DrainAsync()).IsEqualTo((long)expected);
                await AssertPoolSettledAsync(connection, pool, expected);
            }
        }
    }

    /// <summary>Seed the pre-0037 schema directly. The current allocator requires the new pool counters.</summary>
    private static async Task SeedPredecessorAsync(NpgsqlConnection connection, string pool, AllocationLimits limits, int count)
    {
        var topology = limits.RelaxedPriority?.Bind();
        await using var tx = await connection.BeginTransactionAsync();
        await using var setup = new NpgsqlCommand("""
            INSERT INTO bifrost_allocation.pool
                (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy,
                 relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes)
            VALUES ($1, 512, 512, NULLIF($2, ''), $3, $4, $5, $6)
            """, connection, tx);
        PgParamBuilder.For(setup.Parameters)
            .Text(pool)
            .Text(limits.OrderingIdentity)
            .Int(topology is null ? 0 : 1)
            .Int(topology?.SizingInput ?? 0)
            .Bool(topology?.ExplicitSizing ?? false)
            .Int(topology?.StripeCount ?? 0);
        await setup.ExecuteNonQueryAsync();
        await using var generation = new NpgsqlCommand("""
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES ('tenant-warm', 'scope-' || $1, 1)
            """, connection, tx);
        PgParamBuilder.For(generation.Parameters).Text(pool);
        await generation.ExecuteNonQueryAsync();
        await using var seed = new NpgsqlCommand("""
            WITH jobs AS MATERIALIZED (
                SELECT n, gen_random_uuid() AS id FROM generate_series(0, $2 - 1) AS n
            ), inserted AS (
                INSERT INTO bifrost_allocation.intent
                    (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline)
                SELECT 'tenant-warm', id, 'scope-' || $1, 1, $1, 'op-' || $1 || '-' || n, sha256('{}'::bytea),
                       '{}', clock_timestamp() + interval '10 minutes' FROM jobs
                RETURNING invocation_id
            )
            INSERT INTO bifrost_allocation.workflow_pending (tenant, invocation_id, pool, priority)
            SELECT 'tenant-warm', id, $1, n % 5 FROM jobs JOIN inserted ON id = invocation_id ORDER BY n
            """, connection, tx);
        PgParamBuilder.For(seed.Parameters)
            .Text(pool)
            .Int(count);
        await Assert.That(await seed.ExecuteNonQueryAsync()).IsEqualTo(count);
        await FencedCommit.CommitOnceAsync(tx);
    }

    /// <remarks>The warmed sessions belong to one run; a second drain opens its own and finds nothing left.</remarks>
    [Test]
    [Arguments("Relaxed")]
    [Arguments("KeyedRelaxed")]
    [Arguments("Exact")]
    [Arguments("Fifo")]
    public async Task WarmedDispatcherDrainsEveryJobOnceAndLeavesNoOpenState(string policy)
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;

        string pool = $"warm-{policy.ToLowerInvariant()}-{Guid.NewGuid():N}";
        var limits = WarmLimits(policy);
        const int totalJobs = 150;
        await this.SeedWarmPoolAsync(connection, pool, limits, totalJobs, keyed: policy.StartsWith("Keyed", StringComparison.Ordinal));

        var seen = new ConcurrentBag<Guid>();
        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            (grant, _) =>
            {
                seen.Add(grant.InvocationId);
                return ValueTask.FromResult(Success);
            });

        await dispatcher.WarmAsync();
        await dispatcher.WarmAsync();
        long drained = await dispatcher.DrainAsync();

        await Assert.That(drained).IsEqualTo(totalJobs);
        await Assert.That(seen.Distinct().Count()).IsEqualTo(totalJobs);
        await AssertPoolSettledAsync(connection, pool, totalJobs);

        await Assert.That(await dispatcher.DrainAsync()).IsEqualTo(0L);
    }

    /// <summary>Probe on another session before the handler returns, while an inline pump still owns its transaction.</summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WakeHandlerReadsItsLeaseOnlyWhenCommitIsRequired(bool requireCommitted)
    {
        await using var dataSource = await this.StartAsync();
        await using var observerScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var observer = observerScope.Connection;
        string pool = $"visible-{Guid.NewGuid():N}";
        var limits = WarmLimits("Fifo");
        await this.SeedWarmPoolAsync(observer, pool, limits, 1, keyed: false);
        bool? visible = null;
        bool? claimLocked = null;
        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            (grant, _) =>
            {
                using var check = new NpgsqlCommand("""
                    SELECT EXISTS (
                        SELECT 1 FROM bifrost_allocation.intent
                        WHERE tenant = $1 AND invocation_id = $2 AND work_id = $3 AND lease_id = $4
                          AND outcome_kind IS NULL AND lease_expires_at > clock_timestamp())
                    """, observer);
                PgParamBuilder.For(check.Parameters)
                    .Text(grant.Tenant)
                    .Uuid(grant.InvocationId)
                    .Uuid(grant.WorkId)
                    .Uuid(grant.Lease!.LeaseId);
                visible = (bool)check.ExecuteScalar()!;
                using var probe = new NpgsqlCommand("""
                    SELECT 1 FROM bifrost_allocation.intent
                    WHERE tenant = $1 AND invocation_id = $2 FOR UPDATE NOWAIT
                    """, observer);
                PgParamBuilder.For(probe.Parameters)
                    .Text(grant.Tenant)
                    .Uuid(grant.InvocationId);
                try
                {
                    probe.ExecuteScalar();
                    claimLocked = false;
                }
                catch (PostgresException error) when (error.SqlState == PostgresErrorCodes.LockNotAvailable)
                {
                    claimLocked = true;
                }

                return ValueTask.FromResult(Success);
            },
            new PostgresWorkDispatcherOptions { RequireCommittedLease = requireCommitted });

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        await Assert.That(await dispatcher.RunUntilCompletedAsync(1, timeout.Token)).IsEqualTo(1L);
        await Assert.That(visible).IsEqualTo(requireCommitted);
        await Assert.That(claimLocked).IsEqualTo(!requireCommitted);
        await AssertPoolSettledAsync(observer, pool, 1);
    }

    [Test]
    public async Task WarmAsyncOnRelaxedPoolWithoutPoolRowWarmsNothing()
    {
        await using var dataSource = await this.StartAsync();
        string pool = $"warm-empty-{Guid.NewGuid():N}";
        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            WarmLimits("Relaxed"),
            (_, _) => ValueTask.FromResult(Success));

        await dispatcher.WarmAsync();

        await Assert.That(await dispatcher.DrainAsync()).IsEqualTo(0L);
    }

    /// <remarks>The data source is unpooled, so a released session closes its backend and leaves pg_stat_activity.</remarks>
    [Test]
    public async Task UnusedWarmSessionsAreReleasedOnDispose()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"warm-dispose-{Guid.NewGuid():N}";
        var limits = WarmLimits("Relaxed");
        await this.SeedWarmPoolAsync(connection, pool, limits, 8, keyed: false);

        string application = $"warm-dispose-{Guid.NewGuid():N}"[..40];
        var builder = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(DatabaseVariable))
        {
            Pooling = false,
            ApplicationName = application,
        };
        await using var unpooled = BifrostNpgsqlDataSourceDefaults.CreatePooled(builder.ConnectionString);
        var dispatcher = new PostgresWorkDispatcher(
            unpooled,
            pool,
            limits,
            (_, _) => ValueTask.FromResult(Success));
        await dispatcher.WarmAsync();
        long whileWarm = await CountBackendsAsync(connection, application);
        await dispatcher.DisposeAsync();
        long afterDispose = await CountBackendsAsync(connection, application, waitForNone: true);

        await Assert.That(whileWarm).IsEqualTo(2L);
        await Assert.That(afterDispose).IsEqualTo(0L);
    }

    /// <remarks>
    /// With <paramref name="waitForNone"/>, polls for a while: a closed backend leaves pg_stat_activity a
    /// moment after the client hangs up.
    /// </remarks>
    private static async Task<long> CountBackendsAsync(NpgsqlConnection connection, string application, bool waitForNone = false)
    {
        for (int attempt = 0; ; attempt++)
        {
            await using var count = new NpgsqlCommand(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1",
                connection);
            PgParamBuilder.For(count.Parameters).Text(application);
            long backends = (long)(await count.ExecuteScalarAsync())!;
            if (!waitForNone || backends == 0 || attempt >= 40)
            {
                return backends;
            }

            await Task.Delay(50);
        }
    }

    /// <remarks>Every job is piled onto one stripe so the other shards find nothing of their own and only stealing reaches the rest.</remarks>
    [Test]
    [Arguments(1)]
    [Arguments(3)]
    [Arguments(33)]
    [Arguments(130)]
    public async Task ShardedDrainEndsOnlyAfterEveryStripeIsEmpty(int totalJobs)
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"warm-tail-{totalJobs}-{Guid.NewGuid():N}";
        var limits = new AllocationLimits { Pool = 32, PerTenant = 32, RelaxedPriority = new(4, 16) };
        await this.SeedWarmPoolAsync(connection, pool, limits, totalJobs, keyed: false);

        await using (var skew = new NpgsqlCommand(
            "UPDATE bifrost_allocation.workflow_pending SET dispatch_stripe = 0 WHERE pool = $1",
            connection))
        {
            PgParamBuilder.For(skew.Parameters).Text(pool);
            await skew.ExecuteNonQueryAsync();
        }

        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            (_, _) => ValueTask.FromResult(Success),
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 4,
                PrefetchPerWorker = 3,
                MaxShardSessions = 4,
                CompletionBatchSize = 8,
            });
        await dispatcher.WarmAsync();

        await Assert.That(await dispatcher.DrainAsync()).IsEqualTo(totalJobs);
        await AssertPoolSettledAsync(connection, pool, totalJobs);
    }

    private static AllocationLimits WarmLimits(string policy) => policy switch
    {
        "Relaxed" => new() { Pool = 64, PerTenant = 64, RelaxedPriority = new(4, 16) },
        "KeyedRelaxed" => new() { Pool = 64, PerTenant = 64, FairnessKey = new() { Pending = 256, Concurrency = 16 }, RelaxedPriority = new(4, 16) },
        "Exact" => new() { Pool = 64, PerTenant = 64, VirtualPriority = new(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1), PoolWide: true) },
        "Fifo" => new() { Pool = 64, PerTenant = 64, FirstInFirstOut = true },
        _ => throw new ArgumentOutOfRangeException(nameof(policy)),
    };

    private static async Task AssertPoolSettledAsync(NpgsqlConnection connection, string pool, int totalJobs)
    {
        await using var census = new NpgsqlCommand("""
            SELECT
                (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1),
                (SELECT count(*) FROM bifrost_allocation.intent AS i
                 CROSS JOIN LATERAL bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS o
                 WHERE i.pool = $1 AND i.work_id IS NOT NULL),
                (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1 AND outcome_kind IS NULL),
                (SELECT coalesce(sum(active_count), 0) FROM bifrost_allocation.pool_shard WHERE pool = $1),
                (SELECT active_count FROM bifrost_allocation.pool WHERE pool = $1),
                (SELECT coalesce(sum(active_count), 0) FROM bifrost_allocation.pool_tenant_active WHERE pool = $1)
            """, connection);
        PgParamBuilder.For(census.Parameters).Text(pool);
        await using var row = await census.ExecuteReaderAsync();
        await row.ReadAsync();
        await Assert.That(row.GetInt64(0)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(1)).IsEqualTo(totalJobs);
        await Assert.That(row.GetInt64(2)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(3)).IsEqualTo(0L);
        await Assert.That(row.GetInt32(4)).IsEqualTo(0);
        await Assert.That(row.GetInt64(5)).IsEqualTo(0L);
    }

    private async Task SeedWarmPoolAsync(NpgsqlConnection connection, string pool, AllocationLimits limits, int count, bool keyed)
    {
        string scopeName = $"scope-{pool}";
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, "tenant-warm", scopeName, 1);
            for (int i = 0; i < count; i++)
            {
                var req = new AllocationRequest(
                    "tenant-warm",
                    scopeName,
                    1,
                    Guid.NewGuid(),
                    pool,
                    $"op-{pool}-{i}",
                    "{}",
                    deadline)
                {
                    FairnessKey = keyed ? $"k{i % 8}" : null,
                };
                var recorded = await this.allocator.RecordWorkflowIntentAsync(tx, req, new() { Pool = 512, PerTenant = 512 }, i % 5, limits, default);
                await Assert.That(recorded).IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });
    }
}
