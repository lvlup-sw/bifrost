using System.Collections.Concurrent;

using Npgsql;

using Bifrost.Durable.Allocation;

using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    /// <remarks>The warmed sessions belong to one run; a second drain opens its own and finds nothing left.</remarks>
    [Test]
    [Arguments("Relaxed")]
    [Arguments("KeyedRelaxed")]
    [Arguments("Exact")]
    [Arguments("Fifo")]
    public async Task WarmedDispatcherDrainsEveryJobOnceAndLeavesNoOpenState(string policy)
    {
        await using var dataSource = await this.StartAsync();
        await using var connection = await dataSource.OpenConnectionAsync();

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
        await using var connection = await dataSource.OpenConnectionAsync();
        string pool = $"warm-dispose-{Guid.NewGuid():N}";
        var limits = WarmLimits("Relaxed");
        await this.SeedWarmPoolAsync(connection, pool, limits, 8, keyed: false);

        string application = $"warm-dispose-{Guid.NewGuid():N}"[..40];
        var builder = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(DatabaseVariable))
        {
            Pooling = false,
            ApplicationName = application,
        };
        await using var unpooled = NpgsqlDataSource.Create(builder.ConnectionString);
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
            count.Parameters.AddWithValue(application);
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
        await using var connection = await dataSource.OpenConnectionAsync();
        string pool = $"warm-tail-{totalJobs}-{Guid.NewGuid():N}";
        var limits = new AllocationLimits { Pool = 32, PerTenant = 32, RelaxedPriority = new(4, 16) };
        await this.SeedWarmPoolAsync(connection, pool, limits, totalJobs, keyed: false);

        await using (var skew = new NpgsqlCommand(
            "UPDATE bifrost_allocation.workflow_pending SET dispatch_stripe = 0 WHERE pool = $1",
            connection))
        {
            skew.Parameters.AddWithValue(pool);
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
                (SELECT coalesce(sum(active_count), 0) FROM bifrost_allocation.pool_shard WHERE pool = $1)
            """, connection);
        census.Parameters.AddWithValue(pool);
        await using var row = await census.ExecuteReaderAsync();
        await row.ReadAsync();
        await Assert.That(row.GetInt64(0)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(1)).IsEqualTo(totalJobs);
        await Assert.That(row.GetInt64(2)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(3)).IsEqualTo(0L);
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
