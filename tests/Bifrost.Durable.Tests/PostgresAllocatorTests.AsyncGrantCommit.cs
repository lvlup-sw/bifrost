using System.Collections.Concurrent;

using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Allocation;

using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    public async Task AsynchronousGrantCommitIsOffByDefault() =>
        await Assert.That(new PostgresWorkDispatcherOptions().AsynchronousGrantCommit).IsFalse();

    [Test]
    [Arguments("Relaxed")]
    [Arguments("Exact")]
    public async Task AsynchronousGrantCommitDrainsEveryJobOnceAndLeavesNoOpenState(string policy)
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;

        string pool = $"async-grant-{policy.ToLowerInvariant()}-{Guid.NewGuid():N}";
        var limits = WarmLimits(policy);
        const int totalJobs = 150;
        await this.SeedWarmPoolAsync(connection, pool, limits, totalJobs, keyed: false);

        var seen = new ConcurrentBag<Guid>();
        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            (grant, _) =>
            {
                seen.Add(grant.InvocationId);
                return ValueTask.FromResult(Success);
            },
            new PostgresWorkDispatcherOptions { AsynchronousGrantCommit = true });

        long drained = await dispatcher.DrainAsync();

        await Assert.That(drained).IsEqualTo(totalJobs);
        await Assert.That(seen.Distinct().Count()).IsEqualTo(totalJobs);
        await AssertPoolSettledAsync(connection, pool, totalJobs);
    }

    [Test]
    public async Task AsynchronousCommitWrapperTurnsOffSynchronousCommitForItsTransactionOnly()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;

        await using (var tx = await connection.BeginTransactionAsync())
        {
            await using (var wrapped = new NpgsqlCommand(PostgresAllocator.WithAsynchronousCommit("SELECT 1 AS one"), connection, tx))
            {
                await Assert.That(await wrapped.ExecuteScalarAsync()).IsEqualTo(1);
            }

            await Assert.That(await ShowSynchronousCommitAsync(connection, tx)).IsEqualTo("off");
            await tx.RollbackAsync();
        }

        await Assert.That(await ShowSynchronousCommitAsync(connection, null)).IsEqualTo("on");
    }

    private static async Task<string> ShowSynchronousCommitAsync(NpgsqlConnection connection, NpgsqlTransaction? tx)
    {
        await using var show = new NpgsqlCommand("SHOW synchronous_commit", connection, tx);
        return (string)((await show.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }
}
