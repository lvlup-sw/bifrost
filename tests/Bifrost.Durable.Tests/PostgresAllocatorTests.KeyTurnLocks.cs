using Bifrost.Postgres;
using Npgsql;

using NpgsqlTypes;

using Bifrost.Durable.Allocation;

using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    private static readonly TimeSpan TurnLockPatience = TimeSpan.FromSeconds(5);

    /// <remarks>
    /// A handoff deletes pending rows in more than one statement: its own grant, then the grants that steal from
    /// other shards. Each delete retires the key turns it emptied. Two handoffs that touch two keys in opposite orders
    /// must both commit: when both waited for the other's key lock, PostgreSQL aborted one of them as a deadlock after
    /// <c>deadlock_timeout</c>. Whichever handoff takes its second key out of order skips it and finishes first.
    /// </remarks>
    [Test]
    public async Task CrossOrderedPendingRetirementsBothCommit()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"turn-cross-{Guid.NewGuid():N}";
        var limits = WarmLimits("KeyedRelaxed");
        await this.SeedWarmPoolAsync(connection, pool, limits, 16, keyed: true);
        var a = await PendingOfKeyAsync(connection, pool, "k0");
        var b = await PendingOfKeyAsync(connection, pool, "k1");

        await using var firstScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var first = firstScope.Connection;
        await using var secondScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var second = secondScope.Connection;
        await using var tx1 = await first.BeginTransactionAsync();
        await using var tx2 = await second.BeginTransactionAsync();
        await DeletePendingAsync(first, tx1, a[0]);
        await DeletePendingAsync(second, tx2, b[0]);
        var firstCrossing = DeletePendingAsync(first, tx1, b[1]);
        var secondCrossing = DeletePendingAsync(second, tx2, a[1]);
        var finished = await Task.WhenAny(firstCrossing, secondCrossing).WaitAsync(TurnLockPatience);
        await finished;
        if (finished == firstCrossing)
        {
            await FencedCommit.CommitOnceAsync(tx1);
            await secondCrossing.WaitAsync(TurnLockPatience);
            await FencedCommit.CommitOnceAsync(tx2);
        }
        else
        {
            await FencedCommit.CommitOnceAsync(tx2);
            await firstCrossing.WaitAsync(TurnLockPatience);
            await FencedCommit.CommitOnceAsync(tx1);
        }

        await Assert.That(await PendingOfKeyAsync(connection, pool, "k0")).IsEmpty();
        await Assert.That(await PendingOfKeyAsync(connection, pool, "k1")).IsEmpty();
    }

    /// <remarks>
    /// An admission that adds a pending row to a key holds that key's turn lock until it commits. A retirement that
    /// empties the key's visible rows meanwhile must not remove the turn the admission relies on: pending work
    /// without a turn is never granted.
    /// </remarks>
    [Test]
    public async Task RetirementKeepsTheTurnOfAKeyBeingAdmitted()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"turn-seed-{Guid.NewGuid():N}";
        var limits = WarmLimits("KeyedRelaxed");
        await this.SeedWarmPoolAsync(connection, pool, limits, 8, keyed: true);
        var existing = await PendingOfKeyAsync(connection, pool, "k0");

        await using var admittingScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var admitting = admittingScope.Connection;
        await using var admission = await admitting.BeginTransactionAsync();
        await this.RecordKeyedIntentAsync(admission, pool, "k0", limits);

        await using var retiringScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var retiring = retiringScope.Connection;
        await using var retirement = await retiring.BeginTransactionAsync();
        var retire = DeletePendingAsync(retiring, retirement, existing[0]);
        await FencedCommit.CommitOnceAsync(admission);
        await retire.WaitAsync(TurnLockPatience);
        await FencedCommit.CommitOnceAsync(retirement);

        await Assert.That(await PendingOfKeyAsync(connection, pool, "k0")).Count().IsEqualTo(1);
        await Assert.That(await TurnExistsAsync(connection, pool, "k0")).IsTrue();
    }

    /// <remarks>
    /// Deleting the last pending rows of an active key keeps its turn resident so subsequent batches do not re-take
    /// advisory turn locks, and the bounded empty-pool sweep retires the idle turn once no pending or active work remains.
    /// </remarks>
    [Test]
    public async Task ConcurrentRetirementsOfOneKeyKeepItsTurnResidentUntilIdleSweep()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"turn-tail-{Guid.NewGuid():N}";
        var limits = WarmLimits("KeyedRelaxed");
        await this.SeedWarmPoolAsync(connection, pool, limits, 16, keyed: true);
        var rows = await PendingOfKeyAsync(connection, pool, "k0");

        await using var firstScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var first = firstScope.Connection;
        await using var secondScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var second = secondScope.Connection;
        await using var tx1 = await first.BeginTransactionAsync();
        await using var tx2 = await second.BeginTransactionAsync();
        await DeletePendingAsync(first, tx1, rows[0]);
        var trailing = DeletePendingAsync(second, tx2, rows[1]);
        await FencedCommit.CommitOnceAsync(tx1);
        await trailing.WaitAsync(TurnLockPatience);
        await FencedCommit.CommitOnceAsync(tx2);

        await Assert.That(await PendingOfKeyAsync(connection, pool, "k0")).IsEmpty();
        await Assert.That(await TurnExistsAsync(connection, pool, "k0")).IsTrue();

        await using (var drain = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            (_, _) => ValueTask.FromResult(Success),
            new PostgresWorkDispatcherOptions { MaxShardSessions = 1 }))
        {
            await Assert.That(await drain.DrainAsync()).IsEqualTo(14L);
        }

        await Assert.That(await TurnExistsAsync(connection, pool, "k0")).IsFalse();
    }

    /// <remarks>
    /// When a shard finds nothing to grant, it sweeps key turns that have no pending rows. An admission that is adding
    /// a row to such a key keeps the existing turn and holds the key's turn lock until it commits. The sweep cannot
    /// see the uncommitted row, so it must skip the locked key instead of deleting the turn the admission relies on.
    /// </remarks>
    [Test]
    public async Task EmptyPoolSweepKeepsTheTurnOfAKeyBeingAdmitted()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"turn-sweep-{Guid.NewGuid():N}";
        var limits = WarmLimits("KeyedRelaxed");
        await this.SeedWarmPoolAsync(connection, pool, limits, 1, keyed: true);
        await using (var drain = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            (_, _) => ValueTask.FromResult(Success),
            new PostgresWorkDispatcherOptions { MaxShardSessions = 1 }))
        {
            await Assert.That(await drain.DrainAsync()).IsEqualTo(1L);
        }

        await using (var stale = new NpgsqlCommand(
            "INSERT INTO bifrost_allocation.workflow_key_turn (pool, tenant, key, last_turn) VALUES ($1, 'tenant-warm', 'k1', 0)",
            connection))
        {
            PgParamBuilder.For(stale.Parameters).Text(pool);
            await stale.ExecuteNonQueryAsync();
        }

        await using var admittingScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var admitting = admittingScope.Connection;
        await using var admission = await admitting.BeginTransactionAsync();
        await this.RecordKeyedIntentAsync(admission, pool, "k1", limits);

        await using var sweepingScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var sweeping = sweepingScope.Connection;
        await using (var sweep = await sweeping.BeginTransactionAsync())
        {
            var granted = await GrantRelaxedAsync(sweeping, sweep, pool, wanted: 8, limits.FairnessKey!.Concurrency)
                .WaitAsync(TurnLockPatience);
            await Assert.That(granted).IsEmpty();
            await FencedCommit.CommitOnceAsync(sweep);
        }

        await FencedCommit.CommitOnceAsync(admission);

        await Assert.That(await PendingOfKeyAsync(connection, pool, "k1")).Count().IsEqualTo(1);
        await Assert.That(await TurnExistsAsync(connection, pool, "k1")).IsTrue();
    }

    private async Task RecordKeyedIntentAsync(NpgsqlTransaction tx, string pool, string key, AllocationLimits limits)
    {
        var request = new AllocationRequest(
            "tenant-warm",
            $"scope-{pool}",
            1,
            Guid.NewGuid(),
            pool,
            $"op-{pool}-late-{key}",
            "{}",
            DateTimeOffset.UtcNow.AddMinutes(10))
        {
            FairnessKey = key,
        };
        var recorded = await this.allocator.RecordWorkflowIntentAsync(tx, request, new() { Pool = 512, PerTenant = 512 }, 0, limits, default);
        await Assert.That(recorded).IsEqualTo(IntentStatus.Recorded);
    }

    private static async Task<List<Guid>> PendingOfKeyAsync(NpgsqlConnection connection, string pool, string key)
    {
        await using var read = new NpgsqlCommand(
            "SELECT invocation_id FROM bifrost_allocation.workflow_pending WHERE pool = $1 AND dispatch_key = $2 ORDER BY position",
            connection);
        PgParamBuilder.For(read.Parameters)
            .Text(pool)
            .Text(key);
        var rows = new List<Guid>();
        await using var reader = await read.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            rows.Add(reader.GetGuid(0));
        }

        return rows;
    }

    private static async Task DeletePendingAsync(NpgsqlConnection connection, NpgsqlTransaction tx, Guid invocationId)
    {
        await using var delete = new NpgsqlCommand(
            "DELETE FROM bifrost_allocation.workflow_pending WHERE tenant = 'tenant-warm' AND invocation_id = $1",
            connection,
            tx);
        delete.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = invocationId });
        await Assert.That(await delete.ExecuteNonQueryAsync()).IsEqualTo(1);
    }

    private static async Task<bool> TurnExistsAsync(NpgsqlConnection connection, string pool, string key)
    {
        await using var read = new NpgsqlCommand(
            "SELECT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_key_turn WHERE pool = $1 AND tenant = 'tenant-warm' AND key = $2)",
            connection);
        PgParamBuilder.For(read.Parameters)
            .Text(pool)
            .Text(key);
        return (bool)((await read.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }
}
