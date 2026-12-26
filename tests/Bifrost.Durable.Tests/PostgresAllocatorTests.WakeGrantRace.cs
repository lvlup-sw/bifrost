using Npgsql;
using NpgsqlTypes;
using Bifrost.Durable.Allocation;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    /// <summary>
    /// Two dispatchers on one FIFO pool both wake for the same pending row. The first takes the pool row lock, leases the
    /// row and commits while the second waits on the pool row lock. Under READ COMMITTED the second statement's snapshot was
    /// taken before that wait. The second claim must recheck the pending row and intent and return no grants.
    /// Otherwise a second handler can run with a work ID that was never persisted.
    /// </summary>
    /// <returns>A task that completes when the race has been checked.</returns>
    [Test]
    public async Task WakeLockOnASharedFifoPoolDoesNotGrantARowAnotherDispatcherLeasedWhileItWaited()
    {
        await using var dataSource = await this.StartAsync();
        await using var first = await dataSource.OpenConnectionAsync();
        await using var second = await dataSource.OpenConnectionAsync();
        await using var monitor = await dataSource.OpenConnectionAsync();
        var limits = new AllocationLimits { Pool = 4, PerTenant = 4, FirstInFirstOut = true };
        var request = NewRequest();
        await InTransactionAsync(first, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, request.Generation);
            var status = await this.allocator.RecordWorkflowIntentAsync(tx, request, new() { Pool = 4, PerTenant = 4 }, 0, limits, default);
            await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
            return true;
        });

        await using var firstTx = await first.BeginTransactionAsync();
        var firstGrants = await LockWakeFifoAsync(first, firstTx, request.Pool, limits.Pool);
        await Assert.That(firstGrants.Count).IsEqualTo(1);
        await Assert.That(firstGrants[0].InvocationId).IsEqualTo(request.InvocationId);

        var secondWake = LockWakeFifoAsync(second, null, request.Pool, limits.Pool);
        await WaitUntilBlockedAsync(monitor, second.ProcessID);
        await FinalizeWakeFifoLeaseAsync(first, firstTx, firstGrants[0]);
        await firstTx.CommitAsync();

        var secondGrants = await secondWake;
        await Assert.That(secondGrants.Count).IsEqualTo(0);
        var leasedWorkId = await ExecuteAsync(
            monitor,
            null,
            "SELECT work_id FROM bifrost_allocation.intent WHERE tenant = $1 AND invocation_id = $2",
            request.Tenant,
            request.InvocationId);
        await Assert.That(leasedWorkId).IsEqualTo(firstGrants[0].WorkId);
    }

    private static async Task<List<AllocatedWorkGrant>> LockWakeFifoAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string pool,
        int poolCapacity)
    {
        await using var command = new NpgsqlCommand(PostgresAllocator.LockWakeFifoSql, connection, transaction);
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = poolCapacity });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = poolCapacity });
        command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = TimeSpan.FromMinutes(1) });
        var grants = new List<AllocatedWorkGrant>();
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            grants.Add(PostgresAllocator.ReadBatchGrantRow(reader, 0, hasLease: true));
        }

        return grants;
    }

    private static async Task FinalizeWakeFifoLeaseAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, AllocatedWorkGrant grant)
    {
        await using var command = new NpgsqlCommand(PostgresAllocator.FinalizeWakeFifoLeaseSql, connection, transaction);
        command.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = [grant.Tenant] });
        command.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [grant.InvocationId] });
        command.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [grant.WorkId] });
        command.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [(grant.Lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId] });
        command.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, TypedValue = [grant.AdmittedAt] });
        command.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, TypedValue = [grant.Lease.ExpiresAt] });
        command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = TimeSpan.Zero });
        await Assert.That(await command.ExecuteNonQueryAsync()).IsEqualTo(1);
    }
}
