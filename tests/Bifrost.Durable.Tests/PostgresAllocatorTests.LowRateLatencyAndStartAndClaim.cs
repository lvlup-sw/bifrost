using System.Collections.Concurrent;
using Bifrost.Durable.Allocation;
using Npgsql;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    public async Task WakeClaimFusesSynchronousHandlerIntoSingleCommitAndSupportsAsyncHandlers()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None);
        await using var dataSource = NpgsqlDataSource.Create(database.ConnectionString);
        string pool = $"w4-wake-{Guid.NewGuid():N}";
        string scopeName = $"scope-{pool}";
        var limits = new AllocationLimits { Pool = 16, PerTenant = 16, FirstInFirstOut = true };
        var pendingLimits = new WorkflowPendingLimits { Pool = 64, PerTenant = 64 };
        var deadline = DateTimeOffset.UtcNow.AddHours(1);

        await using (var conn = await dataSource.OpenConnectionAsync())
        {
            await using (var setup = await conn.BeginTransactionAsync())
            {
                await this.allocator.InitializeAsync(setup);
                await this.allocator.SetGenerationAsync(setup, "tenant", scopeName, 1);
                var seedReq = new AllocationRequest("tenant", scopeName, 1, Guid.NewGuid(), pool, "seed-0", "{}", deadline);
                await this.allocator.RecordWorkflowIntentAsync(setup, seedReq, pendingLimits, 0, limits);
                await setup.CommitAsync();
            }
        }

        using var asyncGate = new SemaphoreSlim(0, 4);
        Guid asyncInvocationId = Guid.NewGuid();
        var seen = new ConcurrentQueue<Guid>();

        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            async (grant, ct) =>
            {
                seen.Enqueue(grant.InvocationId);
                if (grant.InvocationId == asyncInvocationId)
                {
                    await asyncGate.WaitAsync(ct);
                }

                return Success;
            },
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 2,
                PrefetchPerWorker = 4,
                PollDelay = TimeSpan.FromSeconds(10),
            });
        await dispatcher.WarmAsync();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        Task<long> runTask = dispatcher.RunUntilCompletedAsync(3, cts.Token);

        while (dispatcher.CompletedCount < 1)
        {
            await Task.Delay(10, cts.Token);
        }

        Guid syncWakeId = Guid.NewGuid();
        await using (var producer = await dataSource.OpenConnectionAsync(cts.Token))
        {
            await using var tx = await producer.BeginTransactionAsync(cts.Token);
            var req = new AllocationRequest("tenant", scopeName, 1, syncWakeId, pool, "sync-1", "{}", deadline);
            var status = await this.allocator.RecordWorkflowIntentAsync(tx, req, pendingLimits, 0, limits, cts.Token);
            await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
            await PostgresWakeNotifier.NotifyInTransactionAsync(tx, pool, cts.Token);
            await tx.CommitAsync(cts.Token);
        }

        while (dispatcher.CompletedCount < 2)
        {
            await Task.Delay(10, cts.Token);
        }

        await using (var producer = await dataSource.OpenConnectionAsync(cts.Token))
        {
            await using var tx = await producer.BeginTransactionAsync(cts.Token);
            var req = new AllocationRequest("tenant", scopeName, 1, asyncInvocationId, pool, "async-2", "{}", deadline);
            var status = await this.allocator.RecordWorkflowIntentAsync(tx, req, pendingLimits, 0, limits, cts.Token);
            await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
            await PostgresWakeNotifier.NotifyInTransactionAsync(tx, pool, cts.Token);
            await tx.CommitAsync(cts.Token);
        }

        while (!seen.Contains(asyncInvocationId))
        {
            await Task.Delay(10, cts.Token);
        }

        asyncGate.Release();
        long totalCompleted = await runTask;
        await Assert.That(totalCompleted).IsEqualTo(3L);

        await using (var verifyConn = await dataSource.OpenConnectionAsync(cts.Token))
        {
            await using var verifyTx = await verifyConn.BeginTransactionAsync(cts.Token);
            var syncObs = await this.allocator.ObserveVisitAsync(verifyTx, "tenant", scopeName, syncWakeId, cts.Token);
            var asyncObs = await this.allocator.ObserveVisitAsync(verifyTx, "tenant", scopeName, asyncInvocationId, cts.Token);
            await Assert.That(syncObs?.CurrentOutcome?.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
            await Assert.That(asyncObs?.CurrentOutcome?.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
        }
    }

    [Test]
    public async Task StartAndClaimCommitsNewWorkAlreadyLeasedAndSpillsOverflowToPending()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None);
        await using var dataSource = NpgsqlDataSource.Create(database.ConnectionString);
        string pool = $"w4-colocated-{Guid.NewGuid():N}";
        string scopeName = $"scope-{pool}";
        var limits = new AllocationLimits { Pool = 2, PerTenant = 2, FirstInFirstOut = true };
        var pendingLimits = new WorkflowPendingLimits { Pool = 32, PerTenant = 32 };
        var deadline = DateTimeOffset.UtcNow.AddHours(1);

        await using (var conn = await dataSource.OpenConnectionAsync())
        {
            await using var setup = await conn.BeginTransactionAsync();
            await this.allocator.InitializeAsync(setup);
            await this.allocator.SetGenerationAsync(setup, "tenant", scopeName, 1);
            var seedReq = new AllocationRequest("tenant", scopeName, 1, Guid.NewGuid(), pool, "warm-0", "{}", deadline);
            await this.allocator.RecordWorkflowIntentAsync(setup, seedReq, pendingLimits, 0, limits);
            await setup.CommitAsync();
        }

        using var holdFirstWave = new SemaphoreSlim(0, 8);
        int enteredCount = 0;

        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            async (grant, ct) =>
            {
                if (grant.Lease!.Payload == "{\"wave\":1}")
                {
                    Interlocked.Increment(ref enteredCount);
                    await holdFirstWave.WaitAsync(ct);
                }

                return Success;
            },
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 2,
                PrefetchPerWorker = 0,
                PollDelay = TimeSpan.FromSeconds(10),
            });
        await dispatcher.WarmAsync();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        Task<long> runTask = dispatcher.RunUntilCompletedAsync(5, cts.Token);
        while (dispatcher.CompletedCount < 1)
        {
            await Task.Delay(10, cts.Token);
        }

        var batch = Enumerable.Range(0, 4)
            .Select(i => new AllocationRequest("tenant", scopeName, 1, Guid.NewGuid(), pool, $"direct-{i}", "{\"wave\":1}", deadline))
            .ToArray();
        int directClaimed = await dispatcher.StartAndClaimAsync(batch, pendingLimits, cts.Token);
        await Assert.That(directClaimed).IsEqualTo(2);

        while (Volatile.Read(ref enteredCount) < 2)
        {
            await Task.Delay(10, cts.Token);
        }

        await using (var inspect = await dataSource.OpenConnectionAsync(cts.Token))
        {
            await using var countPending = new NpgsqlCommand(
                "SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1",
                inspect);
            countPending.Parameters.AddWithValue(pool);
            long pendingRows = (long)(await countPending.ExecuteScalarAsync(cts.Token))!;
            await Assert.That(pendingRows).IsEqualTo(2L);
        }

        holdFirstWave.Release(4);
        long completed = await runTask;
        await Assert.That(completed).IsEqualTo(5L);
    }
}
