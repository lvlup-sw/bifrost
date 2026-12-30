using System.Collections.Concurrent;
using System.Diagnostics;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Npgsql;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    /// <summary>
    /// An idle pump holds its whole window while its claim is in PostgreSQL. The end of that claim gives the places back
    /// and wakes a caller that found no free place, before the time limit of the caller ends.
    /// </summary>
    /// <remarks>
    /// The window is also empty for a moment after a claim returns. The test therefore first sees the next claim wait for the
    /// table lock, because the pump sends one claim at a time.
    /// </remarks>
    [Test]
    public async Task AnEmptyPumpClaimWakesTheCallerThatWaitsForAPlace()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateMigratedAsync(CancellationToken.None);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        string pool = $"pump-window-{Guid.NewGuid():N}";
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.InitializeAsync(tx);
            return true;
        });
        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            new AllocationLimits { Pool = 4, PerTenant = 4, FirstInFirstOut = true },
            static (_, _) => ValueTask.FromResult(Success),
            new PostgresWorkDispatcherOptions { WorkerCount = 2, PrefetchPerWorker = 1, PollDelay = TimeSpan.FromMilliseconds(20) });
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var stop = new CancellationTokenSource();
        Task run = dispatcher.RunAsync(stop.Token);
        while (dispatcher.AvailableDirectSlots <= 0)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(5), limit.Token);
        }

        Task released;
        await using (var held = await connection.BeginTransactionAsync(limit.Token))
        {
            await using var hold = new NpgsqlCommand("LOCK TABLE bifrost_allocation.workflow_pending IN ACCESS EXCLUSIVE MODE", connection, held);
            await hold.ExecuteNonQueryAsync(limit.Token);
            await DeterministicLatch.PollUntilAsync(_ => ClaimWaitsForThePendingTableAsync(dataSource), TimeSpan.FromSeconds(20), limit.Token);
            await Assert.That(dispatcher.AvailableDirectSlots).IsEqualTo(0);

            released = dispatcher.WaitForDirectSlotReleaseAsync(TimeSpan.FromMinutes(5), limit.Token);
            await Assert.That(released.IsCompleted).IsFalse();
            await held.RollbackAsync(limit.Token);
        }

        await released.WaitAsync(TimeSpan.FromSeconds(10));

        await stop.CancelAsync();
        await run;
    }

    /// <summary>Tells if another session of this database waits for the lock on the table of the pending work.</summary>
    private static async Task<bool> ClaimWaitsForThePendingTableAsync(NpgsqlDataSource dataSource)
    {
        await using var observerScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        return await ExecuteAsync(
            observerScope.Connection,
            null,
            """
            SELECT EXISTS (
                SELECT 1 FROM pg_locks
                WHERE NOT granted AND locktype = 'relation'
                  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
                  AND relation = 'bifrost_allocation.workflow_pending'::regclass)
            """) is true;
    }

    [Test]
    public async Task WakeClaimFusesSynchronousHandlerIntoSingleCommitAndSupportsAsyncHandlers()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateMigratedAsync(CancellationToken.None);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        string pool = $"w4-wake-{Guid.NewGuid():N}";
        string scopeName = $"scope-{pool}";
        var limits = new AllocationLimits { Pool = 16, PerTenant = 16, FirstInFirstOut = true };
        var pendingLimits = new WorkflowPendingLimits { Pool = 64, PerTenant = 64 };
        var deadline = DateTimeOffset.UtcNow.AddHours(1);

        await using (var connScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        {
            var conn = connScope.Connection;
            await using (var setup = await conn.BeginTransactionAsync())
            {
                await this.allocator.InitializeAsync(setup);
                await this.allocator.SetGenerationAsync(setup, "tenant", scopeName, 1);
                var seedReq = new AllocationRequest("tenant", scopeName, 1, Guid.NewGuid(), pool, "seed-0", "{}", deadline);
                await this.allocator.RecordWorkflowIntentAsync(setup, seedReq, pendingLimits, 0, limits);
                await FencedCommit.CommitOnceAsync(setup);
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
        await using (var producerScope = await WorkflowConnectionScope.OpenAsync(dataSource, cts.Token))
        {
            var producer = producerScope.Connection;
            await using var tx = await producer.BeginTransactionAsync(cts.Token);
            var req = new AllocationRequest("tenant", scopeName, 1, syncWakeId, pool, "sync-1", "{}", deadline);
            var status = await this.allocator.RecordWorkflowIntentAsync(tx, req, pendingLimits, 0, limits, cts.Token);
            await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
            await PostgresWakeNotifier.NotifyInTransactionAsync(tx, pool, cts.Token);
            await FencedCommit.CommitOnceAsync(tx, cts.Token);
        }

        while (dispatcher.CompletedCount < 2)
        {
            await Task.Delay(10, cts.Token);
        }

        await using (var producerScope = await WorkflowConnectionScope.OpenAsync(dataSource, cts.Token))
        {
            var producer = producerScope.Connection;
            await using var tx = await producer.BeginTransactionAsync(cts.Token);
            var req = new AllocationRequest("tenant", scopeName, 1, asyncInvocationId, pool, "async-2", "{}", deadline);
            var status = await this.allocator.RecordWorkflowIntentAsync(tx, req, pendingLimits, 0, limits, cts.Token);
            await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
            await PostgresWakeNotifier.NotifyInTransactionAsync(tx, pool, cts.Token);
            await FencedCommit.CommitOnceAsync(tx, cts.Token);
        }

        while (!seen.Contains(asyncInvocationId))
        {
            await Task.Delay(10, cts.Token);
        }

        asyncGate.Release();
        long totalCompleted = await runTask;
        await Assert.That(totalCompleted).IsEqualTo(3L);

        await using (var verifyConnScope = await WorkflowConnectionScope.OpenAsync(dataSource, cts.Token))
        {
            var verifyConn = verifyConnScope.Connection;
            await using var verifyTx = await verifyConn.BeginTransactionAsync(cts.Token);
            var syncObs = await this.allocator.ObserveVisitAsync(verifyTx, "tenant", scopeName, syncWakeId, cts.Token);
            var asyncObs = await this.allocator.ObserveVisitAsync(verifyTx, "tenant", scopeName, asyncInvocationId, cts.Token);
            await Assert.That(syncObs?.CurrentOutcome?.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
            await Assert.That(asyncObs?.CurrentOutcome?.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
        }
    }

    /// <remarks>
    /// Consume the LISTEN startup pulse before dispatch so an empty probe cannot reserve
    /// the two slots during admission.
    /// </remarks>
    [Test]
    public async Task StartAndClaimCommitsNewWorkAlreadyLeasedAndSpillsOverflowToPending()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateMigratedAsync(CancellationToken.None);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        string pool = $"w4-colocated-{Guid.NewGuid():N}";
        string scopeName = $"scope-{pool}";
        var limits = new AllocationLimits { Pool = 2, PerTenant = 2, FirstInFirstOut = true };
        var pendingLimits = new WorkflowPendingLimits { Pool = 32, PerTenant = 32 };
        var deadline = DateTimeOffset.UtcNow.AddHours(1);

        await using (var connScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        {
            var conn = connScope.Connection;
            await using var setup = await conn.BeginTransactionAsync();
            await this.allocator.InitializeAsync(setup);
            await this.allocator.SetGenerationAsync(setup, "tenant", scopeName, 1);
            var seedReq = new AllocationRequest("tenant", scopeName, 1, Guid.NewGuid(), pool, "warm-0", "{}", deadline);
            await this.allocator.RecordWorkflowIntentAsync(setup, seedReq, pendingLimits, 0, limits);
            await FencedCommit.CommitOnceAsync(setup);
        }

        using var holdFirstWave = new SemaphoreSlim(0, 8);
        int enteredCount = 0;

        await using var wake = new PostgresWakeNotifier(dataSource);
        long epoch = wake.ReadEpoch(pool);
        await using var listener = wake.AcquireScope();
        await Assert.That(await wake.WaitForWakeAsync(pool, epoch, TimeSpan.FromSeconds(10))).IsTrue();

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
                WakeNotifier = wake,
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

        await using (var inspectScope = await WorkflowConnectionScope.OpenAsync(dataSource, cts.Token))
        {
            var inspect = inspectScope.Connection;
            await using var countPending = new NpgsqlCommand(
                "SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1",
                inspect);
            PgParamBuilder.For(countPending.Parameters).Text(pool);
            long pendingRows = (long)(await countPending.ExecuteScalarAsync(cts.Token))!;
            await Assert.That(pendingRows).IsEqualTo(2L);
        }

        holdFirstWave.Release(4);
        long completed = await runTask;
        await Assert.That(completed).IsEqualTo(5L);
    }

    /// <remarks>
    /// Each shard probe or grant runs as an autocommit command. Count those round trips on the private database
    /// because PostgreSQL can flush earlier transactions to pg_stat_database during either idle interval.
    /// </remarks>
    [Test]
    public async Task ContinuousShardedDispatcherParksEmptyShardsWithoutGrantCommitsAndWakesOnNotify()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateMigratedAsync(CancellationToken.None);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        string pool = $"d2-sharded-{Guid.NewGuid():N}";
        string scopeName = $"scope-{pool}";
        var limits = new AllocationLimits
        {
            Pool = 32,
            PerTenant = 32,
            RelaxedPriority = new(4, 16),
        };
        var pendingLimits = new WorkflowPendingLimits { Pool = 128, PerTenant = 128 };
        var deadline = DateTimeOffset.UtcNow.AddHours(1);

        await using (var connScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        {
            var conn = connScope.Connection;
            await using var setup = await conn.BeginTransactionAsync();
            await this.allocator.InitializeAsync(setup);
            await this.allocator.SetGenerationAsync(setup, "tenant", scopeName, 1);
            var warmReq = new AllocationRequest("tenant", scopeName, 1, Guid.NewGuid(), pool, "hold-0", "{\"hold\":1}", deadline);
            await this.allocator.RecordWorkflowIntentAsync(setup, warmReq, pendingLimits, 0, limits);
            await FencedCommit.CommitOnceAsync(setup);
        }

        using var holdGate = new SemaphoreSlim(0, 4);
        int holdEntered = 0;

        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            async (grant, ct) =>
            {
                if (grant.Lease!.Payload == "{\"hold\":1}")
                {
                    Interlocked.Increment(ref holdEntered);
                    await holdGate.WaitAsync(ct);
                }

                return Success;
            },
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 4,
                PrefetchPerWorker = 7,
                MaxShardSessions = 2,
                PollDelay = TimeSpan.FromMilliseconds(5),
            });
        await dispatcher.WarmAsync();
        if (dispatcher.ActiveWakeNotifier is PostgresWakeNotifier wake)
        {
            await wake.WaitUntilListeningOrDisabledAsync(TimeSpan.FromSeconds(5), CancellationToken.None);
        }

        string databaseName = new NpgsqlConnectionStringBuilder(database.ConnectionString).Database!;
        int commands = 0;
        int grants = 0;
        using var listener = new ActivityListener
        {
            ShouldListenTo = static source => source.Name == "Npgsql",
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                if (activity.GetTagItem("db.namespace") is not string ns ||
                    !string.Equals(ns, databaseName, StringComparison.Ordinal) ||
                    activity.GetTagItem("db.query.text") is not string query)
                {
                    return;
                }

                Interlocked.Increment(ref commands);
                if (query.Contains("grant_relaxed_shard_batch", StringComparison.Ordinal))
                {
                    Interlocked.Increment(ref grants);
                }
            },
        };
        ActivitySource.AddActivityListener(listener);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        Task<long> runTask = dispatcher.RunUntilCompletedAsync(5, cts.Token);
        while (Volatile.Read(ref holdEntered) < 1)
        {
            await Task.Delay(10, cts.Token);
        }

        await Task.Delay(30, cts.Token);
        await Assert.That(Volatile.Read(ref grants)).IsGreaterThan(0);
        int beforePartialIdle = Volatile.Read(ref commands);
        await Task.Delay(160, cts.Token);
        await Assert.That(Volatile.Read(ref commands) - beforePartialIdle).IsLessThanOrEqualTo(3);

        holdGate.Release();
        while (dispatcher.CompletedCount < 1)
        {
            await Task.Delay(10, cts.Token);
        }

        await Task.Delay(30, cts.Token);
        int beforeFullIdle = Volatile.Read(ref commands);
        await Task.Delay(160, cts.Token);
        await Assert.That(Volatile.Read(ref commands) - beforeFullIdle).IsLessThanOrEqualTo(3);

        await using (var producerScope = await WorkflowConnectionScope.OpenAsync(dataSource, cts.Token))
        {
            var producer = producerScope.Connection;
            await using var tx = await producer.BeginTransactionAsync(cts.Token);
            for (int i = 0; i < 4; i++)
            {
                var req = new AllocationRequest("tenant", scopeName, 1, Guid.NewGuid(), pool, $"wave-{i}", "{}", deadline);
                var status = await this.allocator.RecordWorkflowIntentAsync(tx, req, pendingLimits, 0, limits, cts.Token);
                await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
            }

            await PostgresWakeNotifier.NotifyInTransactionAsync(tx, pool, cts.Token);
            await FencedCommit.CommitOnceAsync(tx, cts.Token);
        }

        long total = await runTask;
        await Assert.That(total).IsEqualTo(5L);
    }

    [Test]
    public async Task LiveArrivalFifoDispatcherSustainsSyncAndAsyncArrivalWavesInFifoOrder()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateMigratedAsync(CancellationToken.None);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        string pool = $"d1-fifo-live-{Guid.NewGuid():N}";
        string scopeName = $"scope-{pool}";
        var limits = new AllocationLimits { Pool = 32, PerTenant = 32, FirstInFirstOut = true };
        var pendingLimits = new WorkflowPendingLimits { Pool = 256, PerTenant = 256 };
        var deadline = DateTimeOffset.UtcNow.AddHours(1);

        await using (var connScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        {
            var conn = connScope.Connection;
            await using var setup = await conn.BeginTransactionAsync();
            await this.allocator.InitializeAsync(setup);
            await this.allocator.SetGenerationAsync(setup, "tenant", scopeName, 1);
            await FencedCommit.CommitOnceAsync(setup);
        }

        var observed = new ConcurrentQueue<string>();
        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            async (grant, ct) =>
            {
                string payload = (grant.Lease ?? throw new InvalidOperationException("Expected non-null value.")).Payload;
                observed.Enqueue(payload);
                if (payload.Contains("\"async\":true", StringComparison.Ordinal))
                {
                    await Task.Yield();
                }

                return Success;
            },
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 2,
                PrefetchPerWorker = 15,
                CompletionFlushInterval = TimeSpan.FromMilliseconds(2),
            });
        await dispatcher.WarmAsync();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        const int waves = 6;
        const int perWave = 10;
        Task<long> runTask = dispatcher.RunUntilCompletedAsync(waves * perWave, cts.Token);

        await using (var producerScope = await WorkflowConnectionScope.OpenAsync(dataSource, cts.Token))
        {
            var producer = producerScope.Connection;
            for (int w = 0; w < waves; w++)
            {
                await ProcessWavesAsync(pool, scopeName, limits, pendingLimits, deadline, cts, producer, w);
            }
        }

        long completed = await runTask;
        await Assert.That(completed).IsEqualTo(waves * perWave);
        await Assert.That(observed.Count).IsEqualTo(waves * perWave);

        async ValueTask ProcessWavesAsync(
            string pool,
            string scopeName,
            AllocationLimits limits,
            WorkflowPendingLimits pendingLimits,
            DateTimeOffset deadline,
            CancellationTokenSource cts,
            NpgsqlConnection producer,
            int w)
        {
            bool isAsyncWave = w >= 3;
            await using var tx = await producer.BeginTransactionAsync(cts.Token);
            for (int j = 0; j < perWave; j++)
            {
                int seq = (w * perWave) + j;
                string payload = isAsyncWave
                    ? $"{{\"seq\":{seq},\"async\":true}}"
                    : $"{{\"seq\":{seq},\"async\":false}}";
                var req = new AllocationRequest("tenant", scopeName, 1, Guid.NewGuid(), pool, $"item-{seq}", payload, deadline);
                var status = await this.allocator.RecordWorkflowIntentAsync(tx, req, pendingLimits, 0, limits, cts.Token);
                await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
            }

            await PostgresWakeNotifier.NotifyInTransactionAsync(tx, pool, cts.Token);
            await FencedCommit.CommitOnceAsync(tx, cts.Token);
            await Task.Delay(1, cts.Token);
        }
    }

    [Test]
    public async Task StrictSmallCapFifoDispatcherCoalescesConcurrentSlotCompletionsIntoBatchHandoffs()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateMigratedAsync(CancellationToken.None);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        string pool = $"d3-strict4-{Guid.NewGuid():N}";
        string scopeName = $"scope-{pool}";
        var limits = new AllocationLimits { Pool = 4, PerTenant = 4, FirstInFirstOut = true };
        var pendingLimits = new WorkflowPendingLimits { Pool = 256, PerTenant = 256 };
        var deadline = DateTimeOffset.UtcNow.AddHours(1);
        const int totalJobs = 64;

        await using (var connScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        {
            var conn = connScope.Connection;
            await using var setup = await conn.BeginTransactionAsync();
            await this.allocator.InitializeAsync(setup);
            await this.allocator.SetGenerationAsync(setup, "tenant", scopeName, 1);
            for (int i = 0; i < totalJobs; i++)
            {
                var req = new AllocationRequest("tenant", scopeName, 1, Guid.NewGuid(), pool, $"strict-{i}", "{}", deadline);
                await this.allocator.RecordWorkflowIntentAsync(setup, req, pendingLimits, 0, limits);
            }

            await FencedCommit.CommitOnceAsync(setup);
        }

        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            async (_, _) =>
            {
                await Task.Yield();
                return Success;
            },
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 4,
                PrefetchPerWorker = 0,
                CompletionBatchSize = 4,
            });
        await dispatcher.WarmAsync();

        int handoffs = 0;
        string databaseName = new NpgsqlConnectionStringBuilder(database.ConnectionString).Database ?? throw new InvalidOperationException("Expected non-null value.");
        using var activityListener = new ActivityListener
        {
            ShouldListenTo = static source => source.Name == "Npgsql",
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                if (activity.GetTagItem("db.namespace") is string ns &&
                    string.Equals(ns, databaseName, StringComparison.Ordinal) &&
                    activity.GetTagItem("db.query.text") is string query &&
                    query.Contains("handoff_workflow_batch", StringComparison.Ordinal))
                {
                    Interlocked.Increment(ref handoffs);
                }
            },
        };
        ActivitySource.AddActivityListener(activityListener);

        long drained = await dispatcher.DrainAsync();
        await Assert.That(drained).IsEqualTo(totalJobs);
        await Assert.That(handoffs).IsLessThanOrEqualTo(22);
    }
}
