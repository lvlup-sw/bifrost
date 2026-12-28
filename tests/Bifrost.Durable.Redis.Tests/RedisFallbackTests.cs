using System.Diagnostics;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Bifrost.Postgres;
using Npgsql;
using StackExchange.Redis;

namespace Bifrost.Durable.Redis.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed class RedisFallbackTests
{
    // Suppress publication while the Redis listener stays connected.
    [Test]
    [Property("Consumer", "112")]
    public async Task MissedWakeDoesNotStrandWork()
    {
        var redis = Environment.GetEnvironmentVariable("BIFROST_REDIS_TEST_CONN");
        var postgres = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrEmpty(redis) || string.IsNullOrEmpty(postgres))
            Skip.Test("Provide disposable Redis and PostgreSQL connections.");

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(postgres!);
        var allocator = new PostgresAllocator();
        await using (var dbScope = await WorkflowConnectionScope.OpenAsync(source, token))
        await using (var tx = await dbScope.Connection.BeginTransactionAsync(token))
        {
            await allocator.InitializeAsync(tx, token);
            await FencedCommit.CommitOnceAsync(tx, token);
        }

        await using var connection = await ConnectionMultiplexer.ConnectAsync(redis!);
        var pool = "redis-" + Guid.NewGuid().ToString("N");
        var limits = new AllocationLimits { Pool = 1, PerTenant = 1 };
        var pending = new WorkflowPendingLimits { Pool = 32, PerTenant = 32 };
        await using var subscriber = new RedisAdvisoryWakeNotifier(connection);
        await using var publisher = new RedisAdvisoryWakeNotifier(connection);
        await using var listener = subscriber.AcquireScope();
        await subscriber.WaitForWakeAsync(pool, subscriber.ReadEpoch(pool), TimeSpan.FromMilliseconds(100), token);
        while (subscriber.NotificationCount == 0)
        {
            await publisher.NotifyAsync(pool, token);
            await Task.Delay(50, token);
        }

        int effects = 0;
        var budget = TimeSpan.FromMilliseconds(500);
        await using var dispatcher = new PostgresWorkDispatcher(source, pool, limits, (_, _) =>
        {
            Interlocked.Increment(ref effects);
            return ValueTask.FromResult(new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: "done"));
        }, new PostgresWorkDispatcherOptions { WorkerCount = 1, PrefetchPerWorker = 0, PollDelay = budget, WakeNotifier = subscriber });
        var run = dispatcher.RunUntilCompletedAsync(1, token);
        await Task.Delay(150, token);
        var notifications = subscriber.NotificationCount;
        await using var writerScope = await WorkflowConnectionScope.OpenAsync(source, token);
        var writer = writerScope.Connection;
        await using var write = await writer.BeginTransactionAsync(token);
        await allocator.SetGenerationAsync(write, "tenant", pool, 1, token);
        var request = new AllocationRequest("tenant", pool, 1, Guid.NewGuid(), pool, "op", "{}"u8.ToArray(), DateTimeOffset.UtcNow.AddMinutes(1));
        await allocator.RecordWorkflowIntentAsync(write, request, pending, 0, limits, cancellationToken: token);
        await FencedCommit.CommitOnceAsync(write, token);
        var start = Stopwatch.GetTimestamp();
        await Assert.That(await run).IsEqualTo(1L);
        await Assert.That(Stopwatch.GetElapsedTime(start)).IsLessThan(budget + TimeSpan.FromMilliseconds(300));
        await Assert.That(connection.IsConnected).IsTrue();
        await Assert.That(subscriber.NotificationCount).IsEqualTo(notifications);
        await publisher.NotifyAsync(pool, token);
        while (subscriber.NotificationCount == notifications) await Task.Delay(10, token);
        await Assert.That(await dispatcher.DrainAsync(token)).IsZero();
        await Assert.That(effects).IsEqualTo(1);
    }
}
