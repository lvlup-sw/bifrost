// =============================================================================
// <copyright file="RedisAdvisoryWakeNotifierTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;

using NSubstitute;

using StackExchange.Redis;

namespace Bifrost.Durable.Redis.Tests;

[Property("Category", "Unit")]
public sealed class RedisAdvisoryWakeNotifierTests
{
    [Test]
    public async Task CoalescesBurstNotificationsPerPoolAndPreventsPubSubStorms()
    {
        var bus = new InMemoryRedisBus();
        var node = bus.CreateNode();
        var fakeTime = new TimerCountingTimeProvider();
        await using var notifier = new RedisAdvisoryWakeNotifier(
            node.Multiplexer,
            new BifrostDurableRedisWakeOptions
            {
                ChannelPrefix = "test:wake:",
                CoalesceWindow = TimeSpan.FromMilliseconds(5),
            },
            timeProvider: fakeTime);

        for (int i = 0; i < 64; i++)
        {
            notifier.ScheduleNotify("pool-alpha");
            notifier.ScheduleNotify("pool-beta");
        }

        await Assert.That(await WaitUntilAsync(() => fakeTime.TimersCreated >= 2)).IsTrue();
        await Assert.That(bus.PublishCount).IsEqualTo(0L);

        fakeTime.Advance(TimeSpan.FromMilliseconds(5));

        await WaitUntilAsync(() => notifier.SentNotifyCommandCount >= 2);

        await Assert.That(notifier.SentNotifyCommandCount).IsEqualTo(2L);
        await Assert.That(bus.PublishCount).IsEqualTo(2L);
        var channels = bus.PublishedMessages.Select(m => m.Channel).OrderBy(static c => c, StringComparer.Ordinal).ToArray();
        await Assert.That(channels).IsEquivalentTo(["test:wake:pool-alpha", "test:wake:pool-beta"]);
        node.Multiplexer.DidNotReceiveWithAnyArgs().GetDatabase(default, default);
    }

    [Test]
    public async Task ConcurrentNotifyAsyncCoalescesAndTriggersTrailingPublishWhenWakeArrivesMidFlight()
    {
        var bus = new InMemoryRedisBus();
        var node = bus.CreateNode();
        await using var notifier = new RedisAdvisoryWakeNotifier(
            node.Multiplexer,
            new BifrostDurableRedisWakeOptions
            {
                CoalesceWindow = TimeSpan.Zero,
            });

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstPublishEntered = bus.GateNextPublish(release.Task);
        var first = notifier.NotifyAsync("pool-concurrent").AsTask();
        await firstPublishEntered.WaitAsync(TimeSpan.FromSeconds(10));

        var trailing = Enumerable.Range(0, 63)
            .Select(_ => notifier.NotifyAsync("pool-concurrent").AsTask())
            .ToArray();
        await Assert.That(trailing.Any(static task => task.IsCompleted)).IsFalse();

        release.SetResult();
        await first;
        await Task.WhenAll(trailing);

        await Assert.That(notifier.SentNotifyCommandCount).IsEqualTo(2L);
        await Assert.That(bus.PublishCount).IsEqualTo(2L);
        await Assert.That(notifier.PublishFailureCount).IsEqualTo(0L);
    }

    [Test]
    public async Task FanoutDeliveryWakesAllWorkersSubscribedToTargetPoolWithoutWakingOtherPools()
    {
        var bus = new InMemoryRedisBus();
        var publisherNode = bus.CreateNode();
        var workerNode1 = bus.CreateNode();
        var workerNode2 = bus.CreateNode();
        var unrelatedWorkerNode = bus.CreateNode();

        var options = new BifrostDurableRedisWakeOptions
        {
            ChannelPrefix = "cluster:wake:",
            CoalesceWindow = TimeSpan.Zero,
        };

        await using var publisher = new RedisAdvisoryWakeNotifier(publisherNode.Multiplexer, options);
        await using var worker1 = new RedisAdvisoryWakeNotifier(workerNode1.Multiplexer, options);
        await using var worker2 = new RedisAdvisoryWakeNotifier(workerNode2.Multiplexer, options);
        await using var unrelatedWorker = new RedisAdvisoryWakeNotifier(unrelatedWorkerNode.Multiplexer, options);

        await using var scope1 = worker1.AcquireScope();
        await using var scope2 = worker2.AcquireScope();
        await using var scope3 = unrelatedWorker.AcquireScope();

        long epoch1 = worker1.ReadEpoch("gpu-pool");
        long epoch2 = worker2.ReadEpoch("gpu-pool");
        long unrelatedEpoch = unrelatedWorker.ReadEpoch("cpu-pool");

        var wait1 = worker1.WaitForWakeAsync("gpu-pool", epoch1, TimeSpan.FromSeconds(5)).AsTask();
        var wait2 = worker2.WaitForWakeAsync("gpu-pool", epoch2, TimeSpan.FromSeconds(5)).AsTask();
        var unrelatedWait = unrelatedWorker.WaitForWakeAsync("cpu-pool", unrelatedEpoch, TimeSpan.FromMilliseconds(40)).AsTask();

        await WaitUntilAsync(() => bus.SubscribeCount >= 3);

        await Assert.That(bus.SubscribeCount).IsEqualTo(3L);

        long sw = Stopwatch.GetTimestamp();
        await publisher.NotifyAsync("gpu-pool");

        bool woke1 = await wait1;
        bool woke2 = await wait2;
        TimeSpan wakeElapsed = Stopwatch.GetElapsedTime(sw);
        bool unrelatedWoke = await unrelatedWait;

        await Assert.That(woke1).IsTrue();
        await Assert.That(woke2).IsTrue();
        await Assert.That(wakeElapsed).IsLessThan(TimeSpan.FromSeconds(1));
        await Assert.That(unrelatedWoke).IsFalse();
        await Assert.That(worker1.NotificationCount).IsEqualTo(1L);
        await Assert.That(worker2.NotificationCount).IsEqualTo(1L);
        await Assert.That(unrelatedWorker.NotificationCount).IsEqualTo(0L);

        publisherNode.Multiplexer.DidNotReceiveWithAnyArgs().GetDatabase(default, default);
        workerNode1.Multiplexer.DidNotReceiveWithAnyArgs().GetDatabase(default, default);
        workerNode2.Multiplexer.DidNotReceiveWithAnyArgs().GetDatabase(default, default);
    }

    [Test]
    public async Task DegradesGracefullyWhenRedisDisconnectedOrPublishThrowsAndFallsBackToPostgresPollDelay()
    {
        var bus = new InMemoryRedisBus();
        var disconnectedNode = bus.CreateNode(initiallyConnected: false);
        await using var offlineNotifier = new RedisAdvisoryWakeNotifier(
            disconnectedNode.Multiplexer,
            new BifrostDurableRedisWakeOptions
            {
                CoalesceWindow = TimeSpan.Zero,
                ReconnectDelay = TimeSpan.FromMilliseconds(25),
            });

        long localEpoch = offlineNotifier.ReadEpoch("pool-offline");
        offlineNotifier.ScheduleNotify("pool-offline");
        bool localWoke = await offlineNotifier.WaitForWakeAsync("pool-offline", localEpoch, TimeSpan.FromSeconds(1));
        await Assert.That(localWoke).IsTrue();

        await offlineNotifier.NotifyAsync("pool-offline");
        await Assert.That(offlineNotifier.PublishFailureCount).IsGreaterThanOrEqualTo(1L);

        long idleEpoch = offlineNotifier.ReadEpoch("pool-offline");
        bool idleWoke = await offlineNotifier.WaitForWakeAsync("pool-offline", idleEpoch, TimeSpan.FromMilliseconds(35));
        await Assert.That(idleWoke).IsFalse();

        bus.PublishFault = () => new RedisConnectionException(ConnectionFailureType.UnableToConnect, "Redis unavailable", null, CommandStatus.Unknown);
        var throwingNode = bus.CreateNode(initiallyConnected: true);
        await using var throwingNotifier = new RedisAdvisoryWakeNotifier(
            throwingNode.Multiplexer,
            new BifrostDurableRedisWakeOptions
            {
                CoalesceWindow = TimeSpan.Zero,
            });

        await throwingNotifier.NotifyAsync("pool-fault");
        await Assert.That(throwingNotifier.PublishFailureCount).IsEqualTo(1L);
        await Assert.That(throwingNotifier.SentNotifyCommandCount).IsEqualTo(0L);

        bus.PublishFault = null;
        await throwingNotifier.NotifyAsync("pool-fault");
        await Assert.That(throwingNotifier.SentNotifyCommandCount).IsEqualTo(1L);

        throwingNode.Multiplexer.DidNotReceiveWithAnyArgs().GetDatabase(default, default);
    }

    [Test]
    public async Task ReconnectAfterSubscribeFailureOrDisconnectResubscribesAndPulsesCatchUp()
    {
        int subscribeFailuresRemaining = 1;
        var bus = new InMemoryRedisBus
        {
            SubscribeFault = () => Interlocked.Decrement(ref subscribeFailuresRemaining) >= 0
                ? new RedisTimeoutException(CommandFlags.None, "Subscribe timed out", CommandStatus.WaitingToBeSent)
                : null,
        };
        var node = bus.CreateNode(initiallyConnected: true);
        await using var notifier = new RedisAdvisoryWakeNotifier(
            node.Multiplexer,
            new BifrostDurableRedisWakeOptions
            {
                CoalesceWindow = TimeSpan.Zero,
                ReconnectDelay = TimeSpan.FromMilliseconds(20),
            });

        long initialEpoch = notifier.ReadEpoch("pool-recover");
        bool initialCatchUp = await notifier.WaitForWakeAsync("pool-recover", initialEpoch, TimeSpan.FromSeconds(2));
        await Assert.That(initialCatchUp).IsTrue();
        await Assert.That(notifier.SubscribeFailureCount).IsGreaterThanOrEqualTo(1L);

        long beforeDisconnectEpoch = notifier.ReadEpoch("pool-recover");
        node.Disconnect();
        await Assert.That(bus.HandlerCount("bifrost:wake:pool-recover")).IsEqualTo(0);
        node.Reconnect();

        bool restoreCatchUp = await notifier.WaitForWakeAsync("pool-recover", beforeDisconnectEpoch, TimeSpan.FromSeconds(2));
        await Assert.That(restoreCatchUp).IsTrue();

        await Assert.That(await WaitUntilAsync(() => bus.HandlerCount("bifrost:wake:pool-recover") == 1)).IsTrue();
        var otherNode = bus.CreateNode();
        await using var producer = new RedisAdvisoryWakeNotifier(
            otherNode.Multiplexer,
            new BifrostDurableRedisWakeOptions { CoalesceWindow = TimeSpan.Zero });
        long notificationsBefore = notifier.NotificationCount;
        await producer.NotifyAsync("pool-recover");
        await Assert.That(notifier.NotificationCount).IsEqualTo(notificationsBefore + 1);
    }

    [Test]
    public async Task LazyFactoryFailureAtStartupDegradesGracefullyWithoutThrowingAndRecoversOnRetry()
    {
        var bus = new InMemoryRedisBus();
        var node = bus.CreateNode();
        int attempts = 0;

        var secondAttempt = new TaskCompletionSource<IConnectionMultiplexer>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var notifier = new RedisAdvisoryWakeNotifier(
            new BifrostDurableRedisWakeOptions
            {
                CoalesceWindow = TimeSpan.Zero,
                ReconnectDelay = TimeSpan.FromMilliseconds(25),
                ConnectionMultiplexerFactory = () =>
                {
                    if (Interlocked.Increment(ref attempts) == 1)
                    {
                        return Task.FromException<IConnectionMultiplexer>(
                            new RedisConnectionException(ConnectionFailureType.UnableToConnect, "Startup Redis down", null, CommandStatus.Unknown));
                    }

                    return secondAttempt.Task.WaitAsync(TimeSpan.FromSeconds(30));
                },
            });

        long epoch = notifier.ReadEpoch("pool-startup");
        await notifier.NotifyAsync("pool-startup");
        await Assert.That(notifier.PublishFailureCount).IsEqualTo(1L);
        await Assert.That(notifier.SentNotifyCommandCount).IsEqualTo(0L);

        secondAttempt.SetResult(node.Multiplexer);
        await WaitUntilAsync(() => notifier.IsConnected);

        await Assert.That(notifier.IsConnected).IsTrue();
        await notifier.NotifyAsync("pool-startup");
        await Assert.That(notifier.SentNotifyCommandCount).IsEqualTo(1L);
        await Assert.That(notifier.ReadEpoch("pool-startup")).IsGreaterThan(epoch);
    }

    [Test]
    public async Task DisposeReturnsBeforeAnUncancelableFactoryAndRetiresItsLateConnectionExactlyOnce()
    {
        var factory = new DelayedFactory();
        var mux = new InMemoryRedisBus().CreateNode().Multiplexer;
        var released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        mux.DisposeAsync().Returns(_ =>
        {
            released.TrySetResult();
            return ValueTask.CompletedTask;
        });

        await using var notifier = new RedisAdvisoryWakeNotifier(new BifrostDurableRedisWakeOptions
        {
            ConnectionMultiplexerFactory = factory.Start,
        });
        await using var scope = notifier.AcquireScope();
        await factory.Started.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await notifier.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        factory.Connection.SetResult(mux);
        await released.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await mux.Received(1).DisposeAsync();
        await Assert.That(notifier.IsConnected).IsFalse();
    }

    private sealed class DelayedFactory
    {
        public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<IConnectionMultiplexer> Connection { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<IConnectionMultiplexer> Start()
        {
            this.Started.TrySetResult();
            return this.Connection.Task.WaitAsync(TimeSpan.FromSeconds(30));
        }
    }

    [Test]
    public async Task ScopeReleaseAndDisposeHandleUnsubscribeFaultsAndPreventPostDisposePublishes()
    {
        var bus = new InMemoryRedisBus
        {
            UnsubscribeFault = () => new RedisConnectionException(ConnectionFailureType.SocketClosed, "Socket closed on shutdown", null, CommandStatus.Unknown),
        };
        var node = bus.CreateNode();

        for (int round = 0; round < 10; round++)
        {
            var notifier = new RedisAdvisoryWakeNotifier(
                node.Multiplexer,
                new BifrostDurableRedisWakeOptions
                {
                    CoalesceWindow = TimeSpan.FromMilliseconds(2),
                });

            await using (notifier.AcquireScope())
            {
                await ReadEpochAsync(bus, notifier);
            }

            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var publishEntered = bus.GateNextPublish(release.Task);
            var inFlight = notifier.NotifyAsync("pool-dispose").AsTask();
            await publishEntered.WaitAsync(TimeSpan.FromSeconds(10));
            var queued = Enumerable.Range(0, 8).Select(_ => NotifyIgnoringShutdownAsync(notifier, "pool-dispose")).ToArray();
            notifier.ScheduleNotify("pool-dispose");
            long startedBeforeDispose = bus.PublishStartedCount;

            var disposal = notifier.DisposeAsync().AsTask();
            release.SetResult();
            await disposal;
            await NotifyIgnoringShutdownAsync(inFlight);
            await Task.WhenAll(queued);

            await Assert.That(bus.PublishStartedCount).IsEqualTo(startedBeforeDispose);
            await Assert.That(() => notifier.NotifyAsync("pool-dispose").AsTask()).Throws<ObjectDisposedException>();
            notifier.ScheduleNotify("pool-dispose");
        }

        static async ValueTask ReadEpochAsync(InMemoryRedisBus bus, RedisAdvisoryWakeNotifier notifier)
        {
            long subscribesBefore = bus.SubscribeCount;
            long epoch = notifier.ReadEpoch("pool-dispose");
            var waitTask = notifier.WaitForWakeAsync("pool-dispose", epoch, TimeSpan.FromSeconds(30)).AsTask();
            await Assert.That(await WaitUntilAsync(() => bus.SubscribeCount > subscribesBefore)).IsTrue();
            notifier.PulseLocal("pool-dispose");
            await waitTask;
        }
    }

    private static async Task NotifyIgnoringShutdownAsync(RedisAdvisoryWakeNotifier notifier, string pool)
    {
        try
        {
            await notifier.NotifyAsync(pool);
        }
        catch (ObjectDisposedException)
        {
        }
        catch (OperationCanceledException)
        {
        }
    }

    private static async Task NotifyIgnoringShutdownAsync(Task pending)
    {
        try
        {
            await pending.WaitAsync(TimeSpan.FromSeconds(10));
        }
        catch (OperationCanceledException)
        {
        }
    }

    private static async Task<bool> WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
        while (DateTime.UtcNow < deadline)
        {
            if (condition())
            {
                return true;
            }

            await Task.Yield();
        }

        return condition();
    }

    [Test]
    public async Task AddBifrostDurableRedisWakeRegistersAsPoolWakeNotifierInDependencyInjection()
    {
        var bus = new InMemoryRedisBus();
        var node = bus.CreateNode();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(node.Multiplexer);
        services.AddSingleton<IPoolWakeNotifier>(Substitute.For<IPoolWakeNotifier>());
        services.AddBifrostDurableRedisWake(options =>
        {
            options.ChannelPrefix = "di:wake:";
            options.CoalesceWindow = TimeSpan.Zero;
        });

        await using var provider = services.BuildServiceProvider();
        var wakeNotifier = provider.GetRequiredService<IPoolWakeNotifier>();
        var redisNotifier = provider.GetRequiredService<RedisAdvisoryWakeNotifier>();

        await Assert.That(wakeNotifier).IsTypeOf<RedisAdvisoryWakeNotifier>();
        await Assert.That(wakeNotifier).IsSameReferenceAs(redisNotifier);
        await Assert.That(redisNotifier.FormatChannelName("p1")).IsEqualTo("di:wake:p1");

        await wakeNotifier.NotifyAsync("p1");
        await Assert.That(bus.PublishedMessages.Select(m => m.Channel)).Contains("di:wake:p1");
    }

    [Test]
    public async Task AddBifrostDurableRedisWakePreservesPrecedenceWhenCalledBeforeWorkflowRegistration()
    {
        var bus = new InMemoryRedisBus();
        var node = bus.CreateNode();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(node.Multiplexer);
        services.AddBifrostDurableRedisWake(options =>
        {
            options.CoalesceWindow = TimeSpan.Zero;
        });
        DurableWorkflowRegistration.AddDefaultPoolWakeNotifier(services);

        await using var provider = services.BuildServiceProvider();
        var wakeNotifier = provider.GetRequiredService<IPoolWakeNotifier>();
        await Assert.That(wakeNotifier).IsSameReferenceAs(provider.GetRequiredService<RedisAdvisoryWakeNotifier>());
    }

    [Test]
    public async Task AddBifrostPostgresWorkDispatcherUsesRegisteredRedisAdvisoryWakeNotifier()
    {
        var bus = new InMemoryRedisBus();
        var node = bus.CreateNode();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(_ => BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=127.0.0.1;Database=bifrost_test;Username=postgres"));
        services.AddSingleton(node.Multiplexer);
        services.AddBifrostDurableRedisWake(options =>
        {
            options.ChannelPrefix = "dispatcher:wake:";
            options.CoalesceWindow = TimeSpan.Zero;
        });
        services.AddBifrostPostgresWorkDispatcher(
            "redis-pool",
            new AllocationLimits { Pool = 4, PerTenant = 4 },
            (_, _, _) => ValueTask.FromResult(new AllocationOutcome(AllocationOutcomeKind.Succeeded)));

        await using var provider = services.BuildServiceProvider();
        var dispatcher = provider.GetRequiredKeyedService<PostgresWorkDispatcher>("redis-pool");
        var wakeNotifier = provider.GetRequiredService<IPoolWakeNotifier>();

        await Assert.That(dispatcher).IsNotNull();
        await Assert.That(wakeNotifier).IsTypeOf<RedisAdvisoryWakeNotifier>();
        await Assert.That(dispatcher.ActiveWakeNotifier).IsSameReferenceAs(wakeNotifier);
    }

    [Test]
    public async Task OptionsValidationRejectsInvalidValues()
    {
        var options = new BifrostDurableRedisWakeOptions();

        await Assert.That(() => options.ChannelPrefix = string.Empty).Throws<ArgumentException>();
        await Assert.That(() => options.ChannelPrefix = "   ").Throws<ArgumentException>();
        await Assert.That(() => options.CoalesceWindow = TimeSpan.FromMilliseconds(-1)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => options.ReconnectDelay = TimeSpan.Zero).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => options.ReconnectDelay = TimeSpan.FromMilliseconds(-1)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => options.CoalesceWindow = TimeSpan.FromDays(60)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => options.ReconnectDelay = TimeSpan.FromDays(60)).Throws<ArgumentOutOfRangeException>();
    }

    [Test]
    public async Task AddBifrostDurableRedisWakeRejectsMissingConnectionAndPrefersRegisteredMultiplexer()
    {
        var missing = new ServiceCollection();
        missing.AddLogging();
        missing.AddBifrostDurableRedisWake();
        await using (var provider = missing.BuildServiceProvider())
        {
            await Assert.That(() => provider.GetRequiredService<IPoolWakeNotifier>()).Throws<InvalidOperationException>();
        }

        var bus = new InMemoryRedisBus();
        var node = bus.CreateNode();
        var both = new ServiceCollection();
        both.AddLogging();
        both.AddSingleton(node.Multiplexer);
        both.AddBifrostDurableRedisWake(options =>
        {
            options.ConnectionString = "unused.invalid:6379";
            options.CoalesceWindow = TimeSpan.Zero;
        });
        await using (var provider = both.BuildServiceProvider())
        {
            var notifier = provider.GetRequiredService<RedisAdvisoryWakeNotifier>();
            await notifier.NotifyAsync("shared");
            await Assert.That(bus.PublishedMessages.Select(m => m.Channel)).Contains("bifrost:wake:shared");
        }
    }

    private sealed class TimerCountingTimeProvider : FakeTimeProvider
    {
        private int timersCreated;

        public int TimersCreated => Volatile.Read(ref this.timersCreated);

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = base.CreateTimer(callback, state, dueTime, period);
            Interlocked.Increment(ref this.timersCreated);
            return timer;
        }
    }
}
