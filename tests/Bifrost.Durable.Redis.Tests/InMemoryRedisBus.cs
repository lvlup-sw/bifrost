// =============================================================================
// <copyright file="InMemoryRedisBus.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Net;

using NSubstitute;

using StackExchange.Redis;

namespace Bifrost.Durable.Redis.Tests;

internal sealed class InMemoryRedisBus
{
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<Action<RedisChannel, RedisValue>, byte>> subscriptions =
        new(StringComparer.Ordinal);
    private readonly ConcurrentQueue<(string Channel, string Payload)> published = new();
    private long publishCount;
    private long subscribeCount;
    private long unsubscribeCount;
    private long publishStartedCount;
    private TaskCompletionSource? pendingGate;
    private TaskCompletionSource? pendingGateEntered;

    public long PublishCount => Interlocked.Read(ref this.publishCount);

    public long SubscribeCount => Interlocked.Read(ref this.subscribeCount);

    public long UnsubscribeCount => Interlocked.Read(ref this.unsubscribeCount);

    /// <summary>Gets the number of publish calls that have started (entered the fake server).</summary>
    public long PublishStartedCount => Interlocked.Read(ref this.publishStartedCount);

    public IReadOnlyCollection<(string Channel, string Payload)> PublishedMessages => this.published.ToArray();

    /// <summary>Gets the number of handlers registered on <paramref name="channel"/>.</summary>
    public int HandlerCount(string channel) =>
        this.subscriptions.TryGetValue(channel, out var handlers) ? handlers.Count : 0;

    /// <summary>
    /// Holds the next publish open: the returned task completes when that publish has entered the fake
    /// server, and the publish proceeds only after <paramref name="release"/> completes.
    /// </summary>
    public Task GateNextPublish(Task release)
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _ = release.ContinueWith(static (_, state) => ((TaskCompletionSource)state!).TrySetResult(), gate, TaskScheduler.Default);
        Volatile.Write(ref this.pendingGateEntered, entered);
        Volatile.Write(ref this.pendingGate, gate);
        return entered.Task;
    }

    public Func<Exception?>? PublishFault { get; set; }

    public Func<Exception?>? SubscribeFault { get; set; }

    public Func<Exception?>? UnsubscribeFault { get; set; }

    public NodeHandle CreateNode(bool initiallyConnected = true)
    {
        bool connected = initiallyConnected;
        var nodeHandlers = new ConcurrentDictionary<(string Channel, Action<RedisChannel, RedisValue> Handler), byte>();
        var subscriber = Substitute.For<ISubscriber>();
        var multiplexer = Substitute.For<IConnectionMultiplexer>();

        multiplexer.IsConnected.Returns(_ => Volatile.Read(ref connected));
        multiplexer.GetSubscriber(Arg.Any<object?>()).Returns(subscriber);
        subscriber.IsConnected(Arg.Any<RedisChannel>()).Returns(_ => Volatile.Read(ref connected));

        subscriber
            .SubscribeAsync(
                Arg.Any<RedisChannel>(),
                Arg.Any<Action<RedisChannel, RedisValue>>(),
                Arg.Any<CommandFlags>())
            .Returns(call =>
            {
                if (this.SubscribeFault?.Invoke() is { } fault)
                {
                    return Task.FromException(fault);
                }

                var channel = call.ArgAt<RedisChannel>(0);
                var handler = call.ArgAt<Action<RedisChannel, RedisValue>>(1);
                var channelName = channel.ToString();
                var handlers = this.subscriptions.GetOrAdd(
                    channelName,
                    static _ => new ConcurrentDictionary<Action<RedisChannel, RedisValue>, byte>());
                handlers[handler] = 0;
                nodeHandlers[(channelName, handler)] = 0;
                Interlocked.Increment(ref this.subscribeCount);
                return Task.CompletedTask;
            });

        subscriber
            .UnsubscribeAsync(
                Arg.Any<RedisChannel>(),
                Arg.Any<Action<RedisChannel, RedisValue>>(),
                Arg.Any<CommandFlags>())
            .Returns(call =>
            {
                if (this.UnsubscribeFault?.Invoke() is { } fault)
                {
                    return Task.FromException(fault);
                }

                var channel = call.ArgAt<RedisChannel>(0);
                var handler = call.ArgAt<Action<RedisChannel, RedisValue>>(1);
                if (this.subscriptions.TryGetValue(channel.ToString(), out var handlers))
                {
                    handlers.TryRemove(handler, out _);
                }

                nodeHandlers.TryRemove((channel.ToString(), handler), out _);

                Interlocked.Increment(ref this.unsubscribeCount);
                return Task.CompletedTask;
            });

        subscriber
            .PublishAsync(
                Arg.Any<RedisChannel>(),
                Arg.Any<RedisValue>(),
                Arg.Any<CommandFlags>())
            .Returns(async call =>
            {
                Interlocked.Increment(ref this.publishStartedCount);
                if (Interlocked.Exchange(ref this.pendingGate, null) is { } gate)
                {
                    Interlocked.Exchange(ref this.pendingGateEntered, null)?.TrySetResult();
#pragma warning disable VSTHRD003 // test-controlled gate task
                    await gate.Task;
#pragma warning restore VSTHRD003
                }

                if (this.PublishFault?.Invoke() is { } fault)
                {
                    throw fault;
                }

                var channel = call.ArgAt<RedisChannel>(0);
                var payload = call.ArgAt<RedisValue>(1);
                var channelName = channel.ToString();
                Interlocked.Increment(ref this.publishCount);
                this.published.Enqueue((channelName, payload.ToString()));

                long delivered = 0;
                if (this.subscriptions.TryGetValue(channelName, out var handlers))
                {
                    foreach (var handler in handlers.Keys)
                    {
                        handler(channel, payload);
                        delivered++;
                    }
                }

                return delivered;
            });

        return new NodeHandle(
            multiplexer,
            subscriber,
            setConnected: value => Volatile.Write(ref connected, value),
            dropServerSubscriptions: () =>
            {
                // A broken connection loses this node's server-side subscriptions.
                foreach (var (channelName, handler) in nodeHandlers.Keys)
                {
                    if (this.subscriptions.TryGetValue(channelName, out var handlers))
                    {
                        handlers.TryRemove(handler, out _);
                    }
                }

                nodeHandlers.Clear();
            });
    }

    internal sealed class NodeHandle(
        IConnectionMultiplexer multiplexer,
        ISubscriber subscriber,
        Action<bool> setConnected,
        Action dropServerSubscriptions)
    {
        public IConnectionMultiplexer Multiplexer { get; } = multiplexer;

        public ISubscriber Subscriber { get; } = subscriber;

        public void Disconnect(Exception? reason = null)
        {
            setConnected(false);
            dropServerSubscriptions();
            this.Multiplexer.ConnectionFailed += Raise.Event<EventHandler<ConnectionFailedEventArgs>>(
                this.Multiplexer,
                new ConnectionFailedEventArgs(
                    this.Multiplexer,
                    new DnsEndPoint("redis.test", 6379),
                    ConnectionType.Subscription,
                    ConnectionFailureType.SocketFailure,
                    reason ?? new IOException("Simulated Redis disconnect"),
                    "test-sub"));
        }

        public void Reconnect()
        {
            setConnected(true);
            this.Multiplexer.ConnectionRestored += Raise.Event<EventHandler<ConnectionFailedEventArgs>>(
                this.Multiplexer,
                new ConnectionFailedEventArgs(
                    this.Multiplexer,
                    new DnsEndPoint("redis.test", 6379),
                    ConnectionType.Subscription,
                    ConnectionFailureType.None,
                    null!,
                    "test-sub"));
        }
    }
}
