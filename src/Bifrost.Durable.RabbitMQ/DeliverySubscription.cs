using System.Text.Json;
using System.Threading.Channels;

using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Durable.Hosting;
using Bifrost.Postgres;
using Bifrost.Transport;
using Npgsql;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace Bifrost.Durable.RabbitMQ;

/// <summary>Last probe and commit for one receiver. Unknown demand is distinct from an empty queue.</summary>
public sealed record SubscriptionHealth(string Queue, long Generation, bool Ready, bool Paused, uint? Pending,
    bool Processing, DateTimeOffset? LastDelivery, int Stalls, int Reconnects);

/// <summary>Owns one manual-ack subscription. Recreates a silent consumer on sustained ready demand.</summary>
/// <remarks>Use one instance per queue and replica. The handler must only write through the supplied transaction.</remarks>
public sealed class DeliverySubscription
{
    private readonly ConnectionFactory factory;
    private readonly DeliveryReceiver receiver;
    private readonly TimeSpan window;
    private readonly TimeSpan interval;
    private readonly TimeProvider clock;
    private readonly DurableWorkerDrain? drain;
    private volatile SubscriptionHealth health;
    private int running;

    /// <summary>Requires a predeclared queue, a deduplicating inbox and a positive stall window.</summary>
    public DeliverySubscription(Uri broker, string queue, DeliveryReceiver receiver, TimeSpan stallWindow,
        DurableWorkerDrain? drain = null, TimeProvider? clock = null)
    {
        ArgumentNullException.ThrowIfNull(broker);
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        ArgumentNullException.ThrowIfNull(receiver);
        if (!receiver.Deduplicates) throw new ArgumentException("Reconnect requires a durable inbox.", nameof(receiver));
        ArgumentOutOfRangeException.ThrowIfLessThan(stallWindow, TimeSpan.FromMilliseconds(100));
        this.factory = new ConnectionFactory { Uri = broker, AutomaticRecoveryEnabled = false };
        this.receiver = receiver;
        this.window = stallWindow;
        this.interval = TimeSpan.FromMilliseconds(Math.Min(stallWindow.TotalMilliseconds / 4, 1000));
        this.drain = drain;
        this.clock = clock ?? TimeProvider.System;
        this.health = new(queue, 0, false, false, null, false, null, 0, 0);
    }

    /// <summary>Most recent snapshot. Readiness requires a successful passive declaration after subscription.</summary>
    public SubscriptionHealth Health => this.health;

    internal Action<IConnection>? OnConnected { get; init; }
    internal Func<IChannel, string, Task>? OnSubscribed { get; init; }
    internal Func<ProducerDelivery, Task>? BeforeAck { get; init; }

    private PostgresTransientRetry ReconnectPolicy() =>
        PostgresTransientRetry.Start(int.MaxValue, this.clock);

    /// <summary>Runs until cancellation or drain. Return false from the admission callback while paused or throttled.</summary>
    public async Task RunAsync(Func<ProducerDelivery, NpgsqlTransaction, CancellationToken, Task> apply,
        Func<bool> accepting, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(apply);
        ArgumentNullException.ThrowIfNull(accepting);
        using var subscription = new SubscriptionScope(this);
        using var lifetime = DeadlineScope.Link(cancellationToken, this.drain?.Stopping ?? default);
        try
        {
            await this.RunGenerationsAsync(apply, accepting, lifetime.Token);
        }
        catch (OperationCanceledException) when (lifetime.Token.IsCancellationRequested)
        {
        }
    }

    private async Task RunGenerationsAsync(
        Func<ProducerDelivery, NpgsqlTransaction, CancellationToken, Task> apply,
        Func<bool> accepting,
        CancellationToken token)
    {
        var reconnect = this.ReconnectPolicy();
        int stalls = 0;
        while (!token.IsCancellationRequested)
        {
            if (this.drain is { IsAccepting: false } || !accepting())
            {
                this.health = this.health with { Paused = true, Ready = false, Pending = null };
                reconnect = this.ReconnectPolicy();
                await Task.Delay(this.interval, this.clock, token);
                continue;
            }

            var before = this.health;
            this.health = before with { Generation = checked(before.Generation + 1), Paused = false };
            await this.RunGenerationAsync(apply, accepting, reconnect, token);
            if (before.LastDelivery != this.health.LastDelivery)
            {
                reconnect = this.ReconnectPolicy();
                stalls = 0;
            }

            if (before.Stalls != this.health.Stalls && ++stalls >= 3)
            {
                this.drain?.BeginDrain();
                throw new InvalidOperationException("Repeated demand without delivery. Replace this receiver.");
            }

            await reconnect.DelayNextAsync(RetryTiming.Reconnect(reconnect.Attempt), token);
        }
    }

    private async Task RunGenerationAsync(
        Func<ProducerDelivery, NpgsqlTransaction, CancellationToken, Task> apply,
        Func<bool> accepting,
        PostgresTransientRetry reconnect,
        CancellationToken token)
    {
        using var generation = new GenerationScope(this);
        try
        {
            await this.ConsumeAsync(apply, accepting, token);
        }
        catch (NpgsqlException error) when (reconnect.ShouldRetry(error))
        {
            this.health = this.health with { Reconnects = this.health.Reconnects + 1 };
        }
        catch (Exception error) when (error is RabbitMQClientException or IOException or TimeoutException ||
            (error is OperationCanceledException && !token.IsCancellationRequested))
        {
            this.health = this.health with { Reconnects = this.health.Reconnects + 1 };
        }
    }

    [ResourcePrimitive]
    [MustScopeResource]
    private readonly struct SubscriptionScope : IDisposable
    {
        private readonly DeliverySubscription owner;

        internal SubscriptionScope(DeliverySubscription owner)
        {
            if (Interlocked.Exchange(ref owner.running, 1) != 0)
            {
                throw new InvalidOperationException("Subscription already running.");
            }

            this.owner = owner;
        }

        public void Dispose() => Volatile.Write(ref this.owner.running, 0);
    }

    [ResourcePrimitive]
    [MustScopeResource]
    private readonly struct GenerationScope(DeliverySubscription owner) : IDisposable
    {
        public void Dispose() =>
            owner.health = owner.health with { Ready = false, Processing = false, Pending = null };
    }

    private async Task ConsumeAsync(Func<ProducerDelivery, NpgsqlTransaction, CancellationToken, Task> apply,
        Func<bool> accepting, CancellationToken token)
    {
        await using var connection = await this.factory.CreateConnectionAsync(token);
        this.OnConnected?.Invoke(connection);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: token);
        await channel.BasicQosAsync(0, 1, false, token);
        var queue = this.health.Queue;
        var mailbox = Channel.CreateBounded<(ulong Tag, byte[] Body)>(1);
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += (_, message) =>
        {
            mailbox.Writer.TryWrite((message.DeliveryTag, message.Body.ToArray()));
            return Task.CompletedTask;
        };
        var tag = await channel.BasicConsumeAsync(queue, false, consumer, token);
        if (this.OnSubscribed is { } subscribed) await subscribed(channel, tag);
        long? waiting = null;
        while (channel.IsOpen && accepting())
        {
            token.ThrowIfCancellationRequested();
            var pending = await channel.MessageCountAsync(queue, token);
            this.health = this.health with { Ready = true, Pending = pending };
            if (pending == 0) waiting = null;
            else waiting ??= this.clock.GetTimestamp();
            var next = await this.ReadDeliveryAsync(mailbox.Reader, waiting, token);
            token.ThrowIfCancellationRequested();
            if (next is not { } item) continue;
            if (!channel.IsOpen || !accepting()) break;
            waiting = null;
            var delivery = JsonSerializer.Deserialize<ProducerDelivery>(item.Body) ?? throw new JsonException();
            if (delivery.Destination != queue) throw new InvalidOperationException("Incorrect destination.");
            this.health = this.health with { Processing = true };
            await this.receiver.ApplyAsync(delivery, tx => apply(delivery, tx, token), token);
            if (this.BeforeAck is { } barrier) await barrier(delivery);
            await channel.BasicAckAsync(item.Tag, false, token);
            this.health = this.health with { LastDelivery = this.clock.GetUtcNow(), Processing = false };
        }

        if (!channel.IsOpen) throw new IOException("Subscription closed.");
    }

    /// <summary>A woken reader can process the delivery without a second passive queue declaration.</summary>
    private async ValueTask<(ulong Tag, byte[] Body)?> ReadDeliveryAsync(
        ChannelReader<(ulong Tag, byte[] Body)> mailbox,
        long? waiting,
        CancellationToken token)
    {
        if (mailbox.TryRead(out var item)) return item;
        if (waiting is { } since && this.clock.GetElapsedTime(since) >= this.window)
        {
            this.health = this.health with { Stalls = this.health.Stalls + 1, Ready = false };
            throw new TimeoutException("Consumer stalled with ready demand.");
        }

        using var probe = DeadlineScope.Start(token, this.interval);
        try
        {
            return await mailbox.ReadAsync(probe.Token);
        }
        catch (OperationCanceledException ex) when (probe.Translate(ex) is TimeoutException)
        {
            return null;
        }
    }
}
