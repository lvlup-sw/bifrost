using System.Text.Json;

using Bifrost.Concurrency;
using Wolverine;
using Wolverine.Configuration;
using Wolverine.RabbitMQ;
using Wolverine.RabbitMQ.Internal;
using Wolverine.Runtime;
using Wolverine.Transports.Sending;

namespace Bifrost.Durable.RabbitMQ;

/// <summary>Stable wire identity and application payload for an ordered outbox delivery.</summary>
public sealed record ProducerDelivery(Guid DeliveryId, Guid CommandId, string Tenant, string OrderingKey,
    string Destination, string Origin, string Payload, string? Occurrence, long? PolicyRevision)
{
    /// <summary>Committed position in the tenant's ordered partition, starting at one.</summary>
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public long? PartitionSequence { get; init; }
}

/// <summary>Configures a dedicated sender host. Application writers need no broker connection.</summary>
public static class ProducerTransport
{
    /// <summary>Enables mandatory queue routing and publisher confirmation tracking.</summary>
    public static WolverineOptions UseProducerRabbitMq(this WolverineOptions options, Uri broker, IReadOnlyCollection<string> queues)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(broker);
        ArgumentNullException.ThrowIfNull(queues);
        options.Durability.Mode = DurabilityMode.ServerlessWithOutbox;
        options.UseRabbitMq(broker).UseSenderConnectionOnly().ConfigureChannelCreation(channel =>
        {
            channel.PublisherConfirmationsEnabled = true;
            channel.PublisherConfirmationTrackingEnabled = true;
        });
        foreach (var queue in queues)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(queue);
            options.PublishMessage<ProducerDelivery>().ToRabbitQueue(queue).SendInline();
        }

        return options;
    }
}

/// <summary>Publishes to allowlisted queues and propagates broker rejections to the lease owner.</summary>
public sealed class ConfirmedPublisher : IAsyncDisposable
{
    private readonly Dictionary<string, Route> routes = new(StringComparer.Ordinal);

    /// <summary>Requires a dedicated Wolverine host configured by UseProducerRabbitMq.</summary>
    public ConfirmedPublisher(IWolverineRuntime runtime, IReadOnlyCollection<string> queues)
    {
        ArgumentNullException.ThrowIfNull(runtime);
        ArgumentNullException.ThrowIfNull(queues);
        if (runtime.Options.Durability.Mode != DurabilityMode.ServerlessWithOutbox)
        {
            throw new InvalidOperationException("Use a dedicated confirmed producer host.");
        }

        var transport = new HostTransport(runtime.Options.Transports.GetOrCreate<RabbitMqTransport>(null));
        foreach (var queue in queues)
        {
            if (this.routes.ContainsKey(queue))
            {
                throw new ArgumentException("Duplicate delivery destination.", nameof(queues));
            }

            this.routes.Add(queue, transport.Bind(queue, runtime));
        }
    }

    /// <summary>Closes the senders before shutting down the transport host.</summary>
    public async ValueTask DisposeAsync()
    {
        foreach (var route in this.routes.Values)
        {
            await route.DisposeAsync();
        }
    }

    internal async Task SendAsync(ProducerDelivery message, CancellationToken cancellationToken)
    {
        if (!this.routes.TryGetValue(message.Destination, out var route))
        {
            throw new InvalidOperationException("Unregistered delivery destination.");
        }

        var envelope = new Envelope(message)
        {
            Id = message.DeliveryId,
            TenantId = message.Tenant,
            Destination = route.Address,
            Data = JsonSerializer.SerializeToUtf8Bytes(message),
            ContentType = "application/json",
        };
        using var lease = await route.Gate.AcquireAsync(cancellationToken);
        await route.Sender.SendAsync(envelope);
    }

    /// <summary>Wolverine owns the transport and endpoint. Only the sender leaves this view.</summary>
    private readonly struct HostTransport(RabbitMqTransport transport)
    {
        internal Route Bind(string queue, IWolverineRuntime runtime) =>
            this.Bind(transport.EndpointForQueue(queue), runtime);

        private Route Bind(RabbitMqQueue endpoint, IWolverineRuntime runtime) =>
            new(endpoint.Uri, transport.BuildSender(endpoint, RoutingMode.Static, runtime));
    }

    private sealed class Route(Uri address, ISender sender) : IAsyncDisposable
    {
        internal Uri Address { get; } = address;
        internal ISender Sender { get; } = sender;
        internal AsyncMutex Gate { get; } = new();

        public async ValueTask DisposeAsync()
        {
            using var gate = this.Gate;
            if (this.Sender is IAsyncDisposable asyncSender)
            {
                await asyncSender.DisposeAsync();
                return;
            }

            (this.Sender as IDisposable)?.Dispose();
        }
    }
}
