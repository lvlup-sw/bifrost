using System.Collections.Immutable;
using Wolverine;
using Wolverine.Postgresql;

namespace Bifrost.Durable.Hosting;

/// <summary>Identifies one queue in the PostgreSQL transport.</summary>
[System.Diagnostics.CodeAnalysis.SuppressMessage("Naming", "CA1711", Justification = "Names a transport queue, as Wolverine's own PostgresqlQueue does; it is not a collection.")]
public sealed record PostgresQueue(string Name);

/// <summary>Configures message routing and handler discovery on the hosts that own this role.</summary>
public sealed class WolverineRole
{
    /// <summary>Gets outgoing publications.</summary>
    public ImmutableArray<MessagePublication> Publish { get; init; } = [];

    /// <summary>Gets incoming queues.</summary>
    public ImmutableArray<Listener> Listen { get; init; } = [];

    /// <summary>Gets explicitly discovered handler types.</summary>
    public ImmutableArray<Type> Handlers { get; init; } = [];

    /// <summary>Gets the outgoing versioned terminal contracts.</summary>
    public TerminalRoutes? TerminalMessages { get; init; }

    /// <summary>Applies the declared role to Wolverine's native configuration.</summary>
    public void Apply(WolverineOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        foreach (var publication in Publish)
        {
            publication.Apply(options);
        }

        foreach (var listener in Listen)
        {
            var endpoint = options.ListenToPostgresqlQueue(listener.Queue.Name);
            if (listener.DurableInbox)
            {
                endpoint.UseDurableInbox();
            }
        }

        foreach (var handler in Handlers)
        {
            options.Discovery.IncludeType(handler);
        }

        TerminalMessages?.Apply(options);
    }
}

/// <summary>A queue consumed by this role.</summary>
public sealed record Listener(PostgresQueue Queue)
{
    /// <summary>Gets whether deliveries enter Wolverine's durable inbox.</summary>
    public bool DurableInbox { get; init; }
}

/// <summary>An outgoing Wolverine message subscription.</summary>
public abstract class MessagePublication
{
    internal abstract void Apply(WolverineOptions options);
}

/// <summary>Publishes a message type to the named PostgreSQL destination.</summary>
public sealed class Publish<T>(PostgresQueue destination) : MessagePublication
{
    /// <summary>Gets whether the route participates in Wolverine's durable outbox.</summary>
    public bool DurableOutbox { get; init; }

    internal override void Apply(WolverineOptions options)
    {
        var endpoint = options.PublishMessage<T>().ToPostgresqlQueue(destination.Name);
        if (DurableOutbox)
        {
            endpoint.UseDurableOutbox();
        }
    }
}
