using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Durable.Workflow;
using Bifrost.Services;
using Bifrost.Services.Routes;
using Wolverine;

namespace Bifrost.Durable.Hosting;

/// <summary>Groups terminal messages that use the same durable destination and reader conventions.</summary>
public sealed class TerminalRoutes(PostgresQueue destination)
{
    /// <summary>Gets the resolver for the deployed wire codecs.</summary>
    public required JsonSerializerOptions Json { get; init; }

    /// <summary>Gets the pinned reader digest for each schema.</summary>
    public required Func<string, string> ReaderDigest { get; init; }

    /// <summary>Gets the typed contracts consumed from this queue.</summary>
    public required ImmutableArray<TerminalRoute> Contracts { get; init; }

    internal void Apply(WolverineOptions options)
    {
        foreach (var contract in Contracts)
        {
            contract.Apply(options, destination, Json, ReaderDigest);
        }
    }
}

/// <summary>Binds a portable typed terminal contract to its host codec and durable outbox.</summary>
public abstract class TerminalRoute
{
    /// <summary>Declares one message contract for the terminal queue.</summary>
    public static TerminalRoute For<T>(MessageContract<T> contract) where T : class, IWorkflowTerminalMessage
    {
        ArgumentNullException.ThrowIfNull(contract);
        return new TypedRoute<T>(contract);
    }

    internal abstract void Apply(WolverineOptions options, PostgresQueue destination, JsonSerializerOptions json, Func<string, string> digest);

    private sealed class TypedRoute<T>(MessageContract<T> contract) : TerminalRoute where T : class, IWorkflowTerminalMessage
    {
        internal override void Apply(WolverineOptions options, PostgresQueue destination, JsonSerializerOptions json, Func<string, string> digest)
        {
            options.Services.AddWorkflowTerminalMessage(contract.Schema, contract.Version, digest(contract.Schema),
                (JsonTypeInfo<T>)json.GetTypeInfo(typeof(T)));
            new Publish<T>(destination) { DurableOutbox = true }.Apply(options);
        }
    }
}
