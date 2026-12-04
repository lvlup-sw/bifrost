using System.Collections.Frozen;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Mcp;

/// <summary>The direction in which a capability crosses the MCP boundary.</summary>
public enum McpDirection
{
    /// <summary>A client is interacting with a local capability.</summary>
    Inbound,

    /// <summary>A local caller is interacting with a peer capability.</summary>
    Outbound,
}

/// <summary>The operation being authorized for an MCP capability.</summary>
public enum McpOperation
{
    /// <summary>Discover the capability descriptor.</summary>
    List,

    /// <summary>Invoke the capability.</summary>
    Invoke,
}

/// <summary>The validated authority and immutable arguments for a policy or handler.</summary>
/// <param name="Authority">The trusted tenant, actor, and grants.</param>
/// <param name="ToolName">The explicitly registered capability name.</param>
/// <param name="RequiredGrant">The exact grant required for the capability.</param>
/// <param name="Direction">Whether the capability is local or remote.</param>
/// <param name="Operation">Whether the caller is listing or invoking.</param>
/// <param name="Arguments">Tool arguments. Empty for a discovery check.</param>
/// <param name="Services">The host's request service provider.</param>
public sealed record McpCapabilityRequest(
    McpAuthority Authority,
    string ToolName,
    string RequiredGrant,
    McpDirection Direction,
    McpOperation Operation,
    IReadOnlyDictionary<string, JsonElement> Arguments,
    IServiceProvider Services);

/// <summary>Applies an optional host policy in addition to the mandatory grant check.</summary>
public interface IMcpCapabilityPolicy
{
    /// <summary>Decides whether this tenant and actor may use the capability.</summary>
    /// <param name="request">The authenticated request context and immutable arguments.</param>
    /// <param name="cancellationToken">Cancels the policy check.</param>
    /// <returns>True to permit this operation.</returns>
    ValueTask<bool> AuthorizeAsync(McpCapabilityRequest request, CancellationToken cancellationToken);
}

/// <summary>An explicitly exposed local capability.</summary>
public sealed class McpCapability
{
    /// <summary>Initializes a capability and copies its schema.</summary>
    /// <param name="name">The exact MCP tool name.</param>
    /// <param name="description">The advertised description.</param>
    /// <param name="requiredGrant">The exact grant required for both discovery and invocation.</param>
    /// <param name="inputSchema">A JSON Schema document for the input object.</param>
    /// <param name="handler">The capability handler. The handler validates its application arguments.</param>
    public McpCapability(
        string name,
        string description,
        string requiredGrant,
        JsonElement inputSchema,
        Func<McpCapabilityRequest, CancellationToken, ValueTask<JsonElement>> handler)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(description);
        ArgumentException.ThrowIfNullOrWhiteSpace(requiredGrant);
        ArgumentNullException.ThrowIfNull(handler);
        if (inputSchema.ValueKind != JsonValueKind.Object
            || !inputSchema.TryGetProperty("type", out var type)
            || type.ValueKind != JsonValueKind.String
            || !type.ValueEquals("object"))
        {
            throw new ArgumentException("An MCP tool input schema must declare an object.", nameof(inputSchema));
        }

        Name = name;
        Description = description;
        RequiredGrant = requiredGrant;
        InputSchema = inputSchema.Clone();
        Handler = handler;
    }

    /// <summary>Gets the tool name.</summary>
    public string Name { get; }

    /// <summary>Gets the advertised description.</summary>
    public string Description { get; }

    /// <summary>Gets the required grant.</summary>
    public string RequiredGrant { get; }

    /// <summary>Gets the tool's input schema document.</summary>
    public JsonElement InputSchema { get; }

    internal Func<McpCapabilityRequest, CancellationToken, ValueTask<JsonElement>> Handler { get; }
}

/// <summary>Defines an allowed peer tool and the grant needed to use it.</summary>
/// <param name="Name">The exact peer tool name.</param>
/// <param name="RequiredGrant">The exact grant required for discovery and invocation.</param>
public sealed record McpRemoteTool(string Name, string RequiredGrant);

/// <summary>A discovered peer descriptor. Invocations go through the scoped client.</summary>
/// <param name="Name">The configured peer tool name.</param>
/// <param name="Description">The advertised peer description.</param>
/// <param name="InputSchema">The advertised peer input schema.</param>
public sealed record McpImportedTool(string Name, string? Description, JsonElement InputSchema);

internal static class McpAuthorization
{
    internal static IReadOnlyDictionary<string, JsonElement> FreezeArguments(
        IEnumerable<KeyValuePair<string, JsonElement>>? arguments) =>
        arguments is null ? FrozenDictionary<string, JsonElement>.Empty
            : arguments.ToFrozenDictionary(pair => pair.Key, pair => pair.Value.Clone(), StringComparer.Ordinal);

    internal static async ValueTask<bool> IsAuthorizedAsync(
        McpCapabilityRequest request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!request.Authority.Grants.Contains(request.RequiredGrant))
        {
            return false;
        }

        foreach (var policy in request.Services.GetServices<IMcpCapabilityPolicy>())
        {
            if (!await policy.AuthorizeAsync(request, cancellationToken).ConfigureAwait(false))
            {
                return false;
            }
        }

        return true;
    }
}
