using System.Collections.Frozen;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;

namespace Bifrost.Mcp;

/// <summary>Creates a fresh peer transport using credentials bound to the trusted authority.</summary>
/// <param name="services">The host's request service provider.</param>
/// <param name="authority">The tenant, actor, and grants to authenticate to the peer.</param>
/// <param name="cancellationToken">Cancels credential and transport creation.</param>
/// <returns>A fresh transport whose credentials carry the authorized scope.</returns>
public delegate ValueTask<IClientTransport> McpTransportFactory(
    IServiceProvider services, McpAuthority authority, CancellationToken cancellationToken);

/// <summary>A scoped MCP peer client, limited to explicitly allowlisted and authorized tools.</summary>
public sealed class BifrostMcpClient
{
    private readonly IServiceProvider services;
    private readonly FrozenDictionary<string, McpRemoteTool> allowlist;
    private readonly McpTransportFactory transportFactory;

    internal BifrostMcpClient(
        IServiceProvider services, FrozenDictionary<string, McpRemoteTool> allowlist, McpTransportFactory transportFactory)
    {
        this.services = services;
        this.allowlist = allowlist;
        this.transportFactory = transportFactory;
    }

    /// <summary>Discovers peer descriptors subject to the allowlist and grant checks.</summary>
    /// <param name="authority">The authenticated authority established by the calling host.</param>
    /// <param name="cancellationToken">Cancels discovery and any peer request.</param>
    /// <returns>Authorized descriptors for tools present on the peer.</returns>
    public async Task<IReadOnlyList<McpImportedTool>> ListToolsAsync(
        McpAuthority authority, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(authority);
        var allowed = new HashSet<string>(StringComparer.Ordinal);
        foreach (var tool in allowlist.Values)
        {
            var request = new McpCapabilityRequest(authority, tool.Name, tool.RequiredGrant,
                McpDirection.Outbound, McpOperation.List, McpAuthorization.FreezeArguments(null), services);
            if (await McpAuthorization.IsAuthorizedAsync(request, cancellationToken).ConfigureAwait(false))
            {
                allowed.Add(tool.Name);
            }
        }

        if (allowed.Count == 0)
        {
            return [];
        }

        await using var client = await ConnectAsync(authority, cancellationToken).ConfigureAwait(false);
        var remote = await client.ListToolsAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
        return remote.Where(tool => allowed.Contains(tool.Name))
            .OrderBy(tool => tool.Name, StringComparer.Ordinal)
            .Select(tool => new McpImportedTool(tool.Name, tool.Description, tool.JsonSchema.Clone()))
            .ToArray();
    }

    /// <summary>Invokes an allowlisted peer tool with authenticated authority.</summary>
    /// <param name="authority">The authenticated authority established by the calling host.</param>
    /// <param name="name">The exact configured tool name.</param>
    /// <param name="arguments">The untrusted tool input values.</param>
    /// <param name="cancellationToken">Cancels authorization and any peer request.</param>
    /// <returns>The MCP result returned by the peer.</returns>
    public async Task<CallToolResult> InvokeAsync(
        McpAuthority authority, string name, IReadOnlyDictionary<string, JsonElement>? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(authority);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        if (!allowlist.TryGetValue(name, out var tool))
        {
            throw Unavailable();
        }

        var request = new McpCapabilityRequest(authority, tool.Name, tool.RequiredGrant,
            McpDirection.Outbound, McpOperation.Invoke, McpAuthorization.FreezeArguments(arguments), services);
        if (!await McpAuthorization.IsAuthorizedAsync(request, cancellationToken).ConfigureAwait(false))
        {
            throw Unavailable();
        }

        await using var client = await ConnectAsync(authority, cancellationToken).ConfigureAwait(false);
        return await client.CallToolAsync(new CallToolRequestParams
        {
            Name = tool.Name,
            Arguments = new Dictionary<string, JsonElement>(request.Arguments, StringComparer.Ordinal),
        }, cancellationToken).ConfigureAwait(false);
    }

    private static UnauthorizedAccessException Unavailable() => new("Tool unavailable.");

    private async Task<McpClient> ConnectAsync(McpAuthority authority, CancellationToken cancellationToken)
    {
        var transport = await transportFactory(services, authority, cancellationToken).ConfigureAwait(false);
        return await McpClient.CreateAsync(transport, cancellationToken: cancellationToken).ConfigureAwait(false);
    }
}

/// <summary>Registers the independent client-side MCP adapter.</summary>
public static class BifrostMcpClientExtensions
{
    /// <summary>Registers an outbound client with an explicit peer allowlist and credential binding.</summary>
    /// <param name="services">The host service collection.</param>
    /// <param name="allowlist">Peer tools with their required grants.</param>
    /// <param name="transportFactory">Creates an authenticated transport for the calling authority.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostMcpClient(
        this IServiceCollection services, IEnumerable<McpRemoteTool> allowlist, McpTransportFactory transportFactory)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(allowlist);
        ArgumentNullException.ThrowIfNull(transportFactory);
        var tools = allowlist.ToFrozenDictionary(tool =>
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(tool.Name);
            ArgumentException.ThrowIfNullOrWhiteSpace(tool.RequiredGrant);
            return tool.Name;
        }, StringComparer.Ordinal);
        return services.AddScoped(provider => new BifrostMcpClient(provider, tools, transportFactory));
    }
}
