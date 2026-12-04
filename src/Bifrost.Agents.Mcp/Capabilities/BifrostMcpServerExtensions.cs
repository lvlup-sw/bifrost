using System.Collections.Frozen;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using ModelContextProtocol;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace Bifrost.Mcp;

/// <summary>Registers a grant-scoped MCP server tool catalog.</summary>
public static class BifrostMcpServerExtensions
{
    /// <summary>Exposes explicitly registered capabilities through an SDK server.</summary>
    /// <param name="builder">The configured MCP server builder.</param>
    /// <param name="capabilities">The complete Bifrost tool catalog for this server.</param>
    /// <returns>The same server builder for transport configuration.</returns>
    public static IMcpServerBuilder WithBifrostCapabilities(
        this IMcpServerBuilder builder, IEnumerable<McpCapability> capabilities)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(capabilities);
        var catalog = capabilities.ToFrozenDictionary(capability => capability.Name, StringComparer.Ordinal);
        builder.Services.TryAddSingleton<IMcpAuthorityResolver, McpClaimsAuthorityResolver>();

        McpRequestHandler<ListToolsRequestParams, ListToolsResult> listHandler =
            (request, cancellationToken) => ListAsync(request, catalog, cancellationToken);
        McpRequestHandler<CallToolRequestParams, CallToolResult> callHandler =
            (request, cancellationToken) => InvokeAsync(request, catalog, cancellationToken);
        builder.WithListToolsHandler(listHandler).WithCallToolHandler(callHandler);
        builder.Services.AddOptions<McpServerOptions>().Validate(
            options => options.ToolCollection is null or { Count: 0 }
                && options.Handlers.ListToolsHandler == listHandler
                && options.Handlers.CallToolHandler == callHandler,
            "Register tools through WithBifrostCapabilities for this server.");
        return builder;
    }

    private static async ValueTask<ListToolsResult> ListAsync(
        RequestContext<ListToolsRequestParams> request,
        FrozenDictionary<string, McpCapability> catalog,
        CancellationToken cancellationToken)
    {
        var tools = new List<Tool>();
        if (request.Services is { } services && Resolve(request, services) is { } authority)
        {
            foreach (var capability in catalog.Values.OrderBy(capability => capability.Name, StringComparer.Ordinal))
            {
                var access = new McpCapabilityRequest(authority, capability.Name, capability.RequiredGrant,
                    McpDirection.Inbound, McpOperation.List, McpAuthorization.FreezeArguments(null), services);
                if (await McpAuthorization.IsAuthorizedAsync(access, cancellationToken).ConfigureAwait(false))
                {
                    tools.Add(new Tool
                    {
                        Name = capability.Name,
                        Description = capability.Description,
                        InputSchema = capability.InputSchema,
                    });
                }
            }
        }

        return new ListToolsResult { Tools = tools };
    }

    private static async ValueTask<CallToolResult> InvokeAsync(
        RequestContext<CallToolRequestParams> request,
        FrozenDictionary<string, McpCapability> catalog,
        CancellationToken cancellationToken)
    {
        if (request.Services is not { } services
            || Resolve(request, services) is not { } authority
            || request.Params is not { } parameters
            || !catalog.TryGetValue(parameters.Name, out var capability))
        {
            throw Unavailable();
        }

        var access = new McpCapabilityRequest(authority, capability.Name, capability.RequiredGrant,
            McpDirection.Inbound, McpOperation.Invoke, McpAuthorization.FreezeArguments(parameters.Arguments), services);
        if (!await McpAuthorization.IsAuthorizedAsync(access, cancellationToken).ConfigureAwait(false))
        {
            throw Unavailable();
        }

        var output = await capability.Handler(access, cancellationToken).ConfigureAwait(false);
        if (output.ValueKind == JsonValueKind.Undefined)
        {
            throw new McpProtocolException("The capability did not return a JSON value.", McpErrorCode.InternalError);
        }

        return new CallToolResult
        {
            StructuredContent = output.ValueKind == JsonValueKind.Object ? output.Clone() : null,
            Content = [new TextContentBlock { Text = output.GetRawText() }],
        };
    }

    private static McpAuthority? Resolve(MessageContext context, IServiceProvider services) =>
        context.User?.Identities.Any(identity => identity.IsAuthenticated) == true
            ? services.GetRequiredService<IMcpAuthorityResolver>().Resolve(context.User)
            : null;

    private static McpProtocolException Unavailable() => new("Tool unavailable.", McpErrorCode.InvalidParams);
}
