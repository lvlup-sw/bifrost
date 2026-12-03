using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using System.Security.Claims;

using ModelContextProtocol;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

using Microsoft.Extensions.DependencyInjection;

using Strategos.Ontology;
using Strategos.Ontology.Actions;
using Strategos.Ontology.MCP.Hosting;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Registration extensions that bridge the Strategos ontology onto an MCP server builder.
/// </summary>
public static class OntologyMcpServerBuilderExtensions
{
    /// <summary>
    /// Discovers the four ontology tools from <paramref name="graph"/> and registers them
    /// as callable MCP server tools on <paramref name="builder"/>.
    /// </summary>
    /// <param name="builder">The MCP server builder (from <c>services.AddMcpServer()</c>).</param>
    /// <param name="graph">The ontology graph to derive tools from.</param>
    /// <returns>The same <paramref name="builder"/> for chaining.</returns>
    /// <remarks>
    /// Tool discovery reflects over result-record types to build output schemas, so this
    /// method inherits the same trim/AOT constraints as <see cref="OntologyServerToolFactory.CreateServerTools"/>.
    /// </remarks>
    [RequiresUnreferencedCode("Ontology tool discovery reflects over result-record types; not safe under trimming.")]
    [RequiresDynamicCode("Ontology tool discovery may require runtime code generation.")]
    public static IMcpServerBuilder AddOntologyTools(this IMcpServerBuilder builder, OntologyGraph graph)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(graph);

        return builder.WithTools(OntologyServerToolFactory.CreateServerTools(graph));
    }

    /// <summary>
    /// Discovers the four ontology tools from the <see cref="OntologyGraph"/> registered in
    /// <paramref name="builder"/>'s service collection and registers them as provider-bound MCP
    /// server tools. Each tool dispatches against the host's DI-resolved
    /// <see cref="Strategos.Ontology.ObjectSets.IObjectSetProvider"/> at call time (DR-14, #113),
    /// so the host configures the backing provider once via DI rather than re-binding tools.
    /// </summary>
    /// <param name="builder">The MCP server builder (from <c>services.AddMcpServer()</c>).</param>
    /// <returns>The same <paramref name="builder"/> for chaining.</returns>
    /// <exception cref="InvalidOperationException">
    /// Thrown when no <see cref="OntologyGraph"/> is registered in the service collection.
    /// </exception>
    /// <remarks>
    /// Tool discovery reflects over result-record types to build output schemas, so this
    /// method inherits the same trim/AOT constraints as <see cref="OntologyServerToolFactory.CreateServerTools"/>.
    /// </remarks>
    [RequiresUnreferencedCode("Ontology tool discovery reflects over result-record types; not safe under trimming.")]
    [RequiresDynamicCode("Ontology tool discovery may require runtime code generation.")]
    public static IMcpServerBuilder AddOntologyTools(this IMcpServerBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        // Resolve the graph from the same service collection the host registered it in (e.g. via
        // AddOntology). The graph is immutable, so capturing it once at registration is sound; the
        // mutable backing providers are resolved per-call from the request's IServiceProvider.
        var graphDescriptor = builder.Services.FirstOrDefault(d => d.ServiceType == typeof(OntologyGraph))
            ?? throw new InvalidOperationException(
                "AddOntologyTools() requires an OntologyGraph to be registered in the service "
                + "collection (e.g. via services.AddOntology(...)). Use the AddOntologyTools(graph) "
                + "overload to supply one explicitly.");

        if (graphDescriptor.ImplementationInstance is not OntologyGraph graph)
        {
            throw new InvalidOperationException(
                "The registered OntologyGraph must be a singleton instance (as produced by "
                + "services.AddOntology(...)). Use the AddOntologyTools(graph) overload to supply "
                + "a graph explicitly when it is not registered as an instance.");
        }

        return builder.WithTools(OntologyServerToolFactory.CreateServerTools(graph));
    }

    /// <summary>Exposes only ontology tools with an explicit grant and authenticated tenant binding.</summary>
    /// <param name="builder">The MCP server builder.</param>
    /// <param name="graph">The ontology graph for tool descriptors.</param>
    /// <param name="requiredGrants">Maps each intentionally exposed tool name to its required grant.</param>
    /// <param name="bindServices">Selects request services scoped to the authenticated tenant and actor.</param>
    /// <returns>The same server builder for transport registration.</returns>
    [RequiresUnreferencedCode("Ontology tool discovery reflects over result-record types; not safe under trimming.")]
    [RequiresDynamicCode("Ontology tool discovery may require runtime code generation.")]
    public static IMcpServerBuilder AddScopedOntologyTools(
        this IMcpServerBuilder builder,
        OntologyGraph graph,
        IReadOnlyDictionary<string, string> requiredGrants,
        Func<IServiceProvider, string, ActionPrincipal, IServiceProvider?> bindServices)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(graph);
        ArgumentNullException.ThrowIfNull(requiredGrants);
        ArgumentNullException.ThrowIfNull(bindServices);

        var grants = requiredGrants.ToFrozenDictionary(StringComparer.Ordinal);
        var tools = OntologyServerToolFactory.CreateServerTools(graph)
            .Where(tool => grants.ContainsKey(tool.ProtocolTool.Name))
            .ToFrozenDictionary(tool => tool.ProtocolTool.Name, StringComparer.Ordinal);

        if (grants.Count != tools.Count || grants.Values.Any(string.IsNullOrWhiteSpace))
        {
            throw new ArgumentException("Every exposed ontology tool requires a known name and a nonempty grant.", nameof(requiredGrants));
        }

        McpRequestHandler<ListToolsRequestParams, ListToolsResult> list = (request, cancellationToken) =>
        {
            cancellationToken.ThrowIfCancellationRequested();
            var scope = ResolveScope(request);
            var authorized = scope is not null && bindServices(scope.Services, scope.Tenant, scope.Principal) is not null
                ? tools.Values.Where(tool => HasGrant(scope.Principal, grants[tool.ProtocolTool.Name]))
                    .Select(tool => tool.ProtocolTool).OrderBy(tool => tool.Name, StringComparer.Ordinal).ToArray()
                : [];
            return ValueTask.FromResult(new ListToolsResult { Tools = authorized });
        };

        McpRequestHandler<CallToolRequestParams, CallToolResult> call = async (request, cancellationToken) =>
        {
            cancellationToken.ThrowIfCancellationRequested();
            var scope = ResolveScope(request);
            if (scope is null
                || request.Params is not { } parameters
                || !tools.TryGetValue(parameters.Name, out var tool)
                || !HasGrant(scope.Principal, grants[parameters.Name])
                || bindServices(scope.Services, scope.Tenant, scope.Principal) is not { } scopedServices)
            {
                throw new McpProtocolException("Tool unavailable.", McpErrorCode.InvalidParams);
            }

            // Keep existing provider-bound handlers and authorization on the dispatched action.
            // The outer MCP grant never replaces ontology action policy.
            request.Services = new ScopedToolServices(scopedServices, scope.Principal);
            try
            {
                return await tool.InvokeAsync(request, cancellationToken);
            }
            finally
            {
                request.Services = scope.Services;
            }
        };

        builder.WithListToolsHandler(list).WithCallToolHandler(call);
        builder.Services.AddOptions<McpServerOptions>().Validate(
            options => options.ToolCollection is null or { Count: 0 }
                && options.Handlers.ListToolsHandler == list
                && options.Handlers.CallToolHandler == call,
            "AddScopedOntologyTools requires exclusive ownership of the MCP tool catalog.");
        return builder;
    }

    private static CallerScope? ResolveScope(MessageContext request)
    {
        if (request.Services is not { } services || request.User is not { } caller)
        {
            return null;
        }

        var identities = caller.Identities.Where(identity => identity.IsAuthenticated).Take(2).ToArray();
        if (identities.Length != 1)
        {
            return null;
        }

        var tenants = identities[0].FindAll(ActionPrincipalClaimTypes.Tenant).Take(2).ToArray();
        if (tenants.Length != 1 || string.IsNullOrWhiteSpace(tenants[0].Value))
        {
            return null;
        }

        var resolver = services.GetService<IActionPrincipalResolver>() ?? ClaimsActionPrincipalResolver.Instance;
        return resolver.Resolve(new ClaimsPrincipal(identities[0])) is { } actor
            ? new CallerScope(services, tenants[0].Value, actor)
            : null;
    }

    private static bool HasGrant(ActionPrincipal principal, string grant) =>
        principal.GrantedAuthorities.Contains(grant, StringComparer.Ordinal);

    private sealed record CallerScope(IServiceProvider Services, string Tenant, ActionPrincipal Principal);

    private sealed class ScopedToolServices(IServiceProvider tenantServices, ActionPrincipal principal)
        : IServiceProvider, IActionPrincipalResolver
    {
        public object? GetService(Type serviceType) =>
            serviceType == typeof(IActionPrincipalResolver) ? this : tenantServices.GetService(serviceType);

        public ActionPrincipal Resolve(ClaimsPrincipal caller) => principal;
    }
}
