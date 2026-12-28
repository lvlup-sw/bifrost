using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using System.Security.Claims;

using ModelContextProtocol;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

using Microsoft.Extensions.DependencyInjection;

using Bifrost.Conventions;
using Bifrost.Ontology;
using Bifrost.Ontology.Actions;
using Bifrost.Ontology.Knowledge;
using Bifrost.Ontology.MCP.Hosting;
using Bifrost.Ontology.ObjectSets;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Registration extensions that bridge the Bifrost ontology onto an MCP server builder.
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

    // Resolve the graph from the same service collection the host registered it in (e.g. via
    // AddOntology). The graph is immutable, so capturing it once at registration is sound; the
    // mutable backing providers are resolved per-call from the request's IServiceProvider.

    /// <summary>
    /// Discovers the four ontology tools from the <see cref="OntologyGraph"/> registered in
    /// <paramref name="builder"/>'s service collection and registers them as provider-bound MCP
    /// server tools. Each tool dispatches against the host's DI-resolved
    /// <see cref="Bifrost.Ontology.ObjectSets.IObjectSetProvider"/> at call time (DR-14, #113),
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
    /// <param name="bindServices">Selects request services with the live grant authorizer, Knowledge query and, if exposed, scoped action dispatcher.</param>
    /// <returns>The same server builder for transport registration.</returns>
    [RequiresUnreferencedCode("Ontology tool discovery reflects over result-record types; not safe under trimming.")]
    [RequiresDynamicCode("Ontology tool discovery may require runtime code generation.")]
    public static IMcpServerBuilder AddScopedOntologyTools(
        this IMcpServerBuilder builder,
        OntologyGraph graph,
        IReadOnlyDictionary<string, string> requiredGrants,
        Func<IServiceProvider, string, ActionPrincipal, IServiceProvider?> bindServices) =>
        AddScopedOntologyToolsCore(builder, graph, requiredGrants, bindServices, cursorKey: null);

    /// <summary>Exposes scoped ontology tools with structural continuations shared by a named catalog.</summary>
    /// <param name="builder">The MCP server builder.</param>
    /// <param name="graph">The ontology graph for tool descriptors.</param>
    /// <param name="requiredGrants">Maps each intentionally exposed tool name to its required grant.</param>
    /// <param name="bindServices">Selects the authenticated request's Knowledge and authorization services.</param>
    /// <param name="cursorCatalog">A stable, unique name for the catalog that issues and consumes these cursors.</param>
    /// <param name="cursorKey">The host-owned 32-byte protection key shared by instances of that catalog.</param>
    /// <returns>The same server builder for transport registration.</returns>
    [RequiresUnreferencedCode("Ontology tool discovery reflects over result-record types; not safe under trimming.")]
    [RequiresDynamicCode("Ontology tool discovery may require runtime code generation.")]
    public static IMcpServerBuilder AddScopedOntologyTools(
        this IMcpServerBuilder builder,
        OntologyGraph graph,
        IReadOnlyDictionary<string, string> requiredGrants,
        Func<IServiceProvider, string, ActionPrincipal, IServiceProvider?> bindServices,
        string cursorCatalog,
        ReadOnlySpan<byte> cursorKey) =>
        AddScopedOntologyToolsCore(builder, graph, requiredGrants, bindServices, new ScopedQueryCursorKey(cursorCatalog, cursorKey));

    [RequiresUnreferencedCode("Ontology tool discovery reflects over result-record types; not safe under trimming.")]
    [RequiresDynamicCode("Ontology tool discovery may require runtime code generation.")]
    private static IMcpServerBuilder AddScopedOntologyToolsCore(
        IMcpServerBuilder builder, OntologyGraph graph, IReadOnlyDictionary<string, string> requiredGrants,
        Func<IServiceProvider, string, ActionPrincipal, IServiceProvider?> bindServices, ScopedQueryCursorKey? cursorKey)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(graph);
        ArgumentNullException.ThrowIfNull(requiredGrants);
        ArgumentNullException.ThrowIfNull(bindServices);

        var grants = requiredGrants.ToFrozenDictionary(StringComparer.Ordinal);
        cursorKey ??= new ScopedQueryCursorKey();
        var tools = OntologyServerToolFactory.CreateServerTools(graph, scoped: true)
            .Where(tool => grants.ContainsKey(tool.ProtocolTool.Name))
            .ToFrozenDictionary(tool => tool.ProtocolTool.Name, StringComparer.Ordinal);

        if (grants.Count != tools.Count || grants.Values.Any(string.IsNullOrWhiteSpace))
        {
            throw new ArgumentException("Every exposed ontology tool requires a known name and a nonempty grant.", nameof(requiredGrants));
        }

        McpRequestHandler<ListToolsRequestParams, ListToolsResult> list = async (request, cancellationToken) =>
        {
            cancellationToken.ThrowIfCancellationRequested();
            var binding = ResolveBinding(request);
            if (binding is null)
            {
                return new ListToolsResult { Tools = [] };
            }

            List<Tool> authorized = [];
            foreach (var (name, tool) in tools.OrderBy(pair => pair.Key, StringComparer.Ordinal))
            {
                if (binding.Supports(name) && await binding.HasGrantAsync(grants[name], cancellationToken))
                {
                    authorized.Add(tool.ProtocolTool);
                }
            }

            return new ListToolsResult { Tools = authorized };
        };

        McpRequestHandler<CallToolRequestParams, CallToolResult> call = async (request, cancellationToken) =>
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (request.Params is not { } parameters
                || !tools.TryGetValue(parameters.Name, out var tool)
                || ResolveBinding(request) is not { } binding
                || !binding.Supports(parameters.Name)
                || !await binding.HasGrantAsync(grants[parameters.Name], cancellationToken))
            {
                throw new McpProtocolException("Tool unavailable.", McpErrorCode.InvalidParams);
            }

            using var servicesScope = new RequestServicesScope(request, binding.ForTool(grants[parameters.Name], cursorKey));
            var result = await tool.InvokeAsync(request, cancellationToken);
            result.ResultType ??= OntologyServerToolFactory.CompletedResultType;
            return result;
        };

        ScopedToolBinding? ResolveBinding(MessageContext request)
        {
            if (ResolveScope(request) is not { } scope ||
                bindServices(scope.Services, scope.Tenant, scope.Principal) is not { } services ||
                services.GetService<IScopedOntologyToolAuthorizer>() is not { } authorizer)
            {
                return null;
            }

            var identity = new KnowledgeScope(scope.Tenant, scope.Principal);
            var knowledge = services.GetService<KnowledgeQuery>();
            var sets = knowledge?.UsesGraph(graph) == true ? new ScopedInboundObjectSets(graph, knowledge, identity, services) : null;
            return new ScopedToolBinding(graph, identity, authorizer, sets, services.GetService<IScopedOntologyActionDispatcher>());
        }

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

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct RequestServicesScope : IDisposable
    {
        private readonly MessageContext request;
        private readonly IServiceProvider? originalServices;

        public RequestServicesScope(MessageContext request, IServiceProvider replacementServices)
        {
            this.request = request;
            this.originalServices = request.Services;
            request.Services = replacementServices;
        }

        public void Dispose() => this.request.Services = this.originalServices;
    }

    private sealed record CallerScope(IServiceProvider Services, string Tenant, ActionPrincipal Principal);

    private sealed class ScopedToolBinding(
        OntologyGraph graph,
        KnowledgeScope scope,
        IScopedOntologyToolAuthorizer authorizer,
        ScopedInboundObjectSets? sets,
        IScopedOntologyActionDispatcher? actions)
    {
        public bool Supports(string name) => name switch
        {
            "ontology_query" => sets is not null,
            "ontology_traverse" => sets?.SupportsAssociationReads == true,
            "ontology_action" => sets is not null && actions is not null,
            "ontology_explore" => true,
            _ => false,
        };

        public ValueTask<bool> HasGrantAsync(string grant, CancellationToken cancellationToken) =>
            scope.Actor.GrantedAuthorities.Contains(grant, StringComparer.Ordinal)
                ? authorizer.HasGrantAsync(scope, grant, cancellationToken)
                : ValueTask.FromResult(false);

        [RequiresDynamicCode("Runtime descriptor types are required by the MCP host.")]
        [RequiresUnreferencedCode("Runtime descriptor types are required by the MCP host.")]
        public IServiceProvider ForTool(string grant, ScopedQueryCursorKey cursorKey) =>
            new ScopedToolServices(scope, sets, actions is null || sets is null ? null : new ScopedAction(this, grant),
                new ScopedQueryCursorBinding(cursorKey, scope, graph.Version, grant));

        private sealed class ScopedAction(ScopedToolBinding binding, string grant) : IActionDispatcher
        {
            [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "The registered MCP tools require dynamic code.")]
            [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "The registered MCP tools require untrimmed descriptors.")]
            public Task<ActionResult> DispatchAsync(ActionContext context, object request, CancellationToken cancellationToken = default) =>
                binding.DispatchAsync(grant, context, request, cancellationToken);
        }

        [RequiresDynamicCode("Runtime descriptor types are required by the MCP host.")]
        [RequiresUnreferencedCode("Runtime descriptor types are required by the MCP host.")]
        private async Task<ActionResult> DispatchAsync(string grant, ActionContext context, object request, CancellationToken cancellationToken)
        {
            if (sets is null || actions is null || string.IsNullOrWhiteSpace(context.ObjectId) ||
                graph.GetObjectType(context.Domain, context.ObjectType) is not { } descriptor ||
                !await sets.CanSeeAsync(descriptor, context.ObjectId, cancellationToken) ||
                !await this.HasGrantAsync(grant, cancellationToken))
            {
                return new ActionResult(false, Error: "Action target unavailable.");
            }

            return await actions.DispatchAsync(scope, grant, context with { Principal = scope.Actor }, request, cancellationToken);
        }
    }

    private sealed class ScopedToolServices(
        KnowledgeScope scope, ScopedInboundObjectSets? sets, IActionDispatcher? dispatcher, ScopedQueryCursorBinding cursorBinding)
        : IServiceProvider, IActionPrincipalResolver
    {
        public object? GetService(Type serviceType)
        {
            if (serviceType == typeof(IActionPrincipalResolver))
            {
                return this;
            }

            if (serviceType == typeof(KnowledgeScope))
            {
                return scope;
            }

            if (serviceType == typeof(IObjectSetProvider))
            {
                return sets;
            }

            if (serviceType == typeof(ScopedQueryCursorBinding))
            {
                return cursorBinding;
            }

            return serviceType == typeof(IActionDispatcher) ? dispatcher : null;
        }

        public ActionPrincipal Resolve(ClaimsPrincipal caller) => scope.Actor;
    }
}
