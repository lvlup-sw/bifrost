using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Nodes;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

using ModelContextProtocol;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

using Bifrost.Ontology.Actions;
using Bifrost.Ontology.Events;
using Bifrost.Ontology.MCP;
using Bifrost.Ontology.Knowledge;
using Bifrost.Ontology.ObjectSets;
using Bifrost.Ontology.Query;
using Bifrost.Ontology.Retrieval;

namespace Bifrost.Ontology.MCP.Hosting;

/// <summary>
/// Adapts ontology <see cref="OntologyToolDescriptor"/>s into ModelContextProtocol
/// <see cref="McpServerTool"/>s. This is the SDK-bound bridge: all ModelContextProtocol
/// types live here, never in the core <c>Bifrost.Ontology.MCP</c> assembly (INV-2).
/// </summary>
/// <remarks>
/// <para>
/// DR-14 (#113): the adapted tools are <em>provider-bound</em>. Each tool's handler resolves
/// the backing <see cref="IObjectSetProvider"/> (and, where applicable, the
/// <see cref="IActionDispatcher"/> and <see cref="IEventStreamProvider"/>) from the per-call
/// <see cref="RequestContext{CallToolRequestParams}.Services"/> at invocation time, so a
/// <c>tools/call</c> executes against the configured provider and returns real rows. The earlier
/// echo stub is gone.
/// </para>
/// <para>
/// The descriptor's <c>OutputSchema</c> and <c>_meta</c> (constraint summaries) ride through
/// unchanged, and every tool result record carries its own <c>_meta</c> envelope (INV-3).
/// </para>
/// </remarks>
public static class OntologyServerToolFactory
{
    /// <summary>
    /// JSON property under the tool's <c>_meta</c> that carries the action constraint
    /// summaries. The MCP <c>Tool</c> shape has no native descriptor slot for them, so
    /// they ride along in <c>_meta</c> where MCP clients are permitted to surface
    /// implementation-defined metadata.
    /// </summary>
    internal const string ConstraintSummariesMetaKey = "constraintSummaries";

    internal const string ActionSemanticsMetaKey = "actionSemantics";

    /// <summary>
    /// MCP 2026-07-28 <c>resultType</c> for a finished <c>tools/call</c>. The
    /// MCP SDK 2.2.0 exposes the protocol field. Always <c>complete</c> here
    /// (final content, including <c>isError: true</c>); <c>input_required</c> is
    /// MRTR and is not emitted.
    /// </summary>
    internal const string CompletedResultType = "complete";

    /// <summary>
    /// Discovers the four ontology tools from <paramref name="graph"/> and adapts each into a
    /// provider-bound <see cref="McpServerTool"/>, preserving the descriptor's output schema,
    /// annotations, title, icons, and (for the action tool) its constraint summaries.
    /// </summary>
    /// <param name="graph">The ontology graph to derive tools from.</param>
    /// <returns>One provider-bound <see cref="McpServerTool"/> per discovered ontology tool.</returns>
    /// <remarks>
    /// Each tool's handler resolves its backing provider(s) from the per-call request's
    /// <see cref="IServiceProvider"/> (DR-14). <see cref="OntologyToolDiscovery.Discover"/>
    /// reflects over result-record types to build output schemas, so this method inherits the
    /// same trim/AOT constraints.
    /// </remarks>
    [RequiresUnreferencedCode("OntologyToolDiscovery.Discover() reflects over result-record types; not safe under trimming.")]
    [RequiresDynamicCode("OntologyToolDiscovery.Discover() may require runtime code generation.")]
    public static IEnumerable<McpServerTool> CreateServerTools(OntologyGraph graph) => CreateServerTools(graph, scoped: false);

    // DR-15: the instance-anchored traversal tool is a distinct capability layered
    // on top of the four discovered tools. It is registered here (not via
    // OntologyToolDiscovery) so the core four-tool descriptor contract is unchanged.
    [RequiresUnreferencedCode("Ontology tool discovery reflects over result-record types.")]
    [RequiresDynamicCode("Ontology tool discovery may require runtime code generation.")]
    internal static IEnumerable<McpServerTool> CreateServerTools(OntologyGraph graph, bool scoped)
    {
        ArgumentNullException.ThrowIfNull(graph);

        var descriptors = new OntologyToolDiscovery(graph)
            .Discover()
            .ToDictionary(d => d.Name);

        var tools = new List<McpServerTool>(descriptors.Count + 1);
        foreach (var descriptor in descriptors.Values)
        {
            var tool = scoped && descriptor.Name == "ontology_query"
                ? descriptor with
                {
                    Description = "Query visible objects by type and domain. The optional filter compares declared stored properties. "
                        + "Use Symbol == 'AAPL' or Symbol != 'AAPL' for strings, or a decimal comparison such as Amount > 0. "
                        + "Join comparisons with && or || and group with parentheses. For a structural direct link, targetFilter filters the linked objects. "
                        + "A structural linkPath lists two to four declared direct links in order. "
                        + "Use thenTraverseLink for a second named link with traverseLink. "
                        + "Use Properties for ordinary results. Use LinkedObjects with one "
                        + "direct traverseLink and a source string-key filter to include bounded targets. "
                        + "Use interfaceName to narrow the requested type to a declared interface without traversing links. "
                        + "Pass nextCursor as cursor with the same structural query and caller. For a host-enabled semanticQuery, optional topK "
                        + "can lower the host's ranked result limit. Use traverseLink to rank objects through one declared direct link "
                        + "when its target has a host retrieval profile.",
                }
                : descriptor;
            tools.Add(CreateServerTool(graph, tool, scoped));
        }

        tools.Add(CreateTraverseTool(graph));

        return tools;
    }

    /// <summary>
    /// Wires an <see cref="OntologyAnswerComposer"/> bound to the concrete
    /// <see cref="LoggingOntologyAuditSink"/> (DR-17, emission half): every abstention the
    /// composer produces through this instance is audited to <paramref name="loggerFactory"/>.
    /// The core's parameterless composer still defaults to the no-op sink, so this is the
    /// hosting-side opt-in that turns audit emission on without changing that default.
    /// </summary>
    /// <param name="loggerFactory">The host's logger factory; the audit sink logs abstentions through it.</param>
    /// <returns>A composer that emits <c>ontology.abstained</c> audit records on every abstention.</returns>
    public static OntologyAnswerComposer CreateAnswerComposer(ILoggerFactory loggerFactory)
    {
        ArgumentNullException.ThrowIfNull(loggerFactory);

        var logger = loggerFactory.CreateLogger<OntologyAnswerComposer>();
        return new OntologyAnswerComposer(new LoggingOntologyAuditSink(logger));
    }

    // The SDK only surfaces an explicitly provided OutputSchema on the protocol
    // Tool when structured content is opted in; otherwise it is silently dropped.
    internal static McpServerTool CreateServerTool(OntologyGraph graph, OntologyToolDescriptor descriptor, bool scoped = false)
    {
        var handler = BuildHandler(graph, descriptor.Name, scoped);

        var options = new McpServerToolCreateOptions
        {
            Name = descriptor.Name,
            Description = descriptor.Description,
            Title = descriptor.Title,
            OutputSchema = descriptor.OutputSchema,
            UseStructuredContent = descriptor.OutputSchema.HasValue,
            Meta = BuildMeta(descriptor),
        };

        ApplyAnnotations(options, descriptor.Annotations);
        ApplyIcons(options, descriptor.Icons);

        return McpServerTool.Create(handler, options);
    }

    // Maps each ontology tool name to a provider-bound handler. The backing providers are
    // resolved from the per-call RequestContext.Services so a single registration serves any
    // configured IObjectSetProvider (in-memory, Npgsql, ...) without re-binding tools (DR-14).
    // OntologyToolDiscovery only ever yields the four names above; an unrecognized name is a
    // discovery/factory drift bug, surfaced loudly rather than silently echoed.
    private static Delegate BuildHandler(OntologyGraph graph, string toolName, bool scoped) => toolName switch
    {
        "ontology_explore" => ExploreHandler(graph),
        "ontology_query" => scoped ? ScopedQueryHandler(graph) : QueryHandler(graph),
        "ontology_action" => ActionHandler(graph),
        "ontology_validate" => ValidateHandler(graph),

        _ => throw new InvalidOperationException(
            $"No provider-bound handler is registered for ontology tool '{toolName}'."),
    };

    // Every parameter that the underlying tool treats as optional carries a default here so the
    // SDK's AIFunctionFactory marks it optional in the input schema. Without a default the factory
    // makes the parameter REQUIRED even when its type is nullable, and a tools/call that omits it
    // fails to bind (DR-14: arguments dictionary is missing a value for the required parameter).
    private static Delegate ExploreHandler(OntologyGraph graph) =>
        (string scope, string? domain = null, string? objectType = null, string? traverseFrom = null, int maxDepth = 2) =>
            new OntologyExploreTool(graph).Explore(scope, domain, objectType, traverseFrom, maxDepth);

    // Continuation cursor from a previous page's nextCursor; structural results
    // are returned at most OntologyQueryTool.MaxPageSize items at a time, for at
    // most OntologyQueryTool.MaxPageCount pages.
    private static Delegate QueryHandler(OntologyGraph graph) =>
        (RequestContext<CallToolRequestParams> context,
            string objectType,
            string? domain = null,
            string? filter = null,
            string? traverseLink = null,
            string? interfaceName = null,
            string? include = null,
            string? semanticQuery = null,
            string? cursor = null,
            CancellationToken cancellationToken = default) =>
            ExecuteQueryAsync(graph, context, objectType, domain, filter, traverseLink, interfaceName, include, semanticQuery, cursor, null, null, null, null, cancellationToken);

    private static Delegate ScopedQueryHandler(OntologyGraph graph) =>
        (RequestContext<CallToolRequestParams> context,
            string objectType,
            string? domain = null,
            string? filter = null,
            string? traverseLink = null,
            string? interfaceName = null,
            string? include = null,
            string? semanticQuery = null,
            string? cursor = null,
            int? topK = null,
            string? targetFilter = null,
            string? thenTraverseLink = null,
            string[]? linkPath = null,
            CancellationToken cancellationToken = default) =>
            context.Services?.GetService<ScopedQueryCursorBinding>() is not null
                ? ExecuteQueryAsync(graph, context, objectType, domain, filter, traverseLink, interfaceName, include, semanticQuery, cursor, topK, targetFilter, thenTraverseLink, linkPath, cancellationToken)
                : throw new McpProtocolException("Scoped queries require an authorized scope.", McpErrorCode.InvalidParams);

    private static async Task<QueryResultUnion> ExecuteQueryAsync(
        OntologyGraph graph, RequestContext<CallToolRequestParams> context, string objectType, string? domain,
        string? filter, string? traverseLink, string? interfaceName, string? include,
        string? semanticQuery, string? cursor, int? topK, string? targetFilter, string? thenTraverseLink, string[]? linkPath,
        CancellationToken cancellationToken)
    {
        if (linkPath is not null && (linkPath.Length is < 2 or > KnowledgeQuery.MaxDirectPathLength
            || linkPath.Any(string.IsNullOrWhiteSpace)
            || traverseLink is not null || thenTraverseLink is not null))
        {
            throw new McpProtocolException("A link path requires two to four declared links in order.", McpErrorCode.InvalidParams);
        }

        var firstLink = linkPath is null ? traverseLink : linkPath[0];
        ReadOnlyMemory<string> remainingLinks = ResolveRemainingLinks(linkPath, thenTraverseLink);

        ScopedInboundObjectSets? constrainedRead = null;
        if (context.Services?.GetService<KnowledgeScope>() is not null)
        {
            if (string.Equals(include, nameof(ObjectSetInclusion.LinkedObjects), StringComparison.OrdinalIgnoreCase))
            {
                if (semanticQuery is not null || cursor is not null || interfaceName is not null || topK is not null || targetFilter is not null || !remainingLinks.IsEmpty ||
                    string.IsNullOrWhiteSpace(traverseLink) ||
                    context.Services.GetService<IObjectSetProvider>() is not ScopedInboundObjectSets scopedLink)
                {
                    throw new McpProtocolException("LinkedObjects requires a structural source and one direct link.", McpErrorCode.InvalidParams);
                }

                return await scopedLink.IncludeLinkedAsync(objectType, domain, filter, traverseLink, cancellationToken);
            }

            if ((interfaceName is not null && firstLink is not null) ||
                (include is not null && !string.Equals(include, nameof(ObjectSetInclusion.Properties), StringComparison.OrdinalIgnoreCase)) ||
                (semanticQuery is not null && cursor is not null) ||
                (semanticQuery is null && topK is not null) ||
                ((targetFilter is not null || !remainingLinks.IsEmpty)
                    && (string.IsNullOrWhiteSpace(firstLink) || semanticQuery is not null)) ||
                (thenTraverseLink is not null && string.IsNullOrWhiteSpace(thenTraverseLink)))
            {
                throw new McpProtocolException("The requested scoped query options are unavailable.", McpErrorCode.InvalidParams);
            }

            if (semanticQuery is not null)
            {
                if (context.Services.GetService<IObjectSetProvider>() is not ScopedInboundObjectSets scoped)
                {
                    throw new McpProtocolException("Scoped semantic retrieval is unavailable for this query.", McpErrorCode.InvalidParams);
                }

                return await scoped.SearchAsync(objectType, domain, semanticQuery, filter, traverseLink, interfaceName, include, topK, cancellationToken);
            }

            if (interfaceName is not null || targetFilter is not null || !remainingLinks.IsEmpty)
            {
                constrainedRead = (context.Services.GetService<IObjectSetProvider>() as ScopedInboundObjectSets)
                    ?.WithQueryOptions(interfaceName, targetFilter, remainingLinks)
                    ?? throw new McpProtocolException("The requested scoped query options are unavailable.", McpErrorCode.InvalidParams);
            }
        }

        var cursorBinding = context.Services?.GetService<ScopedQueryCursorBinding>();
        ScopedQueryShape? queryShape = null;
        if (cursorBinding is not null && cursor is not null)
        {
            queryShape = CreateQueryShape();
            cursor = OntologyQueryTool.EncodeCursor(cursorBinding.Unprotect(queryShape, cursor));
        }

        var tool = new OntologyQueryTool(
            graph,
            constrainedRead ?? ResolveObjectSetProvider(context),
            ResolveEventStreamProvider(context),
            NullLogger<OntologyQueryTool>.Instance,
            context.Services?.GetService<IKeywordSearchProvider>());

        var result = await tool.QueryAsync(objectType, domain, filter, firstLink,
            constrainedRead is null ? interfaceName : null, include, semanticQuery, cursor, cancellationToken);
        if (result is not QueryResult structural ||
            (constrainedRead is null && (cursorBinding is null || structural.NextCursor is null)))
        {
            return result;
        }

        return structural with
        {
            InterfaceName = interfaceName,
            TargetFilter = targetFilter,
            TraverseLink = traverseLink,
            ThenTraverseLink = thenTraverseLink,
            LinkPath = linkPath,
            NextCursor = cursorBinding is not null && structural.NextCursor is { } next
                ? cursorBinding.Protect(queryShape ?? CreateQueryShape(), OntologyQueryTool.DecodeCursorOffset(next))
                : structural.NextCursor,
        };

        ScopedQueryShape CreateQueryShape() => new(objectType, domain, filter, traverseLink, interfaceName, include, targetFilter, thenTraverseLink, linkPath);
    }

    private static ReadOnlyMemory<string> ResolveRemainingLinks(string[]? linkPath, string? thenTraverseLink)
    {
        if (linkPath is not null)
        {
            return linkPath.AsMemory(1);
        }

        return thenTraverseLink is not null ? new[] { thenTraverseLink } : ReadOnlyMemory<string>.Empty;
    }

    private static Delegate ActionHandler(OntologyGraph graph) =>
        async (
            RequestContext<CallToolRequestParams> context,
            string objectType,
            string action,
            JsonElement request,
            string? domain = null,
            string? objectId = null,
            string? filter = null,
            CancellationToken cancellationToken = default) =>
        {
            var dispatcher = context.Services?.GetService<IActionDispatcher>()
                ?? throw new InvalidOperationException(
                    "ontology_action requires an IActionDispatcher to be registered in the host's service provider.");

            bool scoped = context.Services?.GetService<KnowledgeScope>() is not null;
            if (scoped && filter is not null)
            {
                throw new McpProtocolException("Scoped action filters are unavailable.", McpErrorCode.InvalidParams);
            }

            var tool = new OntologyActionTool(graph, dispatcher, ResolveObjectSetProvider(context),
                NullLogger<OntologyActionTool>.Instance, context.Services?.GetService<IActionConfirmationVerifier>())
            {
                RequireDescriptorIdentity = scoped,
            };
            var principalResolver = context.Services?.GetService<IActionPrincipalResolver>()
                ?? ClaimsActionPrincipalResolver.Instance;
            var principal = context.User?.Identity?.IsAuthenticated is not true
                ? null
                : principalResolver.Resolve(context.User);

            return await tool.ExecuteAsync(
                principal,
                objectType,
                action,
                request,
                domain,
                objectId,
                filter,
                cancellationToken);
        };

    private static Delegate ValidateHandler(OntologyGraph graph) =>
        (RequestContext<CallToolRequestParams> context, DesignIntent intent) =>
        {
            var query = context.Services?.GetService<IOntologyQuery>()
                ?? throw new InvalidOperationException(
                    "ontology_validate requires an IOntologyQuery to be registered in the host's service provider.");

            var tool = new OntologyValidateTool(query, context.Services?.GetService<IOntologyCoverageProvider>());
            return tool.Validate(intent);
        };

    private static IObjectSetProvider ResolveObjectSetProvider(RequestContext<CallToolRequestParams> context) =>
        context.Services?.GetService<IObjectSetProvider>()
            ?? throw new InvalidOperationException(
                "The ontology MCP tools require an IObjectSetProvider to be registered in the host's "
                + "service provider. Register one (e.g. services.AddSingleton<IObjectSetProvider>(...)) "
                + "before AddOntologyTools.");

    // The structural query path never reads the event stream; resolve a real provider when the host
    // registered one, otherwise fall back to a no-op so QueryAsync's non-null ctor contract holds
    // without forcing every host to register an event store for read-only queries.
    private static IEventStreamProvider ResolveEventStreamProvider(RequestContext<CallToolRequestParams> context) =>
        context.Services?.GetService<IEventStreamProvider>() ?? NoEventStreamProvider.Instance;

    private static void ApplyAnnotations(McpServerToolCreateOptions options, ToolAnnotations annotations)
    {
        options.ReadOnly = annotations.ReadOnlyHint;
        options.Destructive = annotations.DestructiveHint;
        options.Idempotent = annotations.IdempotentHint;
        options.OpenWorld = annotations.OpenWorldHint;
    }

    // Null Icons stay unset — do not invent a placeholder icon (INV-3 / #177).
    private static void ApplyIcons(McpServerToolCreateOptions options, IReadOnlyList<ToolIcon>? icons)
    {
        if (icons is null)
        {
            return;
        }

        options.Icons = icons.Select(icon => new Icon
        {
            Source = icon.Source,
            MimeType = icon.MimeType,
            Sizes = icon.Sizes?.ToList(),
            Theme = icon.Theme,
        }).ToList();
    }

    private static JsonObject? BuildMeta(OntologyToolDescriptor descriptor)
    {
        if (descriptor.ConstraintSummaries.Count == 0
            && descriptor.ActionSemantics.Count == 0)
        {
            return null;
        }

        var meta = new JsonObject();
        if (descriptor.ConstraintSummaries.Count > 0)
        {
            meta[ConstraintSummariesMetaKey] =
                JsonSerializer.SerializeToNode(descriptor.ConstraintSummaries);
        }

        if (descriptor.ActionSemantics.Count > 0)
        {
            meta[ActionSemanticsMetaKey] =
                JsonSerializer.SerializeToNode(descriptor.ActionSemantics, Bifrost.Contracts.ContractsJson.Options);
        }

        return meta;
    }

    /// <summary>
    /// <c>_meta</c> provenance key prefix for the DR-15 traversal tool. MUST live under
    /// the vendor namespace <c>sw.lvlup.bifrost/</c> — never <c>mcp/</c> or any
    /// modelcontextprotocol-reserved key (DR-15).
    /// </summary>
    internal const string TraversalProvenanceMetaKey = "sw.lvlup.bifrost/traversal";

    // DR-15 (T18): the instance-anchored traversal tool. Its handler returns a
    // CallToolResult directly so the host can express the MCP-spec behaviors the core
    // tool signals structurally: a validation failure -> isError:true (SEP-1303, NOT a
    // thrown protocol error); a budget-truncated subgraph -> a resource_link block +
    // opaque cursor. Provenance rides in _meta under sw.lvlup.bifrost/.
    [RequiresUnreferencedCode("Traversal OutputSchema + edge-attribute filtering reflect over result/association types.")]
    [RequiresDynamicCode("Traversal schema generation may require runtime code generation.")]
    private static McpServerTool CreateTraverseTool(OntologyGraph graph)
    {
        var options = new McpServerToolCreateOptions
        {
            Name = "ontology_traverse",
            Title = "Traverse Ontology Associations",
            Description =
                "Traverse from a specific object instance across a reified association to a far "
                + "endpoint. Closed-vocabulary inputs: objectType + objectId, a linkName from the "
                + "graph, a direction (ToDestination|ToSource), an integer depth (1.."
                + OntologyTraversalLimits.MaxDepth + "), and an optional edgeFilter on the "
                + "association's edge attributes.",
            OutputSchema = TraversalOutputSchema(),
            UseStructuredContent = true,
            ReadOnly = true,
            Idempotent = true,
        };

        return McpServerTool.Create(TraverseHandler(graph), options);
    }

    private static CachedSchema? s_traversalOutputSchema;

    [RequiresUnreferencedCode("Traversal OutputSchema reflects over TraversalResult.")]
    [RequiresDynamicCode("Traversal schema generation may require runtime code generation.")]
    private static JsonElement TraversalOutputSchema()
    {
        var cached = Volatile.Read(ref s_traversalOutputSchema);
        if (cached is not null)
        {
            return cached.Element;
        }

        var node = System.Text.Json.Schema.JsonSchemaExporter.GetJsonSchemaAsNode(
            JsonSerializerOptions.Default,
            typeof(TraversalResult));
        var built = new CachedSchema(JsonSerializer.SerializeToElement(node));
        var existing = Interlocked.CompareExchange(ref s_traversalOutputSchema, built, null);
        return (existing ?? built).Element;
    }

    private sealed class CachedSchema(JsonElement element)
    {
        public JsonElement Element { get; } = element;
    }

    // In lambda 1:
    // Optional edge-attribute equality filter applied to the association
    // objects BEFORE the far hop, keyed by edge-attribute property name. The
    // default keeps it optional in the input schema (DR-14: an unset optional
    // param must carry a default or AIFunctionFactory marks it required), so
    // existing callers that omit it are unaffected. Forwarded verbatim into
    // TraversalRequest.EdgeFilter, whose keys the tool validates against the
    // association's own edge attributes (closed vocabulary).
    //
    // A malformed direction is a closed-vocabulary violation -> isError (NOT a
    // thrown protocol error), consistent with the other validation failures.
    // Reject NUMERIC tokens explicitly: Enum.TryParse accepts "0"/"1" (and an
    // out-of-range "5" yields an undefined value), which would bypass the closed
    // ToDestination|ToSource NAME vocabulary. Names-only => anything that parses
    // as an integer is invalid.
    //
    // Forward the edge-attribute filter so the new TraversalRequest.EdgeFilter
    // contract is reachable from MCP callers (#4/#5, INV-3).
    //
    // F3: forward an incoming continuation cursor so a paged re-call
    // advances past the prior page rather than restarting at offset 0.
    [RequiresUnreferencedCode("Edge-attribute filtering reflects over the association CLR type.")]
    [RequiresDynamicCode("Scoped association reads use runtime descriptor types.")]
    private static Delegate TraverseHandler(OntologyGraph graph) =>
        async (
            RequestContext<CallToolRequestParams> context,
            string objectType,
            string objectId,
            string linkName,
            string direction = "ToDestination",
            int depth = 1,
            string? domain = null,
            IReadOnlyDictionary<string, string>? edgeFilter = null,
            string? cursor = null,
            CancellationToken cancellationToken = default) =>
        {
            if (int.TryParse(direction, out _)
                || !Enum.TryParse<TraversalDirection>(direction, ignoreCase: true, out var parsedDirection))
            {
                return ErrorResult(
                    ResponseMeta.ForGraph(graph),
                    $"direction '{direction}' is invalid; must be one of: ToDestination, ToSource.");
            }

            var provider = ResolveObjectSetProvider(context);
            var tool = new OntologyTraverseTool(graph, provider);
            var request = new TraversalRequest(
                ObjectType: objectType,
                ObjectId: objectId,
                LinkName: linkName,
                Direction: parsedDirection,
                Depth: depth,
                Domain: domain,
                EdgeFilter: edgeFilter,
                Cursor: cursor);

            OntologyTraverseTool.ScopedTraversal? scopedTraversal = null;
            if (provider is ScopedInboundObjectSets scoped)
            {
                var binding = context.Services?.GetService<ScopedQueryCursorBinding>()
                    ?? throw new McpProtocolException("Scoped traversal requires an authorized scope.", McpErrorCode.InvalidParams);
                var offset = cursor is null ? 0 : binding.UnprotectTraversal(request, cursor);
                scopedTraversal = new(scoped.ReadAssociationAsync, offset, next => binding.ProtectTraversal(request, next));
            }

            var result = await tool.TraverseAsync(request, scopedTraversal, cancellationToken);
            return MapTraversalResult(result);
        };

    // Budget-truncated subgraph: surface a resource_link to the full subgraph plus
    // the opaque continuation cursor (already carried in the structured content).
    private static CallToolResult MapTraversalResult(TraversalResult result)
    {
        if (result.IsError)
        {
            return ErrorResult(result.Meta, result.Error ?? "traversal failed validation.");
        }

        var structured = JsonSerializer.SerializeToElement(result);
        var callResult = new CallToolResult
        {
            ResultType = CompletedResultType,
            StructuredContent = structured,
            Meta = TraversalProvenanceMeta(result),
        };

        if (result.Truncated)
        {
            callResult.Content.Add(new ResourceLinkBlock
            {
                Uri = "bifrost:ontology/traversal/" + (result.NextCursor ?? string.Empty),
                Name = "ontology-traversal-subgraph",
                Title = "Full traversal subgraph",
                Description =
                    "The traversal exceeded the inline row budget; follow this resource link "
                    + "(or re-call with the nextCursor) for the remaining far endpoints.",
                MimeType = "application/json",
            });
        }

        return callResult;
    }

    private static CallToolResult ErrorResult(ResponseMeta meta, string message) => new()
    {
        ResultType = CompletedResultType,
        IsError = true,
        Content = { new TextContentBlock { Text = message } },
        Meta = new JsonObject { [TraversalProvenanceMetaKey] = new JsonObject { ["ontologyVersion"] = meta.OntologyVersion } },
    };

    private static JsonObject TraversalProvenanceMeta(TraversalResult result) => new()
    {
        [TraversalProvenanceMetaKey] = new JsonObject
        {
            ["ontologyVersion"] = result.Meta.OntologyVersion,
            ["truncated"] = result.Truncated,
            ["endpointCount"] = result.Endpoints.Count,
        },
    };

    /// <summary>
    /// No-op <see cref="IEventStreamProvider"/> used as the fallback for read-only structural
    /// queries when the host has not registered an event store. It yields no events; the
    /// query tool's structural path never invokes it.
    /// </summary>
    private sealed class NoEventStreamProvider : IEventStreamProvider
    {
        internal static readonly NoEventStreamProvider Instance = new();

        public async IAsyncEnumerable<OntologyEvent> QueryEventsAsync(
            EventQuery query,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.CompletedTask;
            yield break;
        }
    }
}
