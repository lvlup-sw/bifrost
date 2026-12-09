using System.Runtime.CompilerServices;

using Microsoft.Extensions.Logging;

using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Embeddings;
using Bifrost.Ontology.Events;
using Bifrost.Ontology.ObjectSets;
using Bifrost.Ontology.Retrieval;

namespace Bifrost.Ontology.MCP;

/// <summary>
/// MCP tool for ontology read operations.
/// Translates JSON-like parameters to ObjectSet queries.
/// </summary>
public sealed class OntologyQueryTool
{
    /// <summary>
    /// Maximum number of items one structural query returns. A larger result set is
    /// returned page by page: the result carries <see cref="QueryResult.NextCursor"/>,
    /// which the caller passes back to read the next page. Paging stops after
    /// <see cref="MaxPageCount"/> pages; a result set larger than that is narrowed
    /// with a filter rather than paged.
    /// </summary>
    public const int MaxPageSize = 100;

    /// <summary>
    /// Maximum number of pages one structural query can be read through. The last page
    /// still reports <see cref="QueryResult.Truncated"/> when more items match, but
    /// carries no <see cref="QueryResult.NextCursor"/>.
    /// </summary>
    public const int MaxPageCount = 100;

    // The offset a cursor carries becomes the store's row skip, so the deepest page
    // bounds the rows one read can make the store walk past.
    private const int MaxCursorOffset = MaxPageSize * (MaxPageCount - 1);

    private const string CursorPrefix = "query:";
    private const int MaxEncodedCursorLength = 24; // Base64 of the prefix and up to 10 digits.

    private static readonly ConditionalWeakTable<OntologyGraph, Dictionary<string, ObjectTypeDescriptor>> BareDescriptorCache = new();

    private readonly OntologyGraph _graph;
    private readonly IObjectSetProvider _objectSetProvider;
    private readonly IEventStreamProvider _eventStreamProvider;
    private readonly ILogger<OntologyQueryTool> _logger;
    private readonly HybridQueryCoordinator _hybridCoordinator;

    // The coordinator owns the hybrid (dense + sparse) path; it is constructed
    // even when no keyword provider is registered so the missing-provider
    // degradation (with its process-wide warn-once) routes through one place.
    public OntologyQueryTool(
        OntologyGraph graph,
        IObjectSetProvider objectSetProvider,
        IEventStreamProvider eventStreamProvider,
        ILogger<OntologyQueryTool> logger,
        IKeywordSearchProvider? keywordProvider = null)
    {
        ArgumentNullException.ThrowIfNull(logger, nameof(logger));
        _graph = graph;
        _objectSetProvider = objectSetProvider;
        _eventStreamProvider = eventStreamProvider;
        _logger = logger;

        _hybridCoordinator = new HybridQueryCoordinator(objectSetProvider, keywordProvider, graph, logger);
    }

    /// <summary>
    /// Queries ontology objects by type with optional filtering, link traversal,
    /// interface narrowing, inclusion control, and semantic search.
    /// </summary>
    /// <remarks>
    /// The return type is the polymorphic union <see cref="QueryResultUnion"/> so that
    /// <c>System.Text.Json</c>'s <c>[JsonPolymorphic]</c> machinery emits the
    /// <c>resultKind</c> discriminator on the wire — matching the <c>oneOf</c>
    /// schema advertised by <see cref="OntologyToolDiscovery.Discover"/>. If the
    /// static return type were a concrete branch (e.g. <see cref="QueryResult"/>),
    /// callers serializing through that static type would silently drop the
    /// discriminator and the schema↔runtime contract would diverge.
    /// </remarks>
    public Task<QueryResultUnion> QueryAsync(
        string objectType,
        string? domain = null,
        string? filter = null,
        string? traverseLink = null,
        string? interfaceName = null,
        string? include = null,
        string? semanticQuery = null,
        int topK = 5,
        double minRelevance = 0.7,
        string? distanceMetric = null,
        HybridQueryOptions? hybridOptions = null,
        CancellationToken cancellationToken = default) =>
        QueryCoreAsync(
            objectType, domain, filter, traverseLink, interfaceName, include, semanticQuery,
            topK, minRelevance, distanceMetric, hybridOptions, cursor: null, cancellationToken);

    /// <summary>
    /// Queries ontology objects by type, resuming a structural query from the
    /// <paramref name="cursor"/> a previous page returned in
    /// <see cref="QueryResult.NextCursor"/>.
    /// </summary>
    /// <param name="cursor">
    /// The continuation cursor from the previous page, or <c>null</c> for the first page.
    /// Ignored for a semantic query, which is bounded by its <c>topK</c>.
    /// </param>
    public Task<QueryResultUnion> QueryAsync(
        string objectType,
        string? domain,
        string? filter,
        string? traverseLink,
        string? interfaceName,
        string? include,
        string? semanticQuery,
        string? cursor,
        CancellationToken cancellationToken = default) =>
        QueryCoreAsync(
            objectType, domain, filter, traverseLink, interfaceName, include, semanticQuery,
            topK: 5, minRelevance: 0.7, distanceMetric: null, hybridOptions: null, cursor, cancellationToken);

    // Validate at call entry so the caller observes argument faults synchronously
    // before any retrieval work is initiated (design §6.6).
    //
    // One row past the page tells whether another page follows. The provider pushes
    // the page into its store; the result is still trimmed here so a provider that
    // returns more than it was asked for cannot widen the response.
    private async Task<QueryResultUnion> QueryCoreAsync(
        string objectType,
        string? domain,
        string? filter,
        string? traverseLink,
        string? interfaceName,
        string? include,
        string? semanticQuery,
        int topK,
        double minRelevance,
        string? distanceMetric,
        HybridQueryOptions? hybridOptions,
        string? cursor,
        CancellationToken cancellationToken)
    {
        hybridOptions?.Validate();

        if (semanticQuery is not null)
        {
            EmbeddingInput.ThrowIfTooLong(semanticQuery);
        }

        var descriptor = RequireDescriptor(domain, objectType);
        var inclusion = ParseInclusion(include);
        var expression = BuildExpression(domain, descriptor, filter, traverseLink, interfaceName, inclusion);

        if (semanticQuery is not null)
        {
            var request = new SemanticQueryRequest(
                descriptor.Name, semanticQuery, topK, minRelevance, distanceMetric,
                filter, traverseLink, interfaceName, include);
            return await ExecuteSemanticQueryAsync(expression, request, hybridOptions, cancellationToken);
        }

        var offset = DecodeCursorOffset(cursor);
        var paged = new PageExpression(expression, offset, MaxPageSize + 1);
        var result = await _objectSetProvider.ExecuteAsync<object>(paged, cancellationToken);

        var hasMore = result.Items.Count > MaxPageSize;
        IReadOnlyList<object> items;
        if (hasMore)
        {
            var sliced = new object[MaxPageSize];
            for (var i = 0; i < MaxPageSize; i++)
            {
                sliced[i] = result.Items[i];
            }

            items = sliced;
        }
        else
        {
            items = result.Items;
        }

        var nextOffset = offset + MaxPageSize;
        var nextCursor = hasMore && nextOffset <= MaxCursorOffset ? EncodeCursor(nextOffset) : null;

        return new QueryResult(descriptor.Name, items, CurrentMeta())
        {
            Filter = filter,
            TraverseLink = traverseLink,
            InterfaceName = interfaceName,
            Include = include,
            Truncated = hasMore,
            NextCursor = nextCursor,
        };
    }

    internal static string EncodeCursor(int offset) =>
        Convert.ToBase64String(System.Text.Encoding.UTF8.GetBytes(
            CursorPrefix + offset.ToString(System.Globalization.CultureInfo.InvariantCulture)));

    // A null, blank or malformed cursor reads the first page, and so does any offset the
    // tool never issues: one that is not a whole number of pages or lies past the last
    // page. A tampered cursor can therefore neither widen the page nor deepen the skip.
    internal static int DecodeCursorOffset(string? cursor)
    {
        if (cursor is null || cursor.Length > MaxEncodedCursorLength || string.IsNullOrWhiteSpace(cursor))
        {
            return 0;
        }

        try
        {
            var raw = System.Text.Encoding.UTF8.GetString(Convert.FromBase64String(cursor));
            return raw.StartsWith(CursorPrefix, StringComparison.Ordinal)
                && int.TryParse(
                    raw.AsSpan(CursorPrefix.Length),
                    System.Globalization.NumberStyles.None,
                    System.Globalization.CultureInfo.InvariantCulture,
                    out var offset)
                && offset <= MaxCursorOffset
                && offset % MaxPageSize == 0
                ? offset
                : 0;
        }
        catch (FormatException)
        {
            return 0;
        }
    }

    private ResponseMeta CurrentMeta() => ResponseMeta.ForGraph(_graph);

    /// <summary>
    /// Queries temporal events for an object type.
    /// </summary>
    public async Task<IReadOnlyList<OntologyEvent>> QueryEventsAsync(
        string objectType,
        string domain,
        string? objectId = null,
        DateTimeOffset? since = null,
        IReadOnlyList<string>? eventTypes = null,
        CancellationToken cancellationToken = default)
    {
        var query = new EventQuery(domain, objectType, objectId, since, eventTypes);
        var events = new List<OntologyEvent>();

        await foreach (var evt in _eventStreamProvider.QueryEventsAsync(query, cancellationToken))
        {
            events.Add(evt);
        }

        return events;
    }

    // Hybrid dispatch lives entirely on the semantic branch; structural
    // queries return 2.5.0 QueryResult untouched. See design §6.4 decision tree.
    // When no hybridOptions are supplied this is the byte-for-byte 2.5.0
    // dense-only path; otherwise the coordinator owns the hybrid decision tree.
    private async Task<SemanticQueryResult> ExecuteSemanticQueryAsync(
        ObjectSetExpression baseExpression,
        SemanticQueryRequest request,
        HybridQueryOptions? hybridOptions,
        CancellationToken cancellationToken)
    {
        var metric = ParseDistanceMetric(request.DistanceMetric);

        var similarityExpression = new SimilarityExpression(
            baseExpression, request.SemanticQuery, request.TopK, request.MinRelevance, metric);

        if (hybridOptions is null)
        {
            var dense = await _objectSetProvider
                .ExecuteSimilarityAsync<object>(similarityExpression, cancellationToken);

            return SemanticQueryResult.FromRequest(
                request, dense.Items, dense.Scores, hybridMeta: null, CurrentMeta());
        }

        return await _hybridCoordinator
            .ExecuteAsync(similarityExpression, request, hybridOptions, cancellationToken);
    }

    /// <summary>
    /// Resolves the caller-supplied object type to a registered descriptor — scoped to
    /// <paramref name="domain"/> when one is given — and refuses anything else. The
    /// query is then built from the returned descriptor, never from the raw string, so
    /// providers that derive storage from the descriptor name (e.g. a pgvector table)
    /// cannot be pointed at storage outside the published ontology.
    /// </summary>
    private ObjectTypeDescriptor RequireDescriptor(string? domain, string objectType)
    {
        ArgumentNullException.ThrowIfNull(objectType);

        var descriptor = domain is not null
            ? _graph.GetObjectType(domain, objectType)
            : BareDescriptorCache.GetValue(_graph, BuildBareDescriptorMap).GetValueOrDefault(objectType);

        if (descriptor is null)
        {
            throw new InvalidOperationException(domain is not null
                ? $"Object type '{objectType}' is not registered in domain '{domain}' of the ontology graph."
                : $"Object type '{objectType}' is not registered in the ontology graph.");
        }

        return descriptor;
    }

    private static Dictionary<string, ObjectTypeDescriptor> BuildBareDescriptorMap(OntologyGraph graph)
    {
        var map = new Dictionary<string, ObjectTypeDescriptor>(graph.ObjectTypes.Count, StringComparer.Ordinal);
        for (var i = 0; i < graph.ObjectTypes.Count; i++)
        {
            var ot = graph.ObjectTypes[i];
            map.TryAdd(ot.Name, ot);
        }

        return map;
    }

    // The descriptor name is exactly what RootExpression needs to dispatch against the
    // correct descriptor partition when the same CLR type is registered under multiple
    // names. See D2 tests in OntologyQueryToolTests.QueryAsync_WithExplicitDescriptorName_*.
    private static ObjectSetExpression BuildExpression(
        string? domain,
        ObjectTypeDescriptor descriptor,
        string? filter,
        string? traverseLink,
        string? interfaceName,
        ObjectSetInclusion? inclusion)
    {
        var clrType = domain is not null
            ? descriptor.ClrType ?? typeof(object)
            : typeof(object);

        ObjectSetExpression expression = new RootExpression(clrType, descriptor.Name);

        if (filter is not null)
        {
            expression = new RawFilterExpression(expression, filter);
        }

        if (traverseLink is not null)
        {
            expression = new TraverseLinkExpression(expression, traverseLink, clrType);
        }

        if (interfaceName is not null)
        {
            expression = new InterfaceNarrowExpression(expression, clrType);
        }

        if (inclusion.HasValue)
        {
            expression = new IncludeExpression(expression, inclusion.Value);
        }

        return expression;
    }

    private DistanceMetric ParseDistanceMetric(string? distanceMetric)
    {
        if (distanceMetric is null)
        {
            return DistanceMetric.Cosine;
        }

        if (Enum.TryParse<DistanceMetric>(distanceMetric, ignoreCase: true, out var result))
        {
            return result;
        }

        _logger.LogWarning("Failed to parse distance metric {DistanceMetric}, defaulting to Cosine", distanceMetric);
        return DistanceMetric.Cosine;
    }

    private ObjectSetInclusion? ParseInclusion(string? include)
    {
        if (include is null)
        {
            return null;
        }

        if (Enum.TryParse<ObjectSetInclusion>(include, ignoreCase: true, out var result))
        {
            return result;
        }

        _logger.LogWarning("Failed to parse inclusion value {Include}, defaulting to null", include);
        return null;
    }
}
