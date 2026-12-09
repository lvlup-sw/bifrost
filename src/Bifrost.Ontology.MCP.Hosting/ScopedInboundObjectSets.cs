using System.Diagnostics.CodeAnalysis;

using Microsoft.Extensions.DependencyInjection;

using ModelContextProtocol;
using ModelContextProtocol.Protocol;

using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Knowledge;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.MCP.Hosting;

// The legacy MCP wire adapter still constructs its paging expression. Bound
// services translate only the approved shape into the typed Knowledge path.
internal sealed class ScopedInboundObjectSets(
    OntologyGraph graph, KnowledgeQuery knowledge, KnowledgeScope scope, IServiceProvider services,
    string? interfaceName = null, string? targetFilter = null, ReadOnlyMemory<string> remainingLinks = default) : IObjectSetProvider
{
    internal ScopedInboundObjectSets WithQueryOptions(string? requiredInterface, string? linkTargetFilter, ReadOnlyMemory<string> remaining) =>
        new(graph, knowledge, scope, services, requiredInterface, linkTargetFilter, remaining);

    internal bool SupportsAssociationReads => knowledge.SupportsAssociationReads;

    [RequiresDynamicCode("Runtime descriptor types are required by the MCP host.")]
    [RequiresUnreferencedCode("Runtime descriptor types are required by the MCP host.")]
    internal async Task<IReadOnlyList<(object Edge, object Target)>> ReadAssociationAsync(ObjectTypeDescriptor source,
        ObjectTypeDescriptor association, AssociationEndpoint origin, AssociationEndpoint destination, ObjectTypeDescriptor target,
        TraversalRequest request, int offset, CancellationToken cancellationToken)
    {
        var path = new ScopedAssociationPath(source, request.ObjectId, origin.Role, association, destination.Role, target,
            request.Depth, request.EdgeFilter);
        try
        {
            var rows = await knowledge.ReadAssociationAsync(scope, path, OntologyTraverseTool.RowBudget + 1, offset, cancellationToken);
            return rows.Select(row => (row.Edge, row.Target)).ToArray();
        }
        catch (Exception error) when (error is UnauthorizedAccessException or NotSupportedException or ArgumentException or FormatException)
        {
            throw new McpProtocolException("Scoped association traversal is unavailable for this query.", McpErrorCode.InvalidParams);
        }
    }

    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "The registered MCP tools require dynamic code.")]
    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "The registered MCP tools require untrimmed descriptors.")]
    public async Task<ObjectSetResult<T>> ExecuteAsync<T>(ObjectSetExpression expression, CancellationToken cancellationToken) where T : class
    {
        if (expression is not PageExpression page)
        {
            throw new NotSupportedException("Scoped MCP reads require a bounded page.");
        }

        var source = page.Source is IncludeExpression { Inclusion: ObjectSetInclusion.Properties } included
            ? included.Source
            : page.Source;
        var (origin, link) = source is TraverseLinkExpression { TargetDescriptorName: null } hop
            ? (hop.Source, hop.LinkName)
            : (source, (string?)null);
        var (root, filter) = origin switch
        {
            RootExpression direct => (direct, (string?)null),
            RawFilterExpression { Source: RootExpression filtered } raw => (filtered, raw.FilterText),
            _ => throw new NotSupportedException("The requested query cannot be authorized by the scoped MCP adapter."),
        };

        var descriptors = graph.ObjectTypes.Where(type => type.Name == root.ObjectTypeName).Take(2).ToArray();
        if (descriptors is not [var descriptor])
        {
            throw new NotSupportedException("The query has no unique storage partition.");
        }

        var predicate = ScopedOntologyFilter.Bind(descriptor, filter);
        try
        {
            var bounded = await knowledge.ReadByDescriptorAsync(
                scope, descriptor, link, null, predicate, interfaceName, page.Limit, page.Offset, cancellationToken,
                targetFilter is null ? null : target => ScopedOntologyFilter.Bind(target, targetFilter), remainingLinks);
            return new(bounded.Items.Cast<T>().ToArray(), bounded.TotalCount, bounded.Inclusion);
        }
        catch (Exception error) when ((interfaceName is not null || targetFilter is not null || !remainingLinks.IsEmpty)
            && error is (UnauthorizedAccessException or NotSupportedException))
        {
            var message = (remainingLinks.IsEmpty, targetFilter) switch
            {
                (false, _) => "The scoped link path is unavailable for this query.",
                (_, not null) => "Scoped target filtering is unavailable for this query.",
                _ => "Scoped interface narrowing is unavailable for this query.",
            };
            throw new McpProtocolException(message, McpErrorCode.InvalidParams);
        }
    }

    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "The registered MCP tools require dynamic code.")]
    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "The registered MCP tools require untrimmed descriptors.")]
    internal async Task<QueryResult> IncludeLinkedAsync(
        string objectType, string? domain, string? filter, string link, CancellationToken cancellationToken)
    {
        var descriptors = graph.ObjectTypes.Where(type => type.Name == objectType && (domain is null || type.DomainName == domain))
            .Take(2).ToArray();
        if (descriptors is not [var source])
        {
            throw new McpProtocolException("Scoped linked inclusion is unavailable for this query.", McpErrorCode.InvalidParams);
        }

        try
        {
            const int linkedLimit = 10;
            var anchor = ScopedOntologyFilter.RequireSourceId(source, filter);
            var result = await knowledge.ReadLinkedInclusionAsync(scope, source, anchor, link, linkedLimit, cancellationToken);
            return new QueryResult(source.Name, result.SourceItems, ResponseMeta.ForGraph(graph))
            {
                Filter = filter,
                TraverseLink = link,
                Include = nameof(ObjectSetInclusion.LinkedObjects),
                LinkedObjects = result.SourceItems.Count == 0 ? null :
                    new LinkedObjectPage(result.Target.DomainName, result.Target.Name, result.Items, result.Truncated),
            };
        }
        catch (Exception error) when (error is UnauthorizedAccessException or NotSupportedException)
        {
            throw new McpProtocolException("Scoped linked inclusion is unavailable for this query.", McpErrorCode.InvalidParams);
        }
    }

    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "The registered MCP tools require dynamic code.")]
    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "The registered MCP tools require untrimmed descriptors.")]
    internal async Task<SemanticQueryResult> SearchAsync(
        string objectType, string? domain, string query, string? filter, string? link,
        string? requiredInterface, string? include, int? topK, CancellationToken cancellationToken)
    {
        var descriptors = graph.ObjectTypes.Where(type => type.Name == objectType && (domain is null || type.DomainName == domain))
            .Take(2).ToArray();
        if (string.IsNullOrWhiteSpace(query) || query.Length > 4096 ||
            descriptors is not [var descriptor] || services is not IKeyedServiceProvider profiles)
        {
            throw new McpProtocolException("Scoped semantic retrieval is unavailable for this query.", McpErrorCode.InvalidParams);
        }

        try
        {
            var predicate = ScopedOntologyFilter.Bind(descriptor, filter);
            var (target, linked) = link is null
                ? (descriptor, null)
                : knowledge.SelectDirectLink(scope, descriptor, predicate, link);
            var subject = new ActionSubject(target.DomainName, target.Name);
            if (profiles.GetKeyedService(typeof(ScopedOntologySearch), subject) is not ScopedOntologySearch search ||
                target.ClrType != search.ObjectType)
            {
                throw new McpProtocolException("Scoped semantic retrieval is unavailable for this query.", McpErrorCode.InvalidParams);
            }

            var input = new ScopedOntologySearchInput(descriptor.Name, query, filter, link, requiredInterface, include, topK,
                link is null ? predicate : null, linked);
            return await search.SearchAsync(graph, knowledge, scope, input, cancellationToken);
        }
        catch (Exception error) when (error is UnauthorizedAccessException or NotSupportedException)
        {
            throw new McpProtocolException("Scoped semantic retrieval is unavailable for this query.", McpErrorCode.InvalidParams);
        }
    }

    [RequiresDynamicCode("Runtime descriptor types are required by the MCP host.")]
    [RequiresUnreferencedCode("Runtime descriptor types are required by the MCP host.")]
    internal async Task<bool> CanSeeAsync(ObjectTypeDescriptor descriptor, string id, CancellationToken cancellationToken)
    {
        try
        {
            var result = await knowledge.ReadByDescriptorAsync(scope, descriptor, null, id, null, null, 2, 0, cancellationToken);
            return result.Items.Count == 1;
        }
        catch (Exception error) when (error is UnauthorizedAccessException or NotSupportedException)
        {
            return false;
        }
    }

    public IAsyncEnumerable<T> StreamAsync<T>(ObjectSetExpression expression, CancellationToken cancellationToken) where T : class =>
        throw new NotSupportedException("Scoped MCP streaming is unavailable.");

    public Task<ScoredObjectSetResult<T>> ExecuteSimilarityAsync<T>(SimilarityExpression expression, CancellationToken cancellationToken) where T : class =>
        throw new NotSupportedException("Scoped MCP requires an approved semantic retrieval profile.");

    public Task EnsureSchemaAsync<T>(CancellationToken cancellationToken) where T : class =>
        throw new NotSupportedException("MCP cannot provision schema.");

    public Task EnsureAllSchemasAsync(CancellationToken cancellationToken) =>
        throw new NotSupportedException("MCP cannot provision schema.");
}
