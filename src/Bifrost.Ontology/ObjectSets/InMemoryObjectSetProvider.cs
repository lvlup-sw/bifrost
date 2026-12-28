using System.Buffers;
using System.Collections.Concurrent;
using System.Linq.Expressions;
using System.Numerics.Tensors;
using System.Runtime.CompilerServices;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Embeddings;
using Bifrost.Ontology.Identity;
using Bifrost.Ontology.Knowledge;

namespace Bifrost.Ontology.ObjectSets;

/// <summary>
/// In-memory implementation of <see cref="IObjectSetProvider"/> and <see cref="IObjectSetWriter"/>
/// for testing and development.
/// Supports seeding items with searchable content, in-memory filtering via compiled predicates,
/// and keyword-based or cosine similarity scoring.
/// </summary>
/// <remarks>
/// <see cref="Seed{T}"/> is not thread-safe. Seed all items before querying,
/// or synchronize access externally if seeding concurrently.
/// The DR-2 relation store (relate/unrelate and traversal reads) IS safe to call
/// concurrently — every access to a per-key relation list is
/// serialized by a single internal gate, so concurrent relate/unrelate stays
/// idempotent and traversal never enumerates a list mid-mutation.
/// When an <see cref="IEmbeddingProvider"/> is supplied, <see cref="ExecuteSimilarityAsync{T}"/>
/// uses real cosine similarity against stored embeddings instead of keyword scoring.
/// </remarks>
public sealed partial class InMemoryObjectSetProvider : IObjectSetProvider, IObjectSetWriter, IKnowledgeSearchProvider, IScopedAssociationReadProvider
{
    // Partitioned by ontology descriptor name (string), NOT by CLR type. A
    // single CLR type may be registered under multiple descriptors (e.g.
    // trading_documents vs. knowledge_documents, both backed by
    // SemanticDocument); each descriptor must own its own partition so
    // queries routed to one do not accidentally see items from another
    // (bug #31 / Bifrost 2.4.1). The default partition key for a
    // Seed<T>(item, content) call with no explicit descriptor name is
    // typeof(T).Name, which matches the default root expression built by
    // ObjectSet<T> when no descriptor name is supplied.
    private readonly ConcurrentDictionary<string, List<object>> _items = new();
    private readonly ConcurrentDictionary<string, List<string>> _searchableContent = new();
    private readonly ConcurrentDictionary<string, List<float[]>> _embeddings = new();

    // Materialized relation rows (DR-2). Keyed by the relation triple's
    // (srcDescriptor, srcId, linkName); the value is the list of target
    // endpoints related to that source under that link. The raw store is
    // insertion-ordered, but the READ path (GetRelations) never exposes that
    // order — it sorts ordinal-by-TargetId so replay is deterministic (INV-7).
    private readonly ConcurrentDictionary<(string SrcDescriptor, string SrcId, string LinkName), List<StoredRelation>> _relations = new();
    private readonly IEmbeddingProvider? _embeddingProvider;
    private readonly InMemoryExpressionEvaluator? _evaluator;

    // Descriptor index by name, populated for graph-aware instances (DR-2).
    // Used to resolve the IdAccessor for eager endpoint validation in
    // RelateAsync and the LinkDescriptor for the self-loop policy. Null for
    // graph-less instances, whose seeded items carry no key accessor.
    private readonly IReadOnlyDictionary<string, ObjectTypeDescriptor>? _descriptorIndex;
    private readonly ObjectIdentityProjector _idProjector = new();
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, int>> _projectedIdCounts = new(StringComparer.Ordinal);

    // Serializes all relation-store access. ConcurrentDictionary guards only the
    // partition map; the per-key List<RelationRow> values are still read, mutated,
    // and enumerated unsynchronized — and AnyRowReferencesAssociation scans across
    // ALL partitions, so a per-key lock would not cover it. A single re-entrant
    // gate makes relate/unrelate idempotent and traversal reads race-free without
    // the partial-fix trap. The lock is held only over in-memory list operations
    // (no awaits), so it never blocks across an async boundary.
    private readonly object _relationsGate = new();

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryObjectSetProvider"/> class.
    /// </summary>
    public InMemoryObjectSetProvider()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryObjectSetProvider"/> class.
    /// Uses an optional embedding provider for cosine similarity scoring.
    /// </summary>
    /// <param name="embeddingProvider">
    /// When provided, <see cref="ExecuteSimilarityAsync{T}"/> will use real cosine similarity
    /// against stored embeddings instead of keyword scoring.
    /// </param>
    public InMemoryObjectSetProvider(IEmbeddingProvider? embeddingProvider)
    {
        _embeddingProvider = embeddingProvider;
    }

    // DR-3: wire the evaluator to this provider's relate-store + id projector
    // so TraverseLink resolves by source instance, not target type.

    /// <summary>
    /// Initializes a new graph-aware instance of the <see cref="InMemoryObjectSetProvider"/> class.
    /// Delegates expression evaluation to <see cref="InMemoryExpressionEvaluator"/>, gaining
    /// TraverseLinkExpression and InterfaceNarrowExpression support.
    /// </summary>
    /// <param name="graph">
    /// The frozen ontology graph used for link traversal and interface narrowing.
    /// </param>
    public InMemoryObjectSetProvider(OntologyGraph graph)
    {
        ArgumentNullException.ThrowIfNull(graph);
        _evaluator = new InMemoryExpressionEvaluator(graph, GetRelations, _idProjector);
        _descriptorIndex = BuildDescriptorIndex(graph);
    }

    // DR-3: wire the evaluator to this provider's relate-store + id projector
    // so TraverseLink resolves by source instance, not target type.

    /// <summary>
    /// Initializes a new graph-aware instance with an optional embedding provider.
    /// </summary>
    /// <param name="graph">
    /// The frozen ontology graph used for link traversal and interface narrowing.
    /// </param>
    /// <param name="embeddingProvider">
    /// When provided, <see cref="ExecuteSimilarityAsync{T}"/> will use real cosine similarity
    /// against stored embeddings instead of keyword scoring.
    /// </param>
    public InMemoryObjectSetProvider(OntologyGraph graph, IEmbeddingProvider? embeddingProvider)
    {
        ArgumentNullException.ThrowIfNull(graph);
        _evaluator = new InMemoryExpressionEvaluator(graph, GetRelations, _idProjector);
        _descriptorIndex = BuildDescriptorIndex(graph);
        _embeddingProvider = embeddingProvider;
    }

    // Name-keyed descriptor index for relate-time validation (DR-2). The
    // evaluator constructed alongside this index already enforces globally
    // unique descriptor names and throws on a collision, so by the time this
    // runs the names are unique and last-write-wins is never reached.
    private static IReadOnlyDictionary<string, ObjectTypeDescriptor> BuildDescriptorIndex(OntologyGraph graph)
    {
        var index = new Dictionary<string, ObjectTypeDescriptor>(StringComparer.Ordinal);
        foreach (var objectType in graph.ObjectTypes)
        {
            index[objectType.Name] = objectType;
        }

        return index;
    }

    // Store embedding (or empty placeholder) to maintain index alignment with _items

    /// <summary>
    /// Seeds an item into the in-memory store with its associated searchable text content.
    /// </summary>
    /// <typeparam name="T">The domain object type.</typeparam>
    /// <param name="item">The item to seed.</param>
    /// <param name="searchableContent">The text content used for keyword-based similarity scoring.</param>
    /// <param name="descriptorName">
    /// Optional ontology descriptor name to partition the seeded item under.
    /// When omitted, defaults to <c>typeof(T).Name</c>, which matches the
    /// default root expression built by <c>ObjectSet&lt;T&gt;</c> with no
    /// explicit descriptor. Supply an explicit name when a single CLR type
    /// is registered under multiple descriptors (bug #31).
    /// </param>
    public void Seed<T>(T item, string searchableContent, string? descriptorName = null) where T : class
    {
        ArgumentNullException.ThrowIfNull(item);
        ArgumentNullException.ThrowIfNull(searchableContent);

        var key = descriptorName ?? typeof(T).Name;
        var projectedId = ProjectTrackedId(key, item);
        _items.GetOrAdd(key, _ => new List<object>()).Add(item);
        _searchableContent.GetOrAdd(key, _ => new List<string>()).Add(searchableContent);

        var embedding = item is ISearchable searchable ? searchable.Embedding : [];
        _embeddings.GetOrAdd(key, _ => new List<float[]>()).Add(embedding);
        TrackProjectedId(key, projectedId);
    }

    // Both default overloads delegate into the explicit-name variants with
    // typeof(T).Name as the partition key. This keeps the two write paths in
    // sync (a single source of truth for partition layout, embedding alignment,
    // and searchable content extraction) and matches the dispatch convention
    // used on the read side: ObjectSet<T> built without an explicit descriptor
    // name produces a RootExpression whose RootObjectTypeName is typeof(T).Name.

    /// <inheritdoc />
    public Task StoreAsync<T>(T item, CancellationToken cancellationToken = default) where T : class
        => StoreAsync(typeof(T).Name, item, cancellationToken);

    /// <inheritdoc />
    public Task StoreBatchAsync<T>(IReadOnlyList<T> items, CancellationToken cancellationToken = default) where T : class
        => StoreBatchAsync(typeof(T).Name, items, cancellationToken);

    // Store embedding (or empty placeholder) to maintain index alignment with _items

    /// <inheritdoc />
    public Task StoreAsync<T>(string descriptorName, T item, CancellationToken cancellationToken = default) where T : class
    {
        ArgumentNullException.ThrowIfNull(descriptorName);
        ArgumentNullException.ThrowIfNull(item);

        var searchableText = item.ToString() ?? string.Empty;
        var projectedId = ProjectTrackedId(descriptorName, item);

        _items.GetOrAdd(descriptorName, _ => new List<object>()).Add(item);
        _searchableContent.GetOrAdd(descriptorName, _ => new List<string>()).Add(searchableText);

        var embedding = item is ISearchable searchable ? searchable.Embedding : [];
        _embeddings.GetOrAdd(descriptorName, _ => new List<float[]>()).Add(embedding);
        TrackProjectedId(descriptorName, projectedId);

        return Task.CompletedTask;
    }

    // Runs before any list changes, so an accessor that throws leaves nothing stored.

    /// <summary>
    /// Projects the id that a relation can name. An object whose type declares no key, or whose key is null, can be
    /// stored and queried but is no endpoint of a relation, so it has no id here.
    /// </summary>
    private string? ProjectTrackedId(string descriptorName, object item) =>
        _descriptorIndex is not null
            && _descriptorIndex.TryGetValue(descriptorName, out var descriptor)
            && descriptor.IdAccessor?.Invoke(item) is not null
                ? _idProjector.ProjectId(descriptor, item)
                : null;

    private void TrackProjectedId(string descriptorName, string? id)
    {
        if (id is null)
        {
            return;
        }

        var partition = _projectedIdCounts.GetOrAdd(
            descriptorName,
            static _ => new ConcurrentDictionary<string, int>(StringComparer.Ordinal));
        partition.AddOrUpdate(id, 1, static (_, current) => current + 1);
    }

    /// <inheritdoc />
    public async Task StoreBatchAsync<T>(string descriptorName, IReadOnlyList<T> items, CancellationToken cancellationToken = default) where T : class
    {
        ArgumentNullException.ThrowIfNull(descriptorName);
        ArgumentNullException.ThrowIfNull(items);

        foreach (var item in items)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await StoreAsync(descriptorName, item, cancellationToken);
        }
    }

    // Plain (unattributed) DR-2 relate: no association object backs the row.

    /// <inheritdoc />
    public Task RelateAsync(RelateRequest relation, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(relation);
        var (srcDescriptor, srcId, linkName, tgtDescriptor, tgtId) =
            (relation.SourceDescriptor, relation.SourceId, relation.LinkName, relation.TargetDescriptor, relation.TargetId);
        cancellationToken.ThrowIfCancellationRequested();

        WriteRelationRow(srcDescriptor, srcId, linkName, tgtDescriptor, tgtId, associationObjectId: null, associationDescriptor: null);
        return Task.CompletedTask;
    }

    // Guard a null batch item BEFORE the try: dereferencing request.* in the
    // RelateAsync call would NRE, and the catch below also reads request.* for
    // batch-context enrichment — a null here would re-throw inside the catch
    // and mask the position. Fail eagerly with a clear, indexed argument error
    // (matches the method's ArgumentNullException.ThrowIfNull validation style).
    //
    // KEEP the typed eager-validation contract (DR-8 parity:
    // RelationEndpointNotFoundException / SelfLoopNotAllowedException) — do
    // NOT swap to Result<T>. But a bare rethrow gives the caller no clue
    // WHICH request in the batch failed. Attach the failing position and the
    // offending endpoint identifiers to the exception's Data bag, then
    // rethrow preserving the original typed exception and its stack.

    /// <inheritdoc />
    /// <remarks>
    /// DR-13/R6: the in-memory provider fulfils the batch reservation with a naive
    /// per-request loop over the single-pair <see cref="RelateAsync(RelateRequest, CancellationToken)"/>,
    /// so each request keeps the identical eager-validation, self-loop, and
    /// idempotency contract. The set-based fast path is an Npgsql concern (#115);
    /// in memory there is no round-trip to amortize.
    /// </remarks>
    public async Task RelateBatchAsync(IReadOnlyList<RelateRequest> requests, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(requests);

        for (var i = 0; i < requests.Count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var request = requests[i];

            if (request is null)
            {
                throw new ArgumentException(
                    $"Batch relate request at index {i} is null.", nameof(requests));
            }

            try
            {
                await RelateAsync(request, cancellationToken);
            }
            catch (Exception ex)
            {
                ex.Data["BatchItemIndex"] = i;
                ex.Data["BatchItemSourceDescriptor"] = request.SourceDescriptor;
                ex.Data["BatchItemSourceId"] = request.SourceId;
                ex.Data["BatchItemLinkName"] = request.LinkName;
                ex.Data["BatchItemTargetDescriptor"] = request.TargetDescriptor;
                ex.Data["BatchItemTargetId"] = request.TargetId;
                throw;
            }
        }
    }

    // EAGER endpoint validation runs BEFORE the association object is stored,
    // so a failed attributed relate leaves neither a dangling association nor
    // a dangling row (mirrors the plain RelateAsync posture / DR-8).
    //
    // Project the association's id via the DR-1 projector. When the provider
    // is graph-aware and the association descriptor is known, project through
    // its IdAccessor; this is the same single id-resolution path DR-1 defines
    // (no per-call reflection on the instance type, INV-8).

    /// <inheritdoc />
    /// <remarks>
    /// Attributed writes retain the edge descriptor as well as its id so scoped
    /// traversal can resolve the exact association partition. The relation and
    /// its association object are published under the same gate.
    /// </remarks>
    public async Task RelateAsync<TRel>(RelateRequest relation, string associationDescriptor, TRel association, CancellationToken cancellationToken = default)
        where TRel : class
    {
        ArgumentNullException.ThrowIfNull(relation);
        var (srcDescriptor, srcId, linkName, tgtDescriptor, tgtId) =
            (relation.SourceDescriptor, relation.SourceId, relation.LinkName, relation.TargetDescriptor, relation.TargetId);
        ArgumentNullException.ThrowIfNull(associationDescriptor);
        ArgumentNullException.ThrowIfNull(association);
        cancellationToken.ThrowIfCancellationRequested();

        ValidateEndpointExists(srcDescriptor, srcId);
        ValidateEndpointExists(tgtDescriptor, tgtId);

        var associationObjectId = ProjectAssociationId(associationDescriptor, association);

        Task store = Task.CompletedTask;
        lock (_relationsGate)
        {
            if (WriteRelationRow(srcDescriptor, srcId, linkName, tgtDescriptor, tgtId, associationObjectId, associationDescriptor))
            {
                store = StoreAsync(associationDescriptor, association, cancellationToken);
            }
        }

        await store;
    }

    /// <summary>
    /// Shared relate-row write path for both the plain and attributed
    /// <c>RelateAsync</c> overloads. Performs eager endpoint validation, the
    /// self-loop policy check, and idempotent row insertion. The duplicate key
    /// is (TargetDescriptor, TargetId, AssociationDescriptor, AssociationObjectId): a plain relate
    /// (null association id) collapses to one row per endpoint pair, while an
    /// attributed relate coexists with a plain row for the same endpoints when it
    /// carries a distinct association object (it never replaces the plain row).
    /// </summary>
    /// <returns>
    /// <c>true</c> when a NEW row was inserted; <c>false</c> when an identical row
    /// already existed (the call was idempotent). The attributed overload uses
    /// this to store the association object only on a genuinely new row (FIX-C).
    /// </returns>
    private bool WriteRelationRow(
        string srcDescriptor,
        string srcId,
        string linkName,
        string tgtDescriptor,
        string tgtId,
        string? associationObjectId,
        string? associationDescriptor)
    {
        ValidateEndpointExists(srcDescriptor, srcId);
        ValidateEndpointExists(tgtDescriptor, tgtId);

        if (string.Equals(srcDescriptor, tgtDescriptor, StringComparison.Ordinal)
            && string.Equals(srcId, tgtId, StringComparison.Ordinal)
            && !SelfLoopAllowed(srcDescriptor, linkName))
        {
            throw new SelfLoopNotAllowedException(srcDescriptor, srcId, linkName);
        }

        lock (_relationsGate)
        {
            var rows = _relations.GetOrAdd((srcDescriptor, srcId, linkName), _ => new List<StoredRelation>());

            var alreadyRelated = rows.Any(r =>
                r.Row.TargetDescriptor == tgtDescriptor
                && r.Row.TargetId == tgtId
                && r.Row.AssociationObjectId == associationObjectId
                && r.AssociationDescriptor == associationDescriptor);
            if (alreadyRelated)
            {
                return false;
            }

            rows.Add(new StoredRelation(new RelationRow(tgtDescriptor, tgtId, associationObjectId), associationDescriptor));
            return true;
        }
    }

    // Graph-less legacy mode: no descriptors, so fall back to the
    // instance's own ToString() as the stable id (mirrors the seed-time
    // posture for graph-less providers). DR-1 projection is unavailable.

    /// <summary>
    /// Projects an association instance to its id through the DR-1
    /// <see cref="ObjectIdentityProjector"/> using the named descriptor's
    /// <see cref="ObjectTypeDescriptor.IdAccessor"/>. Throws when the provider
    /// is graph-aware but the descriptor is unknown — an attributed relate
    /// against an undeclared association descriptor is a caller error, not a
    /// silent no-op.
    /// </summary>
    private string ProjectAssociationId(string associationDescriptor, object association)
    {
        if (_descriptorIndex is null)
        {
            return association.ToString() ?? string.Empty;
        }

        if (!_descriptorIndex.TryGetValue(associationDescriptor, out var descriptor))
        {
            throw new RelationEndpointNotFoundException(associationDescriptor, "<association>");
        }

        return _idProjector.ProjectId(descriptor, association);
    }

    // Symmetric with the plain RelateAsync write key
    // (TargetDescriptor, TargetId, AssociationObjectId == null): remove
    // ONLY the plain row. An attributed row (non-null AssociationObjectId)
    // for the same endpoint pair survives — it is removed via the
    // attributed UnrelateAsync overload, which also cleans up the object.

    /// <inheritdoc />
    public Task UnrelateAsync(RelateRequest relation, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(relation);
        var (srcDescriptor, srcId, linkName, tgtDescriptor, tgtId) =
            (relation.SourceDescriptor, relation.SourceId, relation.LinkName, relation.TargetDescriptor, relation.TargetId);
        cancellationToken.ThrowIfCancellationRequested();

        lock (_relationsGate)
        {
            if (_relations.TryGetValue((srcDescriptor, srcId, linkName), out var rows))
            {
                rows.RemoveAll(r =>
                    r.Row.TargetDescriptor == tgtDescriptor
                    && r.Row.TargetId == tgtId
                    && r.Row.AssociationObjectId is null);
            }
        }

        return Task.CompletedTask;
    }

    // Symmetric with the attributed RelateAsync<TRel> write key: remove the
    // single row whose AssociationObjectId equals associationId. The plain
    // row and any sibling attributed rows (different association ids) for
    // the same endpoint pair are left intact.
    //
    // Conditional cleanup (FIX-D): only delete the stored association object
    // when this call ACTUALLY removed its row AND no remaining row anywhere
    // still references that association id. The removal + cross-partition
    // reference scan + delete run under one gate so a concurrent relate/unrelate
    // cannot slip a referencing row in between the scan and the delete. An
    // unrelate naming a wrong (src, link, tgt) tuple removes nothing, so
    // deleting the object would dangle the surviving correct row; likewise, if
    // another row still points at the same association object, it must survive.

    /// <inheritdoc />
    public Task UnrelateAsync(RelateRequest relation, RelationAssociation association, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(relation);
        var (srcDescriptor, srcId, linkName, tgtDescriptor, tgtId) =
            (relation.SourceDescriptor, relation.SourceId, relation.LinkName, relation.TargetDescriptor, relation.TargetId);
        ArgumentNullException.ThrowIfNull(association);
        var (associationDescriptor, associationId) = (association.Descriptor, association.Id);
        cancellationToken.ThrowIfCancellationRequested();

        lock (_relationsGate)
        {
            var removed = 0;
            if (_relations.TryGetValue((srcDescriptor, srcId, linkName), out var rows))
            {
                removed = rows.RemoveAll(r =>
                    r.Row.TargetDescriptor == tgtDescriptor
                    && r.Row.TargetId == tgtId
                    && r.Row.AssociationObjectId == associationId
                    && r.AssociationDescriptor == associationDescriptor);
            }

            if (removed > 0 && !AnyRowReferencesAssociation(associationDescriptor, associationId))
            {
                RemoveStoredInstance(associationDescriptor, associationId);
            }
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// Reports whether any relation row still references the association under
    /// the exact descriptor and id before attributed unrelate removes the object.
    /// </summary>
    private bool AnyRowReferencesAssociation(string associationDescriptor, string associationId)
    {
        lock (_relationsGate)
        {
            foreach (var partition in _relations.Values)
            {
                foreach (var row in partition)
                {
                    if (row.AssociationDescriptor == associationDescriptor
                        && string.Equals(row.Row.AssociationObjectId, associationId, StringComparison.Ordinal))
                    {
                        return true;
                    }
                }
            }

            return false;
        }
    }

    // Keep the parallel lists aligned with _items (same partition key,
    // same index → searchable content / embedding for that instance).

    /// <summary>
    /// Removes the stored instance under <paramref name="descriptorName"/> whose
    /// projected id (DR-1, reflection-free) equals <paramref name="id"/>, keeping
    /// the parallel searchable-content and embedding lists index-aligned. A no-op
    /// when the partition or matching instance is absent, or when the provider is
    /// graph-less (no descriptor to project against).
    /// </summary>
    private void RemoveStoredInstance(string descriptorName, string id)
    {
        if (_descriptorIndex is null
            || !_descriptorIndex.TryGetValue(descriptorName, out var descriptor)
            || !_items.TryGetValue(descriptorName, out var items))
        {
            return;
        }

        for (var i = 0; i < items.Count; i++)
        {
            if (!string.Equals(_idProjector.ProjectId(descriptor, items[i]), id, StringComparison.Ordinal))
            {
                continue;
            }

            items.RemoveAt(i);

            if (_searchableContent.TryGetValue(descriptorName, out var content) && i < content.Count)
            {
                content.RemoveAt(i);
            }

            if (_embeddings.TryGetValue(descriptorName, out var embeddings) && i < embeddings.Count)
            {
                embeddings.RemoveAt(i);
            }

            if (_projectedIdCounts.TryGetValue(descriptorName, out var idCounts))
            {
                var remaining = idCounts.AddOrUpdate(id, 0, static (_, current) => Math.Max(0, current - 1));
                if (remaining == 0)
                {
                    idCounts.TryRemove(new KeyValuePair<string, int>(id, 0));
                }
            }

            return;
        }
    }

    // Sort to a fresh list under the gate so the snapshot is taken without a
    // concurrent relate/unrelate mutating the backing list mid-enumeration.

    /// <summary>
    /// Reads the materialized relation rows for a given relation triple in a
    /// deterministic, ordinal-by-<see cref="RelationRow.TargetId"/> order.
    /// </summary>
    /// <remarks>
    /// INV-7: the returned list is a freshly-sorted snapshot — it never exposes
    /// the relate-store's insertion order or raw
    /// <see cref="System.Collections.Concurrent.ConcurrentDictionary{TKey,TValue}"/>
    /// enumeration order. DR-3 traversal consumes this accessor from the same
    /// assembly.
    /// </remarks>
    /// <param name="srcDescriptor">Descriptor name of the source endpoint.</param>
    /// <param name="srcId">Projected id of the source instance.</param>
    /// <param name="linkName">Name of the link.</param>
    /// <returns>Relation rows ordered by <see cref="RelationRow.TargetId"/>.</returns>
    internal IReadOnlyList<RelationRow> GetRelations(string srcDescriptor, string srcId, string linkName)
    {
        lock (_relationsGate)
        {
            if (!_relations.TryGetValue((srcDescriptor, srcId, linkName), out var rows) || rows.Count == 0)
            {
                return [];
            }

            if (rows.Count == 1)
            {
                return [rows[0].Row];
            }

            var count = rows.Count;
            var rented = ArrayPool<(RelationRow Row, int Order)>.Shared.Rent(count);
            var uniqueCount = 0;
            try
            {
                if (count <= 8)
                {
#if NET11_0_OR_GREATER
                candidateLoop:
                    for (var i = 0; i < count; i++)
                    {
                        var candidate = rows[i].Row;
                        for (var j = 0; j < uniqueCount; j++)
                        {
                            if (rented[j].Row.Equals(candidate))
                            {
                                continue candidateLoop;
                            }
                        }

                        rented[uniqueCount] = (candidate, uniqueCount);
                        uniqueCount++;
                    }
#else
                    for (var i = 0; i < count; i++)
                    {
                        var candidate = rows[i].Row;
                        var duplicate = false;
                        for (var j = 0; j < uniqueCount; j++)
                        {
                            if (rented[j].Row.Equals(candidate))
                            {
                                duplicate = true;
                                break;
                            }
                        }

                        if (!duplicate)
                        {
                            rented[uniqueCount] = (candidate, uniqueCount);
                            uniqueCount++;
                        }
                    }
#endif
                }
                else
                {
                    var seen = new HashSet<RelationRow>(count);
                    for (var i = 0; i < count; i++)
                    {
                        var candidate = rows[i].Row;
                        if (seen.Add(candidate))
                        {
                            rented[uniqueCount] = (candidate, uniqueCount);
                            uniqueCount++;
                        }
                    }
                }

                var span = rented.AsSpan(0, uniqueCount);
                span.Sort(default(OrderedRelationRowComparer));

                var result = new RelationRow[uniqueCount];
                for (var i = 0; i < uniqueCount; i++)
                {
                    result[i] = span[i].Row;
                }

                return result;
            }
            finally
            {
                if (uniqueCount > 0)
                {
                    rented.AsSpan(0, uniqueCount).Clear();
                }

                ArrayPool<(RelationRow Row, int Order)>.Shared.Return(rented);
            }
        }
    }

    private readonly struct OrderedRelationRowComparer : IComparer<(RelationRow Row, int Order)>
    {
        public int Compare((RelationRow Row, int Order) x, (RelationRow Row, int Order) y)
        {
            var cmp = string.CompareOrdinal(x.Row.TargetId, y.Row.TargetId);
            return cmp != 0 ? cmp : x.Order.CompareTo(y.Order);
        }
    }

    // A graph-less provider carries no descriptors (and thus no IdAccessor),
    // so there is nothing to project against; eager validation is a no-op
    // for that legacy seeding mode.

    /// <summary>
    /// Eager endpoint check (DR-8): throws <see cref="RelationEndpointNotFoundException"/>
    /// unless some instance stored under <paramref name="descriptorName"/> projects
    /// (via the descriptor's reflection-free <see cref="ObjectTypeDescriptor.IdAccessor"/>)
    /// to <paramref name="id"/>.
    /// </summary>
    private void ValidateEndpointExists(string descriptorName, string id)
    {
        if (_descriptorIndex is null)
        {
            return;
        }

        if (!_descriptorIndex.TryGetValue(descriptorName, out var descriptor))
        {
            throw new RelationEndpointNotFoundException(descriptorName, id);
        }

        if (descriptor.IdAccessor is null && _items.TryGetValue(descriptorName, out var stored) && stored.Count > 0)
        {
            _ = _idProjector.ProjectId(descriptor, stored[0]);
        }

        if (_projectedIdCounts.TryGetValue(descriptorName, out var idCounts)
            && idCounts.TryGetValue(id, out var count)
            && count > 0)
        {
            return;
        }

        throw new RelationEndpointNotFoundException(descriptorName, id);
    }

    /// <summary>
    /// Resolves whether the named link on <paramref name="srcDescriptor"/>
    /// permits self-loops (DR-8). Defaults to <c>false</c> — the safe posture —
    /// when no descriptor index is present (graph-less mode) or the link is not
    /// declared on the source descriptor.
    /// </summary>
    private bool SelfLoopAllowed(string srcDescriptor, string linkName)
    {
        if (_descriptorIndex is null
            || !_descriptorIndex.TryGetValue(srcDescriptor, out var descriptor))
        {
            return false;
        }

        var link = descriptor.Links.FirstOrDefault(l => l.Name == linkName);
        return link?.AllowsSelfLoop ?? false;
    }

    /// <inheritdoc />
    public Task<ObjectSetResult<T>> ExecuteAsync<T>(ObjectSetExpression expression, CancellationToken cancellationToken = default)
        where T : class
    {
        ArgumentNullException.ThrowIfNull(expression);

        var items = _evaluator is not null
            ? _evaluator.EvaluateList<T>(expression, GetSeededItems)
            : ApplyExpressionLegacy(GetSeededItems<T>(expression.RootObjectTypeName), expression);

        var result = new ObjectSetResult<T>(items, items.Count, ObjectSetInclusion.Properties);
        return Task.FromResult(result);
    }

    /// <inheritdoc />
    public async IAsyncEnumerable<T> StreamAsync<T>(
        ObjectSetExpression expression,
        [EnumeratorCancellation] CancellationToken cancellationToken = default) where T : class
    {
        ArgumentNullException.ThrowIfNull(expression);

        var items = _evaluator is not null
            ? _evaluator.EvaluateList<T>(expression, GetSeededItems)
            : ApplyExpressionLegacy(GetSeededItems<T>(expression.RootObjectTypeName), expression);

        foreach (var item in items)
        {
            cancellationToken.ThrowIfCancellationRequested();
            yield return item;
        }

        await Task.CompletedTask;
    }

    /// <inheritdoc />
    public async Task<ScoredObjectSetResult<T>> ExecuteSimilarityAsync<T>(
        SimilarityExpression expression,
        CancellationToken cancellationToken = default) where T : class
        => await ExecuteSimilarityCoreAsync<T>(expression, requireVectors: false, cancellationToken);

    Task<ObjectSetResult<T>> IKnowledgeSearchProvider.ReadScopedAsync<T>(PageExpression expression, CancellationToken cancellationToken)
    {
        RequireKnowledgeGraph();
        return ExecuteAsync<T>(expression, cancellationToken);
    }

    Task<ScoredObjectSetResult<T>> IKnowledgeSearchProvider.SearchVectorAsync<T>(
        SimilarityExpression expression, CancellationToken cancellationToken)
    {
        RequireKnowledgeGraph();
        return ExecuteSimilarityCoreAsync<T>(expression, requireVectors: true, cancellationToken);
    }

    async Task<ScoredObjectSetResult<T>> IKnowledgeSearchProvider.SearchLexicalAsync<T>(
        ObjectSetExpression source, Expression<Func<T, string>> field, string query, int topK, CancellationToken cancellationToken)
    {
        RequireKnowledgeGraph();
        var terms = KnowledgeLexicalTerms.Read(query).ToHashSet(StringComparer.OrdinalIgnoreCase);
        if (terms.Count == 0)
        {
            return new([], 0, ObjectSetInclusion.Properties, []);
        }

        var descriptor = _descriptorIndex![source.ScopedSelectionDescriptor];
        var read = await ExecuteAsync<T>(source, cancellationToken);
        var selectText = field.Compile(preferInterpretation: true);
        var hits = read.Items
            .Select(item => (Item: item, Score: (double)KnowledgeLexicalTerms.Read(selectText(item)).Count(terms.Contains)))
            .Where(hit => hit.Score > 0)
            .OrderByDescending(hit => hit.Score)
            .ThenBy(hit => _idProjector.ProjectId(descriptor, hit.Item), StringComparer.Ordinal)
            .Take(topK)
            .ToArray();
        return new([.. hits.Select(hit => hit.Item)], hits.Length, read.Inclusion, [.. hits.Select(hit => hit.Score)]);
    }

    private void RequireKnowledgeGraph()
    {
        if (_evaluator is null)
        {
            throw new InvalidOperationException("Scoped Knowledge requires a graph-backed object-set provider.");
        }
    }

    // Partition lookups route through the expression's declared descriptor
    // name so queries honor the same dispatch as ExecuteAsync / StreamAsync
    // (bug #31). The walk-to-root helper on ObjectSetExpression surfaces
    // the name from the root even when wrapped by filters, includes, etc.
    // Apply Source expression (filters, includes, etc.)
    // When an embedding provider is available and non-placeholder embeddings exist, use cosine similarity
    // Fall back to keyword scoring for the legacy similarity API.
    private async Task<ScoredObjectSetResult<T>> ExecuteSimilarityCoreAsync<T>(
        SimilarityExpression expression, bool requireVectors, CancellationToken cancellationToken)
        where T : class
    {
        ArgumentNullException.ThrowIfNull(expression);
        if (requireVectors && _embeddingProvider is null)
        {
            throw new InvalidOperationException("Knowledge vector search requires an embedding provider.");
        }

        var partitionKey = requireVectors ? expression.Source.ScopedSelectionDescriptor : expression.RootObjectTypeName;
        var items = GetSeededItems<T>(partitionKey);

        if (items.Count == 0)
        {
            return new ScoredObjectSetResult<T>(
                Array.Empty<T>(), 0, ObjectSetInclusion.Properties, Array.Empty<double>());
        }

        items = _evaluator is not null
            ? _evaluator.EvaluateList<T>(expression.Source, GetSeededItems)
            : ApplyExpressionLegacy(items, expression.Source);

        if (_embeddingProvider is not null
            && _embeddings.TryGetValue(partitionKey, out var storedEmbeddings)
            && storedEmbeddings.Any(static e => e.Length > 0))
        {
            return await ExecuteCosineSimilarityAsync(items, storedEmbeddings, partitionKey, expression, requireVectors, cancellationToken);
        }

        if (requireVectors)
        {
            return new([], 0, ObjectSetInclusion.Properties, []);
        }

        return ExecuteKeywordSimilarity(items, partitionKey, expression);
    }

    // Honor QueryVector if provided, otherwise embed QueryText
    // Build identity-based index map to avoid O(n^2) IndexOf lookups and duplicate-item misalignment
    private async Task<ScoredObjectSetResult<T>> ExecuteCosineSimilarityAsync<T>(
        List<T> items,
        List<float[]> storedEmbeddings,
        string partitionKey,
        SimilarityExpression expression,
        bool requireVectors,
        CancellationToken cancellationToken) where T : class
    {
        var queryEmbedding = expression.QueryVector
            ?? await _embeddingProvider!.EmbedAsync(expression.QueryText, cancellationToken);
        if (requireVectors && (queryEmbedding.Length != _embeddingProvider!.Dimensions || !queryEmbedding.All(float.IsFinite)))
        {
            throw new InvalidOperationException("The query embedding does not match the provider's vector format.");
        }

        var allItems = GetSeededItems<T>(partitionKey);
        var indexMap = BuildIdentityIndexMap(allItems);

        var ranked = items
            .Select(item =>
            {
                var embedding = indexMap.TryGetValue(item, out var idx) && idx < storedEmbeddings.Count
                    ? storedEmbeddings[idx]
                    : [];
                return (Item: item, Embedding: embedding);
            })
            .Where(pair => !requireVectors || (pair.Embedding.Length == queryEmbedding.Length && pair.Embedding.All(float.IsFinite)))
            .Select(pair => (pair.Item, Score: CosineSimilarity(queryEmbedding, pair.Embedding)))
            .Where(pair => pair.Score >= expression.MinRelevance)
            .OrderByDescending(pair => pair.Score);

        if (requireVectors && _descriptorIndex!.TryGetValue(partitionKey, out var descriptor)
            && descriptor.KeyProperty?.PropertyType == typeof(string))
        {
            ranked = ranked.ThenBy(pair => _idProjector.ProjectId(descriptor, pair.Item), StringComparer.Ordinal);
        }

        var scored = ranked.ToList();

        var totalCount = scored.Count;

        var limited = scored
            .Take(expression.TopK)
            .ToList();

        var resultItems = limited.Select(p => p.Item).ToList();
        var resultScores = limited.Select(p => p.Score).ToList();

        return new ScoredObjectSetResult<T>(
            resultItems, totalCount, ObjectSetInclusion.Properties, resultScores);
    }

    // Build identity-based index map to avoid O(n^2) IndexOf lookups and duplicate-item misalignment
    private ScoredObjectSetResult<T> ExecuteKeywordSimilarity<T>(
        List<T> items,
        string partitionKey,
        SimilarityExpression expression) where T : class
    {
        var queryTerms = string.IsNullOrWhiteSpace(expression.QueryText)
            ? Array.Empty<string>()
            : expression.QueryText.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        var allItems = GetSeededItems<T>(partitionKey);
        var allContent = GetSearchableContent(partitionKey);
        var indexMap = BuildIdentityIndexMap(allItems);

        var scored = new List<(T Item, double Score)>(items.Count);
        for (var i = 0; i < items.Count; i++)
        {
            var item = items[i];
            var content = indexMap.TryGetValue(item, out var idx) && idx < allContent.Count
                ? allContent[idx]
                : string.Empty;
            var score = CalculateKeywordScore(queryTerms, content);
            if (score >= expression.MinRelevance)
            {
                scored.Add((item, score));
            }
        }

        var ordered = scored.OrderByDescending(static pair => pair.Score).ToList();
        var totalCount = ordered.Count;
        var takeCount = Math.Min(expression.TopK, totalCount);
        var resultItems = new List<T>(takeCount);
        var resultScores = new List<double>(takeCount);
        for (var i = 0; i < takeCount; i++)
        {
            resultItems.Add(ordered[i].Item);
            resultScores.Add(ordered[i].Score);
        }

        return new ScoredObjectSetResult<T>(
            resultItems, totalCount, ObjectSetInclusion.Properties, resultScores);
    }

    /// <summary>
    /// Builds an identity-based (ReferenceEquals) map from item to its index in the list.
    /// First occurrence wins, avoiding issues with duplicate-valued items.
    /// </summary>
    private static Dictionary<T, int> BuildIdentityIndexMap<T>(List<T> items) where T : class
    {
        var map = new Dictionary<T, int>(ReferenceEqualityComparer.Instance);
        for (var i = 0; i < items.Count; i++)
        {
            map.TryAdd(items[i], i);
        }

        return map;
    }

    /// <summary>
    /// Item resolver delegate for <see cref="InMemoryExpressionEvaluator"/>.
    /// Returns raw (untyped) items from the internal partition by descriptor name.
    /// </summary>
    private IReadOnlyList<object> GetSeededItems(string descriptorName)
    {
        return _items.TryGetValue(descriptorName, out var items) ? items : [];
    }

    private List<T> GetSeededItems<T>(string partitionKey) where T : class
    {
        if (!_items.TryGetValue(partitionKey, out var items))
        {
            return new List<T>();
        }

        return items.Cast<T>().ToList();
    }

    private List<string> GetSearchableContent(string partitionKey)
    {
        if (!_searchableContent.TryGetValue(partitionKey, out var content))
        {
            return new List<string>();
        }

        return content;
    }

    // Recursively apply the source expression first
    //
    // RootExpression or other — return all items (base case)
    private static List<T> ApplyExpressionLegacy<T>(List<T> items, ObjectSetExpression expression) where T : class
    {
        if (expression is FilterExpression filter)
        {
            var filtered = ApplyExpressionLegacy(items, filter.Source);

            if (InMemoryExpressionEvaluator.TryExtractDirectObjectPredicate(filter.Predicate, out var directObj))
            {
                var matchedDirect = new List<T>(filtered.Count);
                for (var i = 0; i < filtered.Count; i++)
                {
                    if (directObj!(filtered[i]))
                    {
                        matchedDirect.Add(filtered[i]);
                    }
                }

                return matchedDirect;
            }

            var entry = InMemoryExpressionEvaluator.GetOrCompilePredicate(filter.Predicate);
            if (entry.CompiledDelegate is not Func<T, bool> func)
            {
                throw new InvalidOperationException(
                    $"Filter predicate type '{entry.CompiledDelegate.GetType()}' is not compatible with Func<{typeof(T).Name}, bool>.");
            }

            var matched = new List<T>(filtered.Count);
            for (var i = 0; i < filtered.Count; i++)
            {
                if (func(filtered[i]))
                {
                    matched.Add(filtered[i]);
                }
            }

            return matched;
        }

        if (expression is IncludeExpression include)
        {
            return ApplyExpressionLegacy(items, include.Source);
        }

        if (expression is PageExpression page)
        {
            var source = ApplyExpressionLegacy(items, page.Source);
            if (page.Offset >= source.Count || page.Limit <= 0)
            {
                return [];
            }

            var count = Math.Min(page.Limit, source.Count - page.Offset);
            return page.Offset == 0 && count == source.Count ? source : source.GetRange(page.Offset, count);
        }

        if (expression is RawFilterExpression)
        {
            throw new NotSupportedException(
                "RawFilterExpression evaluation is not supported by InMemoryObjectSetProvider. " +
                "Use ObjectSet<T>.Where() with typed predicates instead of raw filter strings.");
        }

        return items;
    }

    private static double CalculateKeywordScore(string[] queryTerms, string content)
    {
        if (queryTerms.Length == 0 || string.IsNullOrWhiteSpace(content))
        {
            return 0.0;
        }

        var matchCount = 0;
        for (var i = 0; i < queryTerms.Length; i++)
        {
            if (content.Contains(queryTerms[i], StringComparison.OrdinalIgnoreCase))
            {
                matchCount++;
            }
        }

        return (double)matchCount / queryTerms.Length;
    }

    /// <inheritdoc />
    /// <remarks>
    /// G-7 / CL-7 (#132): the in-memory provider carries NO physical schema —
    /// partitions are materialized lazily on first <see cref="Seed{T}"/> / store, by
    /// descriptor name — so there is nothing to create ahead of time and the safe
    /// per-type bootstrap is a no-op. Implemented for cross-provider PARITY so a host
    /// can call the SAME entry point against either backend at startup. INV-8: had
    /// there been a schema to create, descriptors would be keyed by resolved name,
    /// never <c>typeof</c>.
    /// </remarks>
    public Task EnsureSchemaAsync<T>(CancellationToken cancellationToken = default) where T : class
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    /// <remarks>
    /// G-7 / CL-7 (#132): no physical schema to provision (see
    /// <see cref="EnsureSchemaAsync{T}(CancellationToken)"/>), so the graph-wide
    /// bootstrap is a no-op here. Present for parity with the Npgsql provider so the
    /// SAME startup call works against either backend.
    /// </remarks>
    public Task EnsureAllSchemasAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.CompletedTask;
    }

    internal static double CosineSimilarity(ReadOnlySpan<float> a, ReadOnlySpan<float> b)
    {
        if (a.Length == 0 || b.Length == 0 || a.Length != b.Length)
        {
            return 0.0;
        }

        var similarity = TensorPrimitives.CosineSimilarity(a, b);
        if (float.IsFinite(similarity))
        {
            return Math.Clamp((double)similarity, -1.0, 1.0);
        }

        return CosineSimilarityDouble(a, b);
    }

    private static double CosineSimilarityDouble(ReadOnlySpan<float> a, ReadOnlySpan<float> b)
    {
        double dot = 0, normA = 0, normB = 0;
        for (var i = 0; i < a.Length; i++)
        {
            double x = a[i];
            double y = b[i];
            dot += x * y;
            normA += x * x;
            normB += y * y;
        }

        if (normA == 0 || normB == 0 || !double.IsFinite(dot) || !double.IsFinite(normA) || !double.IsFinite(normB))
        {
            return 0.0;
        }

        return Math.Clamp(dot / (Math.Sqrt(normA) * Math.Sqrt(normB)), -1.0, 1.0);
    }
}
