using Microsoft.Extensions.Logging.Abstractions;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Events;
using Bifrost.Ontology.MCP.Internal;
using Bifrost.Ontology.ObjectSets;
using Bifrost.Ontology.Retrieval;

namespace Bifrost.Ontology.MCP.Tests;

/// <summary>
/// Regression and caching tests for Plane 4 MCP schema caches, tool discovery caches,
/// and polyglot (INV-8) compiled property/dictionary accessors.
/// </summary>
public sealed class Plane4CachingAndPolyglotTests
{
    [Test]
    public async Task OntologyToolDiscovery_Discover_CachesDescriptorsPerGraphInstance()
    {
        var graphA = new OntologyGraphBuilder().AddDomain<SampleDomainA>().Build();
        var graphB = new OntologyGraphBuilder().AddDomain<SampleDomainB>().Build();

        var firstA = new OntologyToolDiscovery(graphA).Discover();
        var secondA = new OntologyToolDiscovery(graphA).Discover();
        var firstB = new OntologyToolDiscovery(graphB).Discover();

        await Assert.That(ReferenceEquals(firstA, secondA)).IsTrue();
        await Assert.That(ReferenceEquals(firstA, firstB)).IsFalse();
        await Assert.That(firstA).HasCount().EqualTo(4);
        await Assert.That(firstB[0].Description).Contains("domain-b");
    }

    [Test]
    public async Task ResponseMeta_ForGraph_CachesMetaPerGraphInstance()
    {
        var graph = new OntologyGraphBuilder().AddDomain<SampleDomainA>().Build();

        var meta1 = ResponseMeta.ForGraph(graph);
        var meta2 = ResponseMeta.ForGraph(graph);

        await Assert.That(ReferenceEquals(meta1, meta2)).IsTrue();
        await Assert.That(meta1.OntologyVersion).StartsWith("sha256:");
    }

    [Test]
    public async Task JsonSchemaHelper_CachesSchemasAndPreservesNonPolymorphicGuard()
    {
        var schema1 = JsonSchemaHelper.JsonSchemaFor<ExploreResult>();
        var schema2 = JsonSchemaHelper.JsonSchemaFor<ExploreResult>();
        var union1 = JsonSchemaHelper.JsonSchemaForUnion<QueryResultUnion>();
        var union2 = JsonSchemaHelper.JsonSchemaForUnion<QueryResultUnion>();

        await Assert.That(schema1.GetRawText()).IsEqualTo(schema2.GetRawText());
        await Assert.That(union1.GetRawText()).IsEqualTo(union2.GetRawText());
        await Assert.That(() => JsonSchemaHelper.JsonSchemaForUnion<ExploreResult>())
            .Throws<InvalidOperationException>();

        var tasks = new Task<System.Text.Json.JsonElement>[16];
        using var startGate = new ManualResetEventSlim(false);
        for (var i = 0; i < tasks.Length; i++)
        {
            tasks[i] = Task.Run(() =>
            {
                startGate.Wait();
                return JsonSchemaHelper.JsonSchemaForAnswerUnion();
            });
        }

        startGate.Set();
        var answerSchemas = await Task.WhenAll(tasks);
        var baselineRaw = answerSchemas[0].GetRawText();
        for (var i = 0; i < answerSchemas.Length; i++)
        {
            await Assert.That(answerSchemas[i].ValueKind).IsEqualTo(System.Text.Json.JsonValueKind.Object);
            await Assert.That(answerSchemas[i].TryGetProperty("oneOf", out _)).IsTrue();
            await Assert.That(answerSchemas[i].GetRawText()).IsEqualTo(baselineRaw);
        }
    }

    [Test]
    public async Task OntologyTraverseTool_PolyglotDictionaryBackedAssociation_FiltersAndReadsEdgeAttributes()
    {
        const string domain = "polyglot";
        var orderProps = new List<PropertyDescriptor>
        {
            new("Id", typeof(string), IsRequired: true),
        };
        var orderDescriptor = new ObjectTypeDescriptor
        {
            Name = "PolyOrder",
            DomainName = domain,
            SymbolKey = "ts://polyglot/PolyOrder",
            Source = DescriptorSource.HandAuthoredContract,
            KeyProperty = orderProps[0],
            IdAccessor = static o => ((IReadOnlyDictionary<string, object?>)o)["Id"],
            Properties = orderProps,
            Links =
            [
                new LinkDescriptor("Allocations", "PolyAllocation", LinkCardinality.OneToMany)
                {
                    TargetSymbolKey = "ts://polyglot/PolyAllocation",
                },
            ],
        };

        var skuProps = new List<PropertyDescriptor>
        {
            new("Id", typeof(string), IsRequired: true),
        };
        var skuDescriptor = new ObjectTypeDescriptor
        {
            Name = "PolySku",
            DomainName = domain,
            SymbolKey = "ts://polyglot/PolySku",
            Source = DescriptorSource.HandAuthoredContract,
            KeyProperty = skuProps[0],
            IdAccessor = static o => ((IReadOnlyDictionary<string, object?>)o)["Id"],
            Properties = skuProps,
        };

        var edgeProps = new List<PropertyDescriptor>
        {
            new("Id", typeof(string), IsRequired: true),
            new("Channel", typeof(string)),
            new("Units", typeof(int)),
        };
        var edgeDescriptor = new ObjectTypeDescriptor
        {
            Name = "PolyAllocation",
            DomainName = domain,
            SymbolKey = "ts://polyglot/PolyAllocation",
            Source = DescriptorSource.HandAuthoredContract,
            Kind = ObjectKind.Association,
            KeyProperty = edgeProps[0],
            IdAccessor = static o => ((IReadOnlyDictionary<string, object?>)o)["Id"],
            Properties = edgeProps,
            AssociationEndpoints =
            [
                new AssociationEndpoint("Order", "PolyOrder"),
                new AssociationEndpoint("Sku", "PolySku"),
            ],
        };

        var source = new InMemoryPolyglotSource([orderDescriptor, skuDescriptor, edgeDescriptor]);
        var graph = await new OntologyGraphBuilder().AddSources([source]).BuildAsync();
        var provider = new InMemoryObjectSetProvider(graph);

        var order = new Dictionary<string, object?> { ["Id"] = "ord-1" };
        var sku1 = new Dictionary<string, object?> { ["Id"] = "sku-1" };
        var sku2 = new Dictionary<string, object?> { ["Id"] = "sku-2" };
        var edge1 = new Dictionary<string, object?> { ["Id"] = "edge-1", ["Channel"] = "Direct", ["Units"] = 5 };
        var edge2 = new Dictionary<string, object?> { ["Id"] = "edge-2", ["Channel"] = "Partner", ["Units"] = 12 };

        await provider.StoreAsync("PolyOrder", order);
        await provider.StoreAsync("PolySku", sku1);
        await provider.StoreAsync("PolySku", sku2);
        await provider.RelateAsync(new RelateRequest { SourceDescriptor = "PolyOrder", SourceId = "ord-1", LinkName = "Allocations", TargetDescriptor = "PolySku", TargetId = "sku-1" }, "PolyAllocation", edge1);
        await provider.RelateAsync(new RelateRequest { SourceDescriptor = "PolyOrder", SourceId = "ord-1", LinkName = "Allocations", TargetDescriptor = "PolySku", TargetId = "sku-2" }, "PolyAllocation", edge2);

        var traverseTool = new OntologyTraverseTool(graph, provider);
        var filtered = await traverseTool.TraverseAsync(new TraversalRequest(
            ObjectType: "PolyOrder",
            ObjectId: "ord-1",
            LinkName: "Allocations",
            Direction: TraversalDirection.ToDestination,
            Depth: 1,
            Domain: domain,
            EdgeFilter: new Dictionary<string, string> { ["Channel"] = "Partner" }));

        await Assert.That(filtered.IsError).IsFalse();
        await Assert.That(filtered.Endpoints).HasCount().EqualTo(1);
        await Assert.That(filtered.Endpoints[0].DestinationId).IsEqualTo("sku-2");
        await Assert.That(filtered.Endpoints[0].EdgeAttributes["Channel"]).IsEqualTo("Partner");
        await Assert.That(filtered.Endpoints[0].EdgeAttributes["Units"]).IsEqualTo(12);
    }

    [Test]
    public async Task HybridQueryCoordinator_DictionaryDerivedEntityWithClrId_PreservesDenseItemsAndRespectsGetterVisibility()
    {
        HybridQueryCoordinator.ResetWarnOnceLatch();
        var graph = new OntologyGraphBuilder().AddDomain<DictDerivedEntityDomain>().Build();
        var objectSetProvider = Substitute.For<IObjectSetProvider>();
        var eventStreamProvider = Substitute.For<IEventStreamProvider>();
        var keywordProvider = Substitute.For<IKeywordSearchProvider>();

        var doc = new DictionaryDerivedDoc { Id = "dict-doc-1", Secret = "hidden" };
        doc["Tag"] = "alpha";

        await Assert.That(CompiledPropertyAccessorCache.ExtractStringProperty(doc, "Id")).IsEqualTo("dict-doc-1");
        await Assert.That(CompiledPropertyAccessorCache.ExtractStringProperty(doc, "Tag")).IsEqualTo("alpha");
        await Assert.That(CompiledPropertyAccessorCache.TryReadValue(doc, "Count", out _)).IsFalse();
        await Assert.That(CompiledPropertyAccessorCache.TryReadValue(doc, "Secret", out _)).IsFalse();

        var roDoc = new CustomReadOnlyDictDoc("ro-doc-1", new Dictionary<string, object?> { ["Kind"] = "memo" });
        await Assert.That(CompiledPropertyAccessorCache.ExtractStringProperty(roDoc, "Id")).IsEqualTo("ro-doc-1");
        await Assert.That(CompiledPropertyAccessorCache.ExtractStringProperty(roDoc, "Kind")).IsEqualTo("memo");
        await Assert.That(CompiledPropertyAccessorCache.TryReadValue(roDoc, "Count", out _)).IsFalse();
        await Assert.That(CompiledPropertyAccessorCache.TryReadValue(roDoc, "Keys", out _)).IsFalse();

        objectSetProvider
            .ExecuteSimilarityAsync<object>(Arg.Any<SimilarityExpression>(), Arg.Any<CancellationToken>())
            .Returns(new ScoredObjectSetResult<object>([doc], 1, ObjectSetInclusion.Properties, [0.95]));
        keywordProvider
            .SearchAsync(Arg.Any<KeywordSearchRequest>(), Arg.Any<CancellationToken>())
            .Returns([new KeywordSearchResult("dict-doc-1", Score: 4.2, Rank: 1)]);

        var queryTool = new OntologyQueryTool(
            graph,
            objectSetProvider,
            eventStreamProvider,
            NullLogger<OntologyQueryTool>.Instance,
            keywordProvider);

        var union = await queryTool.QueryAsync(
            objectType: "DictionaryDerivedDoc",
            domain: "dict-domain",
            semanticQuery: "alpha",
            hybridOptions: new HybridQueryOptions { FusionMethod = FusionMethod.Reciprocal });

        await Assert.That(union).IsTypeOf<SemanticQueryResult>();
        var semantic = (SemanticQueryResult)union;
        await Assert.That(semantic.Items).HasCount().EqualTo(1);
        await Assert.That(ReferenceEquals(semantic.Items[0], doc)).IsTrue();
    }

    [Test]
    public async Task OntologyTraverseTool_AbsentEdgePropertyFilterWithEmptyString_ReturnsZeroMatches()
    {
        const string domain = "polyglot-absent";
        var orderProps = new List<PropertyDescriptor> { new("Id", typeof(string), IsRequired: true) };
        var orderDescriptor = new ObjectTypeDescriptor
        {
            Name = "AbsOrder",
            DomainName = domain,
            SymbolKey = "ts://polyglot-absent/AbsOrder",
            Source = DescriptorSource.HandAuthoredContract,
            KeyProperty = orderProps[0],
            IdAccessor = static o => ((IReadOnlyDictionary<string, object?>)o)["Id"],
            Properties = orderProps,
            Links =
            [
                new LinkDescriptor("Allocations", "AbsAllocation", LinkCardinality.OneToMany)
                {
                    TargetSymbolKey = "ts://polyglot-absent/AbsAllocation",
                },
            ],
        };

        var skuProps = new List<PropertyDescriptor> { new("Id", typeof(string), IsRequired: true) };
        var skuDescriptor = new ObjectTypeDescriptor
        {
            Name = "AbsSku",
            DomainName = domain,
            SymbolKey = "ts://polyglot-absent/AbsSku",
            Source = DescriptorSource.HandAuthoredContract,
            KeyProperty = skuProps[0],
            IdAccessor = static o => ((IReadOnlyDictionary<string, object?>)o)["Id"],
            Properties = skuProps,
        };

        var edgeProps = new List<PropertyDescriptor>
        {
            new("Id", typeof(string), IsRequired: true),
            new("OptionalNote", typeof(string)),
        };
        var edgeDescriptor = new ObjectTypeDescriptor
        {
            Name = "AbsAllocation",
            DomainName = domain,
            SymbolKey = "ts://polyglot-absent/AbsAllocation",
            ClrType = typeof(Dictionary<string, object?>),
            Source = DescriptorSource.HandAuthoredContract,
            Kind = ObjectKind.Association,
            KeyProperty = edgeProps[0],
            IdAccessor = static o => ((IReadOnlyDictionary<string, object?>)o)["Id"],
            Properties = edgeProps,
            AssociationEndpoints =
            [
                new AssociationEndpoint("Order", "AbsOrder"),
                new AssociationEndpoint("Sku", "AbsSku"),
            ],
        };

        var source = new InMemoryPolyglotSource([orderDescriptor, skuDescriptor, edgeDescriptor]);
        var graph = await new OntologyGraphBuilder().AddSources([source]).BuildAsync();
        var provider = new InMemoryObjectSetProvider(graph);

        await provider.StoreAsync("AbsOrder", new Dictionary<string, object?> { ["Id"] = "ord-1" });
        await provider.StoreAsync("AbsSku", new Dictionary<string, object?> { ["Id"] = "sku-1" });
        await provider.RelateAsync(
            new RelateRequest { SourceDescriptor = "AbsOrder", SourceId = "ord-1", LinkName = "Allocations", TargetDescriptor = "AbsSku", TargetId = "sku-1" },
            "AbsAllocation",
            new Dictionary<string,
            object?> { ["Id"] = "edge-1" });

        var traverseTool = new OntologyTraverseTool(graph, provider);
        var absentFilterResult = await traverseTool.TraverseAsync(new TraversalRequest(
            ObjectType: "AbsOrder",
            ObjectId: "ord-1",
            LinkName: "Allocations",
            Direction: TraversalDirection.ToDestination,
            Depth: 1,
            Domain: domain,
            EdgeFilter: new Dictionary<string, string> { ["OptionalNote"] = string.Empty }));

        await Assert.That(absentFilterResult.IsError).IsFalse();
        await Assert.That(absentFilterResult.Endpoints).IsEmpty();

        var unfiltered = await traverseTool.TraverseAsync(new TraversalRequest(
            ObjectType: "AbsOrder",
            ObjectId: "ord-1",
            LinkName: "Allocations",
            Direction: TraversalDirection.ToDestination,
            Depth: 1,
            Domain: domain));

        await Assert.That(unfiltered.IsError).IsFalse();
        await Assert.That(unfiltered.Endpoints).HasCount().EqualTo(1);
        await Assert.That(unfiltered.Endpoints[0].EdgeAttributes["Id"]).IsEqualTo("edge-1");
        await Assert.That(unfiltered.Endpoints[0].EdgeAttributes.ContainsKey("OptionalNote")).IsFalse();
    }

    [Test]
    public async Task CompiledPropertyAccessorCache_SkipsByRefLikeGettersAndPreservesDerivedItemOverOverloadedBaseIndexers()
    {
        var spanCarrier = new EntityWithSpanGetter { Id = "span-ok" };
        await Assert.That(CompiledPropertyAccessorCache.ExtractStringProperty(spanCarrier, "Id")).IsEqualTo("span-ok");
        await Assert.That(CompiledPropertyAccessorCache.TryReadValue(spanCarrier, "PayloadSpan", out _)).IsFalse();

        var derived = new DerivedWithItemProperty { Id = "derived-1", Item = "kept-item" };
        await Assert.That(CompiledPropertyAccessorCache.ExtractStringProperty(derived, "Id")).IsEqualTo("derived-1");
        await Assert.That(CompiledPropertyAccessorCache.ExtractStringProperty(derived, "Item")).IsEqualTo("kept-item");
    }

    private sealed class EntityWithSpanGetter
    {
        private readonly byte[] payload = [1, 2, 3];

        public string Id { get; init; } = string.Empty;

        public ReadOnlySpan<byte> PayloadSpan => this.payload;
    }

    private class BaseWithOverloadedIndexers
    {
        public string this[int index] => index.ToString(System.Globalization.CultureInfo.InvariantCulture);

        public string this[string key] => key;
    }

    private sealed class DerivedWithItemProperty : BaseWithOverloadedIndexers
    {
        public string Id { get; init; } = string.Empty;

        public string Item { get; init; } = string.Empty;
    }

    private sealed class DictionaryDerivedDoc : Dictionary<string, object?>
    {
        public string Id { get; init; } = string.Empty;

        public string Secret { private get; set; } = string.Empty;
    }

    private sealed class CustomReadOnlyDictDoc(string id, IReadOnlyDictionary<string, object?> bag)
        : IReadOnlyDictionary<string, object?>
    {
        public string Id => id;

        public IEnumerable<string> Keys => bag.Keys;

        public IEnumerable<object?> Values => bag.Values;

        public int Count => bag.Count;

        public object? this[string key] => bag[key];

        public bool ContainsKey(string key) => bag.ContainsKey(key);

        public bool TryGetValue(string key, out object? value) => bag.TryGetValue(key, out value);

        public IEnumerator<KeyValuePair<string, object?>> GetEnumerator() => bag.GetEnumerator();

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => bag.GetEnumerator();
    }

    private sealed class DictDerivedEntityDomain : DomainOntology
    {
        public override string DomainName => "dict-domain";

        protected override void Define(IOntologyBuilder builder) =>
            builder.Object<DictionaryDerivedDoc>(obj => obj.Key(x => x.Id));
    }

    private sealed class SampleEntity
    {
        public string Id { get; init; } = string.Empty;
    }

    private sealed class SampleDomainA : DomainOntology
    {
        public override string DomainName => "domain-a";

        protected override void Define(IOntologyBuilder builder) =>
            builder.Object<SampleEntity>(obj => obj.Key(x => x.Id));
    }

    private sealed class SampleDomainB : DomainOntology
    {
        public override string DomainName => "domain-b";

        protected override void Define(IOntologyBuilder builder) =>
            builder.Object<SampleEntity>(obj => obj.Key(x => x.Id));
    }

    private sealed class InMemoryPolyglotSource(IReadOnlyList<ObjectTypeDescriptor> descriptors) : IOntologySource
    {
        public string SourceId => "polyglot-test";

        public async IAsyncEnumerable<OntologyDelta> LoadAsync(
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.CompletedTask;
            for (var i = 0; i < descriptors.Count; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                yield return new OntologyDelta.AddObjectType(descriptors[i])
                {
                    SourceId = SourceId,
                    Timestamp = DateTimeOffset.UtcNow,
                };
            }
        }

        public async IAsyncEnumerable<OntologyDelta> SubscribeAsync(
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.CompletedTask;
            yield break;
        }
    }
}
