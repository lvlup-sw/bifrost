using Strategos.Ontology.Builder;
using Strategos.Ontology.Descriptors;
using Strategos.Ontology.MCP.Internal;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.MCP.Tests;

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
        var graph = new OntologyGraphBuilder().AddSources([source]).Build();
        var provider = new InMemoryObjectSetProvider(graph);

        var order = new Dictionary<string, object?> { ["Id"] = "ord-1" };
        var sku1 = new Dictionary<string, object?> { ["Id"] = "sku-1" };
        var sku2 = new Dictionary<string, object?> { ["Id"] = "sku-2" };
        var edge1 = new Dictionary<string, object?> { ["Id"] = "edge-1", ["Channel"] = "Direct", ["Units"] = 5 };
        var edge2 = new Dictionary<string, object?> { ["Id"] = "edge-2", ["Channel"] = "Partner", ["Units"] = 12 };

        await provider.StoreAsync("PolyOrder", order);
        await provider.StoreAsync("PolySku", sku1);
        await provider.StoreAsync("PolySku", sku2);
        await provider.RelateAsync("PolyOrder", "ord-1", "Allocations", "PolySku", "sku-1", "PolyAllocation", edge1);
        await provider.RelateAsync("PolyOrder", "ord-1", "Allocations", "PolySku", "sku-2", "PolyAllocation", edge2);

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
