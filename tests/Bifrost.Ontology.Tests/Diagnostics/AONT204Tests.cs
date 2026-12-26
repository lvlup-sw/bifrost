using System.Collections.Immutable;

using Bifrost.Ontology;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Tests.TestInfrastructure;

namespace Bifrost.Ontology.Tests.Diagnostics;

/// <summary>
/// DR-7 (Task 26): AONT204 is an info-severity graph-freeze diagnostic
/// emitted when an ingested descriptor (one whose graph-level Source
/// is <see cref="DescriptorSource.Ingested"/>) is not referenced by
/// any hand-authored descriptor via Links, ParentTypeName, or
/// KeyProperty references. Surfaces ingested noise that may indicate
/// orphan ingestion.
/// </summary>
public class AONT204Tests
{
    private static readonly DateTimeOffset Timestamp =
        new(2026, 5, 10, 12, 0, 0, TimeSpan.Zero);

    public sealed class HandPortfolio
    {
        public string Id { get; set; } = string.Empty;
    }

    // CLR shadow for the ingested-only "Order" target. Never registered
    // as a hand-side Object<>; lives only so the HasMany<Order>(...) link
    // writes a target name of "Order" into the hand descriptor.
    public sealed class Order
    {
        public string Id { get; set; } = string.Empty;
    }

    private sealed class HandPortfolioOntology : DomainOntology
    {
        public override string DomainName => "Trading";

        protected override void Define(IOntologyBuilder builder)
        {
            builder.Object<HandPortfolio>("Portfolio", obj =>
            {
                obj.Key(p => p.Id);
            });
        }
    }

    private sealed class HandPortfolioLinkingOrderOntology : DomainOntology
    {
        public override string DomainName => "Trading";

        // In the lambda passed to Object:
        // Hand-side link references a target named "Order" — the
        // descriptor of that name is contributed purely by the
        // ingested source.
        protected override void Define(IOntologyBuilder builder)
        {
            builder.Object<HandPortfolio>("Portfolio", obj =>
            {
                obj.Key(p => p.Id);
                obj.HasMany<Order>("Orders");
            });
        }
    }

    // Ingestion contributes a brand-new descriptor "Order" that is
    // not referenced by any hand-authored type — no Links pointing
    // to it, no ParentTypeName, no KeyProperty references. AONT204
    // info diagnostic should fire.
    [Test]
    public async Task Build_IngestedTypeNoHandReference_AONT204Info()
    {
        var orphanOrder = new ObjectTypeDescriptor
        {
            Name = "Order",
            DomainName = "Trading",
            ClrType = null,
            SymbolKey = "scip-typescript ./ord.ts#Order",
            LanguageId = "typescript",
            Source = DescriptorSource.Ingested,
            SourceId = "marten-typescript",
        };

        var source = new TestOntologySource
        {
            SourceId = "marten-typescript",
            Deltas = ImmutableArray.Create<OntologyDelta>(
                new OntologyDelta.AddObjectType(orphanOrder)
                {
                    SourceId = "marten-typescript",
                    Timestamp = Timestamp,
                }),
        };

        var graph = await new OntologyGraphBuilder()
            .AddDomain<HandPortfolioOntology>()
            .AddSources(new IOntologySource[] { source })
            .BuildAsync();

        var aont204 = graph.NonFatalDiagnostics.FirstOrDefault(d => d.Id == "AONT204");
        await Assert.That(aont204).IsNotNull();
        await Assert.That(aont204!.Severity)
            .IsEqualTo(Bifrost.Ontology.Diagnostics.OntologyDiagnosticSeverity.Info);
        await Assert.That(aont204.TypeName).IsEqualTo("Order");
        await Assert.That(aont204.DomainName).IsEqualTo("Trading");
    }

    // Hand-authored Portfolio carries a HasMany "Orders" link
    // pointing at the ingested "Order" descriptor — AONT204 should
    // not fire because the ingested type is referenced.
    [Test]
    public async Task Build_IngestedTypeReferencedByHand_NoAONT204()
    {
        var referencedOrder = new ObjectTypeDescriptor
        {
            Name = "Order",
            DomainName = "Trading",
            ClrType = null,
            SymbolKey = "scip-typescript ./ord.ts#Order",
            LanguageId = "typescript",
            Source = DescriptorSource.Ingested,
            SourceId = "marten-typescript",
        };

        var source = new TestOntologySource
        {
            SourceId = "marten-typescript",
            Deltas = ImmutableArray.Create<OntologyDelta>(
                new OntologyDelta.AddObjectType(referencedOrder)
                {
                    SourceId = "marten-typescript",
                    Timestamp = Timestamp,
                }),
        };

        var graph = await new OntologyGraphBuilder()
            .AddDomain<HandPortfolioLinkingOrderOntology>()
            .AddSources(new IOntologySource[] { source })
            .BuildAsync();

        await Assert.That(graph.NonFatalDiagnostics.Any(d => d.Id == "AONT204")).IsFalse();
    }
}
