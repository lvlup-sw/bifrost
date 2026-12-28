using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Query;

namespace Bifrost.Ontology.Tests;

public record DerivTestPosition(
    Guid Id,
    string Symbol,
    decimal Quantity,
    decimal AverageCost,
    decimal CurrentPrice,
    decimal UnrealizedPnL,
    decimal PortfolioWeight);

public record DerivCycleA(Guid Id, decimal X, decimal Y);

public class DerivationDomainOntology : DomainOntology
{
    public override string DomainName => "deriv-test";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<DerivTestPosition>(obj =>
        {
            obj.Key(p => p.Id);
            obj.Property(p => p.Symbol).Required();
            obj.Property(p => p.Quantity);
            obj.Property(p => p.AverageCost);
            obj.Property(p => p.CurrentPrice);
            obj.Property(p => p.UnrealizedPnL)
                .Computed()
                .DerivedFrom(p => p.Quantity, p => p.AverageCost, p => p.CurrentPrice);
            obj.Property(p => p.PortfolioWeight)
                .Computed()
                .DerivedFrom(p => p.UnrealizedPnL);
        });
    }
}

public class CyclicDerivationDomainOntology : DomainOntology
{
    public override string DomainName => "cycle-test";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<DerivCycleA>(obj =>
        {
            obj.Key(a => a.Id);
            obj.Property(a => a.X)
                .Computed()
                .DerivedFrom(a => a.Y);
            obj.Property(a => a.Y)
                .Computed()
                .DerivedFrom(a => a.X);
        });
    }
}

public class OntologyGraphBuilderDerivationTests
{
    private sealed class ForwardDiamond : DomainOntology
    {
        public override string DomainName => "forward-diamond";

        protected override void Define(IOntologyBuilder builder)
        {
            builder.Object<DerivTestPosition>(obj =>
            {
                obj.Key(p => p.Id);
                obj.Property(p => p.PortfolioWeight).Computed().DerivedFrom(p => p.UnrealizedPnL, p => p.CurrentPrice);
                obj.Property(p => p.UnrealizedPnL).Computed().DerivedFrom(p => p.Quantity);
                obj.Property(p => p.CurrentPrice).Computed().DerivedFrom(p => p.Quantity);
                obj.Property(p => p.Quantity);
            });
        }
    }

    private sealed class RepeatedProperty : DomainOntology
    {
        public override string DomainName => "repeated-property";

        protected override void Define(IOntologyBuilder builder)
        {
            builder.Object<DerivCycleA>(obj =>
            {
                obj.Key(p => p.Id);
                obj.Property(p => p.X).Computed().DerivedFrom(p => p.X);
                obj.Property(p => p.X);
            });
        }
    }

    [Test]
    public async Task ForwardDerivationPreservesDepthFirstOrderAndEmitsSharedSourcesOnce()
    {
        var builder = new OntologyGraphBuilder();
        builder.AddDomain(new ForwardDiamond());
        var query = new OntologyQueryService(builder.Build());
        var chain = query.GetDerivationChain(nameof(DerivTestPosition), nameof(DerivTestPosition.PortfolioWeight));

        await Assert.That(chain).HasCount().EqualTo(3);
        await Assert.That(chain[0].PropertyName).IsEqualTo(nameof(DerivTestPosition.UnrealizedPnL));
        await Assert.That(chain[1].PropertyName).IsEqualTo(nameof(DerivTestPosition.Quantity));
        await Assert.That(chain[2].PropertyName).IsEqualTo(nameof(DerivTestPosition.CurrentPrice));
    }

    [Test]
    public async Task DuplicateDerivedPropertyCannotReplaceACycle()
    {
        var builder = new OntologyGraphBuilder();
        builder.AddDomain(new RepeatedProperty());
        await Assert.That(() => builder.Build()).ThrowsException().WithExceptionType(typeof(ArgumentException));
    }

    // UnrealizedPnL directly depends on Quantity, AverageCost, CurrentPrice
    //
    // Transitive also includes those same sources (they are leaf nodes)
    //
    // PortfolioWeight directly depends on UnrealizedPnL
    //
    // Transitively depends on UnrealizedPnL + Quantity + AverageCost + CurrentPrice
    [Test]
    public async Task TransitiveDerivation_ComputedCorrectly()
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain(new DerivationDomainOntology());
        var graph = graphBuilder.Build();

        var position = graph.GetObjectType("deriv-test", "DerivTestPosition")!;
        var pnl = position.Properties.First(p => p.Name == "UnrealizedPnL");
        var weight = position.Properties.First(p => p.Name == "PortfolioWeight");

        await Assert.That(pnl.DerivedFrom.Count).IsEqualTo(3);
        await Assert.That(pnl.TransitiveDerivedFrom.Count).IsEqualTo(3);

        await Assert.That(weight.DerivedFrom.Count).IsEqualTo(1);
        await Assert.That(weight.TransitiveDerivedFrom.Count).IsEqualTo(4);
    }

    [Test]
    public async Task TransitiveDerivation_IncludesExternalSources()
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain(new DerivationDomainOntology());
        var graph = graphBuilder.Build();

        var position = graph.GetObjectType("deriv-test", "DerivTestPosition") ?? throw new InvalidOperationException("Expected non-null value.");
        var pnl = position.Properties.First(p => p.Name == "UnrealizedPnL");

        var localSources = pnl.TransitiveDerivedFrom
            .Where(s => s.Kind == DerivationSourceKind.Local)
            .Select(s => s.PropertyName)
            .ToList();

        await Assert.That(localSources).Contains("Quantity");
        await Assert.That(localSources).Contains("AverageCost");
        await Assert.That(localSources).Contains("CurrentPrice");
    }

    [Test]
    public async Task CycleDetection_ThrowsOntologyCompositionException()
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain(new CyclicDerivationDomainOntology());

        await Assert.That(() => graphBuilder.Build())
            .ThrowsException()
            .WithMessageContaining("cycle");
    }

    [Test]
    public async Task NonComputedProperties_NotAffectedByDerivation()
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain(new DerivationDomainOntology());
        var graph = graphBuilder.Build();

        var position = graph.GetObjectType("deriv-test", "DerivTestPosition") ?? throw new InvalidOperationException("Expected non-null value.");
        var symbol = position.Properties.First(p => p.Name == "Symbol");

        await Assert.That(symbol.DerivedFrom.Count).IsEqualTo(0);
        await Assert.That(symbol.TransitiveDerivedFrom.Count).IsEqualTo(0);
    }
}
