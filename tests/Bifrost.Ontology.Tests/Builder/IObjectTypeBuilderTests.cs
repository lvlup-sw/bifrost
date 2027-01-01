using Bifrost.Ontology.Builder;

namespace Bifrost.Ontology.Tests.Builder;

public record TestPosition(Guid Id, string Symbol, decimal Quantity, decimal UnrealizedPnL, string DisplayDescription);
public record TestTradeOrder(Guid Id, string Symbol);
public record TestStrategy(Guid Id, string Name);
public record TestTradeExecuted(Guid OrderId, decimal NewPnL);
public record TestTradeExecutionRequest(string Symbol, decimal Quantity);
public record TestTradeExecutionResult(bool Success);

public class IObjectTypeBuilderTests
{
    // Arrange — build a real ontology with a described link
    //
    // Act
    //
    // Assert
    [Test]
    public async Task HasMany_WithDescription_SetsDescriptorDescription()
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain(new HasManyDescriptionTestOntology());
        var graph = graphBuilder.Build();

        var positionType = graph.ObjectTypes.First(t => t.Name == nameof(TestPosition));
        var ordersLink = positionType.Links.First(l => l.Name == "Orders");

        await Assert.That(ordersLink.Description).IsEqualTo("Orders placed against this position");
    }

    // Arrange — build a real ontology with a described HasOne link
    //
    // Act
    //
    // Assert
    [Test]
    public async Task HasOne_WithDescription_SetsDescriptorDescription()
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain(new HasOneDescriptionTestOntology());
        var graph = graphBuilder.Build();

        var orderType = graph.ObjectTypes.First(t => t.Name == nameof(TestTradeOrder));
        var strategyLink = orderType.Links.First(l => l.Name == "Strategy");

        await Assert.That(strategyLink.Description).IsEqualTo("The strategy that generated this order");
    }
}

public class HasManyDescriptionTestOntology : DomainOntology
{
    public override string DomainName => "test-link-desc";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<TestPosition>(obj =>
        {
            obj.Key(p => p.Id);
            obj.HasMany<TestTradeOrder>("Orders")
                .Description("Orders placed against this position");
        });

        builder.Object<TestTradeOrder>(obj =>
        {
            obj.Key(o => o.Id);
        });
    }
}

public class HasOneDescriptionTestOntology : DomainOntology
{
    public override string DomainName => "test-link-desc";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<TestTradeOrder>(obj =>
        {
            obj.Key(o => o.Id);
            obj.HasOne<TestStrategy>("Strategy")
                .Description("The strategy that generated this order");
        });

        builder.Object<TestStrategy>(obj =>
        {
            obj.Key(s => s.Id);
        });
    }
}
