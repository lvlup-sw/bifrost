using Strategos.Definitions;
using Strategos.Generators.Behavioral.Tests.Workflows;

namespace Strategos.Generators.Behavioral.Tests;

/// <summary>Compare runtime definition observations independently of the generated saga's real-host tests.</summary>
public sealed class StepPlanMigrationTests
{
    [Test]
    public async Task ReviewKeepsOrderedOptionsAndTerminalTimeout()
    {
        var expected = FluentWireTransferReview.Definition.ApprovalPoints.Single();
        var actual = WireTransferReviewWorkflowDefinition.Definition.ApprovalPoints.Single();
        await Assert.That(actual.ApproverType).IsEqualTo(expected.ApproverType);
        await Assert.That(actual.Configuration.StaticContext).IsEqualTo(expected.Configuration.StaticContext);
        await Assert.That(actual.Configuration.Options.Single()).IsEqualTo(expected.Configuration.Options.Single());
        await Assert.That(actual.Configuration.Options.Single().IsDefault).IsTrue();
        await Assert.That(actual.EscalationHandler!.Steps.Single().StepType).IsEqualTo(expected.EscalationHandler!.Steps.Single().StepType);
        await Assert.That(actual.EscalationHandler.IsTerminal).IsTrue();
        await Assert.That(actual.RejectionHandler).IsNull();
    }

    [Test]
    public async Task ContextKeepsSourceOrderAndExecutesTheStateSelector()
    {
        var expected = FluentContextFlow.Definition.Steps.Single(step => step.StepType == typeof(EnrichStep)).Configuration!.Context!.Sources;
        var actual = ContextFlowWorkflowDefinition.Definition.Steps.Single(step => step.StepType == typeof(EnrichStep)).Configuration!.Context!.Sources;
        await Assert.That(actual.Select(source => source.GetType()).SequenceEqual(expected.Select(source => source.GetType()))).IsTrue();
        var state = new ContextState { CustomerName = "Order 37" };
        var accessor = (Func<ContextState, string>)((StateContextSource)actual[0]).Selector;
        var oracle = (Func<ContextState, string>)((StateContextSource)expected[0]).Selector;
        await Assert.That(accessor(state)).IsEqualTo(oracle(state));
        var retrieval = (RetrievalContextSource)actual[1];
        var expectedRetrieval = (RetrievalContextSource)expected[1];
        await Assert.That(retrieval.CollectionType).IsEqualTo(expectedRetrieval.CollectionType);
        await Assert.That(retrieval.Retrieval.LiteralQuery).IsEqualTo(expectedRetrieval.Retrieval.LiteralQuery);
        await Assert.That(retrieval.Retrieval.TopK).IsEqualTo(expectedRetrieval.Retrieval.TopK);
        await Assert.That(retrieval.Retrieval.MinRelevance).IsEqualTo(expectedRetrieval.Retrieval.MinRelevance);
        await Assert.That(((LiteralContextSource)actual[2]).Value).IsEqualTo(((LiteralContextSource)expected[2]).Value);
    }
}
