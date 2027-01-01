using Bifrost.Contracts.Generated;
using Bifrost.Ontology;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Descriptors;

namespace Bifrost.Ontology.MCP.Tests;

public class OntologyToolDiscoveryTests
{
    // Arrange
    //
    // Act
    //
    // Assert — should return exactly 4 tools (explore, query, action, validate)
    [Test]
    public async Task Discover_ReturnsOntologyTools()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var discovery = new OntologyToolDiscovery(graph);

        var tools = discovery.Discover();

        await Assert.That(tools).HasCount().EqualTo(4);
        await Assert.That(tools.Select(t => t.Name)).Contains("ontology_validate");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Discover_IncludesQueryActionExplore()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var discovery = new OntologyToolDiscovery(graph);

        var tools = discovery.Discover();
        var toolNames = tools.Select(t => t.Name).ToList();

        await Assert.That(toolNames).Contains("ontology_query");
        await Assert.That(toolNames).Contains("ontology_action");
        await Assert.That(toolNames).Contains("ontology_explore");
    }

    // Arrange
    //
    // Act
    //
    // Assert — enriched description should reference the ontology domains
    [Test]
    public async Task Discover_EnrichWithOntology_AddsSemanticMetadata()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var discovery = new OntologyToolDiscovery(graph);

        var tools = discovery.Discover();
        var exploreTool = tools.First(t => t.Name == "ontology_explore");

        await Assert.That(exploreTool.Description).Contains("trading");
        await Assert.That(exploreTool.Description.Length).IsGreaterThan(0);
    }

    // Arrange
    //
    // Act
    //
    // Assert — should have constraint summaries for the constrained action
    [Test]
    public async Task Discover_ActionToolIncludesConstraintSummaries()
    {
        var graph = CreateConstrainedGraph();
        var discovery = new OntologyToolDiscovery(graph);

        var tools = discovery.Discover();
        var actionTool = tools.First(t => t.Name == "ontology_action");

        await Assert.That(actionTool.ConstraintSummaries).HasCount().GreaterThanOrEqualTo(1);
        await Assert.That(actionTool.ConstraintSummaries.Select(s => s.ActionName))
            .Contains("close_account");
    }

    // Arrange
    //
    // Act
    //
    // Assert — close_account has 2 hard (Requires + RequiresLink) and 1 soft (RequiresSoft)
    [Test]
    public async Task Discover_ConstraintSummary_CountsHardAndSoft()
    {
        var graph = CreateConstrainedGraph();
        var discovery = new OntologyToolDiscovery(graph);

        var tools = discovery.Discover();
        var actionTool = tools.First(t => t.Name == "ontology_action");
        var summary = actionTool.ConstraintSummaries
            .First(s => s.ActionName == "close_account");

        await Assert.That(summary.HardConstraintCount).IsEqualTo(2);
        await Assert.That(summary.SoftConstraintCount).IsEqualTo(1);
    }

    // Arrange
    //
    // Act
    //
    // Assert — descriptions should be populated and non-empty
    [Test]
    public async Task Discover_ConstraintSummary_IncludesDescriptions()
    {
        var graph = CreateConstrainedGraph();
        var discovery = new OntologyToolDiscovery(graph);

        var tools = discovery.Discover();
        var actionTool = tools.First(t => t.Name == "ontology_action");
        var summary = actionTool.ConstraintSummaries
            .First(s => s.ActionName == "close_account");

        await Assert.That(summary.ConstraintDescriptions).HasCount().EqualTo(3);
        await Assert.That(summary.ConstraintDescriptions.All(d => !string.IsNullOrWhiteSpace(d)))
            .IsTrue();
    }

    // Arrange — trading graph has no preconditions on its actions
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Discover_NoConstraints_EmptySummaries()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var discovery = new OntologyToolDiscovery(graph);

        var tools = discovery.Discover();
        var actionTool = tools.First(t => t.Name == "ontology_action");

        await Assert.That(actionTool.ConstraintSummaries).HasCount().EqualTo(0);
    }

    // Arrange — even when the graph has constrained actions, explore tool should not carry them
    //
    // Act
    //
    // Assert — constraint summaries are only attached to ontology_action, not explore
    [Test]
    public async Task Discover_ExploreTool_HasEmptyConstraintSummaries()
    {
        var graph = CreateConstrainedGraph();
        var discovery = new OntologyToolDiscovery(graph);

        var tools = discovery.Discover();
        var exploreTool = tools.First(t => t.Name == "ontology_explore");

        await Assert.That(exploreTool.ConstraintSummaries).HasCount().EqualTo(0);
    }

    // Arrange
    //
    // Act
    //
    // Assert — description should mention semantic search capabilities
    [Test]
    public async Task Discover_QueryToolDescription_MentionsSemanticSearch()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var discovery = new OntologyToolDiscovery(graph);

        var tools = discovery.Discover();
        var queryTool = tools.First(t => t.Name == "ontology_query");

        await Assert.That(queryTool.Description).Contains("semantic search");
        await Assert.That(queryTool.Description).Contains("semanticQuery");
        await Assert.That(queryTool.Description).Contains("topK");
        await Assert.That(queryTool.Description).Contains("minRelevance");
        await Assert.That(queryTool.Description).Contains("distanceMetric");
    }

    // Arrange
    //
    // Act
    //
    // Assert — description should mention the count of constrained actions
    [Test]
    public async Task Discover_ActionDescription_IncludesConstraintCount()
    {
        var graph = CreateConstrainedGraph();
        var discovery = new OntologyToolDiscovery(graph);

        var tools = discovery.Discover();
        var actionTool = tools.First(t => t.Name == "ontology_action");

        await Assert.That(actionTool.Description).Contains("1 action(s)");
        await Assert.That(actionTool.Description).Contains("constraint rule(s)");
    }

    [Test]
    public async Task Discover_ActionSemantics_ProjectRelationAndRetrySafetyPerAction()
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain<SemanticActionDomainOntology>();
        var actionTool = new OntologyToolDiscovery(graphBuilder.Build()).Discover()
            .Single(tool => tool.Name == "ontology_action");

        var upsert = actionTool.ActionSemantics.Single(summary => summary.ActionName == "upsert");
        await Assert.That(upsert.DomainName).IsEqualTo("semantic-actions");
        await Assert.That(upsert.Annotations.ReadOnlyHint).IsFalse();
        await Assert.That(upsert.Annotations.IdempotentHint).IsTrue();
        await Assert.That(upsert.AuthorizationRequirements).HasCount().EqualTo(1);
        await Assert.That(upsert.AuthorizationRequirements[0].RelationName).IsEqualTo("owner");
        await Assert.That(upsert.AuthorizationRequirements[0].LinkPath).IsEquivalentTo(["space"]);
        await Assert.That(upsert.Requires).HasCount().EqualTo(1);
        await Assert.That(upsert.Requires[0].Predicate).IsTypeOf<ActionRelationHoldsPredicateV1>();
        await Assert.That(upsert.Requires[0].Expression).IsEqualTo("principal -[owner]-> space");
        await Assert.That(upsert.Ensures).HasCount().EqualTo(1);
        await Assert.That(upsert.Ensures[0].Predicate).IsTypeOf<ActionLinkExistsPredicateV1>();
        await Assert.That(upsert.RequiredAuthority).IsEqualTo("writer");
        await Assert.That(upsert.TouchedResources)
            .IsEquivalentTo([
                ActionResource.Property("Status"),
                ActionResource.Link("space"),
            ]);
        await Assert.That(upsert.CompensatingActionName).IsEqualTo("revert-upsert");

        var read = actionTool.ActionSemantics.Single(summary => summary.ActionName == "read");
        await Assert.That(read.Annotations.ReadOnlyHint).IsTrue();
        await Assert.That(read.Annotations.IdempotentHint).IsTrue();

        var alternative = actionTool.ActionSemantics.Single(summary => summary.ActionName == "alternative");
        await Assert.That(alternative.AuthorizationRequirements).HasCount().EqualTo(1);
        await Assert.That(alternative.AuthorizationRequirements[0].RelationName).IsEqualTo("owner");
        await Assert.That(alternative.Requires.Select(requirement => requirement.Predicate))
            .Contains(predicate => predicate is ActionAnyPredicateV1);
        await Assert.That(alternative.Requires.Select(requirement => requirement.Predicate))
            .Contains(predicate => predicate is ActionNotPredicateV1);
    }

    [Test]
    public async Task Discover_ActionSemantics_PreserveDomainForDuplicateObjectAndActionNames()
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain<FirstSharedActionDomain>();
        graphBuilder.AddDomain<SecondSharedActionDomain>();
        var semantics = new OntologyToolDiscovery(graphBuilder.Build()).Discover()
            .Single(tool => tool.Name == "ontology_action")
            .ActionSemantics
            .Where(summary => summary.ObjectTypeName == "Shared" && summary.ActionName == "inspect")
            .ToList();

        await Assert.That(semantics.Select(summary => summary.DomainName))
            .IsEquivalentTo(["first", "second"]);
    }

    /// <summary>
    /// Creates a test ontology graph with constrained actions for testing
    /// constraint summary generation.
    /// </summary>
    private static OntologyGraph CreateConstrainedGraph()
    {
        var builder = new OntologyGraphBuilder();
        builder.AddDomain<ConstrainedDomainOntology>();
        return builder.Build();
    }
}

internal sealed class SemanticActionDomainOntology : DomainOntology
{
    public override string DomainName => "semantic-actions";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.AuthorityAxis("access", "read", "write");
        builder.Authority("reader").At("access", "read");
        builder.Authority("writer").At("access", "write").Implies("reader");

        builder.Object<TestAccount>(obj =>
        {
            obj.Key(account => account.Id);
            obj.Action("upsert")
                .RequiresRelation("owner", "space")
                .EnsuresLink("space")
                .RequiresAuthority("writer")
                .Touches(ActionResource.Property("Status"))
                .Touches(ActionResource.Link("space"))
                .CompensatedBy("revert-upsert")
                .Idempotent()
                .BoundToWorkflow("upsert-account");
            obj.Action("read")
                .RequiresAuthority("reader")
                .ReadOnly()
                .BoundToWorkflow("read-account");
            obj.Action("alternative")
                .Requires(ActionPredicate.Any(
                    ActionPredicate.All(
                        ActionPredicate.RelationHolds("owner", "space"),
                        ActionPredicate.RelationHolds("editor", "space")),
                    ActionPredicate.All(
                        ActionPredicate.RelationHolds("owner", "space"),
                        ActionPredicate.RelationHolds("administrator", "space"))))
                .Requires(ActionPredicate.Not(ActionPredicate.RelationHolds("suspended")))
                .RequiresSoft(ActionPredicate.RelationHolds("viewer", "space"))
                .ReadOnly()
                .BoundToWorkflow("alternative-account");
            obj.Action("revert-upsert")
                .RequiresLink("space")
                .EnsuresRelation("owner", "space")
                .RequiresAuthority("writer")
                .Touches(ActionResource.Property("Status"))
                .Touches(ActionResource.Link("space"))
                .Idempotent()
                .BoundToWorkflow("revert-upsert-account");
        });
    }
}

internal sealed record FirstSharedObject(string Id);

internal sealed record SecondSharedObject(string Id);

internal sealed class FirstSharedActionDomain : DomainOntology
{
    public override string DomainName => "first";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<FirstSharedObject>("Shared", objectType =>
        {
            objectType.Key(item => item.Id);
            objectType.Action("inspect").ReadOnly().BoundToWorkflow("first-inspect");
        });
    }
}

internal sealed class SecondSharedActionDomain : DomainOntology
{
    public override string DomainName => "second";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<SecondSharedObject>("Shared", objectType =>
        {
            objectType.Key(item => item.Id);
            objectType.Action("inspect").ReadOnly().BoundToWorkflow("second-inspect");
        });
    }
}

// Test domain types for constrained action tests

public class TestAccount
{
    public string Id { get; set; } = "";
    public string Status { get; set; } = "active";
    public decimal Balance { get; set; }
}

public class TestTransaction
{
    public string TransactionId { get; set; } = "";
    public string AccountId { get; set; } = "";
    public decimal Amount { get; set; }
}

public class TestCloseAccountRequest
{
    public string Reason { get; set; } = "";
}

public class TestCloseAccountResult
{
    public bool Success { get; set; }
}

/// <summary>
/// A test domain ontology with actions that have preconditions, used to verify
/// constraint summary generation in OntologyToolDiscovery.
/// </summary>
public class ConstrainedDomainOntology : DomainOntology
{
    public override string DomainName => "banking";

    // In the lambda passed to Object:
    // Action with 2 hard constraints and 1 soft constraint
    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<TestAccount>(obj =>
        {
            obj.Key(a => a.Id);
            obj.Property(a => a.Status).Required();
            obj.Property(a => a.Balance);
            obj.HasMany<TestTransaction>("Transactions");

            obj.Action("close_account")
                .Description("Close the account permanently")
                .Accepts<TestCloseAccountRequest>()
                .Returns<TestCloseAccountResult>()
                .Requires(a => a.Status == "active")
                .RequiresLink("Transactions")
                .RequiresSoft(a => a.Balance == 0);
        });

        builder.Object<TestTransaction>(obj =>
        {
            obj.Key(t => t.TransactionId);
            obj.Property(t => t.Amount).Required();
            obj.HasOne<TestAccount>("Account");
        });
    }
}
