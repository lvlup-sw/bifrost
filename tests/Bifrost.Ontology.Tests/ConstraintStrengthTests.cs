// =============================================================================
// <copyright file="ConstraintStrengthTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Ontology.Builder;
using Strategos.Ontology.Actions;
using Strategos.Ontology.Descriptors;
using Strategos.Ontology.Query;

namespace Strategos.Ontology.Tests;

// --- Test domain models for constraint strength tests ---

public enum ConstraintTestStatus
{
    Pending,
    Active,
    Complete,
}

public record ConstraintOrder(
    Guid Id,
    string Symbol,
    decimal Quantity,
    ConstraintTestStatus Status);

public record ConstraintTarget(Guid Id, string Name);

public class ConstraintStrengthOntology : DomainOntology
{
    public override string DomainName => "test";

    // In the lambda passed to Object:
    // Hard constraint: must be Active
    //
    // Soft constraint: prefer Quantity > 0 but don't block
    //
    // Mixed: hard Status check, soft Quantity check
    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<ConstraintTarget>(obj =>
        {
            obj.Key(t => t.Id);
            obj.Property(t => t.Name);
        });

        builder.Object<ConstraintOrder>(obj =>
        {
            obj.Key(o => o.Id);
            obj.Property(o => o.Symbol).Required();
            obj.Property(o => o.Quantity);
            obj.Property(o => o.Status);
            obj.HasMany<ConstraintTarget>("Targets");

            obj.Action("Execute")
                .Description("Execute the order")
                .Requires(o => o.Status == ConstraintTestStatus.Active)
                .RequiresLink("Targets");

            obj.Action("Review")
                .Description("Review the order")
                .RequiresSoft(o => o.Quantity > 0)
                .RequiresLinkSoft("Targets");

            obj.Action("Modify")
                .Description("Modify the order")
                .Requires(o => o.Status == ConstraintTestStatus.Active)
                .RequiresSoft(o => o.Quantity > 0);
        });
    }
}

// --- Tests ---

public class ConstraintStrengthTests
{
    private static readonly ActionSubject Subject = new("test", "ConstraintOrder");

    [Test]
    public async Task RequiresSoft_SetsConstraintStrengthToSoft()
    {
        var builder = new ActionBuilder<ConstraintOrder>("Review", Subject);
        builder.RequiresSoft(o => o.Quantity > 0);

        var descriptor = builder.Build();

        await Assert.That(descriptor.Preconditions[0].Strength).IsEqualTo(ConstraintStrength.Soft);
    }

    [Test]
    public async Task Requires_DefaultStrength_IsHard()
    {
        var builder = new ActionBuilder<ConstraintOrder>("Execute", Subject);
        builder.Requires(o => o.Status == ConstraintTestStatus.Active);

        var descriptor = builder.Build();

        await Assert.That(descriptor.Preconditions[0].Strength).IsEqualTo(ConstraintStrength.Hard);
    }

    [Test]
    public async Task RequiresLinkSoft_SetsConstraintStrengthToSoft()
    {
        var builder = new ActionBuilder<ConstraintOrder>("Review", Subject);
        builder.RequiresLinkSoft("Targets");

        var descriptor = builder.Build();

        await Assert.That(descriptor.Preconditions[0].Strength).IsEqualTo(ConstraintStrength.Soft);
    }

    // Quantity = 0, no Targets -- soft constraints unsatisfied
    //
    // No "Targets" -- soft link constraint also unsatisfied
    //
    // Review should still be included because its constraints are all soft
    [Test]
    public async Task GetValidActions_SoftConstraintUnsatisfied_StillIncludesAction()
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain<ConstraintStrengthOntology>();
        var graph = graphBuilder.Build();
        var query = new OntologyQueryService(graph);

        var knownProps = new ActionFacts(new Dictionary<string, PredicateLiteral>
        {
            ["Quantity"] = PredicateLiteral.Decimal(0m),
        });

        var actions = query.GetValidActions("ConstraintOrder", knownProps);
        var names = actions.Select(a => a.Name).ToList();

        await Assert.That(names).Contains("Review");
    }

    // Status is Pending, no Targets -- hard constraints unsatisfied
    //
    // Execute requires hard Status==Active, which is not satisfied
    [Test]
    public async Task GetValidActions_HardConstraintUnsatisfied_FiltersAction()
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain<ConstraintStrengthOntology>();
        var graph = graphBuilder.Build();
        var query = new OntologyQueryService(graph);

        var knownProps = new ActionFacts(new Dictionary<string, PredicateLiteral>
        {
            ["Status"] = PredicateLiteral.Enum(
                nameof(ConstraintTestStatus),
                nameof(ConstraintTestStatus.Pending)),
        });

        var actions = query.GetValidActions("ConstraintOrder", knownProps);
        var names = actions.Select(a => a.Name).ToList();

        await Assert.That(names).DoesNotContain("Execute");
    }

    // Status Active (hard satisfied), Quantity = 0 (soft unsatisfied)
    //
    // Modify: hard Status==Active (satisfied), soft Quantity>0 (unsatisfied but ignored)
    [Test]
    public async Task GetValidActions_MixedConstraints_OnlyHardFilters()
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain<ConstraintStrengthOntology>();
        var graph = graphBuilder.Build();
        var query = new OntologyQueryService(graph);

        var knownProps = new ActionFacts(new Dictionary<string, PredicateLiteral>
        {
            ["Status"] = PredicateLiteral.Enum(
                nameof(ConstraintTestStatus),
                nameof(ConstraintTestStatus.Active)),
            ["Quantity"] = PredicateLiteral.Decimal(0m),
        });

        var actions = query.GetValidActions("ConstraintOrder", knownProps);
        var names = actions.Select(a => a.Name).ToList();

        await Assert.That(names).Contains("Modify");
    }
}
