// Copyright (c) Levelup Software. All rights reserved.

using Bifrost.Ontology.Actions;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Query;

namespace Bifrost.Ontology.Tests.Query;

// --- Test domain models for constraint report tests ---

public enum ReportTestStatus
{
    Pending,
    Active,
    Closed,
}

public record ReportItem(
    Guid Id,
    string Name,
    decimal Quantity,
    ReportTestStatus Status);

public record ReportTarget(Guid Id, string Label);

public class ConstraintReportOntology : DomainOntology
{
    public override string DomainName => "report-test";

    // In the lambda passed to Object:
    // Action with no preconditions
    //
    // Action with hard property predicate
    //
    // Action with hard Quantity > 0 constraint
    //
    // Action with soft link constraint
    //
    // Action with mixed constraints: hard Status + soft Quantity
    //
    // Action with hard constraint that will be unsatisfied
    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<ReportTarget>(obj =>
        {
            obj.Key(t => t.Id);
            obj.Property(t => t.Label);
        });

        builder.Object<ReportItem>(obj =>
        {
            obj.Key(i => i.Id);
            obj.Property(i => i.Name).Required();
            obj.Property(i => i.Quantity);
            obj.Property(i => i.Status);
            obj.HasMany<ReportTarget>("Targets");

            obj.Action("Create")
                .Description("Create a new item");

            obj.Action("Activate")
                .Description("Activate the item")
                .Requires(i => i.Status == ReportTestStatus.Pending);

            obj.Action("Ship")
                .Description("Ship the item")
                .Requires(i => i.Quantity > 0);

            obj.Action("Audit")
                .Description("Audit the item")
                .RequiresLinkSoft("Targets");

            obj.Action("Archive")
                .Description("Archive the item")
                .Requires(i => i.Status == ReportTestStatus.Active)
                .RequiresSoft(i => i.Quantity > 0);

            obj.Action("Close")
                .Description("Close the item")
                .Requires(i => i.Status == ReportTestStatus.Active)
                .RequiresLink("Targets");
        });
    }
}

public static class ReportTestGraphFactory
{
    public static OntologyGraph Build()
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain<ConstraintReportOntology>();
        return graphBuilder.Build();
    }

    public static IOntologyQuery CreateQueryService()
    {
        return new OntologyQueryService(Build());
    }
}

// --- Tests ---

public class ActionConstraintReportTests
{
    [Test]
    public async Task GetActionConstraintReport_AllSatisfied_IsAvailableTrue()
    {
        var query = ReportTestGraphFactory.CreateQueryService();
        var knownProps = new ActionFacts(
            properties: new Dictionary<string, PredicateLiteral>
            {
                ["Status"] = PredicateLiteral.Enum(ReportTestStatus.Active),
            },
            links: new Dictionary<string, bool> { ["Targets"] = true });

        var reports = query.GetActionConstraintReport("ReportItem", knownProps);

        var closeReport = reports.Single(r => r.Action.Name == "Close");
        await Assert.That(closeReport.IsAvailable).IsTrue();
        await Assert.That(closeReport.Constraints.All(c => c.IsSatisfied)).IsTrue();
    }

    [Test]
    public async Task GetActionConstraintReport_PropertyPredicateUnsatisfied_HasFailureReason()
    {
        var query = ReportTestGraphFactory.CreateQueryService();
        var knownProps = new ActionFacts(properties: new Dictionary<string, PredicateLiteral>
        {
            ["Quantity"] = PredicateLiteral.Decimal(0m),
        });

        var reports = query.GetActionConstraintReport("ReportItem", knownProps);

        var shipReport = reports.Single(r => r.Action.Name == "Ship");
        var unsatisfied = shipReport.Constraints.Single(c => !c.IsSatisfied);
        await Assert.That(unsatisfied.FailureReason).IsNotNull();
        await Assert.That(unsatisfied.FailureReason!).Contains("Quantity");
    }

    [Test]
    public async Task GetActionConstraintReport_PropertyPredicateUnsatisfied_HasExpectedShape()
    {
        var query = ReportTestGraphFactory.CreateQueryService();
        var knownProps = new ActionFacts(properties: new Dictionary<string, PredicateLiteral>
        {
            ["Quantity"] = PredicateLiteral.Decimal(0m),
        });

        var reports = query.GetActionConstraintReport("ReportItem", knownProps);

        var shipReport = reports.Single(r => r.Action.Name == "Ship");
        var unsatisfied = shipReport.Constraints.Single(c => !c.IsSatisfied);
        await Assert.That(unsatisfied.ExpectedShape).IsNotNull();
        await Assert.That(unsatisfied.ExpectedShape!.ContainsKey("Quantity")).IsTrue();
    }

    // No knownProperties at all -- soft link constraint is unknown
    //
    // Soft constraint not satisfied but action still available
    [Test]
    public async Task GetActionConstraintReport_LinkExistsUnknown_SoftConstraintStillAvailable()
    {
        var query = ReportTestGraphFactory.CreateQueryService();

        var reports = query.GetActionConstraintReport("ReportItem");

        var auditReport = reports.Single(r => r.Action.Name == "Audit");
        await Assert.That(auditReport.IsAvailable).IsTrue();
        await Assert.That(auditReport.Constraints[0].Strength).IsEqualTo(ConstraintStrength.Soft);
        await Assert.That(auditReport.Constraints[0].TruthValue)
            .IsEqualTo(PredicateTruthValue.Indeterminate);
    }

    [Test]
    public async Task GetActionConstraintReport_NoPreconditions_AllAvailable()
    {
        var query = ReportTestGraphFactory.CreateQueryService();

        var reports = query.GetActionConstraintReport("ReportItem");

        var createReport = reports.Single(r => r.Action.Name == "Create");
        await Assert.That(createReport.IsAvailable).IsTrue();
        await Assert.That(createReport.Constraints).IsEmpty();
    }

    // Hard constraint (Status == Active) satisfied, soft (Quantity > 0) unsatisfied
    [Test]
    public async Task GetActionConstraintReport_MultipleConstraints_PartialSatisfaction()
    {
        var query = ReportTestGraphFactory.CreateQueryService();
        var knownProps = new ActionFacts(properties: new Dictionary<string, PredicateLiteral>
        {
            ["Status"] = PredicateLiteral.Enum(ReportTestStatus.Active),
            ["Quantity"] = PredicateLiteral.Decimal(0m),
        });

        var reports = query.GetActionConstraintReport("ReportItem", knownProps);

        var archiveReport = reports.Single(r => r.Action.Name == "Archive");
        await Assert.That(archiveReport.IsAvailable).IsTrue();

        var satisfied = archiveReport.Constraints.Where(c => c.IsSatisfied).ToList();
        var unsatisfied = archiveReport.Constraints.Where(c => !c.IsSatisfied).ToList();
        await Assert.That(satisfied.Count).IsEqualTo(1);
        await Assert.That(unsatisfied.Count).IsEqualTo(1);
        await Assert.That(unsatisfied[0].Strength).IsEqualTo(ConstraintStrength.Soft);
    }

    [Test]
    public async Task GetActionConstraintReport_UnknownType_ReturnsEmpty()
    {
        var query = ReportTestGraphFactory.CreateQueryService();

        var reports = query.GetActionConstraintReport("NonExistentType");

        await Assert.That(reports).IsEmpty();
    }

    // Close requires Status == Active (hard) -- Pending doesn't match
    [Test]
    public async Task GetActionConstraintReport_HardConstraintUnsatisfied_IsAvailableFalse()
    {
        var query = ReportTestGraphFactory.CreateQueryService();
        var knownProps = new ActionFacts(properties: new Dictionary<string, PredicateLiteral>
        {
            ["Status"] = PredicateLiteral.Enum(ReportTestStatus.Pending),
        });

        var reports = query.GetActionConstraintReport("ReportItem", knownProps);

        var closeReport = reports.Single(r => r.Action.Name == "Close");
        await Assert.That(closeReport.IsAvailable).IsFalse();

        var hardUnsatisfied = closeReport.Constraints
            .Where(c => !c.IsSatisfied && c.Strength == ConstraintStrength.Hard)
            .ToList();
        await Assert.That(hardUnsatisfied.Count).IsGreaterThanOrEqualTo(1);
    }

    [Test]
    public async Task GetCandidateActions_UnknownHardFact_IsIndeterminateAndRemainsValid()
    {
        var query = ReportTestGraphFactory.CreateQueryService();
        var facts = new ActionFacts(properties: new Dictionary<string, PredicateLiteral>
        {
            ["Status"] = PredicateLiteral.Enum(ReportTestStatus.Active),
        });

        var candidates = query.GetCandidateActions("ReportItem", facts);
        var valid = query.GetValidActions("ReportItem", facts);

        var close = candidates.Single(candidate => candidate.Action.Name == "Close");
        await Assert.That(close.Availability).IsEqualTo(ActionAvailability.Indeterminate);
        await Assert.That(valid.Select(action => action.Name)).Contains("Close");
    }

    [Test]
    public async Task GetCandidateActions_ProvenUnavailableActionIsExcludedButConstraintReportRetainsIt()
    {
        var query = ReportTestGraphFactory.CreateQueryService();
        var facts = new ActionFacts(
            properties: new Dictionary<string, PredicateLiteral>
            {
                ["Status"] = PredicateLiteral.Enum(ReportTestStatus.Pending),
            },
            links: new Dictionary<string, bool> { ["Targets"] = false });

        var candidates = query.GetCandidateActions("ReportItem", facts);
        var reports = query.GetActionConstraintReport("ReportItem", facts);

        await Assert.That(candidates.Select(candidate => candidate.Action.Name))
            .DoesNotContain("Close");
        await Assert.That(reports.Single(report => report.Action.Name == "Close").Availability)
            .IsEqualTo(ActionAvailability.Unavailable);
    }

    /// <summary>
    /// Verifies that the domain-qualified record forms give the same results as the simple-name forms.
    /// </summary>
    [Test]
    public async Task DomainQualifiedRecordForms_MatchSimpleNameForms()
    {
        var query = ReportTestGraphFactory.CreateQueryService();
        var type = new OntologyNodeRef { Domain = "report-test", ObjectTypeName = "ReportItem" };

        var byRecord = query.GetActionConstraintReport(type).Select(report => (report.Action.Name, report.Availability));
        var byName = query.GetActionConstraintReport("ReportItem").Select(report => (report.Action.Name, report.Availability));
        await Assert.That(byRecord).IsEquivalentTo(byName);
        await Assert.That(query.GetCandidateActions(type).Select(candidate => candidate.Action.Name))
            .IsEquivalentTo(query.GetCandidateActions("ReportItem").Select(candidate => candidate.Action.Name));
        await Assert.That(query.GetActionConstraintReport(type with { Domain = "other" })).IsEmpty();
    }

    /// <summary>
    /// Verifies that principal-aware discovery refuses a target without an instance key.
    /// </summary>
    [Test]
    public async Task GetCandidateActionsAsync_TargetWithoutKey_ThrowsForTarget()
    {
        var query = ReportTestGraphFactory.CreateQueryService();
        var type = new OntologyNodeRef { Domain = "report-test", ObjectTypeName = "ReportItem" };

        var refused = await Assert.ThrowsAsync<ArgumentException>(async () =>
            await query.GetCandidateActionsAsync(new ActionPrincipal("User", "user-1"), type));
        await Assert.That(refused!.ParamName).IsEqualTo("target");
    }
}
