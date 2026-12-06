using System.Numerics;

using Strategos.Ontology.Descriptors;

namespace Strategos.Ontology.Tests.Descriptors;

/// <summary>
/// Regression and soundness tests for <see cref="ActionCalculusProofKernel"/> and <see cref="ActionFrame"/>.
/// </summary>
public sealed class ActionCalculusProofKernelTests
{
    private static readonly ActionSubject Subject = new("kernel", "Order");
    private static readonly AuthorityLattice EmptyLattice = new([], []);

    [Test]
    public async Task ActionFrame_ThreeOrMoreResourcesContainingNull_ThrowsAtConstruction()
    {
        var first = ActionResource.Property("Alpha");
        var third = ActionResource.Property("Gamma");

        await Assert.That(() => new ActionFrame([first, null!, third]))
            .Throws<NullReferenceException>();
        await Assert.That(() => new ActionFrame(YieldWithNull(first, third)))
            .Throws<NullReferenceException>();
    }

    [Test]
    public async Task MultiVariableSeam_WithSharedSubformulasAndNeedleCounterexample_PreservesExactSoundness()
    {
        var sharedSubtreeA = ActionPredicate.All(
            IntProp("D0", PredicateComparisonOperator.GreaterThanOrEqual, 0),
            IntProp("D0", PredicateComparisonOperator.LessThanOrEqual, 3),
            IntProp("D1", PredicateComparisonOperator.GreaterThanOrEqual, 0),
            IntProp("D1", PredicateComparisonOperator.LessThanOrEqual, 3));
        var sharedSubtreeB = ActionPredicate.All(
            IntProp("D2", PredicateComparisonOperator.GreaterThanOrEqual, 0),
            IntProp("D2", PredicateComparisonOperator.LessThanOrEqual, 3),
            IntProp("D3", PredicateComparisonOperator.GreaterThanOrEqual, 0),
            IntProp("D3", PredicateComparisonOperator.LessThanOrEqual, 3));
        var sharedSubtreeC = ActionPredicate.All(
            StringProp("Region", PredicateComparisonOperator.Equal, "us-east"),
            ActionPredicate.LinkExists("customer"));

        var upstreamEnsures = ActionPredicate.All(
            sharedSubtreeA,
            sharedSubtreeB,
            sharedSubtreeC,
            ActionPredicate.Any(
                IntProp("D0", PredicateComparisonOperator.Equal, 0),
                IntProp("D0", PredicateComparisonOperator.Equal, 1),
                IntProp("D0", PredicateComparisonOperator.Equal, 2),
                IntProp("D0", PredicateComparisonOperator.Equal, 3)),
            ActionPredicate.Any(
                IntProp("D1", PredicateComparisonOperator.Equal, 0),
                IntProp("D1", PredicateComparisonOperator.Equal, 1),
                IntProp("D1", PredicateComparisonOperator.Equal, 2),
                IntProp("D1", PredicateComparisonOperator.Equal, 3)),
            ActionPredicate.Any(
                IntProp("D2", PredicateComparisonOperator.Equal, 0),
                IntProp("D2", PredicateComparisonOperator.Equal, 1),
                IntProp("D2", PredicateComparisonOperator.Equal, 2),
                IntProp("D2", PredicateComparisonOperator.Equal, 3)),
            ActionPredicate.Any(
                IntProp("D3", PredicateComparisonOperator.Equal, 0),
                IntProp("D3", PredicateComparisonOperator.Equal, 1),
                IntProp("D3", PredicateComparisonOperator.Equal, 2),
                IntProp("D3", PredicateComparisonOperator.Equal, 3)));

        var upstream = new ActionDescriptor(Subject, "produce", "produce")
        {
            Ensures = [new ActionGuarantee(upstreamEnsures)],
            TouchedResources =
            [
                ActionResource.Property("D0"),
                ActionResource.Property("D1"),
                ActionResource.Property("D2"),
                ActionResource.Property("D3"),
                ActionResource.Property("Region"),
                ActionResource.Link("customer"),
            ],
        };

        var validDownstream = new ActionDescriptor(Subject, "consume-valid", "consume-valid")
        {
            Preconditions =
            [
                new ActionPrecondition(
                    ActionPredicate.All(sharedSubtreeA, sharedSubtreeB, sharedSubtreeC),
                    "valid-bounds"),
            ],
        };

        var needleForbidden = ActionPredicate.Not(ActionPredicate.All(
            IntProp("D0", PredicateComparisonOperator.Equal, 3),
            IntProp("D1", PredicateComparisonOperator.Equal, 2),
            IntProp("D2", PredicateComparisonOperator.Equal, 3),
            IntProp("D3", PredicateComparisonOperator.Equal, 1)));
        var needleDownstream = new ActionDescriptor(Subject, "consume-needle", "consume-needle")
        {
            Preconditions =
            [
                new ActionPrecondition(
                    ActionPredicate.All(sharedSubtreeA, sharedSubtreeB, needleForbidden),
                    "exclude-single-corner"),
            ],
        };

        var proven = ActionCalculus.AnalyzeSequential(EmptyLattice, upstream, validDownstream);
        var refuted = ActionCalculus.AnalyzeSequential(EmptyLattice, upstream, needleDownstream);

        await Assert.That(proven.Status).IsEqualTo(ActionCompositionAnalysisStatus.Proven);
        await Assert.That(refuted.Status).IsEqualTo(ActionCompositionAnalysisStatus.Refuted);
        await Assert.That(refuted.Seams).HasCount().EqualTo(1);
        await Assert.That(refuted.Seams[0].Counterexample).IsNotEmpty();
    }

    [Test]
    public async Task TryForget_LargeStringLiteralDuplicatedAcrossDomainCells_ExceedsProjectionBudget()
    {
        var largePayload = new string('x', 40_000);
        var scoreBranches = Enumerable.Range(0, 30)
            .Select(index => ActionPredicate.All(
                IntProp("Score", PredicateComparisonOperator.Equal, index),
                IntProp($"Guard{index}", PredicateComparisonOperator.Equal, 1)))
            .ToArray();
        var coupledRequirement = ActionPredicate.Any(
        [
            .. scoreBranches,
            StringProp("Payload", PredicateComparisonOperator.Equal, largePayload),
        ]);

        var action = new ActionDescriptor(Subject, "project-heavy-literal", "project-heavy-literal")
        {
            Preconditions = [new ActionPrecondition(coupledRequirement, coupledRequirement.Expression)],
            TouchedResources = [ActionResource.Property("Score")],
        };

        var analysis = ActionCalculus.AnalyzeSequential(EmptyLattice, action);

        await Assert.That(analysis.Status).IsEqualTo(ActionCompositionAnalysisStatus.Invalid);
        await Assert.That(analysis.Errors[0]).Contains("expansion budget");
    }

    [Test]
    public async Task AnalyzeAction_NegatedEffectiveGuaranteeExceedingSearchBudget_ReturnsInvalid()
    {
        var contradiction = BuildExpensiveUnsatisfiableFormula();
        var tautology = ActionPredicate.Not(contradiction);

        var action = new ActionDescriptor(Subject, "unclassifiable-effective-guarantee", "unclassifiable-effective-guarantee")
        {
            Preconditions = [new ActionPrecondition(tautology, tautology.Expression)],
            Ensures = [],
            TouchedResources = [],
        };

        var analysis = ActionCalculus.AnalyzeSequential(EmptyLattice, action);

        await Assert.That(analysis.Status).IsEqualTo(ActionCompositionAnalysisStatus.Invalid);
        await Assert.That(analysis.Errors[0]).Contains("search budget");
    }

    [Test]
    public async Task AnalyzeInverse_WhenDerivedInverseExceedsBudget_ReturnsInvalidInsteadOfMissing()
    {
        var contradiction = BuildExpensiveUnsatisfiableFormula();
        var tautologyOverUnwritten = ActionPredicate.Not(contradiction);

        var forwardAction = new ActionDescriptor(Subject, "forward-with-expensive-derived-inverse", "forward")
        {
            Preconditions = [new ActionPrecondition(tautologyOverUnwritten, tautologyOverUnwritten.Expression)],
            Ensures = [new ActionGuarantee(IntProp("WrittenFlag", PredicateComparisonOperator.Equal, 1))],
            TouchedResources = [ActionResource.Property("WrittenFlag")],
            CompensatingActionName = "missing-inverse",
        };

        var forwardStandalone = ActionCalculus.AnalyzeSequential(EmptyLattice, forwardAction);
        var inverseAnalysis = ActionCalculus.AnalyzeInverse(forwardAction, authoredInverse: null, EmptyLattice);

        await Assert.That(forwardStandalone.Status).IsEqualTo(ActionCompositionAnalysisStatus.Proven);
        await Assert.That(inverseAnalysis.Status).IsEqualTo(ActionInverseAnalysisStatus.Invalid);
        await Assert.That(inverseAnalysis.Failures[0].Obligation).IsEqualTo(ActionInverseObligation.ForwardContract);
        await Assert.That(inverseAnalysis.Failures[0].Message).Contains("search budget");
    }

    [Test]
    public async Task AnalyzeAction_SingleComparisonExceedingSearchBudget_ReturnsInvalid()
    {
        var oversizedLiteral = new string('z', 4_500_000);
        var oversizedPrecondition = StringProp("Payload", PredicateComparisonOperator.Equal, oversizedLiteral);

        var action = new ActionDescriptor(Subject, "oversized-single-comparison", "oversized-single-comparison")
        {
            Preconditions = [new ActionPrecondition(oversizedPrecondition, "Payload == <oversized>")],
            Ensures = [],
            TouchedResources = [],
        };

        var analysis = ActionCalculus.AnalyzeSequential(EmptyLattice, action);

        await Assert.That(analysis.Status).IsEqualTo(ActionCompositionAnalysisStatus.Invalid);
        await Assert.That(analysis.Errors[0]).Contains("search budget");
    }

    private static IEnumerable<ActionResource> YieldWithNull(ActionResource first, ActionResource third)
    {
        yield return first;
        yield return null!;
        yield return third;
    }

    private static ActionPredicate BuildExpensiveUnsatisfiableFormula()
    {
        var clauses = new List<ActionPredicate>();
        for (var i = 0; i < 5; i++)
        {
            var prefixVar = $"A{i}";
            clauses.Add(ActionPredicate.Any(
                IntProp("Z", PredicateComparisonOperator.Equal, 0),
                IntProp(prefixVar, PredicateComparisonOperator.Equal, 0),
                IntProp(prefixVar, PredicateComparisonOperator.Equal, 1),
                IntProp(prefixVar, PredicateComparisonOperator.Equal, 2),
                IntProp(prefixVar, PredicateComparisonOperator.Equal, 3),
                IntProp(prefixVar, PredicateComparisonOperator.Equal, 4)));
        }

        clauses.Add(IntProp("Z", PredicateComparisonOperator.Equal, 0));
        clauses.Add(IntProp("Z", PredicateComparisonOperator.Equal, 1));
        return ActionPredicate.All(clauses);
    }

    private static ActionPredicate IntProp(
        string name,
        PredicateComparisonOperator op,
        int value) => ActionPredicate.Property(
            new PredicatePropertyReference(name, PredicateScalarKind.Integer),
            op,
            PredicateLiteral.Integer(new BigInteger(value)));

    private static ActionPredicate StringProp(
        string name,
        PredicateComparisonOperator op,
        string value) => ActionPredicate.Property(
            new PredicatePropertyReference(name, PredicateScalarKind.String),
            op,
            PredicateLiteral.String(value));
}
