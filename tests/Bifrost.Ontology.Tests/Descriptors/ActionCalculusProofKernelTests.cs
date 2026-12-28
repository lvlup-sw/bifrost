using System.Numerics;

using Bifrost.Ontology.Descriptors;

namespace Bifrost.Ontology.Tests.Descriptors;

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

    [Test]
    public async Task CdclSolver_PrefixDisjunctionsWithDirectContradiction_ResolvesWithoutBudgetExhaustion()
    {
        var clauses = new List<ActionPredicate>();
        for (var i = 0; i < 16; i++)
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
        var contradiction = ActionPredicate.All(clauses);
        var tautology = ActionPredicate.Not(contradiction);

        var action = new ActionDescriptor(Subject, "cdcl-unit-contradiction", "cdcl-unit-contradiction")
        {
            Preconditions = [new ActionPrecondition(tautology, tautology.Expression)],
            Ensures = [],
            TouchedResources = [],
        };

        var analysis = ActionCalculus.AnalyzeSequential(EmptyLattice, action);

        await Assert.That(analysis.Status).IsEqualTo(ActionCompositionAnalysisStatus.Proven);
    }

    [Test]
    public async Task CdclSolver_CombinatorialDiamond32Branches_ProvesValidAndRefutesBrokenBranch()
    {
        const int branches = 32;
        var upstreamClauses = new List<ActionPredicate>(branches + 4)
        {
            StringProp("Status", PredicateComparisonOperator.Equal, "Approved"),
            ActionPredicate.LinkExists("Reviewer"),
            IntProp("RiskTier", PredicateComparisonOperator.GreaterThanOrEqual, 1),
            IntProp("RiskTier", PredicateComparisonOperator.LessThanOrEqual, 3),
        };
        var touched = new List<ActionResource>((branches * 2) + 3)
        {
            ActionResource.Property("Status"),
            ActionResource.Link("Reviewer"),
            ActionResource.Property("RiskTier"),
        };

        for (var b = 0; b < branches; b++)
        {
            touched.Add(ActionResource.Property($"Mode_{b:D2}"));
            touched.Add(ActionResource.Property($"Limit_{b:D2}"));
            upstreamClauses.Add(ActionPredicate.Any(
                ActionPredicate.All(
                    IntProp($"Mode_{b:D2}", PredicateComparisonOperator.Equal, 1),
                    IntProp($"Limit_{b:D2}", PredicateComparisonOperator.GreaterThanOrEqual, 100),
                    IntProp("RiskTier", PredicateComparisonOperator.LessThanOrEqual, 2)),
                ActionPredicate.All(
                    IntProp($"Mode_{b:D2}", PredicateComparisonOperator.Equal, 2),
                    IntProp($"Limit_{b:D2}", PredicateComparisonOperator.GreaterThanOrEqual, 500),
                    IntProp("RiskTier", PredicateComparisonOperator.Equal, 3))));
        }

        var upstream = new ActionDescriptor(Subject, "diamond-upstream", "diamond-upstream")
        {
            Ensures = [new ActionGuarantee(ActionPredicate.All(upstreamClauses))],
            TouchedResources = touched,
        };

        var validDownstreamClauses = new List<ActionPredicate>(branches + 2)
        {
            StringProp("Status", PredicateComparisonOperator.Equal, "Approved"),
            ActionPredicate.LinkExists("Reviewer"),
        };
        for (var b = 0; b < branches; b++)
        {
            validDownstreamClauses.Add(IntProp($"Limit_{b:D2}", PredicateComparisonOperator.GreaterThanOrEqual, 100));
        }

        var validDownstream = new ActionDescriptor(Subject, "diamond-valid", "diamond-valid")
        {
            Preconditions = [new ActionPrecondition(ActionPredicate.All(validDownstreamClauses), "all-limits-at-least-100")],
        };

        var brokenDownstreamClauses = new List<ActionPredicate>(validDownstreamClauses)
        {
            IntProp("Limit_31", PredicateComparisonOperator.GreaterThanOrEqual, 250),
        };
        var brokenDownstream = new ActionDescriptor(Subject, "diamond-broken", "diamond-broken")
        {
            Preconditions = [new ActionPrecondition(ActionPredicate.All(brokenDownstreamClauses), "branch-31-too-strict")],
        };

        var proven = ActionCalculus.AnalyzeSequential(EmptyLattice, upstream, validDownstream);
        var refuted = ActionCalculus.AnalyzeSequential(EmptyLattice, upstream, brokenDownstream);

        await Assert.That(proven.Status).IsEqualTo(ActionCompositionAnalysisStatus.Proven);
        await Assert.That(refuted.Status).IsEqualTo(ActionCompositionAnalysisStatus.Refuted);
        await Assert.That(refuted.Seams[0].Counterexample).IsNotEmpty();
    }

    [Test]
    public async Task CdclSolver_TheoryPropagationAnd1UipBackjump_PrunesIrrelevantChoicesAndMinimizesWitness()
    {
        var noiseChoices = new List<ActionPredicate>(20);
        var touched = new List<ActionResource>(24)
        {
            ActionResource.Property("Gate"),
            ActionResource.Property("State"),
            ActionResource.Property("Outcome"),
        };

        for (var i = 0; i < 20; i++)
        {
            touched.Add(ActionResource.Property($"Noise_{i:D2}"));
            noiseChoices.Add(ActionPredicate.Any(
                IntProp($"Noise_{i:D2}", PredicateComparisonOperator.Equal, 0),
                IntProp($"Noise_{i:D2}", PredicateComparisonOperator.NotEqual, 0)));
        }

        var upstreamGuarantee = ActionPredicate.All(
        [
            ActionPredicate.Any(
                ActionPredicate.All(
                [
                    IntProp("Gate", PredicateComparisonOperator.Equal, 1),
                    .. noiseChoices,
                ]),
                IntProp("Gate", PredicateComparisonOperator.Equal, 2)),
            ActionPredicate.Any(
                IntProp("Gate", PredicateComparisonOperator.NotEqual, 1),
                StringProp("State", PredicateComparisonOperator.Equal, "Alpha")),
            ActionPredicate.Any(
                IntProp("Gate", PredicateComparisonOperator.NotEqual, 2),
                StringProp("State", PredicateComparisonOperator.Equal, "Beta")),
            ActionPredicate.Any(
                StringProp("State", PredicateComparisonOperator.NotEqual, "Alpha"),
                IntProp("Outcome", PredicateComparisonOperator.Equal, 10)),
            ActionPredicate.Any(
                StringProp("State", PredicateComparisonOperator.NotEqual, "Beta"),
                IntProp("Outcome", PredicateComparisonOperator.Equal, 10)),
        ]);

        var upstream = new ActionDescriptor(Subject, "theory-upstream", "theory-upstream")
        {
            Ensures = [new ActionGuarantee(upstreamGuarantee)],
            TouchedResources = touched,
        };

        var validDownstream = new ActionDescriptor(Subject, "theory-valid", "theory-valid")
        {
            Preconditions = [new ActionPrecondition(IntProp("Outcome", PredicateComparisonOperator.Equal, 10), "outcome-10")],
        };

        var refutedDownstream = new ActionDescriptor(Subject, "theory-refuted", "theory-refuted")
        {
            Preconditions = [new ActionPrecondition(StringProp("State", PredicateComparisonOperator.Equal, "Alpha"), "must-be-alpha")],
        };

        var proven = ActionCalculus.AnalyzeSequential(EmptyLattice, upstream, validDownstream);
        var refuted = ActionCalculus.AnalyzeSequential(EmptyLattice, upstream, refutedDownstream);

        await Assert.That(proven.Status).IsEqualTo(ActionCompositionAnalysisStatus.Proven);
        await Assert.That(refuted.Status).IsEqualTo(ActionCompositionAnalysisStatus.Refuted);
        var counterexampleResources = refuted.Seams[0].Counterexample.Select(static f => f.Resource).ToArray();
        await Assert.That(counterexampleResources).DoesNotContain("property|Noise_00");
        await Assert.That(counterexampleResources).Contains("property|State");
    }

    private static IEnumerable<ActionResource> YieldWithNull(ActionResource first, ActionResource third)
    {
        yield return first;
        yield return null!;
        yield return third;
    }

    private static ActionPredicate BuildExpensiveUnsatisfiableFormula()
    {
        const int pigeons = 11;
        const int holes = 10;
        var clauses = new List<ActionPredicate>(pigeons + (pigeons * (pigeons - 1) / 2 * holes));

        for (var p = 0; p < pigeons; p++)
        {
            var holeChoices = new ActionPredicate[holes];
            for (var h = 0; h < holes; h++)
            {
                holeChoices[h] = IntProp($"P{p:D2}", PredicateComparisonOperator.Equal, h);
            }

            clauses.Add(ActionPredicate.Any(holeChoices));
        }

        for (var h = 0; h < holes; h++)
        {
            ProcessPigeons(clauses, h);
        }

        return ActionPredicate.All(clauses);

        static void ProcessPigeons(List<ActionPredicate> clauses, int h)
        {
            for (var p1 = 0; p1 < pigeons; p1++)
            {
                for (var p2 = p1 + 1; p2 < pigeons; p2++)
                {
                    clauses.Add(ActionPredicate.Any(
                        IntProp($"P{p1:D2}", PredicateComparisonOperator.NotEqual, h),
                        IntProp($"P{p2:D2}", PredicateComparisonOperator.NotEqual, h)));
                }
            }
        }
    }

    /// <summary>
    /// A cancellation during an analysis surfaces as a cancellation, and the scratch buffers that it returns to the
    /// pool leave no trace: the same analysis then gives its verdict. The formula has more resources than one mask
    /// word holds and thousands of literals, so most of the work is the collection of the domains.
    /// </summary>
    [Test]
    public async Task CancellationDuringDomainCollection_KeepsTheNextAnalysisExact()
    {
        const int resources = 80;
        const int values = 12;
        var clauses = Enumerable.Range(0, resources - 1)
            .SelectMany(index => Enumerable.Range(0, values).Select(value => ActionPredicate.Any(
                IntProp($"C{index:D2}", PredicateComparisonOperator.NotEqual, value),
                IntProp($"C{index + 1:D2}", PredicateComparisonOperator.NotEqual, value))))
            .ToArray();
        var upstream = new ActionDescriptor(Subject, "produce-chain", "produce-chain")
        {
            Ensures = [new ActionGuarantee(ActionPredicate.All(clauses))],
            TouchedResources = [.. Enumerable.Range(0, resources).Select(index => ActionResource.Property($"C{index:D2}"))],
        };
        var downstream = new ActionDescriptor(Subject, "consume-chain", "consume-chain")
        {
            Preconditions = [new ActionPrecondition(clauses[^1], "last-link")],
        };

        var canceled = 0;
        for (var attempt = 0; attempt < 200 && canceled < 5; attempt++)
        {
            using var source = new CancellationTokenSource(TimeSpan.FromMilliseconds(1 + (attempt % 5)));
            canceled += IsCanceled(source.Token) ? 1 : 0;
            var verdict = ActionCalculus.AnalyzeSequential(EmptyLattice, upstream, downstream);
            await Assert.That(verdict.Status).IsEqualTo(ActionCompositionAnalysisStatus.Proven);
        }

        await Assert.That(canceled).IsEqualTo(5);

        bool IsCanceled(CancellationToken token)
        {
            try
            {
                ActionCalculus.AnalyzeSequential(EmptyLattice, [upstream, downstream], token);
                return false;
            }
            catch (OperationCanceledException)
            {
                return true;
            }
        }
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
