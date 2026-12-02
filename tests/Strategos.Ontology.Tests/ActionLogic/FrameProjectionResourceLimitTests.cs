using System.Diagnostics;
using Strategos.Ontology.Builder;
using Strategos.Ontology.Descriptors;

namespace Strategos.Ontology.Tests.ActionLogic;

/// <summary>
/// Bounds frame projection of a satisfiable boolean contract.
/// </summary>
/// <remarks>
/// Each written boolean appears once equal to true and once equal to false, conjoined with an
/// untouched partner. Both domain cells stay live, so projecting the written flags copies the
/// accumulated formula. A conjunction of flags that are only required to be true does not: the
/// false cell becomes a constant and is discarded. These tests are the bound for every public
/// proof entry that projects that frame.
/// </remarks>
public sealed class FrameProjectionResourceLimitTests
{
    private const int WrittenBooleans = 8;

    private const long AllocationBudget = 64L * 1024 * 1024;

    private static readonly TimeSpan TimeBudget = TimeSpan.FromSeconds(2);

    private static readonly ActionSubject Subject = new("projection", "Widget");

    private static readonly AuthorityLattice Lattice = new([], []);

    [Test]
    [NotInParallel("FrameProjectionResourceLimit")]
    public async Task SequentialProof_StaysInsideResourceBudget()
    {
        await AssertBoundedAsync(() =>
        {
            _ = ActionCalculus.AnalyzeSequential(Lattice, XorAction("project"));
        });
    }

    [Test]
    [NotInParallel("FrameProjectionResourceLimit")]
    public async Task InverseProof_StaysInsideResourceBudget()
    {
        var forward = XorAction("project") with { CompensatingActionName = "undo" };
        await AssertBoundedAsync(() =>
        {
            _ = ActionCalculus.AnalyzeInverse(forward, Lattice);
        });
    }

    [Test]
    [NotInParallel("FrameProjectionResourceLimit")]
    public async Task RefinementProof_StaysInsideResourceBudget()
    {
        var implementation = new ActionDescriptor(Subject, "implementation", "implementation")
        {
            Ensures = [new ActionGuarantee(ActionPredicate.True)],
        };
        await AssertBoundedAsync(() =>
        {
            _ = ActionCalculus.AnalyzeRefinement(XorAction("specification"), implementation, Lattice);
        });
    }

    [Test]
    [NotInParallel("FrameProjectionResourceLimit")]
    public async Task OpaqueProof_StaysInsideResourceBudget()
    {
        var (guarantee, frame) = XorContract();
        var action = new ActionDescriptor(Subject, "opaque", "opaque")
        {
            Ensures =
            [
                new ActionGuarantee(ActionPredicate.All(
                    guarantee,
                    ActionPredicate.Custom("probe-evaluator", readSet: frame))),
            ],
            TouchedResources = frame,
        };
        await AssertBoundedAsync(() =>
        {
            _ = ActionCalculus.AnalyzeSequential(Lattice, action);
        });
    }

    [Test]
    [NotInParallel("FrameProjectionResourceLimit")]
    public async Task GraphBuild_StaysInsideResourceBudget()
    {
        await AssertBoundedAsync(() =>
        {
            try
            {
                _ = new OntologyGraphBuilder().AddDomain<FrameProjectionLimitDomain>().Build();
            }
            catch (OntologyCompositionException)
            {
                // A bounded refusal is an acceptable proof result.
            }
        });
    }

    private static async Task AssertBoundedAsync(Action prove)
    {
        GC.Collect();
        var allocatedBefore = GC.GetTotalAllocatedBytes(precise: true);
        var watch = Stopwatch.StartNew();
        prove();
        watch.Stop();
        var allocated = GC.GetTotalAllocatedBytes(precise: true) - allocatedBefore;
        await Assert.That(allocated).IsLessThan(AllocationBudget);
        await Assert.That(watch.Elapsed).IsLessThan(TimeBudget);
    }

    private static ActionDescriptor XorAction(string name)
    {
        var (guarantee, frame) = XorContract();
        return new ActionDescriptor(Subject, name, name)
        {
            Ensures = [new ActionGuarantee(guarantee)],
            TouchedResources = frame,
        };
    }

    private static (ActionPredicate Guarantee, ActionResource[] Frame) XorContract()
    {
        var clauses = new List<ActionPredicate>(WrittenBooleans * 2);
        var frame = new ActionResource[WrittenBooleans];
        for (var index = 0; index < WrittenBooleans; index++)
        {
            var written = "x" + index.ToString("00");
            var kept = "y" + index.ToString("00");
            clauses.Add(ActionPredicate.Any(Equal(written, true), Equal(kept, true)));
            clauses.Add(ActionPredicate.Any(Equal(written, false), Equal(kept, false)));
            frame[index] = ActionResource.Property(written);
        }

        return (ActionPredicate.All(clauses), frame);
    }

    private static ActionPredicate Equal(string name, bool value) =>
        ActionPredicate.Property(
            new PredicatePropertyReference(name, PredicateScalarKind.Boolean),
            PredicateComparisonOperator.Equal,
            PredicateLiteral.Boolean(value));
}

/// <summary>Graph-build subject for the frame-projection bound.</summary>
public sealed record FrameProjectionWidget(Guid Id);

/// <summary>Domain whose only action is the boolean frame the projection bound covers.</summary>
public sealed class FrameProjectionLimitDomain : DomainOntology
{
    /// <inheritdoc />
    public override string DomainName => "projection-limit";

    /// <inheritdoc />
    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<FrameProjectionWidget>(obj =>
        {
            obj.Key(widget => widget.Id);
            var clauses = new List<ActionPredicate>();
            var action = obj.Action("Project").Description("project");
            for (var index = 0; index < 8; index++)
            {
                var written = "x" + index.ToString("00");
                var kept = "y" + index.ToString("00");
                clauses.Add(ActionPredicate.Any(
                    Property(written, true),
                    Property(kept, true)));
                clauses.Add(ActionPredicate.Any(
                    Property(written, false),
                    Property(kept, false)));
                action.Touches(ActionResource.Property(written));
            }

            action.Ensures(ActionPredicate.All(clauses));
        });
    }

    private static ActionPredicate Property(string name, bool value) =>
        ActionPredicate.Property(
            new PredicatePropertyReference(name, PredicateScalarKind.Boolean),
            PredicateComparisonOperator.Equal,
            PredicateLiteral.Boolean(value));
}
