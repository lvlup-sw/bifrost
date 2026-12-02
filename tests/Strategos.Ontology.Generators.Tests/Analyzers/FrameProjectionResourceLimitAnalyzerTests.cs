using System.Diagnostics;
using System.Text;

namespace Strategos.Ontology.Generators.Tests.Analyzers;

/// <summary>
/// The composition and inverse analyzers project the same boolean frame as the runtime prover.
/// </summary>
public sealed class FrameProjectionResourceLimitAnalyzerTests
{
    private const int WrittenBooleans = 8;

    private const long ExtraAllocationBudget = 64L * 1024 * 1024;

    private static readonly TimeSpan ExtraTimeBudget = TimeSpan.FromSeconds(2);

    [Test]
    [NotInParallel("FrameProjectionResourceLimit")]
    public async Task CompositionAnalyzer_StaysInsideResourceBudget()
    {
        await AssertCloseToBaselineAsync(
            () => AnalyzerTestHelper.GetDiagnosticsAsync(SequentialSource(trivial: true)),
            () => AnalyzerTestHelper.GetDiagnosticsAsync(SequentialSource(trivial: false)));
    }

    [Test]
    [NotInParallel("FrameProjectionResourceLimit")]
    public async Task OpaqueCompositionAnalyzer_StaysInsideResourceBudget()
    {
        await AssertCloseToBaselineAsync(
            () => AnalyzerTestHelper.GetDiagnosticsAsync(SequentialSource(trivial: true)),
            () => AnalyzerTestHelper.GetDiagnosticsAsync(SequentialSource(trivial: false, opaque: true)));
    }

    [Test]
    [NotInParallel("FrameProjectionResourceLimit")]
    public async Task InverseAnalyzer_StaysInsideResourceBudget()
    {
        await AssertCloseToBaselineAsync(
            () => AnalyzerTestHelper.GetDiagnosticsAsync(DomainSource(trivial: true)),
            () => AnalyzerTestHelper.GetDiagnosticsAsync(DomainSource(trivial: false)));
    }

    private static async Task AssertCloseToBaselineAsync(Func<Task> baseline, Func<Task> attack)
    {
        var baselineCost = await MeasureAsync(baseline);
        var attackCost = await MeasureAsync(attack);
        await Assert.That(attackCost.Allocated - baselineCost.Allocated).IsLessThan(ExtraAllocationBudget);
        await Assert.That(attackCost.Elapsed).IsLessThan(baselineCost.Elapsed + ExtraTimeBudget);
    }

    private static async Task<(long Allocated, TimeSpan Elapsed)> MeasureAsync(Func<Task> action)
    {
        GC.Collect();
        var allocatedBefore = GC.GetTotalAllocatedBytes(precise: true);
        var watch = Stopwatch.StartNew();
        await action();
        watch.Stop();
        return (GC.GetTotalAllocatedBytes(precise: true) - allocatedBefore, watch.Elapsed);
    }

    private static string SequentialSource(bool trivial, bool opaque = false)
    {
        var guarantee = trivial
            ? "ActionPredicate.True"
            : "ActionPredicate.All(" + BooleanClauses() + (opaque ? ", ActionPredicate.Custom(\"probe-evaluator\")" : string.Empty) + ")";
        return $$"""
            using Strategos.Ontology.Descriptors;

            public static class Consumer
            {
                public static void Compose(AuthorityLattice lattice)
                {
                    var subject = new ActionSubject("projection", "Widget");
                    var action = new ActionDescriptor(subject, "project", "project")
                    {
                        TouchedResources = [{{TouchedResources()}}],
                        Ensures = [new ActionGuarantee({{guarantee}})],
                    };
                    ActionCalculus.Sequential(lattice, action);
                }
            }
            """;
    }

    private static string DomainSource(bool trivial)
    {
        var body = trivial
            ? """
                obj.Action("project")
                    .Ensures(ActionPredicate.True)
                    .CompensatedBy("undo");
                obj.Action("undo")
                    .Ensures(ActionPredicate.True);
                """
            : "obj.Action(\"project\")\n    .Ensures(ActionPredicate.All("
                + BooleanClauses()
                + "))"
                + TouchesChain()
                + "\n    .CompensatedBy(\"undo\");\nobj.Action(\"undo\")\n    .Ensures(ActionPredicate.True);";
        return $$"""
            using Strategos.Ontology;
            using Strategos.Ontology.Builder;
            using Strategos.Ontology.Descriptors;

            public sealed class Widget
            {
                public System.Guid Id { get; set; }
            }

            public sealed class ProjectionDomain : DomainOntology
            {
                public override string DomainName => "projection";

                protected override void Define(IOntologyBuilder builder)
                {
                    builder.Object<Widget>(obj =>
                    {
                        obj.Key(widget => widget.Id);
                        {{body}}
                    });
                }
            }
            """;
    }

    private static string BooleanClauses()
    {
        var clauses = new StringBuilder();
        for (var index = 0; index < WrittenBooleans; index++)
        {
            if (index > 0)
            {
                clauses.Append(", ");
            }

            var written = "x" + index.ToString("00");
            var kept = "y" + index.ToString("00");
            clauses.Append(Polarity(written, kept, true));
            clauses.Append(", ");
            clauses.Append(Polarity(written, kept, false));
        }

        return clauses.ToString();
    }

    private static string Polarity(string written, string kept, bool value)
    {
        var literal = value ? "true" : "false";
        return "ActionPredicate.Any("
            + Comparison(written, literal)
            + ", "
            + Comparison(kept, literal)
            + ")";
    }

    private static string Comparison(string name, string literal) =>
        "ActionPredicate.Property(new PredicatePropertyReference(\""
        + name
        + "\", PredicateScalarKind.Boolean), PredicateComparisonOperator.Equal, PredicateLiteral.Boolean("
        + literal
        + "))";

    private static string TouchedResources()
    {
        var resources = new StringBuilder();
        for (var index = 0; index < WrittenBooleans; index++)
        {
            if (index > 0)
            {
                resources.Append(", ");
            }

            resources.Append("ActionResource.Property(\"x").Append(index.ToString("00")).Append("\")");
        }

        return resources.ToString();
    }

    private static string TouchesChain()
    {
        var chain = new StringBuilder();
        for (var index = 0; index < WrittenBooleans; index++)
        {
            chain.Append("\n    .Touches(ActionResource.Property(\"x")
                .Append(index.ToString("00"))
                .Append("\"))");
        }

        return chain.ToString();
    }
}
