// -----------------------------------------------------------------------
// <copyright file="FrameProjectionResourceLimitWorkflowTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Diagnostics;
using System.Text;

using Strategos.Generators.Tests.Fixtures;

namespace Strategos.Generators.Tests.Proof;

/// <summary>
/// Workflow binding proof projects a bound action through the same frame expansion.
/// </summary>
public sealed class FrameProjectionResourceLimitWorkflowTests
{
    private const int WrittenBooleans = 8;

    private const long ExtraAllocationBudget = 64L * 1024 * 1024;

    private static readonly TimeSpan ExtraTimeBudget = TimeSpan.FromSeconds(2);

    [Test]
    [NotInParallel("FrameProjectionResourceLimit")]
    public async Task BoundWorkflowProof_StaysInsideResourceBudget()
    {
        var baselineSource = Source(trivial: true);
        var attackSource = Source(trivial: false);
        var baselineErrors = AuthoredErrors(baselineSource);
        var attackErrors = AuthoredErrors(attackSource);
        await Assert.That(baselineErrors).IsEmpty();
        await Assert.That(attackErrors).IsEmpty();

        var baseline = Measure(() => GeneratorTestHelper.RunGenerator(baselineSource));
        var attack = Measure(() => GeneratorTestHelper.RunGenerator(attackSource));
        await Assert.That(attack.Allocated - baseline.Allocated).IsLessThan(ExtraAllocationBudget);
        await Assert.That(attack.Elapsed).IsLessThan(baseline.Elapsed + ExtraTimeBudget);
    }

    private static (long Allocated, TimeSpan Elapsed) Measure(Action action)
    {
        GC.Collect();
        var allocatedBefore = GC.GetTotalAllocatedBytes(precise: true);
        var watch = Stopwatch.StartNew();
        action();
        watch.Stop();
        return (GC.GetTotalAllocatedBytes(precise: true) - allocatedBefore, watch.Elapsed);
    }

    private static string[] AuthoredErrors(string source) =>
        GeneratorTestHelper.GetInputCompilationDiagnostics(source)
            .Where(diagnostic => diagnostic.Severity == DiagnosticSeverity.Error)
            .Select(diagnostic => diagnostic.GetMessage())
            .ToArray();

    private static string Source(bool trivial)
    {
        var fulfill = trivial
            ? """
                    obj.Action("fulfill")
                        .Requires(order => order.Stage == 0)
                        .Ensures(order => order.Stage == 1)
                        .Modifies(order => order.Stage)
                        .BoundToWorkflow("flow");
            """
            : "                    obj.Action(\"fulfill\")\n                        .Ensures(ActionPredicate.All("
                + BooleanClauses()
                + "))"
                + TouchesChain()
                + "\n                        .BoundToWorkflow(\"flow\");";
        return $$"""
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Strategos.Abstractions;
            using Strategos.Attributes;
            using Strategos.Builders;
            using Strategos.Definitions;
            using Strategos.Ontology;
            using Strategos.Ontology.Builder;
            using Strategos.Ontology.Descriptors;
            using Strategos.Steps;

            namespace ProjectionLimit;

            public sealed class Order
            {
                public int Stage { get; set; }
            }

            public sealed class OrdersOntology : DomainOntology
            {
                public override string DomainName => "orders";

                protected override void Define(IOntologyBuilder builder)
                {
                    builder.Object<Order>("Order", obj =>
                    {
            {{fulfill}}
                        obj.Action("leaf")
                            .Requires(order => order.Stage == 0)
                            .Ensures(order => order.Stage == 1)
                            .Modifies(order => order.Stage);
                        obj.Action("done")
                            .Requires(order => order.Stage == 1)
                            .Ensures(order => order.Stage == 1)
                            .Modifies(order => order.Stage);
                    });
                }
            }

            [WorkflowState]
            public sealed record FlowState : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
            }

            public sealed class Leaf : IWorkflowStep<FlowState>
            {
                public Task<StepResult<FlowState>> ExecuteAsync(
                    FlowState state, StepContext context, CancellationToken cancellationToken) =>
                    Task.FromResult(StepResult<FlowState>.FromState(state));
            }

            public sealed class Done : IWorkflowStep<FlowState>
            {
                public Task<StepResult<FlowState>> ExecuteAsync(
                    FlowState state, StepContext context, CancellationToken cancellationToken) =>
                    Task.FromResult(StepResult<FlowState>.FromState(state));
            }

            [Workflow("flow")]
            public static partial class FlowWorkflowDefinition
            {
                public static WorkflowDefinition<FlowState> Definition => Workflow<FlowState>
                    .Create("flow")
                    .StartWith<Leaf>(step => step.Performs(
                        new WorkflowActionReference("orders", "Order", "leaf")))
                    .Finally<Done>(step => step.Performs(
                        new WorkflowActionReference("orders", "Order", "done")));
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
            clauses.Append(Polarity(written, kept, "true"));
            clauses.Append(", ");
            clauses.Append(Polarity(written, kept, "false"));
        }

        return clauses.ToString();
    }

    private static string Polarity(string written, string kept, string literal) =>
        "ActionPredicate.Any("
        + Comparison(written, literal)
        + ", "
        + Comparison(kept, literal)
        + ")";

    private static string Comparison(string name, string literal) =>
        "ActionPredicate.Property(new PredicatePropertyReference(\""
        + name
        + "\", PredicateScalarKind.Boolean), PredicateComparisonOperator.Equal, PredicateLiteral.Boolean("
        + literal
        + "))";

    private static string TouchesChain()
    {
        var chain = new StringBuilder();
        for (var index = 0; index < WrittenBooleans; index++)
        {
            chain.Append("\n                        .Touches(ActionResource.Property(\"x")
                .Append(index.ToString("00"))
                .Append("\"))");
        }

        return chain.ToString();
    }
}
