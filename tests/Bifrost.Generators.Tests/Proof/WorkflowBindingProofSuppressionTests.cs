// -----------------------------------------------------------------------
// <copyright file="WorkflowBindingProofSuppressionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

using Bifrost.Generators.Tests.Fixtures;

namespace Bifrost.Generators.Tests.Proof;

/// <summary>
/// Driver-level proof that a refuted ontology action binding cannot be silenced via
/// <c>/nowarn</c> or <c>#pragma warning disable</c>, whereas a configurable diagnostic
/// from the same generator is removed by the driver filter.
/// </summary>
[Property("Category", "Integration")]
public sealed class WorkflowBindingProofSuppressionTests
{
    private const string RefutedBindingWithSuppressions = """
        #pragma warning disable AGWF041
        #pragma warning disable BF002
        using System;
        using Bifrost.Definitions;
        using Bifrost.Ontology;
        using Bifrost.Ontology.Builder;
        using Bifrost.Ontology.Descriptors;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        namespace SuppressionProbe;

        public sealed class Order { public int Stage { get; set; } }

        public sealed class OrdersOntology : DomainOntology
        {
            public override string DomainName => "orders";

            protected override void Define(IOntologyBuilder builder)
            {
                builder.Object<Order>("Order", obj =>
                {
                    obj.Action("fulfill")
                        .Requires(order => order.Stage == 0)
                        .Ensures(order => order.Stage == 1)
                        .Modifies(order => order.Stage)
                        .BoundToWorkflow("flow");

                    obj.Action("leaf")
                        .Requires(order => order.Stage == 99)
                        .Ensures(order => order.Stage == 1)
                        .Modifies(order => order.Stage);

                    obj.Action("done")
                        .Requires(order => order.Stage == 1)
                        .Ensures(order => order.Stage == 1)
                        .Modifies(order => order.Stage);
                });
            }
        }

        public sealed record FlowState(int Stage);

        [Service("suppression-service")]
        [IncludesWorkflow<FlowWorkflow>]
        internal static partial class SuppressionService
        {
            public static Pool Main { get; } = new("main");
        }

        [Workflow("flow", 1, "suppression.flow.v1")]
        internal sealed class FlowWorkflow : Workflow<FlowState>
        {
            public override WorkflowPlan<FlowState> Flow =>
            [
                Step(
                    "Leaf",
                    Identity,
                    policy: new VisitPolicy<FlowState>(
                        Action: new WorkflowActionReference("orders", "Order", "leaf"))),
                Step(
                    "Done",
                    Identity,
                    policy: new VisitPolicy<FlowState>(
                        Action: new WorkflowActionReference("orders", "Order", "done"))),
                Finish("done"),
            ];

            [Binding("supp.identity")]
            private static FlowState Identity(FlowState state) => state;
        }

        [Service("control-service")]
        [IncludesWorkflow<UnattributedControlWorkflow>]
        internal static partial class ControlService
        {
        }

        internal sealed class UnattributedControlWorkflow : Workflow<FlowState>
        {
            public override WorkflowPlan<FlowState> Flow => [Finish("done")];
        }
        """;

    private static CSharpCompilationOptions SuppressingOptions() =>
        new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary)
            .WithSpecificDiagnosticOptions(new Dictionary<string, ReportDiagnostic>(StringComparer.Ordinal)
            {
                ["AGWF041"] = ReportDiagnostic.Suppress,
                ["BF002"] = ReportDiagnostic.Suppress,
            });

    [Test]
    public async Task RefutedBinding_WithoutSuppression_ReportsRefutationAndControlDiagnostic()
    {
        var diagnostics = GeneratorTestHelper.RunWorkflowGeneratorThroughDriverFilter(
            WithoutPragmas(RefutedBindingWithSuppressions),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        await Assert.That(diagnostics.Count(diagnostic => diagnostic.Id == "AGWF041")).IsEqualTo(1);
        await Assert.That(diagnostics.Count(diagnostic => diagnostic.Id == "BF002")).IsEqualTo(1)
            .Because("the configurable control diagnostic must exist before its suppression proves the filter ran");
    }

    [Test]
    public async Task RefutedBinding_UnderNoWarnAndPragma_StillFailsTheBuild()
    {
        var diagnostics = GeneratorTestHelper.RunWorkflowGeneratorThroughDriverFilter(
            RefutedBindingWithSuppressions,
            SuppressingOptions());

        await Assert.That(diagnostics.Any(diagnostic => diagnostic.Id == "BF002")).IsFalse()
            .Because("a configurable diagnostic must be removed by the same options, proving the driver filter was applied");

        var refutations = diagnostics.Where(diagnostic => diagnostic.Id == "AGWF041").ToArray();
        await Assert.That(refutations).HasCount().EqualTo(1)
            .Because("NotConfigurable must carry the refutation past /nowarn and #pragma warning disable");
        await Assert.That(refutations[0].Severity).IsEqualTo(DiagnosticSeverity.Error);
        await Assert.That(refutations[0].IsSuppressed).IsFalse();
    }

    [Test]
    public async Task UnresolvedBinding_IsNoLongerSilenceable()
    {
        var source = WithoutPragmas(RefutedBindingWithSuppressions)
            .Replace(".BoundToWorkflow(\"flow\")", ".BoundToWorkflow(\"flow-in-another-assembly\")", StringComparison.Ordinal);
        var plain = new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary);
        var silenced = plain.WithSpecificDiagnosticOptions(new Dictionary<string, ReportDiagnostic>(StringComparer.Ordinal)
        {
            ["AGWF039"] = ReportDiagnostic.Suppress,
            ["BF002"] = ReportDiagnostic.Suppress,
        });

        var endOfChain = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["BifrostProofRequireLocalBindings"] = "true",
        };
        var unsilenced = GeneratorTestHelper.RunWorkflowGeneratorThroughDriverFilter(
            source, plain, endOfChain);
        var attemptedSilence = GeneratorTestHelper.RunWorkflowGeneratorThroughDriverFilter(
            source, silenced, endOfChain);

        await Assert.That(unsilenced.Count(diagnostic => diagnostic.Id == "AGWF039")).IsEqualTo(1)
            .Because("an unresolved binding when local bindings are required is an Error");

        await Assert.That(attemptedSilence.Any(diagnostic => diagnostic.Id == "BF002")).IsFalse()
            .Because("a configurable diagnostic must be removed by the same options, proving the driver filter was applied");
        await Assert.That(attemptedSilence.Count(diagnostic => diagnostic.Id == "AGWF039")).IsEqualTo(1)
            .Because("NotConfigurable must carry the unresolved binding past an explicit suppression");
    }

    private static string WithoutPragmas(string source) =>
        source
            .Replace("#pragma warning disable AGWF041", string.Empty, StringComparison.Ordinal)
            .Replace("#pragma warning disable BF002", string.Empty, StringComparison.Ordinal);
}
