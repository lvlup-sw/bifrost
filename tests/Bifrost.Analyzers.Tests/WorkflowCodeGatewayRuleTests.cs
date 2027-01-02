// =============================================================================
// <copyright file="WorkflowCodeGatewayRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>Workflow-code execution entry points must be invoked only inside their declared canonical gateways (U-12).</summary>
public sealed class WorkflowCodeGatewayRuleTests
{
    private const string Contracts = """
        namespace Fixture.Workflow
        {
            public interface IContinuationBindings
            {
                string Invoke(string binding, string state);
            }

            public sealed class PortableBindings : IContinuationBindings
            {
                public string Invoke(string binding, string state) => state;
            }

            public sealed class DispatchRoutes
            {
                public string? ProjectFairnessKey(string graph, string job, string input) => input;
            }
        }

        """;

    private static readonly string Scope = AnalyzerHarness.Scope(
        BfiCatalog.Bfi027,
        """
        "restrictions": [
            {
                "symbols": ["Fixture.Workflow.IContinuationBindings.Invoke"],
                "owners": ["Fixture.Product.WorkflowCodeGateway"],
                "entryPoint": "WorkflowCodeGateway.Invoke or WorkflowCodeGateway.InvokeCloned"
            },
            {
                "symbols": ["Fixture.Workflow.DispatchRoutes.ProjectFairnessKey"],
                "owners": ["Fixture.Product.DurableWorkflowCodeGateway"],
                "entryPoint": "DurableWorkflowCodeGateway.ProjectFairnessKey"
            }
        ]
        """);

    [Test]
    public async Task CanonicalGatewaysMayInvokeWorkflowCode()
    {
        var result = await AnalyzerHarness.RunAsync(Contracts + """
            namespace Fixture.Product
            {
                using Fixture.Workflow;

                public static class WorkflowCodeGateway
                {
                    public static string Invoke(IContinuationBindings bindings, string id, string state) =>
                        bindings.Invoke(id, state);

                    public static string InvokePortable(PortableBindings bindings, string id, string state) =>
                        bindings.Invoke(id, state);
                }

                public static class DurableWorkflowCodeGateway
                {
                    public static string? ProjectFairnessKey(DispatchRoutes routes, string graph, string job, string input) =>
                        routes.ProjectFairnessKey(graph, job, input);
                }

                public sealed class Coordinator
                {
                    public string Signal(IContinuationBindings bindings) =>
                        WorkflowCodeGateway.Invoke(bindings, "sig", "{}");

                    public string? Route(DispatchRoutes routes) =>
                        DurableWorkflowCodeGateway.ProjectFairnessKey(routes, "g", "j", "{}");
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    [Test]
    public async Task DirectBindingInvokeOutsideGatewayReportsRuleWithSymbolEntryPointAndInvariant()
    {
        var result = await AnalyzerHarness.RunAsync(Contracts + """
            namespace Fixture.Product
            {
                using Fixture.Workflow;

                public static class WorkflowCodeGateway { }

                public static class DurableWorkflowCodeGateway { }

                public sealed class SignalCoordinator
                {
                    public string ReduceSignal(IContinuationBindings bindings, string state) =>
                        bindings.Invoke("signal-reducer", state);
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi027]);
        var message = result.Diagnostics[0].GetMessage(System.Globalization.CultureInfo.InvariantCulture);
        await Assert.That(message).Contains("Fixture.Workflow.IContinuationBindings.Invoke");
        await Assert.That(message).Contains("WorkflowCodeGateway.Invoke or WorkflowCodeGateway.InvokeCloned");
        await Assert.That(message).Contains("(" + BfiCatalog.WorkflowCodeGateway.Invariant + ")");
    }

    [Test]
    public async Task ConcreteImplementationBindingInvokeOutsideGatewayReportsRule()
    {
        var result = await AnalyzerHarness.RunAsync(Contracts + """
            namespace Fixture.Product
            {
                using Fixture.Workflow;

                public static class WorkflowCodeGateway { }

                public static class DurableWorkflowCodeGateway { }

                public sealed class TerminalProjector
                {
                    public string Project(PortableBindings bindings, string state) =>
                        bindings.Invoke("terminal-projection", state);
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi027]);
    }

    [Test]
    public async Task DirectFairnessProjectionOutsideDurableGatewayReportsRule()
    {
        var result = await AnalyzerHarness.RunAsync(Contracts + """
            namespace Fixture.Product
            {
                using Fixture.Workflow;

                public static class WorkflowCodeGateway { }

                public static class DurableWorkflowCodeGateway { }

                public sealed class CarriedHandoff
                {
                    public string? NextKey(DispatchRoutes routes, string input) =>
                        routes.ProjectFairnessKey("digest", "job", input);
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi027]);
        var message = result.Diagnostics[0].GetMessage(System.Globalization.CultureInfo.InvariantCulture);
        await Assert.That(message).Contains("Fixture.Workflow.DispatchRoutes.ProjectFairnessKey");
        await Assert.That(message).Contains("DurableWorkflowCodeGateway.ProjectFairnessKey");
    }

    [Test]
    public async Task MethodGroupReferenceOutsideGatewayReportsRule()
    {
        var result = await AnalyzerHarness.RunAsync(Contracts + """
            namespace Fixture.Product
            {
                using System;
                using Fixture.Workflow;

                public static class WorkflowCodeGateway { }

                public static class DurableWorkflowCodeGateway { }

                public sealed class Coordinator
                {
                    public Func<string, string, string> DelegateOf(IContinuationBindings bindings) =>
                        bindings.Invoke;
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi027]);
    }

    [Test]
    public async Task UnreferencedSiblingScopedProjectSymbolsAreSkippedCleanly()
    {
        var multiProjectScope = $$"""
            {
              "rules": {
                "{{BfiCatalog.Bfi027}}": {
                  "projects": ["Fixture.Product", "Fixture.Sibling"],
                  "restrictions": [
                    {
                      "symbols": ["Fixture.Sibling.RemoteRoutes.ProjectFairnessKey"],
                      "owners": ["Fixture.Sibling.DurableWorkflowCodeGateway"],
                      "entryPoint": "DurableWorkflowCodeGateway.ProjectFairnessKey"
                    }
                  ],
                  "entryPoint": "WorkflowCodeGateway"
                }
              }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(
            "namespace Fixture.Product { public sealed class Consumer { } }",
            multiProjectScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    [Test]
    public async Task UnknownRestrictedSymbolInActiveProjectReportsConfigurationError()
    {
        var badScope = AnalyzerHarness.Scope(
            BfiCatalog.Bfi027,
            """
            "restrictions": [
                {
                    "symbols": ["Fixture.Product.MissingType.Invoke"],
                    "owners": ["Fixture.Product.WorkflowCodeGateway"],
                    "entryPoint": "WorkflowCodeGateway.Invoke"
                }
            ]
            """);

        var result = await AnalyzerHarness.RunAsync(
            "namespace Fixture.Product { public static class WorkflowCodeGateway { } }",
            badScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
    }

    [Test]
    public async Task RejectsWorkflowCodeFailureThrowInsideClosedTransitionMethod()
    {
        const string source = Contracts + """
            namespace Fixture.Product
            {
                public static class WorkflowCodeGateway { }
                public static class DurableWorkflowCodeGateway { }

                public sealed class WorkflowCodeFailure
                {
                    public void Throw() { }
                }

                public sealed class EmbeddedKernelDecision { }
                public sealed class StepPlan { }
                public sealed class StartPlan { }

                public sealed class Planner
                {
                    public EmbeddedKernelDecision BadTransition(WorkflowCodeFailure failure)
                    {
                        failure.Throw();
                        return new EmbeddedKernelDecision();
                    }

                    public StepPlan BadStepPlan(WorkflowCodeFailure failure)
                    {
                        failure.Throw();
                        return new StepPlan();
                    }

                    public StartPlan AllowedStart(WorkflowCodeFailure failure)
                    {
                        failure.Throw();
                        return new StartPlan();
                    }
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi027, BfiCatalog.Bfi027]);
    }
}
