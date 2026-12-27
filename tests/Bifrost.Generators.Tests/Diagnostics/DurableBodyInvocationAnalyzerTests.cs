// =============================================================================
// <copyright file="DurableBodyInvocationAnalyzerTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using Bifrost.Generators.Analyzers;
using Bifrost.Services;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Generators.Tests.Diagnostics;

[Property("Category", "Unit")]
public sealed class DurableBodyInvocationAnalyzerTests
{
    [Test]
    public async Task DirectInvocationReportsBf120()
    {
        const string source = """
            using System;
            using Bifrost.Services;

            namespace SampleApp;

            internal sealed class Reminder : IWorkflow<int>
            {
                [DurableBody("reminder", 1, "counter.v1")]
                private static async WorkflowTask<int> ExecuteAsync(WorkflowContext<int> workflow, int state)
                {
                    await workflow.DelayAsync("wait", TimeSpan.FromSeconds(1));
                    return workflow.Finish("done", state);
                }

                public static void Bad(WorkflowContext<int> workflow)
                {
                    _ = ExecuteAsync(workflow, 1);
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics.Length).IsEqualTo(1);
        await Assert.That(diagnostics[0].Id).IsEqualTo("BF120");
        await Assert.That(diagnostics[0].GetMessage()).Contains("ExecuteAsync");
    }

    [Test]
    public async Task MethodGroupReferenceReportsBf120()
    {
        const string source = """
            using System;
            using Bifrost.Services;

            namespace SampleApp;

            internal sealed class Reminder : IWorkflow<int>
            {
                [DurableBody("reminder", 1, "counter.v1")]
                private static async WorkflowTask<int> ExecuteAsync(WorkflowContext<int> workflow, int state)
                {
                    await workflow.DelayAsync("wait", TimeSpan.FromSeconds(1));
                    return workflow.Finish("done", state);
                }

                public static Func<WorkflowContext<int>, int, WorkflowTask<int>> Bad() => ExecuteAsync;
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics.Length).IsEqualTo(1);
        await Assert.That(diagnostics[0].Id).IsEqualTo("BF120");
    }

    [Test]
    public async Task UninvokedDeclarationProducesNoDiagnostics()
    {
        const string source = """
            using System;
            using Bifrost.Services;

            namespace SampleApp;

            internal sealed class Reminder : IWorkflow<int>
            {
                [DurableBody("reminder", 1, "counter.v1")]
                private static async WorkflowTask<int> ExecuteAsync(WorkflowContext<int> workflow, int state)
                {
                    await workflow.DelayAsync("wait", TimeSpan.FromSeconds(1));
                    return workflow.Finish("done", state);
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics.Length).IsEqualTo(0);
    }

    private static async Task<ImmutableArray<Diagnostic>> RunAnalyzerAsync(string source)
    {
        var syntaxTree = CSharpSyntaxTree.ParseText(source);
        var references = ((string)(AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") ?? throw new InvalidOperationException("Expected non-null value.")))
            .Split(Path.PathSeparator)
            .Select(path => MetadataReference.CreateFromFile(path))
            .Cast<MetadataReference>()
            .Append(MetadataReference.CreateFromFile(typeof(DurableBodyAttribute).Assembly.Location))
            .ToArray();

        var compilation = CSharpCompilation.Create(
            "AnalyzerProbe",
            [syntaxTree],
            references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        var withAnalyzers = compilation.WithAnalyzers([new DurableBodyInvocationAnalyzer()]);
        return await withAnalyzers.GetAnalyzerDiagnosticsAsync();
    }
}
