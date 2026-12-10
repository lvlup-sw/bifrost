// =============================================================================
// <copyright file="DuplicateAttemptStepKeyAnalyzerTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts.Generated;
using Bifrost.Execution;
using Bifrost.Generators.Analyzers;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Generators.Tests.Diagnostics;

[Property("Category", "Unit")]
public sealed class DuplicateAttemptStepKeyAnalyzerTests
{
    [Test]
    public async Task DuplicateLiteralStepKeyOnJobAttemptContextReportsAgwf053()
    {
        const string source = """
            using System;
            using System.Text.Json.Serialization.Metadata;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Execution;

            namespace SampleApp;

            public static class MyHandlers
            {
                public static async ValueTask<int> ExecuteAsync(JobAttemptContext ctx, JsonTypeInfo<int> typeInfo, CancellationToken ct)
                {
                    int first = await ctx.RunAsync("charge", typeInfo, _ => ValueTask.FromResult(1), cancellationToken: ct);
                    int second = await ctx.RunAsync("charge", typeInfo, _ => ValueTask.FromResult(2), cancellationToken: ct);
                    return first + second;
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics.Length).IsEqualTo(1);
        await Assert.That(diagnostics[0].Id).IsEqualTo(AgwfCodes.DuplicateAttemptStepKey);
        await Assert.That(diagnostics[0].GetMessage()).Contains("charge");
    }

    [Test]
    public async Task DuplicateConstantStepKeyOnHandlerAttemptContextReportsAgwf053()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;

            namespace Bifrost.Server.Sdk
            {
                public sealed class HandlerAttemptContext
                {
                    public ValueTask<T> RunAsync<T>(string stepKey, Func<CancellationToken, ValueTask<T>> action, string? schemaId = null, CancellationToken cancellationToken = default) =>
                        action(cancellationToken);
                }
            }

            namespace SampleWorker
            {
                using Bifrost.Server.Sdk;

                public static class OrderWorker
                {
                    private const string Key = "enrich-customer";

                    public static async ValueTask<string> HandleAsync(HandlerAttemptContext context, CancellationToken ct)
                    {
                        string a = await context.RunAsync(Key, _ => ValueTask.FromResult("a"), cancellationToken: ct);
                        string b = await context.RunAsync("enrich-" + "customer", _ => ValueTask.FromResult("b"), cancellationToken: ct);
                        return a + b;
                    }
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics.Length).IsEqualTo(1);
        await Assert.That(diagnostics[0].Id).IsEqualTo(AgwfCodes.DuplicateAttemptStepKey);
    }

    [Test]
    public async Task DistinctStepKeysAndSeparateHandlerLambdasProduceZeroDiagnostics()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;

            namespace Bifrost.Server.Sdk
            {
                public sealed class HandlerAttemptContext
                {
                    public ValueTask<T> RunAsync<T>(string stepKey, Func<CancellationToken, ValueTask<T>> action, string? schemaId = null, CancellationToken cancellationToken = default) =>
                        action(cancellationToken);
                }
            }

            namespace SampleWorker
            {
                using Bifrost.Server.Sdk;

                public static class Registration
                {
                    public static void Configure()
                    {
                        Func<HandlerAttemptContext, CancellationToken, ValueTask<int>> handlerOne = async (ctx, ct) =>
                        {
                            int a = await ctx.RunAsync("step-1", _ => ValueTask.FromResult(1), cancellationToken: ct);
                            int b = await ctx.RunAsync("step-2", _ => ValueTask.FromResult(2), cancellationToken: ct);
                            return a + b;
                        };

                        Func<HandlerAttemptContext, CancellationToken, ValueTask<int>> handlerTwo = async (ctx, ct) =>
                        {
                            return await ctx.RunAsync("step-1", _ => ValueTask.FromResult(42), cancellationToken: ct);
                        };

                        _ = handlerOne;
                        _ = handlerTwo;
                    }
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics).IsEmpty();
    }

    private static async Task<ImmutableArray<Diagnostic>> RunAnalyzerAsync(string source)
    {
        var syntaxTree = CSharpSyntaxTree.ParseText(source);
        string trustedAssemblies = (string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!;
        var references = trustedAssemblies
            .Split(Path.PathSeparator)
            .Select(path => (MetadataReference)MetadataReference.CreateFromFile(path))
            .Append(MetadataReference.CreateFromFile(typeof(JobAttemptContext).Assembly.Location))
            .Append(MetadataReference.CreateFromFile(typeof(JsonTypeInfo).Assembly.Location))
            .ToArray();

        var compilation = CSharpCompilation.Create(
            "AnalyzerTestAssembly",
            [syntaxTree],
            references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        var withAnalyzers = compilation.WithAnalyzers([new DuplicateAttemptStepKeyAnalyzer()]);
        var diagnostics = await withAnalyzers.GetAnalyzerDiagnosticsAsync();
        return diagnostics
            .Where(d => d.Id == AgwfCodes.DuplicateAttemptStepKey)
            .ToImmutableArray();
    }
}
