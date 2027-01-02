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

    [Test]
    public async Task UnrelatedTypeNamedJobAttemptContextProducesZeroDiagnostics()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;

            namespace Application
            {
                public sealed class JobAttemptContext
                {
                    public Task RunAsync(string stepKey) => Task.CompletedTask;
                }

                public static class Jobs
                {
                    public static async Task RunTwiceAsync(JobAttemptContext ctx)
                    {
                        await ctx.RunAsync("charge");
                        await ctx.RunAsync("charge");
                    }
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics).IsEmpty();
    }

    [Test]
    public async Task SameKeyInTwoMethodsOverOneContextFieldProducesZeroDiagnostics()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;

            namespace SampleWorker
            {
                using Bifrost.Server.Sdk;

                public sealed class Handlers
                {
                    private readonly HandlerAttemptContext _ctx = new();

                    public ValueTask<int> FirstAsync() => _ctx.RunAsync("charge", _ => ValueTask.FromResult(1));

                    public ValueTask<int> SecondAsync() => _ctx.RunAsync("charge", _ => ValueTask.FromResult(2));
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics).IsEmpty();
    }

    [Test]
    public async Task IdentityCastOnTheSameReceiverStillReportsADuplicateKey()
    {
        const string source = """
            using System.Threading.Tasks;
            using Bifrost.Server.Sdk;

            public static class Handlers
            {
                public static async ValueTask<int> HandleAsync(HandlerAttemptContext context)
                {
                    int first = await ((HandlerAttemptContext)context!).RunAsync("charge", _ => ValueTask.FromResult(1));
                    int second = await context.RunAsync("charge", _ => ValueTask.FromResult(2));
                    return first + second;
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics.Length).IsEqualTo(1);
        await Assert.That(diagnostics[0].Id).IsEqualTo(AgwfCodes.DuplicateAttemptStepKey);
    }

    [Test]
    public async Task SameKeyOnDistinctConvertedContextsProducesZeroDiagnostics()
    {
        const string source = """
            using System.Text.Json.Serialization.Metadata;
            using System.Threading.Tasks;
            using Bifrost.Execution;
            using Bifrost.Server.Sdk;

            public sealed record Pair(JobAttemptContext Job, HandlerAttemptContext Handler)
            {
                public static explicit operator JobAttemptContext(Pair value) => value.Job;
                public static explicit operator HandlerAttemptContext(Pair value) => value.Handler;
            }

            public static class Handlers
            {
                public static async ValueTask<int> HandleAsync(Pair pair, JsonTypeInfo<int> typeInfo)
                {
                    int first = await ((JobAttemptContext)pair).RunAsync("charge", typeInfo, _ => ValueTask.FromResult(1));
                    int second = await ((HandlerAttemptContext)pair).RunAsync("charge", _ => ValueTask.FromResult(2));
                    return first + second;
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics).IsEmpty();
    }

    [Test]
    public async Task SameKeyOnContextsOfTwoDifferentInstancesProducesZeroDiagnostics()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;

            namespace SampleWorker
            {
                using Bifrost.Server.Sdk;

                public sealed class Holder
                {
                    public HandlerAttemptContext Context { get; } = new();
                }

                public static class Handlers
                {
                    public static async ValueTask<int> HandleAsync(Holder first, Holder second)
                    {
                        int a = await first.Context.RunAsync("charge", _ => ValueTask.FromResult(1));
                        int b = await second.Context.RunAsync("charge", _ => ValueTask.FromResult(2));
                        return a + b;
                    }
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics).IsEmpty();
    }

    [Test]
    public async Task DuplicateKeyInStaticFieldHandlerLambdaReportsAgwf053Once()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;

            namespace SampleWorker
            {
                using Bifrost.Server.Sdk;

                public static class Handlers
                {
                    private static readonly Func<HandlerAttemptContext, ValueTask<int>> Handler = async ctx =>
                    {
                        int a = await ctx.RunAsync("charge", _ => ValueTask.FromResult(1));
                        int b = await ctx.RunAsync("charge", _ => ValueTask.FromResult(2));
                        return a + b;
                    };
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics.Length).IsEqualTo(1);
        await Assert.That(diagnostics[0].Id).IsEqualTo(AgwfCodes.DuplicateAttemptStepKey);
    }

    [Test]
    public async Task DuplicateKeyInMethodBesideTopLevelStatementsReportsAgwf053Once()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;

            using Bifrost.Execution;

            System.Console.WriteLine("host");

            public static class Handlers
            {
                public static async ValueTask<int> HandleAsync(JobAttemptContext ctx, System.Text.Json.Serialization.Metadata.JsonTypeInfo<int> typeInfo)
                {
                    int a = await ctx.RunAsync("charge", typeInfo, _ => ValueTask.FromResult(1));
                    int b = await ctx.RunAsync("charge", typeInfo, _ => ValueTask.FromResult(2));
                    return a + b;
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source, OutputKind.ConsoleApplication);
        await Assert.That(diagnostics.Length).IsEqualTo(1);
    }

    [Test]
    public async Task UserDefinedSpoofedHandlerAttemptContextInBifrostServerSdkNamespaceProducesZeroDiagnostics()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;

            namespace Bifrost.Server.Sdk
            {
                public sealed class HandlerAttemptContext
                {
                    public ValueTask<T> RunAsync<T>(string stepKey, Func<CancellationToken, ValueTask<T>> action) =>
                        action(default);
                }
            }

            namespace ConsumerApp
            {
                public static class SpoofedUsage
                {
                    public static async ValueTask<int> RunAsync(Bifrost.Server.Sdk.HandlerAttemptContext fake)
                    {
                        int a = await fake.RunAsync("charge", _ => ValueTask.FromResult(1));
                        int b = await fake.RunAsync("charge", _ => ValueTask.FromResult(2));
                        return a + b;
                    }
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source, includeSdkReference: false);
        await Assert.That(diagnostics).IsEmpty();
    }

    [Test]
    public async Task DuplicateKeyInsidePropertyGetAccessorAndConditionalAccessReportsAgwf053()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Server.Sdk;

            namespace SampleWorker;

            public sealed class AccessorHandlers
            {
                private readonly HandlerAttemptContext? _ctx;

                public AccessorHandlers(HandlerAttemptContext? ctx)
                {
                    _ctx = ctx;
                }

                public Func<ValueTask<int>> Factory
                {
                    get
                    {
                        return async () =>
                        {
                            var first = _ctx?.RunAsync("charge", _ => ValueTask.FromResult(1));
                            var second = _ctx?.RunAsync("charge", _ => ValueTask.FromResult(2));
                            return (first.HasValue ? await first.Value : 0) + (second.HasValue ? await second.Value : 0);
                        };
                    }
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics.Length).IsEqualTo(1);
        await Assert.That(diagnostics[0].Id).IsEqualTo(AgwfCodes.DuplicateAttemptStepKey);
    }

    [Test]
    public async Task SameKeyOnDistinctIndexerElementsProducesZeroDiagnostics()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Server.Sdk;

            namespace SampleWorker;

            public sealed class ContextPool
            {
                private readonly HandlerAttemptContext[] _items;

                public ContextPool(HandlerAttemptContext[] items) => _items = items;

                public HandlerAttemptContext this[int index] => _items[index];
            }

            public static class PooledHandlers
            {
                public static async ValueTask<int> HandleAsync(ContextPool pool)
                {
                    int first = await pool[0].RunAsync("charge", _ => ValueTask.FromResult(1));
                    int second = await pool[1].RunAsync("charge", _ => ValueTask.FromResult(2));
                    return first + second;
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics).IsEmpty();
    }

    private static async Task<ImmutableArray<Diagnostic>> RunAnalyzerAsync(
        string source,
        OutputKind outputKind = OutputKind.DynamicallyLinkedLibrary,
        bool includeSdkReference = true)
    {
        var syntaxTree = CSharpSyntaxTree.ParseText(source);
        string trustedAssemblies = (string)(AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") ?? throw new InvalidOperationException("Expected non-null value."));
        var baseReferences = trustedAssemblies
            .Split(Path.PathSeparator)
            .Select(path => (MetadataReference)MetadataReference.CreateFromFile(path))
            .Append(MetadataReference.CreateFromFile(typeof(JobAttemptContext).Assembly.Location))
            .Append(MetadataReference.CreateFromFile(typeof(JsonTypeInfo).Assembly.Location))
            .ToList();

        if (includeSdkReference)
        {
            const string sdkStub = """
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
                """;
            var sdkCompilation = Bifrost.Tests.Shared.InMemoryCompilationHost.CreateWithReferences(
                "Bifrost.Server.Sdk",
                [CSharpSyntaxTree.ParseText(sdkStub)],
                baseReferences,
                new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
            using var peStream = new MemoryStream();
            var emitResult = sdkCompilation.Emit(peStream);
            if (!emitResult.Success)
            {
                throw new InvalidOperationException("Failed to emit Bifrost.Server.Sdk test stub.");
            }

            baseReferences.Add(MetadataReference.CreateFromImage(peStream.ToArray()));
        }

        var compilation = Bifrost.Tests.Shared.InMemoryCompilationHost.CreateWithReferences(
            "AnalyzerTestAssembly",
            [syntaxTree],
            baseReferences,
            new CSharpCompilationOptions(outputKind));

        var withAnalyzers = compilation.WithAnalyzers([new DuplicateAttemptStepKeyAnalyzer()]);
        var diagnostics = await withAnalyzers.GetAnalyzerDiagnosticsAsync();
        return diagnostics
            .Where(d => d.Id == AgwfCodes.DuplicateAttemptStepKey)
            .ToImmutableArray();
    }
}
