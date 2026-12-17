// =============================================================================
// <copyright file="NonThrowingComparableAnalyzerTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using Bifrost.Concurrency;
using Bifrost.Generators.Analyzers;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Generators.Tests.Diagnostics;

[Property("Category", "Unit")]
public sealed class NonThrowingComparableAnalyzerTests
{
    [Test]
    public async Task PureCompositeAndNestedComparableStructsProduceNoDiagnostics()
    {
        const string source = """
            using System;
            using Bifrost.Concurrency;

            namespace SampleApp;

            public enum WorkTier { High, Low }

            [NonThrowingComparable]
            public readonly record struct SubKey(long Epoch, int Shard) : IComparable<SubKey>
            {
                public int CompareTo(SubKey other)
                {
                    int c = Epoch.CompareTo(other.Epoch);
                    return c != 0 ? c : Shard.CompareTo(other.Shard);
                }
            }

            [NonThrowingComparable]
            public readonly record struct CompositePriority(WorkTier Tier, SubKey Key, Guid TieBreaker) : IComparable<CompositePriority>
            {
                public int CompareTo(CompositePriority other)
                {
                    int c = ((int)Tier).CompareTo((int)other.Tier);
                    if (c != 0) return c;
                    c = Key.CompareTo(other.Key);
                    return c != 0 ? c : TieBreaker.CompareTo(other.TieBreaker);
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics.Length).IsEqualTo(0);
    }

    [Test]
    public async Task ThrowingCompareToReportsBf130()
    {
        const string source = """
            using System;
            using Bifrost.Concurrency;

            namespace SampleApp;

            [NonThrowingComparable]
            public readonly struct BadPriority : IComparable<BadPriority>
            {
                public readonly int Value;

                public int CompareTo(BadPriority other)
                {
                    if (Value < 0)
                    {
                        throw new InvalidOperationException();
                    }

                    return Value.CompareTo(other.Value);
                }
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics.Length).IsEqualTo(1);
        await Assert.That(diagnostics[0].Id).IsEqualTo("BF130");
        await Assert.That(diagnostics[0].GetMessage()).Contains("BadPriority");
    }

    [Test]
    public async Task MissingSelfComparableInterfaceReportsBf130()
    {
        const string source = """
            using Bifrost.Concurrency;

            namespace SampleApp;

            [NonThrowingComparable]
            public readonly struct NotComparable
            {
                public readonly int Value;
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics.Length).IsEqualTo(1);
        await Assert.That(diagnostics[0].Id).IsEqualTo("BF130");
    }

    [Test]
    public async Task InterfaceOrStringDispatchInCompareToReportsBf130()
    {
        const string source = """
            using System;
            using System.Collections.Generic;
            using Bifrost.Concurrency;

            namespace SampleApp;

            [NonThrowingComparable]
            public readonly struct VirtualDispatchPriority : IComparable<VirtualDispatchPriority>
            {
                public readonly int Value;
                public readonly IComparer<int> Custom;

                public int CompareTo(VirtualDispatchPriority other) => Custom.Compare(Value, other.Value);
            }
            """;

        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics.Length).IsEqualTo(1);
        await Assert.That(diagnostics[0].Id).IsEqualTo("BF130");
    }

    private static async Task<ImmutableArray<Diagnostic>> RunAnalyzerAsync(string source)
    {
        var syntaxTree = CSharpSyntaxTree.ParseText(source);
        var references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator)
            .Select(path => MetadataReference.CreateFromFile(path))
            .Cast<MetadataReference>()
            .Append(MetadataReference.CreateFromFile(typeof(NonThrowingComparableAttribute).Assembly.Location))
            .ToArray();

        var compilation = CSharpCompilation.Create(
            "NonThrowingAnalyzerProbe",
            [syntaxTree],
            references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        var withAnalyzers = compilation.WithAnalyzers([new NonThrowingComparableAnalyzer()]);
        return await withAnalyzers.GetAnalyzerDiagnosticsAsync();
    }
}
