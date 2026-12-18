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

    [Test]
    [Arguments("return Math.Sign(double.NaN);", true)]
    [Arguments("return Math.Sign(float.NaN);", true)]
    [Arguments("return Math.Sign(Value);", false)]
    [Arguments("return (int)Box;", true)]
    [Arguments("return (int)Maybe;", true)]
    [Arguments("return unchecked((short)Value);", false)]
    [Arguments("return Span.CompareTo(other.Span);", false)]
    [Arguments("return unchecked(Span + other.Span).CompareTo(TimeSpan.Zero);", true)]
    [Arguments("int n = Value; checked { n++; } return n;", true)]
    [Arguments("int n = Value; n /= other.Value; return n;", true)]
    [Arguments("var a = new int[Value]; return Value;", true)]
    [Arguments("var k = new Key(Value); return Value;", true)]
    [Arguments("return K.Score;", true)]
    [Arguments("return K.Equals(other.K) ? 1 : 0;", true)]
    [Arguments("return -K;", true)]
    [Arguments("return K + other.K;", true)]
    [Arguments("return (int)K;", true)]
    public async Task VerifiesOperationsIndividually(string body, bool rejected)
    {
        string source = $$"""
            using System;
            using Bifrost.Concurrency;
            [NonThrowingComparable]
            public struct Key : IComparable<Key>
            {
                public Key(int v) => throw new Exception();
                public int CompareTo(Key other) => 0;
                public int Score => throw new Exception();
                public bool Equals(Key other) => throw new Exception();
                public static int operator -(Key k) => throw new Exception();
                public static int operator +(Key a, Key b) => throw new Exception();
                public static explicit operator int(Key k) => throw new Exception();
            }
            [NonThrowingComparable]
            public struct Rank : IComparable<Rank>
            {
                public object Box;
                public int? Maybe;
                public int Value;
                public TimeSpan Span;
                public Key K;
                public int CompareTo(Rank other) { {{body}} }
            }
            """;
        var diagnostics = await RunAnalyzerAsync(source);
        await Assert.That(diagnostics.Length).IsEqualTo(rejected ? 1 : 0);
        if (rejected)
        {
            await Assert.That(diagnostics.Single().Id).IsEqualTo("BF130");
        }
    }

    private static async Task<ImmutableArray<Diagnostic>> RunAnalyzerAsync(string source)
    {
        var syntaxTree = CSharpSyntaxTree.ParseText(source);
        string assemblies = AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") as string
            ?? throw new InvalidOperationException("The analyzer test host requires trusted platform assemblies.");
        var references = assemblies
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

        var errors = compilation.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error);
        await Assert.That(string.Join(Environment.NewLine, errors)).IsEmpty();
        var withAnalyzers = compilation.WithAnalyzers([new NonThrowingComparableAnalyzer()]);
        return await withAnalyzers.GetAnalyzerDiagnosticsAsync();
    }
}
