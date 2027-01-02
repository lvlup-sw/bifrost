// =============================================================================
// <copyright file="U22ConservationRulesTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// Positive and negative fixtures for U-22 conservation rules:
/// tightened BFI005, BFI021, BFI022, BFI028 and new BFI029, BFI030, BFI031.
/// </summary>
public sealed class U22ConservationRulesTests
{
    [Test]
    public async Task Bfi005AutoClassifiesWorkflowBudgetAndCanonicalTransitionTypes()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi005, """
            "deterministic": ["Fixture.ExplicitDeterministic"],
            "symbols": ["System.DateTimeOffset.UtcNow", "System.Guid.CreateVersion7"]
            """);
        const string source = """
            using System;
            namespace Bifrost.Abstractions
            {
                public interface IWorkflowBudget { }
                public interface IResourceBudget { }
            }
            namespace Bifrost.Conventions
            {
                [AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct)]
                public sealed class CanonicalTransitionAttribute : Attribute { }
            }
            namespace Fixture
            {
                public sealed class ExplicitDeterministic { }

                public sealed class BadBudget : Bifrost.Abstractions.IWorkflowBudget
                {
                    public DateTimeOffset Read() => DateTimeOffset.UtcNow;
                }

                [Bifrost.Conventions.CanonicalTransition]
                public sealed class BadTransition
                {
                    public Guid NextId() => Guid.CreateVersion7();
                }

                public sealed class NonDeterministicHost
                {
                    public DateTimeOffset Read() => DateTimeOffset.UtcNow;
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi005, BfiCatalog.Bfi005]);
    }

    [Test]
    public async Task Bfi021RejectsThreadStaticMemoizationAndThreadLocalOutsideThreadScratchOwners()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi021, $$"""
            "lists": {
              "httpBodyProjects": ["{{AnalyzerHarness.Project}}"],
              "threadScratchOwners": ["Fixture.ApprovedScratch"]
            }
            """);
        const string source = """
            using System;
            using System.Collections.Generic;
            using System.Threading;
            namespace Fixture
            {
                public sealed class ApprovedScratch
                {
                    [ThreadStatic]
                    private static Dictionary<string, int>? allowed;
                    public static int Count => allowed?.Count ?? 0;
                }

                public sealed class BadMemoization
                {
                    [ThreadStatic]
                    private static (string? Key, int Value) mruCache;

                    private static readonly ThreadLocal<int> localCounter = new();

                    public static int Read() => mruCache.Value + localCounter.Value;
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi021, BfiCatalog.Bfi021]);
    }

    [Test]
    public async Task Bfi022RejectsUtf16ParseReparseAndPropertyNameGetString()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi022, """
            "lists": {
              "zeroAllocTargets": ["Fixture.HotReader"],
              "utf16ParseOwners": ["Fixture.AuthoringLoader"]
            }
            """);
        const string source = """
            using System;
            using System.Text.Json;
            namespace Fixture
            {
                public static class AuthoringLoader
                {
                    public static JsonValueKind Load(string text)
                    {
                        using var doc = JsonDocument.Parse(text);
                        return doc.RootElement.ValueKind;
                    }
                }

                public static class HotReader
                {
                    public static bool BadPropertyName(ref Utf8JsonReader reader)
                    {
                        if (reader.TokenType == JsonTokenType.PropertyName)
                        {
                            var name = reader.GetString();
                            return name == "state";
                        }

                        return false;
                    }

                    public static bool GoodPropertyName(ref Utf8JsonReader reader)
                    {
                        if (reader.TokenType == JsonTokenType.PropertyName)
                        {
                            return reader.ValueTextEquals("state"u8);
                        }

                        return false;
                    }

                    public static JsonValueKind BadUtf16Parse(string json)
                    {
                        using var doc = JsonDocument.Parse(json);
                        return doc.RootElement.ValueKind;
                    }

                    public static string IndependentParse(JsonElement element, byte[] otherUtf8)
                    {
                        _ = element.GetRawText();
                        using var doc = JsonDocument.Parse(otherUtf8);
                        return doc.RootElement.GetRawText();
                    }

                    public static string ExtractAfterParse(byte[] utf8) =>
                        JsonDocument.Parse(utf8).RootElement.GetRawText();

                    public static JsonValueKind BadReparse(JsonElement element)
                    {
                        string raw = element.GetRawText();
                        using var doc = JsonDocument.Parse(System.Text.Encoding.UTF8.GetBytes(raw));
                        return doc.RootElement.ValueKind;
                    }
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi022, BfiCatalog.Bfi022, BfiCatalog.Bfi022]);
    }

    [Test]
    public async Task Bfi028RejectsTransitiveSingleRowWriteFromHotRoots()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi028, """
            "owners": ["Fixture.GroupCommitLane`2"],
            "lists": {
              "hotRoots": ["Fixture.Runner.RunSingleGrantIterationAsync"]
            }
            """);
        const string source = """
            using System.Threading.Tasks;
            using Bifrost.Conventions;
            namespace Npgsql
            {
                public sealed class NpgsqlCommand
                {
                    public Task<int> ExecuteNonQueryAsync() => Task.FromResult(1);
                }
            }
            namespace Fixture
            {
                public sealed class GroupCommitLane<TIn, TOut>
                {
                    public Task FlushAsync(Npgsql.NpgsqlCommand cmd) => cmd.ExecuteNonQueryAsync();
                }

                public sealed class Runner
                {
                    public Task RunSingleGrantIterationAsync(Npgsql.NpgsqlCommand cmd) => HelperAsync(cmd);

                    private Task HelperAsync(Npgsql.NpgsqlCommand cmd) => cmd.ExecuteNonQueryAsync();

                    public Task ColdEndpointAsync(Npgsql.NpgsqlCommand cmd) => cmd.ExecuteNonQueryAsync();
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi028]);
    }

    [Test]
    public async Task Bfi029RejectsIdentifierLoopImmutableDictionaryCompilationFieldAndEnumDictionaryClone()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi029, """
            "lists": {
              "identifierOwners": ["Bifrost.Services.PortableIdentity"]
            }
            """);
        const string source = """
            using System;
            using System.Collections.Generic;
            using System.Collections.Immutable;
            namespace Bifrost.Services
            {
                public static class PortableIdentity
                {
                    public static bool IsValid(string value)
                    {
                        for (int i = 0; i < value.Length; i++)
                        {
                            char c = value[i];
                            if (!char.IsAsciiLetterOrDigit(c) && c is not ('.' or '_' or ':' or '-'))
                            {
                                return false;
                            }
                        }

                        return true;
                    }
                }
            }
            namespace Bifrost.Services.Compilation
            {
                public sealed class BadCompiledTable
                {
                    private readonly ImmutableDictionary<string, int> lookup = ImmutableDictionary<string, int>.Empty;
                    public int Count => this.lookup.Count;
                }
            }
            namespace Fixture
            {
                public enum Kind { A, B, C }

                public sealed record BadBudget(Dictionary<Kind, long> Map)
                {
                    public Dictionary<Kind, long> WithCapacity() => new(4);

                    public Dictionary<Kind, long> WithComparer() => new(EqualityComparer<Kind>.Default);

                    public Dictionary<Kind, long> WithBoth() => new(4, EqualityComparer<Kind>.Default);

                    public BadBudget WithAdded(Kind k, long v)
                    {
                        var copy = new Dictionary<Kind, long>(this.Map);
                        copy[k] = v;
                        return this with { Map = copy };
                    }
                }

                public static class BadValidator
                {
                    public static bool Check(string value)
                    {
                        for (int i = 0; i < value.Length; i++)
                        {
                            char c = value[i];
                            if (!char.IsAsciiLetterOrDigit(c) && c is not ('.' or '_' or ':' or '-'))
                            {
                                return false;
                            }
                        }

                        return true;
                    }
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi029, BfiCatalog.Bfi029, BfiCatalog.Bfi029]);
    }

    [Test]
    public async Task Bfi030RejectsForceYieldingHotPrivateAsyncTaskAndUnguardedSetTagBoxing()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi030, """
            "lists": {
              "yieldOwners": ["Fixture.ApprovedScheduler"],
              "hotAsyncTypes": ["Fixture.HotRunner"]
            }
            """);
        const string source = """
            using System.Diagnostics;
            using System.Threading.Tasks;
            namespace Fixture
            {
                public sealed class ApprovedScheduler
                {
                    public async Task YieldAsync() => await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
                }

                public sealed class HotRunner
                {
                    public async ValueTask<int> RunAsync(Activity? activity)
                    {
                        await Task.Yield();
                        activity?.SetTag("count", 42);
                        if (activity is { IsAllDataRequested: true })
                        {
                            activity.SetTag("guarded", 7);
                        }

                        return await this.BadPrivateHelperAsync();
                    }

                    public void Tags(Activity activity, Activity other)
                    {
                        if (!activity.IsAllDataRequested)
                        {
                            activity.SetTag("inverted", 1);
                        }

                        if (other.IsAllDataRequested)
                        {
                            activity.SetTag("wrong", 1);
                        }

                        if (activity.IsAllDataRequested) return;
                        activity.SetTag("exit", 1);
                    }

                    public void Guarded(Activity activity)
                    {
                        if (activity is not { IsAllDataRequested: true }) return;
                        activity.SetTag("guarded", 1);
                    }

                    private async Task<int> BadPrivateHelperAsync()
                    {
                        await Task.CompletedTask;
                        return 1;
                    }

                    private async ValueTask<int> GoodPrivateHelperAsync()
                    {
                        await Task.CompletedTask;
                        return 1;
                    }
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([
            BfiCatalog.Bfi030, BfiCatalog.Bfi030, BfiCatalog.Bfi030,
            BfiCatalog.Bfi030, BfiCatalog.Bfi030, BfiCatalog.Bfi030,
        ]);
    }

    [Test]
    public async Task Bfi031RejectsDigestHexEqualityAndRedundantValidatedIdentityChecks()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi031, string.Empty);
        const string source = """
            using System;
            namespace Bifrost.Services
            {
                public static class PortableIdentity
                {
                    public static string RequireIdentifier(string value) => value;
                }

                public readonly record struct VersionedKey(string Name, int Version);

                public readonly record struct OperationKey(string Value);
            }
            namespace Fixture
            {
                public static class CanonicalJsonDigest
                {
                    public static string ComputeHex(string input) => input;
                }

                public static class Probe
                {
                    public static bool CompareBeforeDigest(string input)
                    {
                        string value = "ready";
                        bool ready = value == "ready";
                        value = CanonicalJsonDigest.ComputeHex(input);
                        return ready;
                    }

                    public static bool CompareAfterOverwrite(string input)
                    {
                        string value = CanonicalJsonDigest.ComputeHex(input);
                        value = input;
                        return value.Equals("ready");
                    }

                    public static bool ConditionalOverwrite(string input, bool clear)
                    {
                        string value = CanonicalJsonDigest.ComputeHex(input);
                        if (clear)
                        {
                            value = input;
                        }

                        return value == "ready";
                    }

                    public static bool BadDigestCheck(string input, string expected)
                    {
                        var hex = CanonicalJsonDigest.ComputeHex(input);
                        return hex == expected;
                    }

                    public static string BadIdentityRecheck(Bifrost.Services.VersionedKey key) =>
                        Bifrost.Services.PortableIdentity.RequireIdentifier(key.Name);

                    public static Bifrost.Services.OperationKey BadOperationKeyWrap(Bifrost.Services.OperationKey existing) =>
                        new Bifrost.Services.OperationKey(existing.Value);

                    public static string GoodRawCheck(string untrusted) =>
                        Bifrost.Services.PortableIdentity.RequireIdentifier(untrusted);
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi031, BfiCatalog.Bfi031, BfiCatalog.Bfi031, BfiCatalog.Bfi031]);
    }
}
