// =============================================================================
// <copyright file="HybridCacheConservationRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json.Nodes;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Rules;
using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>Unit tests for BFI036 (U-22): HybridCache [ImmutableObject(true)] payload conservation and dual-L1 probe flag scoping.</summary>
public sealed class HybridCacheConservationRuleTests
{
    private const string HybridCacheStubs = """
        namespace Microsoft.Extensions.Caching.Hybrid
        {
            using System;
            using System.Collections.Generic;
            using System.Threading;
            using System.Threading.Tasks;

            [Flags]
            public enum HybridCacheEntryFlags
            {
                None = 0,
                DisableLocalCacheRead = 1,
                DisableLocalCacheWrite = 2,
                DisableDistributedCacheRead = 4,
                DisableDistributedCacheWrite = 8,
                DisableUnderlyingData = 16,
            }

            public sealed class HybridCacheEntryOptions
            {
                public TimeSpan? Expiration { get; init; }

                public TimeSpan? LocalCacheExpiration { get; init; }

                public HybridCacheEntryFlags? Flags { get; init; }
            }

            public abstract class HybridCache
            {
                public abstract ValueTask<T> GetOrCreateAsync<T>(
                    string key,
                    Func<CancellationToken, ValueTask<T>> factory,
                    HybridCacheEntryOptions? options = null,
                    IEnumerable<string>? tags = null,
                    CancellationToken cancellationToken = default);

                public abstract ValueTask<T> GetOrCreateAsync<TState, T>(
                    string key,
                    TState state,
                    Func<TState, CancellationToken, ValueTask<T>> factory,
                    HybridCacheEntryOptions? options = null,
                    IEnumerable<string>? tags = null,
                    CancellationToken cancellationToken = default);

                public abstract ValueTask SetAsync<T>(
                    string key,
                    T value,
                    HybridCacheEntryOptions? options = null,
                    IEnumerable<string>? tags = null,
                    CancellationToken cancellationToken = default);
            }
        }

        """;

    private static string DefaultScope => AnalyzerHarness.Scope(
        BfiCatalog.Bfi036,
        """
        "lists": {
          "dualL1Owners": ["Fixture.DualL1CacheOwner"]
        }
        """);

    [Test]
    public async Task RejectsMutableUnsealedOrArrayPayloadsInHybridCacheAndAllowsImmutableSealedValueStringAndOpenTypes()
    {
        const string source = HybridCacheStubs + """
            namespace Fixture
            {
                using System.ComponentModel;
                using System.Threading;
                using System.Threading.Tasks;
                using Microsoft.Extensions.Caching.Hybrid;

                [ImmutableObject(true)]
                public sealed record ValidSealedImmutable(string Id);

                [ImmutableObject(true)]
                public record BrokenUnsealedImmutable(string Id);

                [ImmutableObject(false)]
                public sealed record BrokenImmutableFalse(string Id);

                public sealed record BrokenMissingAttribute(string Id);

                public readonly record struct ValidValueStruct(long Epoch);

                public static class Probe
                {
                    public static async Task BrokenCallsAsync(HybridCache cache, CancellationToken ct)
                    {
                        _ = await cache.GetOrCreateAsync<BrokenMissingAttribute?>(
                            "k1",
                            static _ => ValueTask.FromResult<BrokenMissingAttribute?>(null),
                            cancellationToken: ct);
                        _ = await cache.GetOrCreateAsync<int, BrokenUnsealedImmutable>(
                            "k2",
                            1,
                            static (s, _) => ValueTask.FromResult(new BrokenUnsealedImmutable(s.ToString())),
                            cancellationToken: ct);
                        await cache.SetAsync("k3", new BrokenImmutableFalse("x"), cancellationToken: ct);
                        _ = await cache.GetOrCreateAsync<string[]?>(
                            "k4",
                            static _ => ValueTask.FromResult<string[]?>(null),
                            cancellationToken: ct);
                        await cache.SetAsync<byte[]>("k5", [1, 2, 3], cancellationToken: ct);
                    }

                    public static async Task<T?> ValidOpenGenericAsync<T>(HybridCache cache, CancellationToken ct)
                    {
                        _ = await cache.GetOrCreateAsync<ValidSealedImmutable?>(
                            "v1",
                            static _ => ValueTask.FromResult<ValidSealedImmutable?>(null),
                            cancellationToken: ct);
                        _ = await cache.GetOrCreateAsync<string?>(
                            "v2",
                            static _ => ValueTask.FromResult<string?>("ok"),
                            cancellationToken: ct);
                        _ = await cache.GetOrCreateAsync<int>(
                            "v3",
                            static _ => ValueTask.FromResult(42),
                            cancellationToken: ct);
                        await cache.SetAsync<ValidValueStruct?>("v4", new ValidValueStruct(7), cancellationToken: ct);
                        return await cache.GetOrCreateAsync<T?>(
                            "v5",
                            static _ => ValueTask.FromResult<T?>(default),
                            cancellationToken: ct);
                    }
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, DefaultScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([
            BfiCatalog.Bfi036,
            BfiCatalog.Bfi036,
            BfiCatalog.Bfi036,
            BfiCatalog.Bfi036,
            BfiCatalog.Bfi036,
        ]);
    }

    [Test]
    public async Task RejectsDisableUnderlyingDataWithDisableLocalCacheWriteOutsideDeclaredDualL1Owners()
    {
        const string source = HybridCacheStubs + """
            namespace Fixture
            {
                using Microsoft.Extensions.Caching.Hybrid;

                public static class BrokenProbeStore
                {
                    private static readonly HybridCacheEntryOptions TwoFlags = new()
                    {
                        Flags = HybridCacheEntryFlags.DisableUnderlyingData
                            | HybridCacheEntryFlags.DisableLocalCacheWrite,
                    };

                    private static readonly HybridCacheEntryOptions ThreeFlags = new()
                    {
                        Flags = HybridCacheEntryFlags.DisableUnderlyingData
                            | HybridCacheEntryFlags.DisableLocalCacheWrite
                            | HybridCacheEntryFlags.DisableDistributedCacheWrite,
                    };

                    public static HybridCacheEntryFlags DynamicOuter(HybridCacheEntryFlags extraFlags) =>
                        (HybridCacheEntryFlags.DisableUnderlyingData | HybridCacheEntryFlags.DisableLocalCacheWrite) | extraFlags;

                    public static System.Func<string, MutablePayload, HybridCacheEntryOptions?, System.Collections.Generic.IEnumerable<string>?, System.Threading.CancellationToken, System.Threading.Tasks.ValueTask> BindDelegate(HybridCache cache) =>
                        cache.SetAsync<MutablePayload>;

                    public static (HybridCacheEntryOptions, HybridCacheEntryOptions) Read() => (TwoFlags, ThreeFlags);
                }

                public sealed class MutablePayload
                {
                    public string Name { get; set; } = string.Empty;
                }

                public static class ValidL1PopulatingProbeStore
                {
                    public static readonly HybridCacheEntryOptions ProbeOptions = new()
                    {
                        Flags = HybridCacheEntryFlags.DisableUnderlyingData
                            | HybridCacheEntryFlags.DisableDistributedCacheWrite,
                    };
                }

                public static class DualL1CacheOwner
                {
                    public static readonly HybridCacheEntryOptions ProbeOptions = new()
                    {
                        Flags = HybridCacheEntryFlags.DisableUnderlyingData
                            | HybridCacheEntryFlags.DisableLocalCacheWrite
                            | HybridCacheEntryFlags.DisableDistributedCacheWrite,
                    };
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, DefaultScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([
            BfiCatalog.Bfi036,
            BfiCatalog.Bfi036,
            BfiCatalog.Bfi036,
            BfiCatalog.Bfi036,
        ]);
    }

    [Test]
    public async Task RepositoryScopeEnrollsAllRing1ProjectsAndExactDualL1Owners()
    {
        var problems = ScopeFile.TryParse(RepositoryScope.Text, RepositoryScope.ProductProjects, out var scope);

        await Assert.That(problems).IsEmpty();
        await Assert.That(scope).IsNotNull();
        var rule = scope!.Rules[BfiCatalog.Bfi036];
        await Assert.That(rule.List(HybridCacheConservationRule.DualL1Owners)).IsEquivalentTo([
            "Bifrost.Infrastructure.ExecutionLedgers.InMemoryStepExecutionLedger",
            "Bifrost.Infrastructure.Selection.InMemoryBeliefStore",
            "Bifrost.Ontology.Embeddings.CachingEmbeddingProvider",
        ]);

        var block = (JsonObject)JsonNode.Parse(RepositoryScope.Text)!["rules"]![BfiCatalog.Bfi036]!.DeepClone();
        block["projects"] = new JsonArray(AnalyzerHarness.Project);
        string realScope = new JsonObject { ["rules"] = new JsonObject { [BfiCatalog.Bfi036] = block } }.ToJsonString();

        const string probeSource = HybridCacheStubs + """
            namespace Bifrost.Infrastructure.Selection
            {
                using Microsoft.Extensions.Caching.Hybrid;

                internal sealed class InMemoryBeliefStore
                {
                    internal static readonly HybridCacheEntryOptions Allowed = new()
                    {
                        Flags = HybridCacheEntryFlags.DisableUnderlyingData
                            | HybridCacheEntryFlags.DisableLocalCacheWrite,
                    };
                }

                internal sealed class HybridBeliefStore
                {
                    internal static readonly HybridCacheEntryOptions Forbidden = new()
                    {
                        Flags = HybridCacheEntryFlags.DisableUnderlyingData
                            | HybridCacheEntryFlags.DisableLocalCacheWrite,
                    };
                }
            }
            """;

        var realResult = await AnalyzerHarness.RunAsync(probeSource, realScope);

        await Assert.That(realResult.CompilerErrors).IsEmpty();
        await Assert.That(realResult.Ids).IsEquivalentTo([BfiCatalog.Bfi036]);
    }
}
