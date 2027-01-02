// =============================================================================
// <copyright file="InMemoryCacheBoundingTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Ensures default in-memory caches in core and infrastructure services use bounded
/// BitFaster caches rather than unbounded <c>ConcurrentDictionary</c> defaults.
/// </summary>
public sealed class InMemoryCacheBoundingTests
{
    private static readonly Regex ConcurrentDictionaryPattern =
        new(@"\bConcurrentDictionary\b", RegexOptions.CultureInvariant);

    private static readonly Regex BitFasterUsagePattern =
        new(@"\bBitFaster\.Caching\b", RegexOptions.CultureInvariant);

    private static readonly Regex OptOutCacheTogglePattern =
        new(@"\b(?:UseBitFasterCache|UseBoundedCache)\b", RegexOptions.CultureInvariant);

    private static readonly Regex ExpireAfterWritePattern =
        new(@"\bExpireAfterWrite\b", RegexOptions.CultureInvariant);

    /// <summary>
    /// Verifies that scheduling caches do not rely on unbounded <c>ConcurrentDictionary</c>
    /// and use <c>BitFaster.Caching</c>.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task SchedulingCaches_DoNotUseConcurrentDictionaryAndUseBitFaster()
    {
        var files = new[]
        {
            RepoTree.RequireFile("src/Bifrost/Services/Scheduling/ScheduleOccurrenceCalculator.cs"),
            RepoTree.RequireFile("src/Bifrost/Execution/Scheduling/WorkflowScheduleCadences.cs"),
        };

        var dictHits = RepoTree.Grep(files, ConcurrentDictionaryPattern, SourceText.StripCSharpCommentsAndStrings);
        await Assert.That(dictHits).IsEmpty()
            .Because($"Scheduling caches must use bounded BitFaster caches, not ConcurrentDictionary:\n{RepoTree.Format(dictHits)}");

        foreach (var file in files)
        {
            var bitFasterHits = RepoTree.Grep([file], BitFasterUsagePattern, SourceText.StripCSharpCommentsAndStrings);
            await Assert.That(bitFasterHits).IsNotEmpty()
                .Because($"{RepoTree.Relative(file)} must reference BitFaster.Caching for bounded caches.");
        }
    }

    /// <summary>
    /// Verifies that <c>StepExecutionLedgerOptions</c> and <c>InMemoryBeliefStoreOptions</c>
    /// enforce bounded BitFaster caching unconditionally with no opt-out booleans.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task InfrastructureInMemoryCaches_EnableBitFasterBoundingByDefault()
    {
        var ledgerOptions = RepoTree.RequireFile("src/Bifrost.Infrastructure/ExecutionLedgers/StepExecutionLedgerOptions.cs");
        var ledgerImpl = RepoTree.RequireFile("src/Bifrost.Infrastructure/ExecutionLedgers/InMemoryStepExecutionLedger.cs");
        var beliefOptions = RepoTree.RequireFile("src/Bifrost.Infrastructure/Selection/InMemoryBeliefStoreOptions.cs");
        var beliefImpl = RepoTree.RequireFile("src/Bifrost.Infrastructure/Selection/InMemoryBeliefStore.cs");

        await Assert.That(RepoTree.Grep([ledgerOptions, beliefOptions], OptOutCacheTogglePattern, SourceText.StripCSharpCommentsAndStrings))
            .IsEmpty()
            .Because("U-23 (BFI034): bounded cache options must not expose UseBitFasterCache or UseBoundedCache opt-out toggles.");
        await Assert.That(RepoTree.Grep([ledgerOptions], ExpireAfterWritePattern, SourceText.StripCSharpCommentsAndStrings))
            .IsNotEmpty()
            .Because("StepExecutionLedgerOptions must expose ExpireAfterWrite.");
        await Assert.That(RepoTree.Grep([ledgerImpl], BitFasterUsagePattern, SourceText.StripCSharpCommentsAndStrings))
            .IsNotEmpty()
            .Because("InMemoryStepExecutionLedger must use BitFaster.Caching.");
        await Assert.That(RepoTree.Grep([beliefImpl], BitFasterUsagePattern, SourceText.StripCSharpCommentsAndStrings))
            .IsNotEmpty()
            .Because("InMemoryBeliefStore must use BitFaster.Caching.");
    }

    /// <summary>
    /// Verifies that the cache of compiled portable programs is bounded: it declares byte limits for the host and
    /// the tenant, charges each entry against them and evicts, so its dictionary cannot grow without a bound.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task PortableProgramCache_IsBoundedByHostAndTenantBytes()
    {
        var cache = RepoTree.RequireFile("src/Bifrost/Execution/Portable/PortableProgramCache.cs");
        foreach (var required in new[] { "HostBytes", "TenantBytes", "EvictUntil", "RetainedBytes" })
        {
            var hits = RepoTree.Grep([cache], new Regex($@"\b{required}\b", RegexOptions.CultureInvariant), SourceText.StripCSharpCommentsAndStrings);
            await Assert.That(hits).IsNotEmpty()
                .Because($"PortableProgramCache must use {required} to bound its entries.");
        }
    }

    /// <summary>
    /// Verifies that <c>ServerProgramPlanner</c> and <c>WorkflowProgramResolver</c> bound their program,
    /// owner, pointer, and retirement caches through <c>BoundedCache</c> (<c>BitFaster.Caching</c>) per U-21.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task DurableRegistryProgramCaches_UseBoundedBitFasterCaches()
    {
        var planner = RepoTree.RequireFile("src/Bifrost.Durable/Workflow/Registry/ServerProgramPlanner.cs");
        var resolver = RepoTree.RequireFile("src/Bifrost.Durable/Workflow/Registry/WorkflowProgramResolver.cs");

        var plannerDicts = RepoTree.Grep([planner], ConcurrentDictionaryPattern, SourceText.StripCSharpCommentsAndStrings);
        await Assert.That(plannerDicts).IsEmpty()
            .Because($"ServerProgramPlanner must use BoundedCache instead of unbounded ConcurrentDictionary:\n{RepoTree.Format(plannerDicts)}");

        foreach (var file in new[] { planner, resolver })
        {
            var bitFasterHits = RepoTree.Grep([file], BitFasterUsagePattern, SourceText.StripCSharpCommentsAndStrings);
            await Assert.That(bitFasterHits).IsNotEmpty()
                .Because($"{RepoTree.Relative(file)} must use BitFaster.Caching via BoundedCache.");
        }
    }

    /// <summary>
    /// Verifies that MCP reflection and JSON Schema type caches use collectible
    /// <c>ConditionalWeakTable</c> mappings rather than unbounded static <c>ConcurrentDictionary</c> maps.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task McpReflectionAndSchemaCaches_UseCollectibleConditionalWeakTableWithoutConcurrentDictionary()
    {
        var files = new[]
        {
            RepoTree.RequireFile("src/Bifrost.Ontology.MCP/Internal/CompiledPropertyAccessorCache.cs"),
            RepoTree.RequireFile("src/Bifrost.Ontology.MCP/Internal/JsonSchemaHelper.cs"),
        };

        var dictHits = RepoTree.Grep(files, ConcurrentDictionaryPattern, SourceText.StripCSharpCommentsAndStrings);
        await Assert.That(dictHits).IsEmpty()
            .Because($"MCP type caches must not root CLR Type keys in static ConcurrentDictionary maps:\n{RepoTree.Format(dictHits)}");

        var cwtPattern = new Regex(@"\bConditionalWeakTable\b", RegexOptions.CultureInvariant);
        foreach (var file in files)
        {
            var cwtHits = RepoTree.Grep([file], cwtPattern, SourceText.StripCSharpCommentsAndStrings);
            await Assert.That(cwtHits).IsNotEmpty()
                .Because($"{RepoTree.Relative(file)} must key per-Type metadata through ConditionalWeakTable.");
        }
    }
}
