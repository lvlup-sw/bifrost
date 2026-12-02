// =============================================================================
// <copyright file="InMemoryArtifactStoreCategoryIsolationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Infrastructure.Tests.ArtifactStores;

/// <summary>
/// Isolation tests for category text that URI parsers treat as delimiters.
/// </summary>
/// <remarks>
/// A category is caller-supplied. The reference returned for that call must load and delete
/// only the artifact stored by that call. Rejecting the category with <see cref="ArgumentException"/>
/// before any other artifact changes is an equally valid outcome.
/// </remarks>
[Property("Category", "Unit")]
public sealed class InMemoryArtifactStoreCategoryIsolationTests
{
    /// <summary>
    /// Verifies that a reference returned for a category containing a URI delimiter loads the artifact
    /// stored by that call.
    /// </summary>
    /// <param name="suffix">Delimiter text appended to an existing artifact key.</param>
    [Test]
    [Arguments("#")]
    [Arguments("?")]
    [Arguments("#extra")]
    [Arguments("?x=1")]
    public async Task RetrieveAsync_ReferenceFromDelimitedCategory_ReturnsTheStoredArtifact(string suffix)
    {
        var store = new InMemoryArtifactStore();
        var victim = new Payload { Data = "victim-model-response" };
        var victimUri = await store.StoreAsync(victim, "reports", CancellationToken.None);
        var attacker = new Payload { Data = "attacker-note" };

        var attackerUri = await StoreOrReject(store, attacker, KeyFromReference(victimUri) + suffix);

        if (attackerUri is not null)
        {
            var retrieved = await store.RetrieveAsync<Payload>(attackerUri, CancellationToken.None);
            await Assert.That(retrieved.Data).IsEqualTo(attacker.Data);
        }

        var stillVictim = await store.RetrieveAsync<Payload>(victimUri, CancellationToken.None);
        await Assert.That(stillVictim.Data).IsEqualTo(victim.Data);
    }

    /// <summary>
    /// Verifies that deleting the reference returned for a delimited category leaves every other artifact in place.
    /// </summary>
    /// <param name="suffix">Delimiter text appended to an existing artifact key.</param>
    [Test]
    [Arguments("#")]
    [Arguments("?")]
    [Arguments("#extra")]
    [Arguments("?x=1")]
    public async Task DeleteAsync_ReferenceFromDelimitedCategory_LeavesOtherArtifacts(string suffix)
    {
        var store = new InMemoryArtifactStore();
        var victim = new Payload { Data = "victim-model-response" };
        var victimUri = await store.StoreAsync(victim, "reports", CancellationToken.None);
        var attacker = new Payload { Data = "attacker-note" };

        var attackerUri = await StoreOrReject(store, attacker, KeyFromReference(victimUri) + suffix);
        if (attackerUri is not null)
        {
            await store.DeleteAsync(attackerUri, CancellationToken.None);
        }

        var stillVictim = await store.RetrieveAsync<Payload>(victimUri, CancellationToken.None);
        await Assert.That(stillVictim.Data).IsEqualTo(victim.Data);
    }

    /// <summary>
    /// Stores the artifact, or returns null when the store rejects the category as invalid.
    /// </summary>
    /// <param name="store">The store under test.</param>
    /// <param name="artifact">The artifact to store.</param>
    /// <param name="category">The caller-supplied category.</param>
    /// <returns>The reference for the stored artifact, or null when the category is rejected.</returns>
    private static async Task<Uri?> StoreOrReject(InMemoryArtifactStore store, Payload artifact, string category)
    {
        try
        {
            return await store.StoreAsync(artifact, category, CancellationToken.None);
        }
        catch (ArgumentException)
        {
            return null;
        }
    }

    /// <summary>
    /// Reads the artifact key from a reference the same way a caller copies it out of the returned URI.
    /// </summary>
    /// <param name="reference">A reference previously returned by the store.</param>
    /// <returns>The path key without the artifacts prefix.</returns>
    private static string KeyFromReference(Uri reference)
    {
        var path = reference.AbsolutePath;
        const string prefix = "/artifacts/";
        if (path.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
        {
            return path[prefix.Length..];
        }

        return path.TrimStart('/');
    }

    /// <summary>
    /// JSON payload used to tell two stored artifacts apart.
    /// </summary>
    private sealed class Payload
    {
        /// <summary>
        /// Gets the payload text.
        /// </summary>
        public string Data { get; init; } = string.Empty;
    }
}
