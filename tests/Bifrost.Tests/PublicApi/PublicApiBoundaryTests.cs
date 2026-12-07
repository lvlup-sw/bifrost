// =============================================================================
// <copyright file="PublicApiBoundaryTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Tests.FixtureExport;

namespace Strategos.Tests.PublicApi;

/// <summary>
/// Keeps the cross-product notification's documented surface in sync with the
/// historical API removals and the remaining shared definition contracts.
/// </summary>
public sealed class PublicApiBoundaryTests
{
    private static string WorkflowPath { get; } = Path.Combine(
        FixturePaths.RepoRoot, ".github", "workflows", "public-api-drift.yml");

    [Test]
    public async Task PublicApiGate_BoundaryDocumented()
    {
        var text = await File.ReadAllTextAsync(WorkflowPath);

        await Assert.That(text).Contains("Gated surface boundary (#106)");

        await Assert.That(text).Contains("seven");
        await Assert.That(text).Contains("internal in 4.0");

        await Assert.That(text).Contains("local analyzer allowlist");
        await Assert.That(text).Contains("WorkflowActionReference");

        await Assert.That(text).Contains("PublicAPI.Unshipped.txt");
    }
}
