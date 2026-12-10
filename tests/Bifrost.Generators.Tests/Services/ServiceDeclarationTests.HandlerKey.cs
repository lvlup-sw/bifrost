// =============================================================================
// <copyright file="ServiceDeclarationTests.HandlerKey.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    /// <summary>Checks that an omitted handler key resolves to the job key, so the graph and its digest do not change.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task OmittedHandlerKeyEmitsTheSameContractAsAnExplicitJobKey()
    {
        var explicitKey = Run(Declaration.Replace("HandlerKey = \"exports.write\"", "HandlerKey = \"write\"", StringComparison.Ordinal));
        var omitted = Run(Declaration.Replace(", HandlerKey = \"exports.write\"", string.Empty, StringComparison.Ordinal));

        await Assert.That(explicitKey.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(omitted.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(RoleArtifact(omitted)).IsEqualTo(RoleArtifact(explicitKey));
    }
}
