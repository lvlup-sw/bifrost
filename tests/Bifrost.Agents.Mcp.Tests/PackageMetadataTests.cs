// =============================================================================
// <copyright file="PackageMetadataTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;

namespace Bifrost.Agents.Mcp.Tests;

[Property("Category", "Unit")]
public sealed class PackageMetadataTests
{
    // The core Bifrost.Agents package must stay free of MCP dependencies
    // (port/adapter separation).
    [Test]
    public async Task BifrostAgents_CoreAssembly_DoesNotReferenceModelContextProtocol()
    {
        var coreAssembly = typeof(Bifrost.Agents.Abstractions.IAgentStep<,>).Assembly;
        var referenced = coreAssembly.GetReferencedAssemblies();
        foreach (var refName in referenced)
        {
            await Assert.That(refName.Name?.StartsWith("ModelContextProtocol", StringComparison.OrdinalIgnoreCase) ?? false).IsFalse();
        }
    }
}
