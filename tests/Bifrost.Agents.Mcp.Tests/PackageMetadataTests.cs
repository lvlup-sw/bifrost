// =============================================================================
// <copyright file="PackageMetadataTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;

namespace Strategos.Agents.Mcp.Tests;

[Property("Category", "Unit")]
public sealed class PackageMetadataTests
{
    [Test]
    public async Task StrategosAgents_CoreAssembly_DoesNotReferenceModelContextProtocol()
    {
        // The core Strategos.Agents package must stay free of MCP dependencies
        // (port/adapter separation).
        var coreAssembly = typeof(Strategos.Agents.Abstractions.IAgentStep<,>).Assembly;
        var referenced = coreAssembly.GetReferencedAssemblies();
        foreach (var refName in referenced)
        {
            await Assert.That(refName.Name?.StartsWith("ModelContextProtocol", StringComparison.OrdinalIgnoreCase) ?? false).IsFalse();
        }
    }
}
