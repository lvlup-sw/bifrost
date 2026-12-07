// =============================================================================
// <copyright file="PortableFluentMigrationInventoryTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;
using System.Runtime.CompilerServices;
using Strategos.Builders;
using Strategos.Services;
using Strategos.Tests.FixtureExport;

namespace Strategos.Tests.PublicApi;

/// <summary>Guards the published fluent authoring API that produces the portable service graph.</summary>
public sealed class PortableFluentMigrationInventoryTests
{
    [Test]
    public async Task PublishedPortableAuthoringSignaturesMatchInventory()
    {
        var path = Path.Combine(FixturePaths.RepoRoot, "docs", "src", "content", "docs", "reference", "portable-fluent-inventory.md");
        var page = (await File.ReadAllTextAsync(path)).ReplaceLineEndings("\n");
        var snapshot = page.Split("```csharp\n", StringSplitOptions.None)[1].Split("\n```", StringSplitOptions.None)[0];
        var assembly = typeof(ServiceBuilder).Assembly;
        var builders = assembly.GetExportedTypes().Where(t => t.Namespace == typeof(ServiceBuilder).Namespace
            && t.Name.Split('`')[0].EndsWith("Builder", StringComparison.Ordinal)).ToHashSet();
        var extensions = assembly.GetExportedTypes().Where(t => t.GetMethods(BindingFlags.Static | BindingFlags.Public)
            .Any(m => m.IsDefined(typeof(ExtensionAttribute))
                && m.GetParameters()[0].ParameterType is { } target
                && builders.Contains(target.IsGenericType ? target.GetGenericTypeDefinition() : target)));
        var signatures = FluentMigrationInventory.Signatures(builders.Concat(extensions).Append(typeof(Service)));
        await Assert.That(string.Join('\n', signatures)).IsEqualTo(snapshot);
    }
}
