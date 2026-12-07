// =============================================================================
// <copyright file="StepFluentMigrationInventoryTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;
using System.Runtime.CompilerServices;

using Microsoft.CodeAnalysis;

using Strategos.Tests.FixtureExport;

namespace Strategos.Tests.PublicApi;

/// <summary>Keep the migration inventory tied to the compiled, consumer-visible step authoring API.</summary>
public sealed class StepFluentMigrationInventoryTests
{
    [Test]
    public async Task PublishedStepAuthoringSignaturesMatchInventory()
    {
        var path = Path.Combine(FixturePaths.RepoRoot, "docs", "src", "content", "docs", "reference", "step-fluent-inventory.md");
        var page = (await File.ReadAllTextAsync(path)).ReplaceLineEndings("\n");
        var snapshot = page.Split("```csharp\n", StringSplitOptions.None).Single(text => text.Contains("\n```", StringComparison.Ordinal));
        var expected = snapshot[..snapshot.IndexOf("\n```", StringComparison.Ordinal)];
        var assembly = typeof(Strategos.Builders.Workflow<>).Assembly;
        var allTypes = assembly.GetExportedTypes();
        var owners = allTypes.Where(t => t.Namespace == "Strategos.Builders" && (t.IsInterface
                || t.GetInterfaces().Any(i => i.Namespace == "Strategos.Builders")
                || t.GetMethods().Any(m => m.IsDefined(typeof(ExtensionAttribute)) && m.GetParameters()[0].ParameterType.Namespace == "Strategos.Builders")))
            .Append(typeof(Strategos.Builders.Workflow<>)).Append(typeof(Strategos.Definitions.BranchCase<,>));
        var signatures = FluentMigrationInventory.Signatures(owners,
            (owner, member) => owner.Name != "BranchCase" || member is IPropertySymbol || member.IsStatic);
        await Assert.That(string.Join('\n', signatures)).IsEqualTo(expected);
    }
}
