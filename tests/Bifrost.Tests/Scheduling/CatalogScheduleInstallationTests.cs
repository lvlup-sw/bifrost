// =============================================================================
// <copyright file="CatalogScheduleInstallationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;
using System.Runtime.CompilerServices;

using Bifrost.Execution.Scheduling;

namespace Bifrost.Tests.Scheduling;

/// <summary>
/// Tests verifying that a catalog installation names where it installs, so the adjacent digest, service and tenant
/// strings cannot be swapped by position (API review checklist P1).
/// </summary>
[Property("Category", "Unit")]
public sealed class CatalogScheduleInstallationTests
{
    /// <summary>Verifies that no public constructor takes the installation target by position.</summary>
    /// <returns>A task that represents the asynchronous test.</returns>
    [Test]
    public async Task NoPublicConstructorTakesTheTargetByPosition()
    {
        var constructors = typeof(CatalogScheduleInstallation).GetConstructors(BindingFlags.Public | BindingFlags.Instance);
        await Assert.That(constructors.All(constructor => constructor.GetParameters().Length == 0)).IsTrue();
    }

    /// <summary>Verifies that every member that says where to install is required by name.</summary>
    /// <returns>A task that represents the asynchronous test.</returns>
    [Test]
    [Arguments(nameof(CatalogScheduleInstallation.Dispatcher))]
    [Arguments(nameof(CatalogScheduleInstallation.GraphDigest))]
    [Arguments(nameof(CatalogScheduleInstallation.Service))]
    [Arguments(nameof(CatalogScheduleInstallation.Tenant))]
    [Arguments(nameof(CatalogScheduleInstallation.Anchor))]
    public async Task EveryTargetMemberIsRequiredByName(string member)
    {
        var property = typeof(CatalogScheduleInstallation).GetProperty(member)!;
        await Assert.That(property.IsDefined(typeof(RequiredMemberAttribute), inherit: false)).IsTrue();
    }
}
