// =============================================================================
// <copyright file="ServiceDeclarationTests.HeaderProbe.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Generators.Tests.Services;

/// <summary>Tests the header probe of a service file through the generator.</summary>
public sealed partial class ServiceDeclarationTests
{
    /// <summary>Checks that a service file of format 99 reports the version at its place and emits nothing.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ServiceFileOfFormat99ReportsTheVersion()
    {
        var output = Run(string.Empty, new TestFile("future.service.json", "{\n  \"serviceKey\": \"future\",\n  \"formatVersion\": 99\n}"));
        var diagnostic = output.Diagnostics.ExceptReviewReducers().Single();
        var position = diagnostic.Location.GetLineSpan();

        await Assert.That(diagnostic.Id).IsEqualTo("BF102");
        await Assert.That(diagnostic.GetMessage()).Contains("format version 99");
        await Assert.That(position.Path).IsEqualTo("future.service.json");
        await Assert.That(position.StartLinePosition).IsEqualTo(new Microsoft.CodeAnalysis.Text.LinePosition(2, 19));
        await Assert.That(output.GeneratedTrees).IsEmpty();
    }

    /// <summary>Checks that a format 4 service file with an unknown feature reports the feature and emits nothing.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ServiceFileWithAnUnknownFeatureReportsTheFeature()
    {
        var output = Run(string.Empty, new TestFile("future.service.json", "{\"formatVersion\":4,\"features\":[\"time-travel.v9\"],\"serviceKey\":\"future\"}"));
        var diagnostic = output.Diagnostics.ExceptReviewReducers().Single();

        await Assert.That(diagnostic.Id).IsEqualTo("BF102");
        await Assert.That(diagnostic.GetMessage()).Contains("feature 'time-travel.v9'");
        await Assert.That(diagnostic.Location.GetLineSpan().Path).IsEqualTo("future.service.json");
        await Assert.That(output.GeneratedTrees).IsEmpty();
    }

    /// <summary>Checks that a truncated service file still reports unreadable JSON, also behind an unsupported version.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task TruncatedServiceFileOfFormat99StillReportsMalformedJson()
    {
        var output = Run(string.Empty, new TestFile("cut.service.json", "{\"formatVersion\":99,\"serviceKey\":"));
        var diagnostic = output.Diagnostics.ExceptReviewReducers().Single();

        await Assert.That(diagnostic.Id).IsEqualTo("BF001");
        await Assert.That(diagnostic.Location.GetLineSpan().Path).IsEqualTo("cut.service.json");
        await Assert.That(output.GeneratedTrees).IsEmpty();
    }

    /// <summary>Checks that a module of an unsupported format is refused when it is read, with the version in the message.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ModuleOfFormat99IsRefusedWithTheVersion()
    {
        var output = Run(string.Empty, new ModuleFile("future.module.json", "{\"serviceKey\":\"future\",\"formatVersion\":99}", 1));
        var diagnostic = output.Diagnostics.ExceptReviewReducers().Single();

        await Assert.That(diagnostic.Id).IsEqualTo("BF110");
        await Assert.That(diagnostic.GetMessage()).Contains("format version 99");
    }
}
