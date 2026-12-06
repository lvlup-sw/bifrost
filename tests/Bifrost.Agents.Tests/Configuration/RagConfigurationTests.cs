// =============================================================================
// <copyright file="RagConfigurationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Agents.Configuration;

namespace Strategos.Agents.Tests.Configuration;

/// <summary>
/// Unit tests for <see cref="RagConfiguration"/> covering defaults and property setters.
/// </summary>
[Property("Category", "Unit")]
public class RagConfigurationTests
{
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that RagConfiguration has correct default TopK value.
    /// </summary>
    [Test]
    public async Task TopK_DefaultValue_IsFive()
    {
        var config = new RagConfiguration();

        await Assert.That(config.TopK).IsEqualTo(5);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that RagConfiguration has correct default MinRelevance value.
    /// </summary>
    [Test]
    public async Task MinRelevance_DefaultValue_IsSeventyPercent()
    {
        var config = new RagConfiguration();

        await Assert.That(config.MinRelevance).IsEqualTo(0.7);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that RagConfiguration has correct default IncludeMetadata value.
    /// </summary>
    [Test]
    public async Task IncludeMetadata_DefaultValue_IsFalse()
    {
        var config = new RagConfiguration();

        await Assert.That(config.IncludeMetadata).IsFalse();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that RagConfiguration has correct default ResultFormat value.
    /// </summary>
    [Test]
    public async Task ResultFormat_DefaultValue_IsContentPlaceholder()
    {
        var config = new RagConfiguration();

        await Assert.That(config.ResultFormat).IsEqualTo("{Content}");
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that RagConfiguration has correct default SectionHeader value.
    /// </summary>
    [Test]
    public async Task SectionHeader_DefaultValue_IsCorrect()
    {
        var config = new RagConfiguration();

        await Assert.That(config.SectionHeader).IsEqualTo("### Relevant Background Information");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that TopK can be set to a custom value.
    /// </summary>
    [Test]
    public async Task TopK_SetCustomValue_ReturnsCustomValue()
    {
        var config = new RagConfiguration();

        config.TopK = 10;

        await Assert.That(config.TopK).IsEqualTo(10);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that MinRelevance can be set to a custom value.
    /// </summary>
    [Test]
    public async Task MinRelevance_SetCustomValue_ReturnsCustomValue()
    {
        var config = new RagConfiguration();

        config.MinRelevance = 0.5;

        await Assert.That(config.MinRelevance).IsEqualTo(0.5);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that IncludeMetadata can be enabled.
    /// </summary>
    [Test]
    public async Task IncludeMetadata_SetTrue_ReturnsTrue()
    {
        var config = new RagConfiguration();

        config.IncludeMetadata = true;

        await Assert.That(config.IncludeMetadata).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ResultFormat can be set to a custom template.
    /// </summary>
    [Test]
    public async Task ResultFormat_SetCustomTemplate_ReturnsCustomTemplate()
    {
        var config = new RagConfiguration();
        const string customFormat = "Score: {Score} - {Content}";

        config.ResultFormat = customFormat;

        await Assert.That(config.ResultFormat).IsEqualTo(customFormat);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that SectionHeader can be set to a custom value.
    /// </summary>
    [Test]
    public async Task SectionHeader_SetCustomValue_ReturnsCustomValue()
    {
        var config = new RagConfiguration();
        const string customHeader = "## Context";

        config.SectionHeader = customHeader;

        await Assert.That(config.SectionHeader).IsEqualTo(customHeader);
    }
}
