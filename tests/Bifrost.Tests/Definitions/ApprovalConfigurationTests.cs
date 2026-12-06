// =============================================================================
// <copyright file="ApprovalConfigurationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Models;

namespace Strategos.Tests.Definitions;

/// <summary>
/// Unit tests for <see cref="ApprovalConfiguration"/>.
/// </summary>
[Property("Category", "Unit")]
public class ApprovalConfigurationTests
{
    // =============================================================================
    // A. Default Value Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Default returns a valid configuration.
    /// </summary>
    [Test]
    public async Task Default_ReturnsValidConfiguration()
    {
        var config = ApprovalConfiguration.Default;

        await Assert.That(config).IsNotNull();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Default type is GeneralApproval.
    /// </summary>
    [Test]
    public async Task Default_Type_IsGeneralApproval()
    {
        var config = ApprovalConfiguration.Default;

        await Assert.That(config.Type).IsEqualTo(ApprovalType.GeneralApproval);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Default timeout is 24 hours.
    /// </summary>
    [Test]
    public async Task Default_Timeout_Is24Hours()
    {
        var config = ApprovalConfiguration.Default;

        await Assert.That(config.Timeout).IsEqualTo(TimeSpan.FromHours(24));
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Default has no static context.
    /// </summary>
    [Test]
    public async Task Default_StaticContext_IsNull()
    {
        var config = ApprovalConfiguration.Default;

        await Assert.That(config.StaticContext).IsNull();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Default has empty options.
    /// </summary>
    [Test]
    public async Task Default_Options_IsEmpty()
    {
        var config = ApprovalConfiguration.Default;

        await Assert.That(config.Options).IsEmpty();
    }

    // =============================================================================
    // B. Property Initialization Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Type can be set.
    /// </summary>
    [Test]
    public async Task Type_CanBeSet()
    {
        var config = new ApprovalConfiguration { Type = ApprovalType.SafetyCheck };

        await Assert.That(config.Type).IsEqualTo(ApprovalType.SafetyCheck);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Timeout can be set.
    /// </summary>
    [Test]
    public async Task Timeout_CanBeSet()
    {
        var config = new ApprovalConfiguration { Timeout = TimeSpan.FromHours(4) };

        await Assert.That(config.Timeout).IsEqualTo(TimeSpan.FromHours(4));
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that StaticContext can be set.
    /// </summary>
    [Test]
    public async Task StaticContext_CanBeSet()
    {
        var config = new ApprovalConfiguration { StaticContext = "Please approve this request" };

        await Assert.That(config.StaticContext).IsEqualTo("Please approve this request");
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ContextFactoryExpression can be set.
    /// </summary>
    [Test]
    public async Task ContextFactoryExpression_CanBeSet()
    {
        var config = new ApprovalConfiguration
        {
            ContextFactoryExpression = "state => $\"Claim {state.ClaimId}\""
        };

        await Assert.That(config.ContextFactoryExpression).IsEqualTo("state => $\"Claim {state.ClaimId}\"");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Options can be set.
    /// </summary>
    [Test]
    public async Task Options_CanBeSet()
    {
        var options = new List<ApprovalOptionDefinition>
        {
            new("approve", "Approve", "Approve the request", true),
            new("reject", "Reject", "Reject the request"),
        };

        var config = new ApprovalConfiguration { Options = options };

        await Assert.That(config.Options.Count).IsEqualTo(2);
        await Assert.That(config.Options[0].OptionId).IsEqualTo("approve");
    }

    // =============================================================================
    // C. Metadata Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that static metadata defaults to empty dictionary.
    /// </summary>
    [Test]
    public async Task Default_StaticMetadata_IsEmptyDictionary()
    {
        var config = ApprovalConfiguration.Default;

        await Assert.That(config.StaticMetadata).IsEmpty();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that StaticMetadata can be set.
    /// </summary>
    [Test]
    public async Task StaticMetadata_CanBeSet()
    {
        var metadata = new Dictionary<string, object>
        {
            ["claimAmount"] = 1000m,
            ["claimType"] = "Auto"
        };

        var config = new ApprovalConfiguration { StaticMetadata = metadata };

        await Assert.That(config.StaticMetadata.Count).IsEqualTo(2);
        await Assert.That(config.StaticMetadata["claimAmount"]).IsEqualTo(1000m);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that DynamicMetadataExpressions defaults to empty dictionary.
    /// </summary>
    [Test]
    public async Task Default_DynamicMetadataExpressions_IsEmptyDictionary()
    {
        var config = ApprovalConfiguration.Default;

        await Assert.That(config.DynamicMetadataExpressions).IsEmpty();
    }

    // =============================================================================
    // D. Immutability Tests
    // =============================================================================

    // Arrange
    //
    // Act - Use record with syntax
    //
    // Assert

    /// <summary>
    /// Verifies that ApprovalConfiguration is an immutable record.
    /// </summary>
    [Test]
    public async Task ApprovalConfiguration_IsImmutableRecord()
    {
        var original = new ApprovalConfiguration { Type = ApprovalType.SafetyCheck };

        var modified = original with { Type = ApprovalType.DataRequest };

        await Assert.That(original.Type).IsEqualTo(ApprovalType.SafetyCheck);
        await Assert.That(modified.Type).IsEqualTo(ApprovalType.DataRequest);
        await Assert.That(original).IsNotEqualTo(modified);
    }
}
