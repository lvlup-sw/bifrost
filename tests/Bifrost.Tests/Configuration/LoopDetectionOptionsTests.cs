// =============================================================================
// <copyright file="LoopDetectionOptionsTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.ComponentModel.DataAnnotations;

using Strategos.Configuration;

namespace Strategos.Tests.Configuration;

/// <summary>
/// Tests for <see cref="LoopDetectionOptions"/> validation logic.
/// </summary>
public sealed class LoopDetectionOptionsTests
{
    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Validate_DefaultOptions_ReturnsNoErrors()
    {
        var options = new LoopDetectionOptions();
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).IsEmpty();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Validate_WindowSizeZero_ReturnsError()
    {
        var options = new LoopDetectionOptions { WindowSize = 0 };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).HasCount(1);
        await Assert.That(results[0].MemberNames).Contains(nameof(LoopDetectionOptions.WindowSize));
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Validate_WindowSizeNegative_ReturnsError()
    {
        var options = new LoopDetectionOptions { WindowSize = -5 };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).HasCount(1);
        await Assert.That(results[0].ErrorMessage).Contains("WindowSize");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Validate_WindowSizeExceedsMaximum_ReturnsError()
    {
        var options = new LoopDetectionOptions { WindowSize = 25 };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).HasCount(1);
        await Assert.That(results[0].ErrorMessage).Contains("exceed 20");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    [Arguments(1)]
    [Arguments(10)]
    [Arguments(20)]
    public async Task Validate_WindowSizeValid_ReturnsNoErrors(int size)
    {
        var options = new LoopDetectionOptions { WindowSize = size };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).IsEmpty();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    [Arguments(0.0)]
    [Arguments(1.0)]
    [Arguments(-0.1)]
    [Arguments(1.5)]
    public async Task Validate_SimilarityThresholdOutOfRange_ReturnsError(double threshold)
    {
        var options = new LoopDetectionOptions { SimilarityThreshold = threshold };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).HasCount(1);
        await Assert.That(results[0].MemberNames).Contains(nameof(LoopDetectionOptions.SimilarityThreshold));
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    [Arguments(0.1)]
    [Arguments(0.5)]
    [Arguments(0.85)]
    [Arguments(0.99)]
    public async Task Validate_SimilarityThresholdValid_ReturnsNoErrors(double threshold)
    {
        var options = new LoopDetectionOptions { SimilarityThreshold = threshold };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).IsEmpty();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Validate_MaxResetsZero_ReturnsError()
    {
        var options = new LoopDetectionOptions { MaxResets = 0 };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).HasCount(1);
        await Assert.That(results[0].MemberNames).Contains(nameof(LoopDetectionOptions.MaxResets));
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Validate_MaxResetsNegative_ReturnsError()
    {
        var options = new LoopDetectionOptions { MaxResets = -1 };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).HasCount(1);
        await Assert.That(results[0].ErrorMessage).Contains("MaxResets");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Validate_MaxSpecialistRetriesZero_ReturnsError()
    {
        var options = new LoopDetectionOptions { MaxSpecialistRetries = 0 };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).HasCount(1);
        await Assert.That(results[0].MemberNames).Contains(nameof(LoopDetectionOptions.MaxSpecialistRetries));
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Validate_MaxSpecialistRetriesNegative_ReturnsError()
    {
        var options = new LoopDetectionOptions { MaxSpecialistRetries = -3 };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).HasCount(1);
        await Assert.That(results[0].ErrorMessage).Contains("MaxSpecialistRetries");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    [Arguments(0.0)]
    [Arguments(1.0)]
    [Arguments(-0.1)]
    [Arguments(1.5)]
    public async Task Validate_RecoveryThresholdOutOfRange_ReturnsError(double threshold)
    {
        var options = new LoopDetectionOptions { RecoveryThreshold = threshold };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).HasCount(1);
        await Assert.That(results[0].MemberNames).Contains(nameof(LoopDetectionOptions.RecoveryThreshold));
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    [Arguments(0.1)]
    [Arguments(0.5)]
    [Arguments(0.7)]
    [Arguments(0.99)]
    public async Task Validate_RecoveryThresholdValid_ReturnsNoErrors(double threshold)
    {
        var options = new LoopDetectionOptions { RecoveryThreshold = threshold };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).IsEmpty();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Validate_WeightsDoNotSumToOne_ReturnsError()
    {
        var options = new LoopDetectionOptions
        {
            RepetitionScoreWeight = 0.3,
            SemanticScoreWeight = 0.3,
            TimeScoreWeight = 0.3,
            FrustrationScoreWeight = 0.3,
        };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).HasCount(1);
        await Assert.That(results[0].ErrorMessage).Contains("sum to 1.0");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Validate_WeightsSumToOneWithinTolerance_ReturnsNoErrors()
    {
        var options = new LoopDetectionOptions
        {
            RepetitionScoreWeight = 0.25,
            SemanticScoreWeight = 0.25,
            TimeScoreWeight = 0.25,
            FrustrationScoreWeight = 0.25,
        };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).IsEmpty();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Validate_NegativeRepetitionScoreWeight_ReturnsError()
    {
        var options = new LoopDetectionOptions
        {
            RepetitionScoreWeight = -0.1,
            SemanticScoreWeight = 0.4,
            TimeScoreWeight = 0.4,
            FrustrationScoreWeight = 0.3,
        };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results.Any(r => r.ErrorMessage!.Contains("negative"))).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Validate_NegativeSemanticScoreWeight_ReturnsError()
    {
        var options = new LoopDetectionOptions
        {
            RepetitionScoreWeight = 0.4,
            SemanticScoreWeight = -0.1,
            TimeScoreWeight = 0.4,
            FrustrationScoreWeight = 0.3,
        };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results.Any(r => r.ErrorMessage!.Contains("negative"))).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Validate_NegativeTimeScoreWeight_ReturnsError()
    {
        var options = new LoopDetectionOptions
        {
            RepetitionScoreWeight = 0.4,
            SemanticScoreWeight = 0.4,
            TimeScoreWeight = -0.1,
            FrustrationScoreWeight = 0.3,
        };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results.Any(r => r.ErrorMessage!.Contains("negative"))).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Validate_NegativeFrustrationScoreWeight_ReturnsError()
    {
        var options = new LoopDetectionOptions
        {
            RepetitionScoreWeight = 0.4,
            SemanticScoreWeight = 0.4,
            TimeScoreWeight = 0.3,
            FrustrationScoreWeight = -0.1,
        };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results.Any(r => r.ErrorMessage!.Contains("negative"))).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Validate_MultipleErrors_ReturnsAllErrors()
    {
        var options = new LoopDetectionOptions
        {
            WindowSize = 0,
            MaxResets = -1,
            SimilarityThreshold = 2.0,
        };
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results.Count).IsGreaterThanOrEqualTo(3);
    }

    // Assert
    [Test]
    public async Task Key_ReturnsExpectedValue()
    {
        await Assert.That(LoopDetectionOptions.Key).IsEqualTo("Workflow:LoopDetection");
    }

    // Act
    //
    // Assert
    [Test]
    public async Task CreateDevelopmentDefaults_ReturnsAggressiveValues()
    {
        var options = LoopDetectionOptions.CreateDevelopmentDefaults();

        await Assert.That(options.WindowSize).IsEqualTo(3);
        await Assert.That(options.SimilarityThreshold).IsEqualTo(0.80);
        await Assert.That(options.MaxResets).IsEqualTo(2);
        await Assert.That(options.MaxSpecialistRetries).IsEqualTo(2);
        await Assert.That(options.RecoveryThreshold).IsEqualTo(0.6);
    }

    // Act
    //
    // Assert
    [Test]
    public async Task CreateProductionDefaults_ReturnsBalancedValues()
    {
        var options = LoopDetectionOptions.CreateProductionDefaults();

        await Assert.That(options.WindowSize).IsEqualTo(5);
        await Assert.That(options.SimilarityThreshold).IsEqualTo(0.85);
        await Assert.That(options.MaxResets).IsEqualTo(3);
        await Assert.That(options.MaxSpecialistRetries).IsEqualTo(3);
        await Assert.That(options.RecoveryThreshold).IsEqualTo(0.7);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task CreateDevelopmentDefaults_PassesValidation()
    {
        var options = LoopDetectionOptions.CreateDevelopmentDefaults();
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).IsEmpty();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task CreateProductionDefaults_PassesValidation()
    {
        var options = LoopDetectionOptions.CreateProductionDefaults();
        var context = new ValidationContext(options);

        var results = options.Validate(context).ToList();

        await Assert.That(results).IsEmpty();
    }

    // Arrange
    //
    // Assert
    [Test]
    public async Task Enabled_DefaultIsTrue()
    {
        var options = new LoopDetectionOptions();

        await Assert.That(options.Enabled).IsTrue();
    }
}
