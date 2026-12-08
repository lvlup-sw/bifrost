// =============================================================================
// <copyright file="PublishContentTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using ContentPipeline.Services;
using ContentPipeline.State;
using ContentPipeline.Steps;
using NSubstitute;

namespace ContentPipeline.Tests.Steps;

/// <summary>
/// Unit tests for <see cref="PublishContent"/> step.
/// </summary>
[Property("Category", "Unit")]
public class PublishContentTests
{
    private readonly IPublishingService _mockPublishingService = Substitute.For<IPublishingService>();
    private readonly TimeProvider _mockTimeProvider = Substitute.For<TimeProvider>();

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that PublishContent implements the typed job handler contract.
    /// </summary>
    [Test]
    public async Task PublishContent_ImplementsIJobHandler()
    {
        var step = new PublishContent(_mockPublishingService, _mockTimeProvider);

        await Assert.That(step).IsAssignableTo<IJobHandler<ContentState, ContentState>>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExecuteAsync calls publishing service.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_WithApprovedContent_CallsPublishingService()
    {
        var step = new PublishContent(_mockPublishingService, _mockTimeProvider);
        var timestamp = DateTimeOffset.UtcNow;
        var decision = new ApprovalDecision(true, null, "editor-1", timestamp);
        var state = new ContentState
        {
            WorkflowId = Guid.NewGuid(),
            Title = "Test Article",
            Draft = "Content to publish",
            HumanDecision = decision,
        };
        var context = TestAttempt.Create();

        _mockPublishingService.PublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns("https://example.com/articles/test-article");
        _mockTimeProvider.GetUtcNow().Returns(timestamp);

        await step.HandleAsync(state, context, CancellationToken.None);

        await _mockPublishingService.Received(1).PublishAsync(
            state.Title,
            state.Draft,
            Arg.Any<CancellationToken>());
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExecuteAsync updates state with published URL.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_Success_UpdatesStateWithPublishedUrl()
    {
        var step = new PublishContent(_mockPublishingService, _mockTimeProvider);
        var timestamp = DateTimeOffset.UtcNow;
        var decision = new ApprovalDecision(true, null, "editor-1", timestamp);
        var state = new ContentState
        {
            WorkflowId = Guid.NewGuid(),
            Title = "Test Article",
            Draft = "Content to publish",
            HumanDecision = decision,
        };
        var context = TestAttempt.Create();
        var expectedUrl = "https://example.com/articles/test-article";

        _mockPublishingService.PublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(expectedUrl);
        _mockTimeProvider.GetUtcNow().Returns(timestamp);

        var result = await step.HandleAsync(state, context, CancellationToken.None);

        await Assert.That(result.PublishedUrl).IsEqualTo(expectedUrl);
        await Assert.That(result.PublishedAt).IsNotNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExecuteAsync adds audit entry.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_Success_AddsAuditEntry()
    {
        var step = new PublishContent(_mockPublishingService, _mockTimeProvider);
        var timestamp = DateTimeOffset.UtcNow;
        var decision = new ApprovalDecision(true, null, "editor-1", timestamp);
        var state = new ContentState
        {
            WorkflowId = Guid.NewGuid(),
            Title = "Test Article",
            Draft = "Content",
            HumanDecision = decision,
        };
        var context = TestAttempt.Create();

        _mockPublishingService.PublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns("https://example.com/article");
        _mockTimeProvider.GetUtcNow().Returns(timestamp);

        var result = await step.HandleAsync(state, context, CancellationToken.None);

        await Assert.That(result.AuditEntries).HasCount().EqualTo(1);
        await Assert.That(result.AuditEntries[0].Action).IsEqualTo("Content Published");
        await Assert.That(result.AuditEntries[0].Actor).IsEqualTo("System");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExecuteAsync skips publishing if not approved.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_NotApproved_SkipsPublishing()
    {
        var step = new PublishContent(_mockPublishingService, _mockTimeProvider);
        var timestamp = DateTimeOffset.UtcNow;
        var decision = new ApprovalDecision(false, "Rejected", "editor-1", timestamp);
        var state = new ContentState
        {
            WorkflowId = Guid.NewGuid(),
            Title = "Test Article",
            Draft = "Content",
            HumanDecision = decision,
        };
        var context = TestAttempt.Create();

        _mockTimeProvider.GetUtcNow().Returns(timestamp);

        var result = await step.HandleAsync(state, context, CancellationToken.None);

        await _mockPublishingService.DidNotReceive().PublishAsync(
            Arg.Any<string>(),
            Arg.Any<string>(),
            Arg.Any<CancellationToken>());
        await Assert.That(result.PublishedUrl).IsNull();
    }
}
