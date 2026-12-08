// =============================================================================
// <copyright file="UnpublishContentTests.cs" company="Levelup Software">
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
/// Unit tests for <see cref="UnpublishContent"/> compensation step.
/// </summary>
[Property("Category", "Unit")]
public class UnpublishContentTests
{
    private readonly IPublishingService _mockPublishingService = Substitute.For<IPublishingService>();
    private readonly TimeProvider _mockTimeProvider = Substitute.For<TimeProvider>();

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that UnpublishContent implements the typed job handler contract.
    /// </summary>
    [Test]
    public async Task UnpublishContent_ImplementsIJobHandler()
    {
        var step = new UnpublishContent(_mockPublishingService, _mockTimeProvider);

        await Assert.That(step).IsAssignableTo<IJobHandler<ContentState, ContentState>>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExecuteAsync calls unpublish when content is published.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_WhenPublished_CallsUnpublish()
    {
        var step = new UnpublishContent(_mockPublishingService, _mockTimeProvider);
        var timestamp = DateTimeOffset.UtcNow;
        var publishedUrl = "https://example.com/articles/test-article";
        var state = new ContentState
        {
            WorkflowId = Guid.NewGuid(),
            Title = "Test Article",
            PublishedUrl = publishedUrl,
            PublishedAt = timestamp.AddMinutes(-10),
        };
        var context = TestAttempt.Create();

        _mockPublishingService.UnpublishAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _mockTimeProvider.GetUtcNow().Returns(timestamp);

        await step.HandleAsync(state, context, CancellationToken.None);

        await _mockPublishingService.Received(1).UnpublishAsync(publishedUrl, Arg.Any<CancellationToken>());
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExecuteAsync clears published state.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_Success_ClearsPublishedState()
    {
        var step = new UnpublishContent(_mockPublishingService, _mockTimeProvider);
        var timestamp = DateTimeOffset.UtcNow;
        var state = new ContentState
        {
            WorkflowId = Guid.NewGuid(),
            Title = "Test Article",
            PublishedUrl = "https://example.com/article",
            PublishedAt = timestamp.AddMinutes(-10),
        };
        var context = TestAttempt.Create();

        _mockPublishingService.UnpublishAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _mockTimeProvider.GetUtcNow().Returns(timestamp);

        var result = await step.HandleAsync(state, context, CancellationToken.None);

        await Assert.That(result.PublishedUrl).IsNull();
        await Assert.That(result.PublishedAt).IsNull();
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
        var step = new UnpublishContent(_mockPublishingService, _mockTimeProvider);
        var timestamp = DateTimeOffset.UtcNow;
        var state = new ContentState
        {
            WorkflowId = Guid.NewGuid(),
            Title = "Test Article",
            PublishedUrl = "https://example.com/article",
            PublishedAt = timestamp.AddMinutes(-10),
        };
        var context = TestAttempt.Create();

        _mockPublishingService.UnpublishAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _mockTimeProvider.GetUtcNow().Returns(timestamp);

        var result = await step.HandleAsync(state, context, CancellationToken.None);

        await Assert.That(result.AuditEntries).HasCount().EqualTo(1);
        await Assert.That(result.AuditEntries[0].Action).IsEqualTo("Content Unpublished (Compensation)");
        await Assert.That(result.AuditEntries[0].Actor).IsEqualTo("System");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExecuteAsync skips unpublishing if not published.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_NotPublished_SkipsUnpublishing()
    {
        var step = new UnpublishContent(_mockPublishingService, _mockTimeProvider);
        var timestamp = DateTimeOffset.UtcNow;
        var state = new ContentState
        {
            WorkflowId = Guid.NewGuid(),
            Title = "Test Article",
            PublishedUrl = null,
            PublishedAt = null,
        };
        var context = TestAttempt.Create();

        _mockTimeProvider.GetUtcNow().Returns(timestamp);

        var result = await step.HandleAsync(state, context, CancellationToken.None);

        await _mockPublishingService.DidNotReceive().UnpublishAsync(
            Arg.Any<string>(),
            Arg.Any<CancellationToken>());
        await Assert.That(result.AuditEntries).HasCount().EqualTo(0);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExecuteAsync preserves state when UnpublishAsync returns false.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_UnpublishFails_PreservesPublishedState()
    {
        var step = new UnpublishContent(_mockPublishingService, _mockTimeProvider);
        var timestamp = DateTimeOffset.UtcNow;
        var publishedUrl = "https://example.com/articles/test-article";
        var publishedAt = timestamp.AddMinutes(-10);
        var state = new ContentState
        {
            WorkflowId = Guid.NewGuid(),
            Title = "Test Article",
            PublishedUrl = publishedUrl,
            PublishedAt = publishedAt,
        };
        var context = TestAttempt.Create();

        _mockPublishingService.UnpublishAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(false);
        _mockTimeProvider.GetUtcNow().Returns(timestamp);

        var result = await step.HandleAsync(state, context, CancellationToken.None);

        await Assert.That(result.PublishedUrl).IsEqualTo(publishedUrl);
        await Assert.That(result.PublishedAt).IsEqualTo(publishedAt);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExecuteAsync adds failure audit entry when UnpublishAsync returns false.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_UnpublishFails_AddsFailureAuditEntry()
    {
        var step = new UnpublishContent(_mockPublishingService, _mockTimeProvider);
        var timestamp = DateTimeOffset.UtcNow;
        var publishedUrl = "https://example.com/articles/test-article";
        var state = new ContentState
        {
            WorkflowId = Guid.NewGuid(),
            Title = "Test Article",
            PublishedUrl = publishedUrl,
            PublishedAt = timestamp.AddMinutes(-10),
        };
        var context = TestAttempt.Create();

        _mockPublishingService.UnpublishAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(false);
        _mockTimeProvider.GetUtcNow().Returns(timestamp);

        var result = await step.HandleAsync(state, context, CancellationToken.None);

        await Assert.That(result.AuditEntries).HasCount().EqualTo(1);
        await Assert.That(result.AuditEntries[0].Action).IsEqualTo("Content Unpublish Failed (Compensation)");
        await Assert.That(result.AuditEntries[0].Actor).IsEqualTo("System");
        await Assert.That(result.AuditEntries[0].Details).Contains(publishedUrl);
    }
}
