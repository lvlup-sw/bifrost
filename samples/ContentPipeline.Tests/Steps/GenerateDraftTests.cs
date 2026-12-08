// =============================================================================
// <copyright file="GenerateDraftTests.cs" company="Levelup Software">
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
/// Unit tests for <see cref="GenerateDraft"/> step.
/// </summary>
[Property("Category", "Unit")]
public class GenerateDraftTests
{
    private readonly ILlmService _mockLlmService = Substitute.For<ILlmService>();
    private readonly TimeProvider _mockTimeProvider = Substitute.For<TimeProvider>();

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that GenerateDraft implements the typed job handler contract.
    /// </summary>
    [Test]
    public async Task GenerateDraft_ImplementsIJobHandler()
    {
        var step = new GenerateDraft(_mockLlmService, _mockTimeProvider);

        await Assert.That(step).IsAssignableTo<IJobHandler<ContentState, ContentState>>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExecuteAsync calls LLM service with title.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_WithTitle_CallsLlmService()
    {
        var step = new GenerateDraft(_mockLlmService, _mockTimeProvider);
        var state = new ContentState
        {
            WorkflowId = Guid.NewGuid(),
            Title = "Test Article",
        };
        var context = TestAttempt.Create();

        _mockLlmService.GenerateDraftAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns("Generated content");
        _mockTimeProvider.GetUtcNow().Returns(DateTimeOffset.UtcNow);

        await step.HandleAsync(state, context, CancellationToken.None);

        await _mockLlmService.Received(1).GenerateDraftAsync(
            Arg.Is<string>(s => s.Contains("Test Article")),
            Arg.Any<CancellationToken>());
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExecuteAsync updates state with generated draft.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_Success_UpdatesStateWithDraft()
    {
        var step = new GenerateDraft(_mockLlmService, _mockTimeProvider);
        var state = new ContentState
        {
            WorkflowId = Guid.NewGuid(),
            Title = "Test Article",
        };
        var context = TestAttempt.Create();
        var expectedDraft = "This is the generated draft content.";

        _mockLlmService.GenerateDraftAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(expectedDraft);
        _mockTimeProvider.GetUtcNow().Returns(DateTimeOffset.UtcNow);

        var result = await step.HandleAsync(state, context, CancellationToken.None);

        await Assert.That(result.Draft).IsEqualTo(expectedDraft);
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
        var step = new GenerateDraft(_mockLlmService, _mockTimeProvider);
        var timestamp = DateTimeOffset.UtcNow;
        var state = new ContentState
        {
            WorkflowId = Guid.NewGuid(),
            Title = "Test Article",
        };
        var context = TestAttempt.Create();

        _mockLlmService.GenerateDraftAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns("Generated content");
        _mockTimeProvider.GetUtcNow().Returns(timestamp);

        var result = await step.HandleAsync(state, context, CancellationToken.None);

        await Assert.That(result.AuditEntries).HasCount().EqualTo(1);
        await Assert.That(result.AuditEntries[0].Action).IsEqualTo("Draft Generated");
        await Assert.That(result.AuditEntries[0].Actor).IsEqualTo("AI");
        await Assert.That(result.AuditEntries[0].Timestamp).IsEqualTo(timestamp);
    }

    // Arrange
    //
    // Act
    //
    // Assert
}
