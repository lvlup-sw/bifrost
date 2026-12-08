// =============================================================================
// <copyright file="AwaitHumanApprovalTests.cs" company="Levelup Software">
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
/// Unit tests for <see cref="AwaitHumanApproval"/> step.
/// </summary>
[Property("Category", "Unit")]
public class AwaitHumanApprovalTests
{
    private readonly IApprovalService _mockApprovalService = Substitute.For<IApprovalService>();
    private readonly TimeProvider _mockTimeProvider = Substitute.For<TimeProvider>();

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that AwaitHumanApproval implements the typed job handler contract.
    /// </summary>
    [Test]
    public async Task AwaitHumanApproval_ImplementsIJobHandler()
    {
        var step = new AwaitHumanApproval(_mockApprovalService, _mockTimeProvider);

        await Assert.That(step).IsAssignableTo<IJobHandler<ContentState, ContentState>>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExecuteAsync calls approval service.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_CallsApprovalService()
    {
        var step = new AwaitHumanApproval(_mockApprovalService, _mockTimeProvider);
        var workflowId = Guid.NewGuid();
        var state = new ContentState
        {
            WorkflowId = workflowId,
            Title = "Test Article",
            Draft = "Content to approve",
            AiQualityScore = 0.85m,
        };
        var context = TestAttempt.Create();
        var timestamp = DateTimeOffset.UtcNow;
        var decision = new ApprovalDecision(
            Approved: true,
            Feedback: null,
            ReviewerId: "editor-1",
            DecisionTime: timestamp);

        _mockApprovalService.GetApprovalAsync(workflowId, Arg.Any<CancellationToken>())
            .Returns(decision);
        _mockTimeProvider.GetUtcNow().Returns(timestamp);

        await step.HandleAsync(state, context, CancellationToken.None);

        await _mockApprovalService.Received(1).GetApprovalAsync(workflowId, Arg.Any<CancellationToken>());
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExecuteAsync updates state with approval decision.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_Approved_UpdatesStateWithDecision()
    {
        var step = new AwaitHumanApproval(_mockApprovalService, _mockTimeProvider);
        var timestamp = DateTimeOffset.UtcNow;
        var state = new ContentState
        {
            WorkflowId = Guid.NewGuid(),
            Title = "Test Article",
            Draft = "Content to approve",
        };
        var context = TestAttempt.Create();
        var decision = new ApprovalDecision(
            Approved: true,
            Feedback: "Looks great!",
            ReviewerId: "editor-123",
            DecisionTime: timestamp);

        _mockApprovalService.GetApprovalAsync(Arg.Any<Guid>(), Arg.Any<CancellationToken>())
            .Returns(decision);
        _mockTimeProvider.GetUtcNow().Returns(timestamp);

        var result = await step.HandleAsync(state, context, CancellationToken.None);

        await Assert.That(result.HumanDecision).IsNotNull();
        await Assert.That(result.HumanDecision!.Approved).IsTrue();
        await Assert.That(result.HumanDecision!.ReviewerId).IsEqualTo("editor-123");
        await Assert.That(result.HumanDecision!.Feedback).IsEqualTo("Looks great!");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExecuteAsync adds audit entry for approval.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_Approved_AddsAuditEntry()
    {
        var step = new AwaitHumanApproval(_mockApprovalService, _mockTimeProvider);
        var timestamp = DateTimeOffset.UtcNow;
        var state = new ContentState
        {
            WorkflowId = Guid.NewGuid(),
            Title = "Test Article",
            Draft = "Content",
        };
        var context = TestAttempt.Create();
        var decision = new ApprovalDecision(
            Approved: true,
            Feedback: null,
            ReviewerId: "editor-1",
            DecisionTime: timestamp);

        _mockApprovalService.GetApprovalAsync(Arg.Any<Guid>(), Arg.Any<CancellationToken>())
            .Returns(decision);
        _mockTimeProvider.GetUtcNow().Returns(timestamp);

        var result = await step.HandleAsync(state, context, CancellationToken.None);

        await Assert.That(result.AuditEntries).HasCount().EqualTo(1);
        await Assert.That(result.AuditEntries[0].Action).IsEqualTo("Human Approval Received");
        await Assert.That(result.AuditEntries[0].Actor).IsEqualTo("editor-1");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExecuteAsync handles rejection.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_Rejected_SetsDecisionApprovedFalse()
    {
        var step = new AwaitHumanApproval(_mockApprovalService, _mockTimeProvider);
        var timestamp = DateTimeOffset.UtcNow;
        var state = new ContentState
        {
            WorkflowId = Guid.NewGuid(),
            Title = "Test Article",
            Draft = "Content",
        };
        var context = TestAttempt.Create();
        var decision = new ApprovalDecision(
            Approved: false,
            Feedback: "Needs more work",
            ReviewerId: "editor-1",
            DecisionTime: timestamp);

        _mockApprovalService.GetApprovalAsync(Arg.Any<Guid>(), Arg.Any<CancellationToken>())
            .Returns(decision);
        _mockTimeProvider.GetUtcNow().Returns(timestamp);

        var result = await step.HandleAsync(state, context, CancellationToken.None);

        await Assert.That(result.HumanDecision!.Approved).IsFalse();
        await Assert.That(result.HumanDecision!.Feedback).IsEqualTo("Needs more work");
    }
}
