// =============================================================================
// <copyright file="AgentStepContextTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Agents.Tests.Models;

/// <summary>
/// Unit tests for <see cref="AgentStepContext"/> covering creation and properties.
/// </summary>
[Property("Category", "Unit")]
public class AgentStepContextTests
{
    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AgentStepContext constructor sets required properties correctly.
    /// </summary>
    [Test]
    public async Task Create_WithRequiredValues_SetsProperties()
    {
        var chatClient = Substitute.For<IChatClient>();
        var workflowId = Guid.NewGuid();
        var stepName = "TestStep";
        var stepExecutionId = Guid.NewGuid();

        var context = new AgentStepContext(
            chatClient,
            workflowId,
            stepName,
            stepExecutionId);

        await Assert.That(context.ChatClient).IsSameReferenceAs(chatClient);
        await Assert.That(context.WorkflowId).IsEqualTo(workflowId);
        await Assert.That(context.StepName).IsEqualTo(stepName);
        await Assert.That(context.StepExecutionId).IsEqualTo(stepExecutionId);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that optional parameters default to null.
    /// </summary>
    [Test]
    public async Task Create_WithOptionalDefaults_SetsNullValues()
    {
        var chatClient = Substitute.For<IChatClient>();

        var context = new AgentStepContext(
            chatClient,
            Guid.NewGuid(),
            "TestStep",
            Guid.NewGuid());

        await Assert.That(context.StreamingCallback).IsNull();
        await Assert.That(context.ConversationThreadManager).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AgentStepContext can include StreamingCallback.
    /// </summary>
    [Test]
    public async Task Create_WithStreamingCallback_SetsProperty()
    {
        var chatClient = Substitute.For<IChatClient>();
        var callback = Substitute.For<IStreamingCallback>();

        var context = new AgentStepContext(
            chatClient,
            Guid.NewGuid(),
            "TestStep",
            Guid.NewGuid(),
            StreamingCallback: callback);

        await Assert.That(context.StreamingCallback).IsSameReferenceAs(callback);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AgentStepContext can include ConversationThreadManager.
    /// </summary>
    [Test]
    public async Task Create_WithConversationThreadManager_SetsProperty()
    {
        var chatClient = Substitute.For<IChatClient>();
        var threadManager = Substitute.For<IConversationThreadManager>();

        var context = new AgentStepContext(
            chatClient,
            Guid.NewGuid(),
            "TestStep",
            Guid.NewGuid(),
            ConversationThreadManager: threadManager);

        await Assert.That(context.ConversationThreadManager).IsSameReferenceAs(threadManager);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that two AgentStepContexts with same values are equal.
    /// </summary>
    [Test]
    public async Task Equality_WithSameValues_ReturnsTrue()
    {
        var chatClient = Substitute.For<IChatClient>();
        var workflowId = Guid.NewGuid();
        var stepExecutionId = Guid.NewGuid();

        var context1 = new AgentStepContext(chatClient, workflowId, "TestStep", stepExecutionId);
        var context2 = new AgentStepContext(chatClient, workflowId, "TestStep", stepExecutionId);

        await Assert.That(context1).IsEqualTo(context2);
    }
}

