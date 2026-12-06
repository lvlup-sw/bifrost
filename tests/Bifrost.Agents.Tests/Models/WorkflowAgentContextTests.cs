// =============================================================================
// <copyright file="WorkflowAgentContextTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Agents.Tests.Models;

/// <summary>
/// Unit tests for <see cref="WorkflowAgentContext"/> covering creation and properties.
/// </summary>
[Property("Category", "Unit")]
public class WorkflowAgentContextTests
{
    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WorkflowAgentContext constructor sets properties correctly.
    /// </summary>
    [Test]
    public async Task Create_WithValidValues_SetsProperties()
    {
        var chatClient = Substitute.For<IChatClient>();
        var messages = new List<ChatMessage>
        {
            new(ChatRole.System, "You are a helpful assistant."),
        };

        var context = new WorkflowAgentContext(chatClient, messages);

        await Assert.That(context.ChatClient).IsSameReferenceAs(chatClient);
        await Assert.That(context.Messages).IsSameReferenceAs(messages);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Original list also updated

    /// <summary>
    /// Verifies that WorkflowAgentContext messages list is mutable.
    /// </summary>
    [Test]
    public async Task Messages_IsMutable_AllowsModification()
    {
        var chatClient = Substitute.For<IChatClient>();
        var messages = new List<ChatMessage>();
        var context = new WorkflowAgentContext(chatClient, messages);

        context.Messages.Add(new ChatMessage(ChatRole.User, "Hello"));

        await Assert.That(context.Messages).HasCount(1);
        await Assert.That(messages).HasCount(1);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WorkflowAgentContext can be created with empty messages.
    /// </summary>
    [Test]
    public async Task Create_WithEmptyMessages_Succeeds()
    {
        var chatClient = Substitute.For<IChatClient>();
        var messages = new List<ChatMessage>();

        var context = new WorkflowAgentContext(chatClient, messages);

        await Assert.That(context.Messages).IsEmpty();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that two WorkflowAgentContexts with same references are equal.
    /// </summary>
    [Test]
    public async Task Equality_WithSameReferences_ReturnsTrue()
    {
        var chatClient = Substitute.For<IChatClient>();
        var messages = new List<ChatMessage>();

        var context1 = new WorkflowAgentContext(chatClient, messages);
        var context2 = new WorkflowAgentContext(chatClient, messages);

        await Assert.That(context1).IsEqualTo(context2);
    }
}

