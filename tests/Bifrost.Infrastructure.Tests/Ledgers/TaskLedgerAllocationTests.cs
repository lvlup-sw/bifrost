// =============================================================================
// <copyright file="TaskLedgerAllocationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Infrastructure.Ledgers;
using Strategos.Orchestration.Ledgers;

namespace Strategos.Infrastructure.Tests.Ledgers;

/// <summary>
/// Unit tests for <see cref="TaskLedger"/> verifying task management
/// and pre-allocation optimizations.
/// </summary>
[Property("Category", "Unit")]
public sealed class TaskLedgerAllocationTests
{
    // =============================================================================
    // A. WithTask Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithTask correctly appends a task and preserves all existing tasks.
    /// </summary>
    [Test]
    public async Task WithTask_ExistingTasks_PreservesAllTasksAndAddsNew()
    {
        var initialTasks = new List<TaskEntry>
        {
            TaskEntry.Create("Task 1"),
            TaskEntry.Create("Task 2")
        };
        var ledger = TaskLedger.Create("Original request", initialTasks);
        var newTask = TaskEntry.Create("Task 3");

        var updated = (TaskLedger)ledger.WithTask(newTask);

        await Assert.That(updated.Tasks.Count).IsEqualTo(3);
        await Assert.That(updated.Tasks[0].Description).IsEqualTo("Task 1");
        await Assert.That(updated.Tasks[1].Description).IsEqualTo("Task 2");
        await Assert.That(updated.Tasks[2].Description).IsEqualTo("Task 3");
    }

    // Arrange - Create ledger with many tasks
    //
    // Act - Add one more task
    //
    // Assert - All tasks should be present and in order

    /// <summary>
    /// Verifies that WithTask correctly handles large task counts.
    /// </summary>
    /// <remarks>
    /// This test validates correctness at scale with large task counts.
    /// Pre-allocation optimizations (capacity set to Tasks.Count + 1) are
    /// verified implicitly through correct behavior; allocation impact is
    /// measured via benchmarks, not unit tests.
    /// </remarks>
    [Test]
    public async Task WithTask_LargeTaskCount_PreservesAllTasks()
    {
        var initialTasks = new List<TaskEntry>();
        const int initialCount = 100;

        for (var i = 0; i < initialCount; i++)
        {
            initialTasks.Add(TaskEntry.Create($"Task {i}"));
        }

        var ledger = TaskLedger.Create("Original request", initialTasks);

        var finalTask = TaskEntry.Create("Final Task");
        var updatedLedger = (TaskLedger)ledger.WithTask(finalTask);

        await Assert.That(updatedLedger.Tasks.Count).IsEqualTo(initialCount + 1);
        await Assert.That(updatedLedger.Tasks[0].Description).IsEqualTo("Task 0");
        await Assert.That(updatedLedger.Tasks[initialCount - 1].Description).IsEqualTo($"Task {initialCount - 1}");
        await Assert.That(updatedLedger.Tasks[initialCount].Description).IsEqualTo("Final Task");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Original ledger should be unchanged

    /// <summary>
    /// Verifies that WithTask creates an immutable copy and does not modify the original ledger.
    /// </summary>
    [Test]
    public async Task WithTask_CreatesImmutableCopy_OriginalUnchanged()
    {
        var initialTasks = new List<TaskEntry>
        {
            TaskEntry.Create("Task 1")
        };
        var ledger = TaskLedger.Create("Original request", initialTasks);

        var newTask = TaskEntry.Create("Task 2");
        var updatedLedger = (TaskLedger)ledger.WithTask(newTask);

        await Assert.That(ledger.Tasks.Count).IsEqualTo(1);
        await Assert.That(updatedLedger.Tasks.Count).IsEqualTo(2);
    }

    // Arrange
    //
    // Act
    //
    // Assert - Hash should be different after adding a task

    /// <summary>
    /// Verifies that WithTask updates the content hash correctly.
    /// </summary>
    [Test]
    public async Task WithTask_UpdatesContentHash()
    {
        var initialTasks = new List<TaskEntry>
        {
            TaskEntry.Create("Task 1")
        };
        var ledger = TaskLedger.Create("Original request", initialTasks);
        var originalHash = ledger.ContentHash;

        var newTask = TaskEntry.Create("Task 2");
        var updatedLedger = (TaskLedger)ledger.WithTask(newTask);

        await Assert.That(updatedLedger.ContentHash).IsNotEqualTo(originalHash);
        await Assert.That(updatedLedger.VerifyIntegrity()).IsTrue();
    }

    // =============================================================================
    // B. WithUpdatedTask Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithUpdatedTask correctly updates a task by ID.
    /// </summary>
    [Test]
    public async Task WithUpdatedTask_ExistingTask_UpdatesCorrectTask()
    {
        var task1 = TaskEntry.Create("Task 1");
        var task2 = TaskEntry.Create("Task 2");
        var initialTasks = new List<TaskEntry> { task1, task2 };
        var ledger = TaskLedger.Create("Original request", initialTasks);
        var updatedTask = task1 with { Status = WorkflowTaskStatus.Completed, Result = "Done" };

        var updated = (TaskLedger)ledger.WithUpdatedTask(task1.TaskId, updatedTask);

        await Assert.That(updated.Tasks.Count).IsEqualTo(2);
        await Assert.That(updated.Tasks[0].Status).IsEqualTo(WorkflowTaskStatus.Completed);
        await Assert.That(updated.Tasks[0].Result).IsEqualTo("Done");
        await Assert.That(updated.Tasks[1].Description).IsEqualTo("Task 2");
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that WithUpdatedTask throws KeyNotFoundException when task ID is not found.
    /// </summary>
    [Test]
    public async Task WithUpdatedTask_NonExistentTask_ThrowsKeyNotFoundException()
    {
        var ledger = TaskLedger.Create("Original request", new List<TaskEntry>
        {
            TaskEntry.Create("Task 1")
        });
        var fakeTask = TaskEntry.Create("Fake");

        await Assert.That(() => ledger.WithUpdatedTask("non-existent-id", fakeTask))
            .Throws<KeyNotFoundException>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithUpdatedTask preserves other tasks when updating one.
    /// </summary>
    [Test]
    public async Task WithUpdatedTask_PreservesOtherTasks()
    {
        var task1 = TaskEntry.Create("Task 1");
        var task2 = TaskEntry.Create("Task 2");
        var task3 = TaskEntry.Create("Task 3");
        var initialTasks = new List<TaskEntry> { task1, task2, task3 };
        var ledger = TaskLedger.Create("Original request", initialTasks);
        var updatedTask2 = task2 with { Status = WorkflowTaskStatus.InProgress };

        var updated = (TaskLedger)ledger.WithUpdatedTask(task2.TaskId, updatedTask2);

        await Assert.That(updated.Tasks.Count).IsEqualTo(3);
        await Assert.That(updated.Tasks[0].Description).IsEqualTo("Task 1");
        await Assert.That(updated.Tasks[0].Status).IsEqualTo(WorkflowTaskStatus.Pending);
        await Assert.That(updated.Tasks[1].Status).IsEqualTo(WorkflowTaskStatus.InProgress);
        await Assert.That(updated.Tasks[2].Description).IsEqualTo("Task 3");
        await Assert.That(updated.Tasks[2].Status).IsEqualTo(WorkflowTaskStatus.Pending);
    }

    // Arrange
    //
    // Note: Hash is computed from TaskId and Description, not Status
    // So changing status should NOT change the hash
    //
    // Act
    //
    // Assert - Hash should be the same since only status changed (not id or description)

    /// <summary>
    /// Verifies that WithUpdatedTask updates the content hash correctly.
    /// </summary>
    [Test]
    public async Task WithUpdatedTask_UpdatesContentHash()
    {
        var task1 = TaskEntry.Create("Task 1");
        var initialTasks = new List<TaskEntry> { task1 };
        var ledger = TaskLedger.Create("Original request", initialTasks);
        var originalHash = ledger.ContentHash;

        var updatedTask = task1 with { Status = WorkflowTaskStatus.Completed };

        var updated = (TaskLedger)ledger.WithUpdatedTask(task1.TaskId, updatedTask);

        await Assert.That(updated.ContentHash).IsEqualTo(originalHash);
        await Assert.That(updated.VerifyIntegrity()).IsTrue();
    }

    // Arrange - Create ledger with many tasks
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithUpdatedTask handles large task counts correctly.
    /// </summary>
    [Test]
    public async Task WithUpdatedTask_LargeTaskCount_UpdatesCorrectTask()
    {
        var tasks = new List<TaskEntry>();
        const int taskCount = 100;

        for (var i = 0; i < taskCount; i++)
        {
            tasks.Add(TaskEntry.Create($"Task {i}"));
        }

        var ledger = TaskLedger.Create("Original request", tasks);
        var middleTask = tasks[50];
        var updatedTask = middleTask with { Status = WorkflowTaskStatus.Completed, Result = "Middle done" };

        var updated = (TaskLedger)ledger.WithUpdatedTask(middleTask.TaskId, updatedTask);

        await Assert.That(updated.Tasks.Count).IsEqualTo(taskCount);
        await Assert.That(updated.Tasks[50].Status).IsEqualTo(WorkflowTaskStatus.Completed);
        await Assert.That(updated.Tasks[50].Result).IsEqualTo("Middle done");
        await Assert.That(updated.Tasks[0].Status).IsEqualTo(WorkflowTaskStatus.Pending);
        await Assert.That(updated.Tasks[99].Status).IsEqualTo(WorkflowTaskStatus.Pending);
    }

    // Arrange
    //
    // Act
    //
    // Assert - Original ledger should be unchanged

    /// <summary>
    /// Verifies that WithUpdatedTask creates an immutable copy and does not modify the original ledger.
    /// </summary>
    [Test]
    public async Task WithUpdatedTask_CreatesImmutableCopy_OriginalUnchanged()
    {
        var task1 = TaskEntry.Create("Task 1");
        var initialTasks = new List<TaskEntry> { task1 };
        var ledger = TaskLedger.Create("Original request", initialTasks);

        var updatedTask = task1 with { Status = WorkflowTaskStatus.Completed };
        var updatedLedger = (TaskLedger)ledger.WithUpdatedTask(task1.TaskId, updatedTask);

        await Assert.That(ledger.Tasks[0].Status).IsEqualTo(WorkflowTaskStatus.Pending);
        await Assert.That(updatedLedger.Tasks[0].Status).IsEqualTo(WorkflowTaskStatus.Completed);
    }
}
