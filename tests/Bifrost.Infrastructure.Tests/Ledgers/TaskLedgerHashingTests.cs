// =============================================================================
// <copyright file="TaskLedgerHashingTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Cryptography;

using MemoryPack;

namespace Strategos.Infrastructure.Tests.Ledgers;

/// <summary>
/// Unit tests for TaskLedger content hashing using MemoryPack serialization.
/// </summary>
[Property("Category", "Unit")]
public sealed class TaskLedgerHashingTests
{
    // Arrange
    //
    // Create a ledger to get its hash
    //
    // Compute expected hash using MemoryPack serialization
    //
    // Act
    //
    // Assert - If using MemoryPack, hashes should match

    /// <summary>
    /// Verifies that ComputeContentHash produces exact parity with IncrementalHash length-prefixed UTF-8 SHA-256.
    /// </summary>
    [Test]
    public async Task ComputeContentHash_MemoryPack_ProducesConsistentHash()
    {
        var task1 = TaskEntry.CreateWithId("task-001", "First task", priority: 1);
        var task2 = TaskEntry.CreateWithId("task-002", "Second task", priority: 2);
        var tasks = new List<TaskEntry> { task1, task2 };
        var originalRequest = "Test request for hashing";

        var ledger = TaskLedger.Create(originalRequest, tasks);

        using var referenceHasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        AppendReferenceString(referenceHasher, originalRequest);
        Span<byte> countBytes = stackalloc byte[4];
        System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(countBytes, tasks.Count);
        referenceHasher.AppendData(countBytes);
        foreach (var task in tasks)
        {
            AppendReferenceString(referenceHasher, task.TaskId);
            AppendReferenceString(referenceHasher, task.Description);
        }

        var expectedHash = Convert.ToHexStringLower(referenceHasher.GetHashAndReset());

        var actualHash = ledger.ContentHash;

        await Assert.That(actualHash).IsEqualTo(expectedHash);
    }

    private static void AppendReferenceString(IncrementalHash hasher, string value)
    {
        Span<byte> lenBytes = stackalloc byte[4];
        System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(lenBytes, value.Length);
        hasher.AppendData(lenBytes);
        hasher.AppendData(System.Text.Encoding.UTF8.GetBytes(value));
    }

    // Arrange
    //
    // Act
    //
    // Assert - Same content should produce same hash

    /// <summary>
    /// Verifies that the same content always produces the same hash.
    /// </summary>
    [Test]
    public async Task ComputeContentHash_SameContent_ProducesSameHash()
    {
        var task1 = TaskEntry.CreateWithId("task-001", "First task", priority: 1);
        var task2 = TaskEntry.CreateWithId("task-002", "Second task", priority: 2);
        var tasks = new List<TaskEntry> { task1, task2 };
        var originalRequest = "Test request for hashing";

        var ledger1 = TaskLedger.Create(originalRequest, tasks);
        var ledger2 = TaskLedger.Create(originalRequest, tasks);

        await Assert.That(ledger1.ContentHash).IsEqualTo(ledger2.ContentHash);
    }

    // Arrange
    //
    // Act
    //
    // Assert - Different content should produce different hash

    /// <summary>
    /// Verifies that different content produces different hashes.
    /// </summary>
    [Test]
    public async Task ComputeContentHash_DifferentContent_ProducesDifferentHash()
    {
        var task1 = TaskEntry.CreateWithId("task-001", "First task", priority: 1);
        var task2 = TaskEntry.CreateWithId("task-002", "Second task", priority: 2);
        var task3 = TaskEntry.CreateWithId("task-003", "Third task", priority: 3);

        var tasks1 = new List<TaskEntry> { task1, task2 };
        var tasks2 = new List<TaskEntry> { task1, task2, task3 };

        var ledger1 = TaskLedger.Create("Test request", tasks1);
        var ledger2 = TaskLedger.Create("Test request", tasks2);

        await Assert.That(ledger1.ContentHash).IsNotEqualTo(ledger2.ContentHash);
    }

    // Arrange
    //
    // Act
    //
    // Assert - Hash should be different after adding a task

    /// <summary>
    /// Verifies that WithTask updates the content hash.
    /// </summary>
    [Test]
    public async Task WithTask_UpdatesContentHash()
    {
        var task1 = TaskEntry.CreateWithId("task-001", "First task", priority: 1);
        var task2 = TaskEntry.CreateWithId("task-002", "Second task", priority: 2);
        var ledger = TaskLedger.Create("Test request", new List<TaskEntry> { task1 });

        var updatedLedger = ledger.WithTask(task2);

        await Assert.That(updatedLedger.ContentHash).IsNotEqualTo(ledger.ContentHash);
    }

    // Arrange
    //
    // Act - Create multiple ledgers and compute hashes multiple times
    //
    // Assert - All hashes should be identical

    /// <summary>
    /// Verifies that hash remains stable across multiple calls with identical content.
    /// </summary>
    [Test]
    public async Task ComputeContentHash_MultipleCallsSameContent_ReturnsStableHash()
    {
        var task1 = TaskEntry.CreateWithId("task-001", "First task", priority: 1);
        var task2 = TaskEntry.CreateWithId("task-002", "Second task", priority: 2);
        var tasks = new List<TaskEntry> { task1, task2 };
        var originalRequest = "Test request for stability";

        var hashes = new List<string>();
        for (int i = 0; i < 10; i++)
        {
            var ledger = TaskLedger.Create(originalRequest, tasks);
            hashes.Add(ledger.ContentHash);
        }

        var firstHash = hashes[0];
        await Assert.That(hashes).HasCount().EqualTo(10);
        foreach (var hash in hashes)
        {
            await Assert.That(hash).IsEqualTo(firstHash);
        }
    }

    // Arrange - Create 1000 tasks
    //
    // Act
    //
    // Assert - Hash should be computed and valid
    //
    // SHA-256 produces 64 hex characters

    /// <summary>
    /// Verifies that hashing performs efficiently with a large number of tasks.
    /// </summary>
    [Test]
    [Property("Category", "Unit")]
    public async Task ComputeContentHash_LargeTaskCount_CompletesSuccessfully()
    {
        var tasks = new List<TaskEntry>();
        for (int i = 0; i < 1000; i++)
        {
            tasks.Add(TaskEntry.CreateWithId(
                $"task-{i:D4}",
                $"Task description {i} with some additional content to simulate realistic task descriptions",
                priority: i % 10));
        }

        var originalRequest = "Large scale test request with many tasks";

        var ledger = TaskLedger.Create(originalRequest, tasks);

        await Assert.That(ledger.ContentHash).IsNotNull();
        await Assert.That(ledger.ContentHash.Length).IsEqualTo(64);
        await Assert.That(ledger.Tasks).HasCount().EqualTo(1000);
        await Assert.That(ledger.VerifyIntegrity()).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert - Hash should be valid even with empty task list
    //
    // SHA-256 produces 64 hex characters

    /// <summary>
    /// Verifies that an empty task list produces a valid hash.
    /// </summary>
    [Test]
    public async Task ComputeContentHash_EmptyTaskList_ProducesValidHash()
    {
        var emptyTasks = new List<TaskEntry>();
        var originalRequest = "Request with no tasks";

        var ledger = TaskLedger.Create(originalRequest, emptyTasks);

        await Assert.That(ledger.ContentHash).IsNotNull();
        await Assert.That(ledger.ContentHash).IsNotEmpty();
        await Assert.That(ledger.ContentHash.Length).IsEqualTo(64);
        await Assert.That(ledger.Tasks).IsEmpty();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that VerifyIntegrity returns true immediately after creation.
    /// </summary>
    [Test]
    public async Task VerifyIntegrity_ImmediatelyAfterCreation_ReturnsTrue()
    {
        var task1 = TaskEntry.CreateWithId("task-001", "First task", priority: 1);
        var task2 = TaskEntry.CreateWithId("task-002", "Second task", priority: 2);
        var tasks = new List<TaskEntry> { task1, task2 };

        var ledger = TaskLedger.Create("Test request", tasks);
        var isValid = ledger.VerifyIntegrity();

        await Assert.That(isValid).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that VerifyIntegrity returns true after WithTask operation.
    /// </summary>
    [Test]
    public async Task VerifyIntegrity_AfterWithTask_ReturnsTrue()
    {
        var task1 = TaskEntry.CreateWithId("task-001", "First task", priority: 1);
        var task2 = TaskEntry.CreateWithId("task-002", "Second task", priority: 2);
        var ledger = TaskLedger.Create("Test request", new List<TaskEntry> { task1 });

        var updatedLedger = ledger.WithTask(task2);
        var isValid = updatedLedger.VerifyIntegrity();

        await Assert.That(isValid).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert - Adding same task to same base should produce same hash

    /// <summary>
    /// Verifies that WithTask produces consistent hash when adding the same task.
    /// </summary>
    [Test]
    public async Task WithTask_SameTaskAddedMultipleTimes_ProducesConsistentHash()
    {
        var task1 = TaskEntry.CreateWithId("task-001", "First task", priority: 1);
        var task2 = TaskEntry.CreateWithId("task-002", "Second task", priority: 2);
        var ledger1 = TaskLedger.Create("Test request", new List<TaskEntry> { task1 });
        var ledger2 = TaskLedger.Create("Test request", new List<TaskEntry> { task1 });

        var updatedLedger1 = ledger1.WithTask(task2);
        var updatedLedger2 = ledger2.WithTask(task2);

        await Assert.That(updatedLedger1.ContentHash).IsEqualTo(updatedLedger2.ContentHash);
    }

    // Arrange
    //
    // Act
    //
    // Assert - Different order should produce different hash (order matters)

    /// <summary>
    /// Verifies that hash changes when task order differs.
    /// </summary>
    [Test]
    public async Task ComputeContentHash_DifferentTaskOrder_ProducesDifferentHash()
    {
        var task1 = TaskEntry.CreateWithId("task-001", "First task", priority: 1);
        var task2 = TaskEntry.CreateWithId("task-002", "Second task", priority: 2);

        var tasksOrder1 = new List<TaskEntry> { task1, task2 };
        var tasksOrder2 = new List<TaskEntry> { task2, task1 };

        var ledger1 = TaskLedger.Create("Test request", tasksOrder1);
        var ledger2 = TaskLedger.Create("Test request", tasksOrder2);

        await Assert.That(ledger1.ContentHash).IsNotEqualTo(ledger2.ContentHash);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that hash changes when original request differs.
    /// </summary>
    [Test]
    public async Task ComputeContentHash_DifferentOriginalRequest_ProducesDifferentHash()
    {
        var task1 = TaskEntry.CreateWithId("task-001", "First task", priority: 1);
        var tasks = new List<TaskEntry> { task1 };

        var ledger1 = TaskLedger.Create("Request A", tasks);
        var ledger2 = TaskLedger.Create("Request B", tasks);

        await Assert.That(ledger1.ContentHash).IsNotEqualTo(ledger2.ContentHash);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that MemoryPack serialization handles special characters correctly.
    /// </summary>
    [Test]
    public async Task ComputeContentHash_SpecialCharacters_ProducesValidHash()
    {
        var taskWithSpecialChars = TaskEntry.CreateWithId(
            "task-001",
            "Task with special chars: \u00e9\u00e8\u00ea \u4e2d\u6587 \u0420\u0443\u0441\u0441\u043a\u0438\u0439 <>&\"'",
            priority: 1);
        var tasks = new List<TaskEntry> { taskWithSpecialChars };
        var originalRequest = "Request with unicode: \u2764 \ud83d\ude00 \u2728";

        var ledger = TaskLedger.Create(originalRequest, tasks);

        await Assert.That(ledger.ContentHash).IsNotNull();
        await Assert.That(ledger.ContentHash.Length).IsEqualTo(64);
        await Assert.That(ledger.VerifyIntegrity()).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that hash is computed correctly for TaskLedgerHashContent with empty strings.
    /// </summary>
    [Test]
    public async Task ComputeContentHash_EmptyStrings_ProducesValidHash()
    {
        var taskWithEmptyDesc = TaskEntry.CreateWithId("task-001", string.Empty, priority: 1);
        var tasks = new List<TaskEntry> { taskWithEmptyDesc };
        var emptyRequest = string.Empty;

        var ledger = TaskLedger.Create(emptyRequest, tasks);

        await Assert.That(ledger.ContentHash).IsNotNull();
        await Assert.That(ledger.ContentHash.Length).IsEqualTo(64);
        await Assert.That(ledger.VerifyIntegrity()).IsTrue();
    }

    [Test]
    public async Task VerifyIntegrity_AcceptsLegacyCheckpointAndRejectsChangedContent()
    {
        var task = TaskEntry.CreateWithId("task-001", "First task", priority: 1);
        var content = new TaskLedgerHashContent
        {
            OriginalRequest = "Restore a checkpoint",
            TaskIds = [task.TaskId],
            TaskDescriptions = [task.Description],
        };
        var checkpoint = new TaskLedger
        {
            LedgerId = "legacy-checkpoint",
            OriginalRequest = content.OriginalRequest,
            Tasks = [task],
            CreatedAt = DateTimeOffset.UnixEpoch,
            ContentHash = Convert.ToHexStringLower(SHA256.HashData(MemoryPackSerializer.Serialize(content))),
        };

        await Assert.That(checkpoint.VerifyIntegrity()).IsTrue();
        await Assert.That((checkpoint with { OriginalRequest = "Different request" }).VerifyIntegrity()).IsFalse();
    }
}

