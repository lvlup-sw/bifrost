// -----------------------------------------------------------------------
// <copyright file="CheckpointedBatchReplayBehaviorTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;
using System.Globalization;

using Strategos.Generators.Behavioral.Tests.Workflows;

namespace Strategos.Generators.Behavioral.Tests;

/// <summary>
/// End-to-end behavioral verification of generated <c>ReduceBatch</c>, <c>ReduceWithCheckpoints</c>,
/// <c>ReplayFromCheckpoint</c>, and event-sourced extension checkpoint replay helpers across 1,000+ step streams.
/// </summary>
public sealed class CheckpointedBatchReplayBehaviorTests
{
    /// <summary>
    /// Verifies that cold rehydration of a 1,000-step stream from its periodic 64-event checkpoint
    /// folds only the trailing window (<c>&lt;= 64</c> events) and produces exact state equivalence.
    /// </summary>
    [Test]
    public async Task ThousandStepStream_PeriodicCheckpointRehydration_FoldsOnlyTrailingWindowAndMatchesSequential()
    {
        var workflowId = Guid.NewGuid();
        var initial = new CheckpointedLoopState
        {
            WorkflowId = workflowId,
            Iteration = 0,
            History = [],
            Scores = ImmutableDictionary<string, int>.Empty,
        };

        var updates = new CheckpointedLoopState[1000];
        var sequential = initial;
        for (var i = 0; i < updates.Length; i++)
        {
            var idx = i.ToString(CultureInfo.InvariantCulture);
            updates[i] = new CheckpointedLoopState
            {
                WorkflowId = workflowId,
                Iteration = i + 1,
                History = [$"turn-{idx}"],
                Scores = new Dictionary<string, int>(1, StringComparer.Ordinal)
                {
                    [$"slot-{(i % 32).ToString(CultureInfo.InvariantCulture)}"] = i,
                },
            };
            sequential = CheckpointedLoopStateReducer.Reduce(sequential, updates[i]);
        }

        var batched = CheckpointedLoopStateReducer.ReduceBatch(initial, updates.AsSpan());
        var (checkpointedFinal, checkpointIndex, checkpointState) = CheckpointedLoopStateReducer.ReduceWithCheckpoints(
            initial,
            updates.AsSpan(),
            CheckpointedLoopStateReducer.DefaultSnapshotCheckpointInterval);
        var rehydrated = CheckpointedLoopStateReducer.ReplayFromCheckpoint(
            checkpointState,
            checkpointIndex,
            updates.AsSpan());

        var auditSeed = new EventSourcedAuditState { Id = workflowId, WorkflowId = workflowId, StepCount = 0 };
        var auditEvents = new EventSourcedHappyStepCompleted[1000];
        for (var i = 0; i < auditEvents.Length; i++)
        {
            auditEvents[i] = new EventSourcedHappyStepCompleted(workflowId, Guid.NewGuid(), auditSeed with { StepCount = i + 1 }, null, DateTimeOffset.UtcNow);
        }

        var auditCheckpoint = auditSeed with { StepCount = 960 };
        var eventFoldCount = 0;
        var extRehydrated = EventSourcedHappyWorkflowExtensions.ReplayFromCheckpoint<EventSourcedHappyStepCompleted>(
            auditCheckpoint,
            960,
            auditEvents.AsSpan(),
            (state, evt) =>
            {
                eventFoldCount++;
                return state.ApplyEvent(evt);
            });

        await Assert.That(checkpointIndex).IsEqualTo(960);
        await Assert.That(eventFoldCount).IsEqualTo(40);
        await Assert.That(extRehydrated.StepCount).IsEqualTo(1000);
        await Assert.That(EventSourcedHappyWorkflowExtensions.ShouldCheckpointSnapshot(960)).IsTrue();
        await Assert.That(EventSourcedHappyWorkflowExtensions.ShouldCheckpointSnapshot(961)).IsFalse();
        await Assert.That(batched.Iteration).IsEqualTo(sequential.Iteration);
        await Assert.That(batched.History.SequenceEqual(sequential.History)).IsTrue();
        await Assert.That(checkpointedFinal.History.SequenceEqual(sequential.History)).IsTrue();
        await Assert.That(rehydrated.History.SequenceEqual(sequential.History)).IsTrue();
        await Assert.That(rehydrated.Scores.Count).IsEqualTo(sequential.Scores.Count);
    }
}
