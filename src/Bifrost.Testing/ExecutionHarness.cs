// -----------------------------------------------------------------------
// <copyright file="ExecutionHarness.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Concurrent;

using Bifrost.Concurrency;
using Bifrost.Execution;

using Microsoft.Extensions.Time.Testing;

namespace Bifrost.Testing;

/// <summary>Controls execution checkpoints and time in a local or durable test host.</summary>
/// <param name="start">Initial UTC time for host and local timers.</param>
public sealed class ExecutionHarness(DateTimeOffset start) : ITransactionObserver
{
    private readonly ConcurrentDictionary<TransactionCheckpoint, CheckpointBarrier> barriers = new();

    /// <summary>Gets the clock to supply to the test host.</summary>
    public FakeTimeProvider Clock { get; } = new(start);

    /// <summary>Stops the next execution to reach the exact checkpoint.</summary>
    /// <param name="checkpoint">The transaction point to stop.</param>
    /// <returns>The barrier used to observe and release execution.</returns>
    public CheckpointBarrier StopAt(TransactionCheckpoint checkpoint)
    {
        var barrier = new CheckpointBarrier();
        if (!this.barriers.TryAdd(checkpoint, barrier))
        {
            throw new InvalidOperationException($"A barrier is already waiting for {checkpoint}.");
        }

        return barrier;
    }

    /// <inheritdoc/>
    public async ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
    {
        if (!this.barriers.TryRemove(checkpoint, out var barrier))
        {
            return;
        }

        if (!await barrier.WaitForReleaseAsync(cancellationToken))
        {
            throw new CheckpointInterruptedException(checkpoint);
        }
    }
}

/// <summary>A one-use stop at a specific execution checkpoint.</summary>
public sealed class CheckpointBarrier
{
    private readonly TaskCompletionSource reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<bool> release = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal CheckpointBarrier()
    {
    }

    /// <summary>Gets the task completed when execution arrives at this checkpoint.</summary>
    public Task Reached => this.reached.Task;

    /// <summary>Lets the waiting operation continue.</summary>
    public void Continue() => this.release.TrySetResult(true);

    /// <summary>Interrupts the waiting operation where it reached the checkpoint.</summary>
    public void Interrupt() => this.release.TrySetResult(false);

    internal Task<bool> WaitForReleaseAsync(CancellationToken cancellationToken)
    {
        this.reached.TrySetResult();
        return this.release.Task.WaitAsync(cancellationToken);
    }
}

/// <summary>Reports the checkpoint at which a test interrupted execution.</summary>
/// <param name="checkpoint">Where execution was interrupted.</param>
public sealed class CheckpointInterruptedException(TransactionCheckpoint checkpoint)
    : Exception($"Execution interrupted at {checkpoint}.")
{
    /// <summary>Gets the checkpoint at which execution was interrupted.</summary>
    public TransactionCheckpoint Checkpoint { get; } = checkpoint;
}

/// <summary>Tracks only timers owned by the local workflow. Pool housekeeping uses the underlying fake clock.</summary>
internal sealed class WorkflowClock(DateTimeOffset start, Action waiting) : TimeProvider
{
    private readonly ConcurrentDictionary<TrackedTimer, DateTimeOffset> timers = new();

    internal FakeTimeProvider Time { get; private set; } = new ExecutionHarness(start).Clock;

    internal DateTimeOffset? NextTimer => this.timers.Values.Cast<DateTimeOffset?>().Min();

    public override DateTimeOffset GetUtcNow() => this.Time.GetUtcNow();

    public override long GetTimestamp() => this.Time.GetTimestamp();

    public override long TimestampFrequency => this.Time.TimestampFrequency;

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        if (period != Timeout.InfiniteTimeSpan)
        {
            throw new NotSupportedException("The workflow driver tracks one-shot waits only.");
        }

        using var acquisition = ResourceAcquisition.Own(new TrackedTimer(this));
        var timer = acquisition.Value;
        this.timers[timer] = this.GetUtcNow() + dueTime;
        timer.Inner = this.Time.CreateTimer(arg =>
        {
            this.timers.TryRemove(timer, out _);
            callback(arg);
        }, state, dueTime, period);
        waiting();
        return acquisition.Transfer();
    }

    internal void Reset()
    {
        this.timers.Clear();
        this.Time = new ExecutionHarness(start).Clock;
    }

    private sealed class TrackedTimer(WorkflowClock owner) : ITimer
    {
        internal ITimer? Inner { get; set; }

        public bool Change(TimeSpan dueTime, TimeSpan period) =>
            throw new NotSupportedException("A workflow wait has a fixed deadline.");

        public void Dispose()
        {
            owner.timers.TryRemove(this, out _);
            this.Inner?.Dispose();
        }

        public ValueTask DisposeAsync()
        {
            this.Dispose();
            return ValueTask.CompletedTask;
        }
    }
}
