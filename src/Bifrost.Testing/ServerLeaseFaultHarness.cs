// -----------------------------------------------------------------------
// <copyright file="ServerLeaseFaultHarness.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Concurrent;

namespace Bifrost.Testing;

/// <summary>Identifies a remote handler lease boundary where a recovery or zombie-callback test pauses or aborts execution.</summary>
public enum ServerLeaseCheckpoint
{
    /// <summary>Before writing a sub-step memo over <c>/bifrost/v1/memos:write</c>.</summary>
    BeforeMemoWrite = 0,

    /// <summary>Immediately after committing a sub-step memo and before continuing the handler body.</summary>
    AfterMemoWrite = 1,

    /// <summary>Immediately after acquiring a pre-execution external-effect permit (<c>/bifrost/v1/effects:authorize</c>) and before recording observation.</summary>
    AfterEffectPermit = 2,

    /// <summary>Immediately before recording an external-effect observation (<c>/bifrost/v1/effects:observe</c>).</summary>
    BeforeEffectObserve = 3,

    /// <summary>Immediately before emitting the terminal <c>StepCompletedFrameV1</c> NDJSON frame.</summary>
    BeforeStepComplete = 4,
}

/// <summary>Captures the scoped lease credentials observed during a remote handler attempt for zombie-callback replay tests.</summary>
/// <param name="Tenant">The owning tenant identifier.</param>
/// <param name="Scope">The workflow or job scope.</param>
/// <param name="InvocationId">The invocation identifier.</param>
/// <param name="WorkId">The allocator work identifier.</param>
/// <param name="EffectScope">The invariant visit effect scope.</param>
/// <param name="LeaseToken">The signed scoped lease token granted to this attempt.</param>
/// <param name="Generation">The 1-based scope generation ordinal.</param>
/// <param name="Attempt">The 1-based attempt ordinal.</param>
public sealed record CapturedLeaseCredentials(
    string Tenant,
    string Scope,
    string InvocationId,
    string WorkId,
    string EffectScope,
    string LeaseToken,
    int Generation,
    int Attempt);

/// <summary>Describes the exact handler attempt and credentials parked at a <see cref="ServerLeaseCheckpoint"/>.</summary>
/// <param name="Checkpoint">The reached checkpoint.</param>
/// <param name="Attempt">The 1-based attempt ordinal.</param>
/// <param name="Credentials">The captured lease credentials of the parked attempt.</param>
public sealed record ServerLeaseAttemptPoint(
    ServerLeaseCheckpoint Checkpoint,
    int Attempt,
    CapturedLeaseCredentials Credentials);

/// <summary>A one-use barrier stopping a specific remote handler attempt at a <see cref="ServerLeaseCheckpoint"/>.</summary>
public sealed class ServerLeaseBarrier
{
    private readonly TaskCompletionSource<ServerLeaseAttemptPoint> reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<bool> release = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal ServerLeaseBarrier()
    {
    }

    /// <summary>Gets the task completed with attempt details when execution arrives at the checkpoint.</summary>
    public Task<ServerLeaseAttemptPoint> Reached => this.reached.Task;

    /// <summary>Releases the parked handler attempt to continue normally.</summary>
    public void Continue() => this.release.TrySetResult(true);

    /// <summary>Aborts the parked handler attempt to simulate a mid-stream crash or connection reset.</summary>
    public void Interrupt() => this.release.TrySetResult(false);

    internal Task<bool> WaitForReleaseAsync(ServerLeaseAttemptPoint point, CancellationToken cancellationToken)
    {
        this.reached.TrySetResult(point);
        return this.release.Task.WaitAsync(cancellationToken);
    }
}

/// <summary>Reports the remote lease checkpoint and attempt ordinal at which a fault test aborted handler execution.</summary>
/// <param name="checkpoint">The checkpoint where the attempt was interrupted.</param>
/// <param name="attempt">The 1-based attempt ordinal.</param>
public sealed class ServerLeaseInterruptedException(ServerLeaseCheckpoint checkpoint, int attempt)
    : Exception($"Server lease execution interrupted at {checkpoint} on attempt {attempt}.")
{
    /// <summary>Gets the checkpoint where handler execution was interrupted.</summary>
    public ServerLeaseCheckpoint Checkpoint { get; } = checkpoint;

    /// <summary>Gets the 1-based attempt ordinal that was interrupted.</summary>
    public int Attempt { get; } = attempt;
}

/// <summary>
/// Deterministic fault-injection and lease-credential capture harness for <c>Bifrost.Server</c> mid-step crash,
/// external-effect permit quarantine, PITR, failover, and delayed zombie-callback drills.
/// </summary>
public sealed class ServerLeaseFaultHarness
{
    private readonly ConcurrentDictionary<(ServerLeaseCheckpoint Checkpoint, int Attempt), ServerLeaseBarrier> barriers = new();
    private readonly ConcurrentQueue<CapturedLeaseCredentials> capturedLeases = new();

    /// <summary>Gets all lease credentials captured across handler attempts in arrival order.</summary>
    public IReadOnlyCollection<CapturedLeaseCredentials> CapturedLeases => this.capturedLeases;

    /// <summary>Registers a one-use barrier that stops <paramref name="attempt"/> when it reaches <paramref name="checkpoint"/>.</summary>
    /// <param name="checkpoint">The lease boundary to intercept.</param>
    /// <param name="attempt">The 1-based attempt ordinal to intercept (defaults to attempt 1).</param>
    /// <returns>The barrier used to observe captured credentials and release or abort the attempt.</returns>
    public ServerLeaseBarrier StopAt(ServerLeaseCheckpoint checkpoint, int attempt = 1)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(attempt, 1);
        var barrier = new ServerLeaseBarrier();
        if (!this.barriers.TryAdd((checkpoint, attempt), barrier))
        {
            throw new InvalidOperationException($"A server lease barrier is already waiting for ({checkpoint}, attempt {attempt}).");
        }

        return barrier;
    }

    /// <summary>Records <paramref name="credentials"/> and pauses or aborts if a barrier is armed for <c>(checkpoint, credentials.Attempt)</c>.</summary>
    /// <param name="checkpoint">The reached lease boundary.</param>
    /// <param name="credentials">The active attempt's lease credentials.</param>
    /// <param name="onInterruptAbort">Optional transport-abort action (such as <c>HttpContext.Abort</c>) invoked prior to throwing when interrupted.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A value task completing once the checkpoint is cleared.</returns>
    public async ValueTask ReachAsync(
        ServerLeaseCheckpoint checkpoint,
        CapturedLeaseCredentials credentials,
        Action? onInterruptAbort = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(credentials);
        this.capturedLeases.Enqueue(credentials);

        if (!this.barriers.TryRemove((checkpoint, credentials.Attempt), out var barrier))
        {
            return;
        }

        var point = new ServerLeaseAttemptPoint(checkpoint, credentials.Attempt, credentials);
        if (await barrier.WaitForReleaseAsync(point, cancellationToken))
        {
            return;
        }

        onInterruptAbort?.Invoke();
        throw new ServerLeaseInterruptedException(checkpoint, credentials.Attempt);
    }
}
