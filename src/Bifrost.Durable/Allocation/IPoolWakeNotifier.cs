// =============================================================================
// <copyright file="IPoolWakeNotifier.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Durable.Allocation;

/// <summary>Coordinates coalesced advisory pool wake notifications for durable work dispatchers.</summary>
public interface IPoolWakeNotifier : IAsyncDisposable
{
    /// <summary>Reads the current monotonic wake epoch for <paramref name="pool"/> before polling for eligible work.</summary>
    /// <param name="pool">Physical pool name.</param>
    /// <returns>The current monotonic epoch value for <paramref name="pool"/>.</returns>
    long ReadEpoch(string pool);

    /// <summary>Pulses in-process waiters on <paramref name="pool"/> immediately without emitting a remote notification.</summary>
    /// <param name="pool">Physical pool name.</param>
    void PulseLocal(string pool);

    /// <summary>Pulses local waiters immediately and schedules a coalesced background remote wake hint for <paramref name="pool"/>.</summary>
    /// <param name="pool">Physical pool name.</param>
    void ScheduleNotify(string pool);

    /// <summary>Pulses local waiters and emits or coalesces onto an asynchronous remote wake hint for <paramref name="pool"/>.</summary>
    /// <param name="pool">Physical pool name.</param>
    /// <param name="cancellationToken">Cancellation token for awaiting the coalesced notification.</param>
    /// <returns>
    /// A task that completes once a notification attempt started after this call has finished. Completion does
    /// not confirm that a remote hint was published: a best-effort backplane may skip or fail the publish (for
    /// example, while disconnected), in which case remote waiters fall back to polling.
    /// </returns>
    ValueTask NotifyAsync(string pool, CancellationToken cancellationToken = default);

    /// <summary>Waits until <paramref name="pool"/> advances past <paramref name="observedEpoch"/> or <paramref name="fallbackDelay"/> elapses.</summary>
    /// <param name="pool">Physical pool name.</param>
    /// <param name="observedEpoch">Wake epoch captured before the most recent empty grant poll.</param>
    /// <param name="fallbackDelay">Maximum idle wait when no notification arrives or the remote listener is unavailable.</param>
    /// <param name="cancellationToken">Cancellation token for the idle wait.</param>
    /// <returns><see langword="true"/> if woken by a local or remote notification; <see langword="false"/> if <paramref name="fallbackDelay"/> elapsed.</returns>
    ValueTask<bool> WaitForWakeAsync(
        string pool,
        long observedEpoch,
        TimeSpan fallbackDelay,
        CancellationToken cancellationToken = default);

    /// <summary>Acquires a listener lifetime scope while a dispatcher loop is actively consuming wakes.</summary>
    /// <returns>An <see cref="IAsyncDisposable"/> scope that releases the listener reference when disposed.</returns>
    IAsyncDisposable AcquireScope();
}
