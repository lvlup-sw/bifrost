// =============================================================================
// <copyright file="DeterministicLatch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Threading;
using System.Threading.Tasks;

namespace Bifrost.Tests.Shared;

/// <summary>
/// Event-driven synchronization latch replacing <c>Task.Delay</c> polling in tests (DR-31, BFI013).
/// </summary>
internal sealed class DeterministicLatch
{
    private readonly TaskCompletionSource<bool> tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Gets a value indicating whether the latch has been released.</summary>
    public bool IsReleased => this.tcs.Task.IsCompletedSuccessfully;

    /// <summary>Releases all waiters deterministically.</summary>
    public void Release() => this.tcs.TrySetResult(true);

    /// <summary>Fails all waiters with <paramref name="exception"/>.</summary>
    /// <param name="exception">The failure to propagate.</param>
    public void Fail(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        this.tcs.TrySetException(exception);
    }

    /// <summary>Awaits latch release up to <paramref name="timeout"/> without polling loops.</summary>
    /// <param name="timeout">Maximum bounded wait before failing the test.</param>
    /// <param name="cancellationToken">Optional cancellation token.</param>
    /// <returns>A task that completes when the latch is released.</returns>
    public async Task WaitAsync(TimeSpan timeout, CancellationToken cancellationToken = default)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        linked.CancelAfter(timeout);
        try
        {
            await this.tcs.Task.WaitAsync(linked.Token);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"DeterministicLatch was not released within {timeout}.");
        }
    }

    /// <summary>
    /// Observes a condition driven by an external notification callback without wall-clock sleeps.
    /// </summary>
    /// <typeparam name="T">The observed value type.</typeparam>
    /// <param name="subscribe">Registers a wake callback and returns an unsubscriber.</param>
    /// <param name="probe">Reads the current state and returns <see langword="true"/> when satisfied.</param>
    /// <param name="timeout">Bounded wait timeout.</param>
    /// <param name="cancellationToken">Optional cancellation token.</param>
    /// <returns>The satisfied value.</returns>
    public static async Task<T> ObserveUntilAsync<T>(
        Func<Action, IDisposable> subscribe,
        Func<(bool Ready, T Value)> probe,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(subscribe);
        ArgumentNullException.ThrowIfNull(probe);

        var tcs = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
        void Check()
        {
            var (ready, value) = probe();
            if (ready)
            {
                tcs.TrySetResult(value);
            }
        }

        using var subscription = subscribe(Check);
        Check();

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        linked.CancelAfter(timeout);
        try
        {
            return await tcs.Task.WaitAsync(linked.Token);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"Observed condition was not satisfied within {timeout}.");
        }
    }

    /// <summary>
    /// Awaits cancellation of <paramref name="cancellationToken"/> without allocating a wall-clock delay timer.
    /// </summary>
    /// <param name="cancellationToken">The token whose cancellation completes the returned task.</param>
    /// <returns>A task that transitions to canceled when <paramref name="cancellationToken"/> fires.</returns>
    public static async Task WaitUntilCanceledAsync(CancellationToken cancellationToken)
    {
        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var reg = cancellationToken.Register(
            static state =>
            {
                if (state is TaskCompletionSource source)
                {
                    source.TrySetResult();
                }
            },
            tcs);
        await tcs.Task;
        cancellationToken.ThrowIfCancellationRequested();
    }

    /// <summary>
    /// Polls an external asynchronous condition (such as PostgreSQL or a child process) using
    /// injected <see cref="TimeProvider"/> backoff until satisfied or <paramref name="timeout"/> elapses.
    /// </summary>
    /// <param name="condition">The asynchronous condition probe.</param>
    /// <param name="timeout">Maximum wait duration.</param>
    /// <param name="cancellationToken">Optional cancellation token.</param>
    /// <param name="timeProvider">Optional time provider (defaults to <see cref="TimeProvider.System"/>).</param>
    /// <returns>A task completing when <paramref name="condition"/> returns <see langword="true"/>.</returns>
    public static async Task PollUntilAsync(
        Func<CancellationToken, Task<bool>> condition,
        TimeSpan timeout,
        CancellationToken cancellationToken = default,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(condition);
        var provider = timeProvider ?? TimeProvider.System;
        var deadline = provider.GetUtcNow() + timeout;
        var delayMs = 2;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (await condition(cancellationToken))
            {
                return;
            }

            if (provider.GetUtcNow() >= deadline)
            {
                throw new TimeoutException($"Condition was not satisfied within {timeout}.");
            }

            await Task.Delay(TimeSpan.FromMilliseconds(delayMs), provider, cancellationToken);
            delayMs = Math.Min(delayMs * 2, 25);
        }
    }
}
