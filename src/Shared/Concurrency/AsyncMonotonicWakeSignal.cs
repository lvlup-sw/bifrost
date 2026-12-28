// =============================================================================
// <copyright file="AsyncMonotonicWakeSignal.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Conventions;

namespace Bifrost.Concurrency;

/// <summary>
/// ABA-free monotonic sequence wake signal replacing racy <c>SemaphoreSlim(0, 1)</c> wake/drain
/// flags across background loops and drainers (BFI011, BFI018, BFI026). Callers sample <see cref="Observe"/>
/// *before* checking work queues so signals published between check and wait complete synchronously without loss.
/// </summary>
[MustScopeResource]
[ResourcePrimitive]
internal sealed class AsyncMonotonicWakeSignal : IDisposable
{
    private readonly Lock sync = new();
    private TaskCompletionSource<long>? waiter;
    private long sequence;
    private bool completed;

    /// <summary>Gets the current monotonic publication sequence.</summary>
    public long Observe() => Volatile.Read(ref this.sequence);

    /// <summary>Gets a value indicating whether the signal has been permanently completed/disposed.</summary>
    public bool IsCompleted => Volatile.Read(ref this.completed);

    /// <summary>Advances the monotonic sequence by one and wakes any active waiter.</summary>
    /// <returns>The newly published sequence value.</returns>
    public long Notify()
    {
        TaskCompletionSource<long>? toWake;
        long next;
        using (this.sync.EnterScope())
        {
            next = ++this.sequence;
            Volatile.Write(ref this.sequence, next);
            toWake = this.waiter;
            this.waiter = null;
        }

        toWake?.TrySetResult(next);
        return next;
    }

    /// <summary>
    /// Waits asynchronously until <see cref="Observe"/> advances past <paramref name="observedSequence"/>,
    /// completing synchronously if a notification has already occurred.
    /// </summary>
    /// <param name="observedSequence">The sequence sampled via <see cref="Observe"/> prior to work inspection.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The observed newer sequence, or <c>-1</c> if the signal was completed/disposed.</returns>
    public ValueTask<long> WaitForNextAsync(long observedSequence, CancellationToken cancellationToken = default)
    {
        long current = Volatile.Read(ref this.sequence);
        if (current != observedSequence)
        {
            return ValueTask.FromResult(current);
        }

        if (Volatile.Read(ref this.completed))
        {
            return ValueTask.FromResult(-1L);
        }

        TaskCompletionSource<long> tcs;
        using (this.sync.EnterScope())
        {
            if (this.sequence != observedSequence)
            {
                return ValueTask.FromResult(this.sequence);
            }

            if (this.completed)
            {
                return ValueTask.FromResult(-1L);
            }

            tcs = this.waiter ??= new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        if (!cancellationToken.CanBeCanceled)
        {
            return new ValueTask<long>(tcs.Task);
        }

        return WaitWithCancellationAsync(tcs.Task, cancellationToken);
    }

    /// <summary>
    /// Waits up to <paramref name="timeout"/> for the sequence to advance past <paramref name="observedSequence"/>,
    /// returning <see langword="false"/> on timeout without throwing.
    /// </summary>
    /// <param name="observedSequence">The sequence sampled via <see cref="Observe"/>.</param>
    /// <param name="timeout">The maximum wait duration.</param>
    /// <param name="cancellationToken">The caller cancellation token.</param>
    /// <param name="timeProvider">Optional clock provider.</param>
    /// <returns><see langword="true"/> if woken by a sequence advance; <see langword="false"/> on timeout or completion.</returns>
    public async ValueTask<bool> WaitForNextBoundedAsync(
        long observedSequence,
        TimeSpan timeout,
        CancellationToken cancellationToken = default,
        TimeProvider? timeProvider = null)
    {
        if (Volatile.Read(ref this.sequence) != observedSequence)
        {
            return true;
        }

        using var deadline = DeadlineScope.Start(cancellationToken, timeout, timeProvider);
        try
        {
            long next = await this.WaitForNextAsync(observedSequence, deadline.Token);
            return next >= 0;
        }
        catch (OperationCanceledException ex)
        {
            if (deadline.IsDeadlineExpired)
            {
                return false;
            }

            throw deadline.Translate(ex);
        }
    }

    /// <summary>Marks the wake signal permanently completed and releases any pending waiter.</summary>
    public void Complete()
    {
        TaskCompletionSource<long>? toWake;
        using (this.sync.EnterScope())
        {
            if (this.completed)
            {
                return;
            }

            this.completed = true;
            toWake = this.waiter;
            this.waiter = null;
        }

        toWake?.TrySetResult(-1L);
    }

    /// <summary>Completes the wake signal.</summary>
    public void Dispose() => this.Complete();

    private static async ValueTask<long> WaitWithCancellationAsync(Task<long> task, CancellationToken cancellationToken) =>
        await task.WaitAsync(cancellationToken);
}
