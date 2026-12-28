// =============================================================================
// <copyright file="AsyncMonotonicWakeSignal.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;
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
    private const int MaxCachedWaiters = 16;
    private readonly Lock sync = new();
    private Waiter? pending;
    private Waiter? idle;
    private int idleCount;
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
        Waiter? detached;
        long next;
        using (this.sync.EnterScope())
        {
            if (this.completed)
            {
                return this.sequence;
            }

            next = this.sequence + 1;
            Volatile.Write(ref this.sequence, next);
            detached = this.pending;
            this.pending = null;
        }

        Publish(detached, next);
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

        using var guard = this.sync.EnterScope();
        if (this.sequence != observedSequence)
        {
            return ValueTask.FromResult(this.sequence);
        }

        if (this.completed)
        {
            return ValueTask.FromResult(-1L);
        }

        if (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled<long>(cancellationToken);
        }

        var waiter = this.RentUnderLock();
        waiter.Next = this.pending;
        if (this.pending is not null)
        {
            this.pending.Previous = waiter;
        }

        this.pending = waiter;
        return waiter.Arm(observedSequence, cancellationToken);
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

        using var deadline = DeadlineScope.Start(cancellationToken, timeout, timeProvider, reuseSource: true);
        try
        {
            long next = await this.WaitForNextAsync(observedSequence, deadline.Token);
            return next >= 0;
        }
        catch (OperationCanceledException ex) when (deadline.IsTimeout(ex))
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
        Waiter? detached;
        using (this.sync.EnterScope())
        {
            Volatile.Write(ref this.completed, true);
            detached = this.pending;
            this.pending = null;
        }

        Publish(detached, -1L);
    }

    /// <summary>Completes the wake signal.</summary>
    public void Dispose() => this.Complete();

    /// <summary>
    /// The sequence change or permanent completion claims the entire list under the gate.
    /// A consumer can reuse a node as soon as it receives the result, so unlink before publishing.
    /// </summary>
    private static void Publish(Waiter? current, long result)
    {
        while (current is not null)
        {
            var next = current.Next;
            current.Next = null;
            current.Previous = null;
            current.Signal(result);
            current = next;
        }
    }

    private Waiter RentUnderLock()
    {
        if (this.idle is not { } waiter)
        {
            return new Waiter(this);
        }

        this.idle = waiter.Next;
        this.idleCount--;
        return waiter;
    }

    /// <summary>Only the callback for an unclaimed publication may detach its own node.</summary>
    private bool TryCancel(Waiter waiter, long observed)
    {
        using var guard = this.sync.EnterScope();
        if (this.completed || this.sequence != observed)
        {
            return false;
        }

        if (waiter.Previous is { } previous)
        {
            previous.Next = waiter.Next;
        }
        else
        {
            this.pending = waiter.Next;
        }

        if (waiter.Next is { } next)
        {
            next.Previous = waiter.Previous;
        }

        waiter.Next = null;
        waiter.Previous = null;
        return true;
    }

    /// <summary>One result source per observer permits independent cancellation and delayed consumption.</summary>
    [ResourcePrimitive]
    private sealed class Waiter(AsyncMonotonicWakeSignal owner) : IValueTaskSource<long>
    {
        private ManualResetValueTaskSourceCore<long> core = new() { RunContinuationsAsynchronously = true };
        private CancellationTokenRegistration registration;
        private long observed;
        private bool consuming;

        internal Waiter? Previous { get; set; }

        internal Waiter? Next { get; set; }

        public ValueTaskSourceStatus GetStatus(short token) => this.core.GetStatus(token);

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
            this.core.OnCompleted(continuation, state, token, flags);

        public long GetResult(short token)
        {
            using (owner.sync.EnterScope())
            {
                if (this.consuming || this.core.GetStatus(token) == ValueTaskSourceStatus.Pending)
                {
                    throw new InvalidOperationException("A wake must complete before its single consumption.");
                }

                this.consuming = true;
            }

            using var release = new ReturnScope(this);
            return this.core.GetResult(token);
        }

        internal ValueTask<long> Arm(long sequence, CancellationToken token)
        {
            this.observed = sequence;
            this.registration = token.UnsafeRegister(static (state, canceled) => ((Waiter)state!).Cancel(canceled), this);
            return new ValueTask<long>(this, this.core.Version);
        }

        internal void Signal(long result) => this.core.SetResult(result);

        private void Cancel(CancellationToken token)
        {
            if (owner.TryCancel(this, this.observed))
            {
                this.core.SetException(new OperationCanceledException(token));
            }
        }

        /// <summary>Join the callback outside the gate before recycling its state for the next publication.</summary>
        private void Return()
        {
            this.registration.Dispose();
            this.registration = default;
            using var guard = owner.sync.EnterScope();
            this.core.Reset();
            this.consuming = false;
            if (owner.idleCount >= MaxCachedWaiters)
            {
                return;
            }

            this.Next = owner.idle;
            owner.idle = this;
            owner.idleCount++;
        }

        [ResourcePrimitive]
        private readonly struct ReturnScope(Waiter waiter) : IDisposable
        {
            public void Dispose() => waiter.Return();
        }
    }
}
