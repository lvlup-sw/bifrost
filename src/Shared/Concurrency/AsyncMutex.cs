// =============================================================================
// <copyright file="AsyncMutex.cs" company="Levelup Software">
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
/// Asynchronous mutual-exclusion primitive returning a zero-allocation RAII <see cref="Lease"/>
/// so callers use <c>using var lease = await mutex.AcquireAsync(ct);</c> instead of raw
/// <see cref="SemaphoreSlim"/> <c>WaitAsync</c> + <c>try / finally</c> ceremony (BFI011, BFI018, BFI026).
/// </summary>
[MustScopeResource]
[ResourcePrimitive]
internal sealed class AsyncMutex : IDisposable
{
    private readonly SemaphoreSlim semaphore = new(1, 1);
    private int disposed;

    /// <summary>Gets a value indicating whether the mutex is currently unheld.</summary>
    public bool IsAvailable => Volatile.Read(ref this.disposed) == 0 && this.semaphore.CurrentCount > 0;

    /// <summary>Asynchronously acquires the mutex and returns an RAII <see cref="Lease"/>.</summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A scoped <see cref="Lease"/> releasing the mutex on disposal.</returns>
    public async ValueTask<Lease> AcquireAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref this.disposed) != 0, this);
        await this.semaphore.WaitAsync(cancellationToken);
        return new Lease(this.semaphore);
    }

    /// <summary>Asynchronously acquires the mutex within <paramref name="timeout"/>, throwing <see cref="TimeoutException"/> on expiry.</summary>
    /// <param name="timeout">The maximum wait duration.</param>
    /// <param name="cancellationToken">The caller cancellation token.</param>
    /// <param name="timeProvider">Optional clock provider.</param>
    /// <returns>A scoped <see cref="Lease"/>.</returns>
    public async ValueTask<Lease> AcquireAsync(
        TimeSpan timeout,
        CancellationToken cancellationToken = default,
        TimeProvider? timeProvider = null)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref this.disposed) != 0, this);
        using var deadline = DeadlineScope.Start(cancellationToken, timeout, timeProvider);
        try
        {
            await this.semaphore.WaitAsync(deadline.Token);
            return new Lease(this.semaphore);
        }
        catch (OperationCanceledException ex)
        {
            throw deadline.Translate(ex, "Timed out waiting to acquire AsyncMutex.");
        }
    }

    /// <summary>Synchronously attempts to acquire the mutex without waiting.</summary>
    /// <param name="lease">Receives the acquired <see cref="Lease"/> on success.</param>
    /// <returns><see langword="true"/> if immediately acquired; otherwise <see langword="false"/>.</returns>
    public bool TryAcquire(out Lease lease)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref this.disposed) != 0, this);
        if (this.semaphore.Wait(0))
        {
            lease = new Lease(this.semaphore);
            return true;
        }

        lease = default;
        return false;
    }

    /// <summary>Synchronously acquires the mutex (for cold or synchronous teardown paths only).</summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A scoped <see cref="Lease"/>.</returns>
    public Lease AcquireSynchronously(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref this.disposed) != 0, this);
        this.semaphore.Wait(cancellationToken);
        return new Lease(this.semaphore);
    }

    /// <summary>Disposes the underlying <see cref="SemaphoreSlim"/>.</summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref this.disposed, 1) != 0)
        {
            return;
        }

        this.semaphore.Dispose();
    }

    /// <summary>Zero-allocation RAII release token for <see cref="AsyncMutex"/>.</summary>
    [MustScopeResource]
    [ResourcePrimitive]
    internal struct Lease : IDisposable
    {
        private SemaphoreSlim? target;

        internal Lease(SemaphoreSlim target) => this.target = target;

        /// <summary>Releases the mutex exactly once.</summary>
        [ExpectedTransientException(Reason = "Owner mutex disposal can race with late lease disposal during host shutdown.")]
        public void Dispose()
        {
            var sem = Interlocked.Exchange(ref this.target, null);
            if (sem is null)
            {
                return;
            }

            try
            {
                sem.Release();
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }
}
