// =============================================================================
// <copyright file="AsyncMutex.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Buffers;
using Bifrost.Conventions;

namespace Bifrost.Concurrency;

/// <summary>
/// Asynchronous mutual-exclusion primitive returning a pooled RAII <see cref="Lease"/>
/// so callers use <c>using var lease = await mutex.AcquireAsync(ct);</c> instead of raw
/// <see cref="SemaphoreSlim"/> <c>WaitAsync</c> + <c>try / finally</c> ceremony (BFI011, BFI018, BFI026).
/// </summary>
[MustScopeResource]
[ResourcePrimitive]
internal sealed class AsyncMutex : IDisposable
{
    private readonly SemaphoreSlim semaphore = new(1, 1);

    /// <summary>The sign bit closes admission. The remaining bits count owners and pending waits.</summary>
    private int borrowers;

    /// <summary>Gets a value indicating whether the mutex is currently unheld.</summary>
    public bool IsAvailable => Volatile.Read(ref this.borrowers) >= 0 && this.semaphore.CurrentCount > 0;

    /// <summary>Asynchronously acquires the mutex and returns an RAII <see cref="Lease"/>.</summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A scoped <see cref="Lease"/> releasing the mutex on disposal.</returns>
    public async ValueTask<Lease> AcquireAsync(CancellationToken cancellationToken = default)
    {
        this.Reserve();
        try
        {
            await this.semaphore.WaitAsync(cancellationToken);
        }
        catch
        {
            this.DropReservation();
            throw;
        }

        return this.GrantOrRelease();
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
        Lease acquired = default;
        try
        {
            using var deadline = DeadlineScope.Start(cancellationToken, timeout, timeProvider);
            acquired = await this.EnterBeforeDeadlineAsync(deadline);
            return acquired;
        }
        catch
        {
            acquired.Dispose();
            throw;
        }
    }

    private async ValueTask<Lease> EnterBeforeDeadlineAsync(DeadlineScope deadline)
    {
        try
        {
            return await this.AcquireAsync(deadline.Token);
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
        this.Reserve();
        if (this.semaphore.Wait(0))
        {
            lease = this.GrantOrRelease();
            return true;
        }

        this.DropReservation();
        lease = default;
        return false;
    }

    /// <summary>Synchronously acquires the mutex (for cold or synchronous teardown paths only).</summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A scoped <see cref="Lease"/>.</returns>
    public Lease AcquireSynchronously(CancellationToken cancellationToken = default)
    {
        this.Reserve();
        try
        {
            this.semaphore.Wait(cancellationToken);
        }
        catch
        {
            this.DropReservation();
            throw;
        }

        return this.GrantOrRelease();
    }

    /// <summary>
    /// Stop new admissions. A pending waiter must observe closure when the current owner
    /// releases the gate, so the semaphore stays alive through the last return.
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Or(ref this.borrowers, int.MinValue) == 0)
        {
            this.semaphore.Dispose();
        }
    }

    private void Reserve()
    {
        int current;
        do
        {
            current = Volatile.Read(ref this.borrowers);
            ObjectDisposedException.ThrowIf(current < 0, this);
        }
        while (Interlocked.CompareExchange(ref this.borrowers, checked(current + 1), current) != current);
    }

    private void DropReservation()
    {
        if (Interlocked.Decrement(ref this.borrowers) == int.MinValue)
        {
            this.semaphore.Dispose();
        }
    }

    private Lease GrantOrRelease()
    {
        if (Volatile.Read(ref this.borrowers) >= 0)
        {
            return new Lease(this);
        }

        this.Release();
        throw new ObjectDisposedException(nameof(AsyncMutex));
    }

    private void Release()
    {
        this.semaphore.Release();
        this.DropReservation();
    }

    /// <summary>Only the first copy to return the lease can wake another waiter.</summary>
    [MustScopeResource]
    [ResourcePrimitive]
    internal readonly struct Lease : IDisposable
    {
        private readonly AsyncMutex? owner;
        private readonly PooledLeaseToken token;

        internal Lease(AsyncMutex owner)
        {
            this.owner = owner;
            this.token = PooledLeaseToken.Acquire();
        }

        /// <summary>Releases the mutex exactly once.</summary>
        public void Dispose()
        {
            if (this.token.TryRelease())
            {
                this.owner?.Release();
            }
        }
    }
}
