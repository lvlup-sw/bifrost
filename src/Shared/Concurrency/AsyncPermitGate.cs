// =============================================================================
// <copyright file="AsyncPermitGate.cs" company="Levelup Software">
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
/// Bounds concurrent entrants. Each lease keeps the underlying semaphore alive until
/// the last accepted waiter has returned, even when disposal races a release.
/// </summary>
/// <param name="capacity">Maximum number of concurrent owners.</param>
[MustScopeResource]
[ResourcePrimitive]
internal class AsyncPermitGate(int capacity) : IDisposable
{
    private readonly SemaphoreSlim semaphore = new(capacity, capacity);

    /// <summary>The sign bit closes admission. The remaining bits count owners and pending waits.</summary>
    private int borrowers;

    /// <summary>Gets a value indicating whether a permit is available.</summary>
    public bool IsAvailable => Volatile.Read(ref this.borrowers) >= 0 && this.semaphore.CurrentCount > 0;

    /// <summary>Asynchronously acquires a permit and returns an RAII <see cref="Lease"/>.</summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A scoped <see cref="Lease"/> releasing a permit on disposal.</returns>
    public ValueTask<Lease> AcquireAsync(CancellationToken cancellationToken = default) =>
        this.AcquireCoreAsync(null, cancellationToken);

    /// <summary>
    /// Waits for a permit only if the combined budget for holders and waiters admits the caller.
    /// Rejection returns a default lease without entering the semaphore queue.
    /// </summary>
    internal ValueTask<Lease> TryAcquireAsync(int maximumOutstanding, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maximumOutstanding);
        cancellationToken.ThrowIfCancellationRequested();
        return this.AcquireCoreAsync(maximumOutstanding, cancellationToken);
    }

    private async ValueTask<Lease> AcquireCoreAsync(int? maximumOutstanding, CancellationToken cancellationToken)
    {
        if (!this.Reserve(maximumOutstanding))
        {
            return default;
        }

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

    /// <summary>Asynchronously acquires a permit within <paramref name="timeout"/>, throwing <see cref="TimeoutException"/> on expiry.</summary>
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
            using var deadline = DeadlineScope.Start(cancellationToken, timeout, timeProvider, reuseSource: true);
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
        catch (OperationCanceledException ex) when (deadline.IsTimeout(ex))
        {
            throw deadline.Translate(ex, "Timed out waiting to acquire a permit.");
        }
    }

    /// <summary>Synchronously attempts to acquire a permit without waiting.</summary>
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

    /// <summary>Synchronously acquires a permit (for cold or synchronous teardown paths only).</summary>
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

    private bool Reserve(int? maximumOutstanding = null)
    {
        int current;
        do
        {
            current = Volatile.Read(ref this.borrowers);
            ObjectDisposedException.ThrowIf(current < 0, this);
            if (current >= maximumOutstanding)
            {
                return false;
            }
        }
        while (Interlocked.CompareExchange(ref this.borrowers, checked(current + 1), current) != current);
        return true;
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
        throw new ObjectDisposedException(this.GetType().Name);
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
        private readonly AsyncPermitGate? owner;
        private readonly PooledLeaseToken token;

        internal Lease(AsyncPermitGate owner)
        {
            this.owner = owner;
            this.token = PooledLeaseToken.Acquire();
        }

        /// <summary>Gets whether the caller acquired a permit that is still active.</summary>
        internal bool Granted => this.token.IsActive;

        /// <summary>Releases a permit exactly once.</summary>
        public void Dispose()
        {
            if (this.token.TryRelease())
            {
                this.owner?.Release();
            }
        }
    }
}
