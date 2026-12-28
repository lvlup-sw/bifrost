namespace Bifrost.Execution;

/// <summary>One dispatcher owns a permit budget shared by its participating pools.</summary>
internal sealed class LocalDependency(int capacity, Lock gate, TimeProvider clock, LocalOperationQuota? quota) : IDisposable
{
    private readonly List<LocalPool> pools = [];
    private int reserved;
    private int active;
    private decimal credit = quota?.Burst ?? 0;
    private long last = clock.GetTimestamp();
    private bool preferOperation;
    private bool choosingLaunch;
    private ITimer? refill;

    // All participating pools use the same gate for eligibility, selection and occupancy.
    internal bool IsAvailable => this.active < capacity && (quota is null || this.HasCredit(quota));

    internal bool CanResume => !this.choosingLaunch && (this.preferOperation || this.refill is null) && this.IsAvailable;

    internal void Register(LocalPool pool) => this.pools.Add(pool);

    internal void Acquire() => this.Charge(inline: false);

    private void Charge(bool inline)
    {
        ++this.active;
        this.preferOperation = !inline;
        if (quota is not null) --this.credit;
        this.RefreshIfLimited();
    }

    private void RefreshIfLimited()
    {
        if (!(this.active == capacity || (quota is not null && this.credit - this.reserved < 1)))
        {
            return;
        }

        foreach (var pool in this.pools) pool.RefreshDependencyEligibility();
    }

    // Withhold a place and a credit on wake. Debit only when re-entry reaches the
    // original step and verifies that a concurrent attempt has not already memoized it.
    internal bool TryReserveOperation()
    {
        if (!this.IsAvailable) return false;
        ++this.active;
        ++this.reserved;
        this.preferOperation = false;
        this.RefreshIfLimited();
        return true;
    }

    internal void ReturnReservation()
    {
        lock (gate)
        {
            --this.reserved;
            --this.active;
            this.Wake(null);
        }
    }

    internal bool TryStartOperation(bool reservedStart)
    {
        lock (gate)
        {
            if (reservedStart)
            {
                --this.reserved;
                --this.active;
            }

            if (!this.IsAvailable) return false;
            this.Charge(inline: true);
            return true;
        }
    }

    internal void ReleaseOperation()
    {
        lock (gate) this.Release(null);
    }

    internal void Release(LocalPool? releasingPool)
    {
        if (this.active-- == capacity || quota is not null) this.Wake(releasingPool);
    }

    public void Dispose() => this.StopTimer();

    private void StopTimer()
    {
        lock (gate)
        {
            this.refill?.Dispose();
            this.refill = null;
        }
    }

    // Re-evaluate against the monotonic clock on wake, even for rates slower than a timer permits.
    private bool HasCredit(LocalOperationQuota policy)
    {
        var now = clock.GetTimestamp();
        var elapsed = clock.GetElapsedTime(this.last, now);
        if (elapsed > TimeSpan.Zero)
        {
            this.last = now;
            this.credit = Math.Min(policy.Burst, this.credit + elapsed.Ticks * policy.StartsPerSecond / TimeSpan.TicksPerSecond);
        }

        if (this.credit - this.reserved >= 1) return true;
        if (this.reserved == policy.Burst || this.refill is not null) return false;

        var milliseconds = Math.Clamp(decimal.Ceiling((1 + this.reserved - this.credit) * 1000 / policy.StartsPerSecond), 1, int.MaxValue);
        this.refill = clock.CreateTimer(OnRefillTimer, this, TimeSpan.FromMilliseconds((int)milliseconds), Timeout.InfiniteTimeSpan);
        return false;
    }

    private static void OnRefillTimer(object? state)
    {
        if (state is LocalDependency dependency)
        {
            dependency.OnRefill();
        }
    }

    private void OnRefill()
    {
        lock (gate)
        {
            if (this.refill is null) return;
            this.StopTimer();
            this.Wake(null);
        }
    }

    // Alternate preference between waiting inline calls and launch consumers.
    private void Wake(LocalPool? releasingPool)
    {
        if (this.preferOperation)
            foreach (var pool in this.pools) pool.ResumeOperations(this);
        this.SelectAvailableWork(releasingPool);
        if (!(quota is not null && this.IsAvailable))
        {
            return;
        }

        foreach (var pool in this.pools) pool.ResumeOperations(this);
    }

    private void SelectAvailableWork(LocalPool? releasingPool)
    {
        using var launchScope = new ChoosingLaunchScope(this, quota is not null && !this.preferOperation);
        foreach (var pool in this.pools) pool.RefreshDependencyEligibility();
        int start = releasingPool is null ? -1 : this.pools.IndexOf(releasingPool);
        for (int offset = 1; offset <= this.pools.Count && this.IsAvailable; ++offset)
            this.pools[(start + offset) % this.pools.Count].SelectWork();
    }

    [Bifrost.Conventions.MustScopeResource]
    [Bifrost.Conventions.ResourcePrimitive]
    private readonly struct ChoosingLaunchScope : IDisposable
    {
        private readonly LocalDependency owner;

        public ChoosingLaunchScope(LocalDependency owner, bool active)
        {
            this.owner = owner;
            owner.choosingLaunch = active;
        }

        public void Dispose() => this.owner.choosingLaunch = false;
    }
}
