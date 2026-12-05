namespace Strategos.Execution;

/// <summary>One dispatcher owns a permit budget shared by its participating pools.</summary>
internal sealed class LocalDependency(int capacity)
{
    private readonly List<LocalPool> pools = [];
    private int active;

    internal bool IsAvailable => this.active < capacity;

    internal void Register(LocalPool pool) => this.pools.Add(pool);

    // All participating pools use the same gate for eligibility, selection and occupancy.
    internal void Acquire()
    {
        if (++this.active == capacity)
        {
            foreach (var pool in this.pools) pool.RefreshDependencyEligibility();
        }
    }

    internal void Release(LocalPool releasingPool)
    {
        if (this.active-- != capacity) return;

        foreach (var pool in this.pools) pool.RefreshDependencyEligibility();

        // Resume the next pool first so a busy pool cannot repeatedly reclaim the only permit.
        int start = this.pools.IndexOf(releasingPool);
        for (int offset = 1; offset <= this.pools.Count && this.IsAvailable; ++offset)
        {
            this.pools[(start + offset) % this.pools.Count].SelectWork();
        }
    }
}
