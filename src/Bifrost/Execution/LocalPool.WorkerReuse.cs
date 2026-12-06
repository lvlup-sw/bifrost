namespace Strategos.Execution;

internal sealed partial class LocalPool
{
    // Observed/journaled transitions and shared dependency permits use their existing authority.
    private readonly WorkerReuse? workerReuse = limits.UseConcurrentKeyedDequeue && dependencies.Count == 0 &&
        limits.Observation is null && limits.TerminalHistoryCapacity == 0 ? new() : null;

    private sealed class WorkerReuse
    {
        internal DequeueLane? Lane;
        internal int Readers;
        internal int Depth;
        internal int InitialGrants;
        internal int Remaining;
        internal bool Blocked;
        internal TenantQueue? Tenant;
        internal KeyQueue? Key;
    }

    // All access to ordinary pool state goes through this scope. A caller that acquires
    // the pool gate closes the current grant window before observing any pending counts.
    private PoolScope EnterPool()
    {
        this.gate.Enter();
        if (this.workerReuse is { } reuse && reuse.Depth++ == 0 && Interlocked.Exchange(ref reuse.Lane, null) is not null)
        {
            SpinWait spinner = default;
            while (Volatile.Read(ref reuse.Readers) != 0) spinner.SpinOnce();

            int claims = reuse.InitialGrants - reuse.Remaining;
            var tenant = reuse.Tenant!;
            var key = reuse.Key!;
            key.Concurrent!.CommitReusedClaims(claims);
            key.Concurrent.SoleLane!.Count -= claims;
            tenant.Pending -= claims;
            this.pending -= claims;
            if (reuse.Blocked)
            {
                // These decrements have already been published to the live telemetry counters.
                tenant.Blocked -= claims;
                this.blocked -= claims;
            }

            this.UpdateTurn(tenant, key);
            reuse.Tenant = null;
            reuse.Key = null;
        }

        return new(this);
    }

    private readonly ref struct PoolScope(LocalPool pool)
    {
        public void Dispose()
        {
            try
            {
                if (pool.workerReuse is { } reuse && --reuse.Depth == 0)
                {
                    pool.PublishWorkerGrants(reuse);
                }
            }
            finally
            {
                pool.gate.Exit();
            }
        }
    }

    private void PublishWorkerGrants(WorkerReuse reuse)
    {
        if (this.stopped || this.active == 0 || this.active > this.concurrencyTarget ||
            this.pending == 0 || this.waitingProducers != 0 || this.tenants.Count != 1) return;

        var tenant = this.tenants.Values.First();
        if (tenant.Keys.Count != 1) return;
        var key = tenant.Keys.Values.First();
        if (key.Concurrent?.SoleLane is not { } lane || lane.Available == 0) return;

        reuse.Tenant = tenant;
        reuse.Key = key;
        reuse.InitialGrants = reuse.Remaining = lane.Available;
        reuse.Blocked = tenant.Active >= perTenantConcurrency || key.Active >= (limits.FairnessKey?.Concurrency ?? perTenantConcurrency);
        Volatile.Write(ref reuse.Lane, lane);
    }

    private QueuedAttempt? TryReuseSlot(DequeueLane lane)
    {
        var reuse = this.workerReuse!;
        if (Volatile.Read(ref reuse.Lane) != lane) return null;
        Interlocked.Increment(ref reuse.Readers);
        try
        {
            // A writer may have closed or replaced the window after our initial read.
            if (Volatile.Read(ref reuse.Lane) != lane) return null;
            int available = Volatile.Read(ref reuse.Remaining);
            while (available > 0)
            {
                int observed = Interlocked.CompareExchange(ref reuse.Remaining, available - 1, available);
                if (observed == available)
                {
                    // TryRemove is the ticket's pending-to-running ownership transfer.
                    // Tombstones do not consume the grant. Existing first-turn reservations
                    // were subtracted when publishing the budget.
                    while (lane.Queue.TryDequeue(out var id, out _))
                    {
                        if (!lane.Live.TryRemove(id, out var attempt)) continue;
                        attempt.LeaveQueue();
                        ExecutionTelemetry.ChangePending(-1);
                        if (reuse.Blocked) ExecutionTelemetry.ChangeBlocked(-1);
                        return attempt;
                    }

                    Interlocked.Increment(ref reuse.Remaining);
                    return null;
                }

                available = observed;
            }

            return null;
        }
        finally
        {
            Interlocked.Decrement(ref reuse.Readers);
        }
    }
}
