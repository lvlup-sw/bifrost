namespace Strategos.Execution;

internal sealed partial class LocalPool
{
    // Observed/journaled transitions and shared dependency permits use their existing authority.
    private readonly WorkerReuse? workerReuse = limits.UseConcurrentKeyedDequeue && dependencies.Count == 0 &&
        limits.Observation is null && limits.TerminalHistoryCapacity == 0 ? new() : null;

    private const int MaximumWorkerCredits = 8;

    // Only this worker spends Credits. A writer reclaims them after closing Lane and
    // waiting for InClaim to clear. Handler execution never pins the grant window.
    private sealed class WorkerGrant
    {
        internal int InClaim;
        internal int Credits;
    }

    private sealed class WorkerReuse
    {
        internal DequeueLane? Lane;
        internal List<WorkerGrant> Workers { get; } = [];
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
        if (this.workerReuse is { } reuse && reuse.Depth++ == 0 && reuse.Lane is not null)
        {
            Interlocked.Exchange(ref reuse.Lane, null);
            int unused = 0;
            foreach (var worker in reuse.Workers)
            {
                SpinWait spinner = default;
                while (Volatile.Read(ref worker.InClaim) != 0) spinner.SpinOnce();
                unused += worker.Credits;
                worker.Credits = 0;
            }

            // Remaining can still change while another worker is finishing its refill.
            int claims = reuse.InitialGrants - reuse.Remaining - unused;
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
        if (this.EligibleWorkerLane(out var tenant, out var key) is not { } lane) return;

        reuse.Tenant = tenant;
        reuse.Key = key;
        reuse.InitialGrants = reuse.Remaining = lane.Available;
        reuse.Blocked = tenant.Active >= perTenantConcurrency || key.Active >= (limits.FairnessKey?.Concurrency ?? perTenantConcurrency);
        Volatile.Write(ref reuse.Lane, lane);
    }

    private DequeueLane? EligibleWorkerLane(out TenantQueue tenant, out KeyQueue key)
    {
        tenant = null!;
        key = null!;
        if (this.stopped || this.active == 0 || this.active > this.concurrencyTarget ||
            this.pending == 0 || this.waitingProducers != 0 || this.tenants.Count != 1) return null;

        tenant = this.tenants.Values.First();
        if (tenant.Keys.Count != 1) return null;
        key = tenant.Keys.Values.First();
        return key.Concurrent?.SoleLane is { Available: > 0 } lane ? lane : null;
    }

    // A miss can mean another worker was committing its first turn. Recheck under
    // the gate rather than retiring a legal slot and triggering more reservations.
    private QueuedAttempt? RevalidateWorkerSlot(DequeueLane lane, WorkerGrant worker)
    {
        // A first-turn commit or another writer can briefly close a valid lane. Wait
        // for the writer to finish without closing its newly published grant.
        bool published;
        using (this.gate.EnterScope())
        {
            published = Volatile.Read(ref this.workerReuse!.Lane) == lane;
        }

        if (published && this.TryReuseSlot(lane, worker) is { } claimed) return claimed;

        using var scope = this.EnterPool();
        if (this.EligibleWorkerLane(out var tenant, out var key) != lane) return null;

        var attempt = PopLive(lane);
        if (attempt is null) return null;
        key.Concurrent!.CommitReusedClaims(1);
        --lane.Count;
        this.CommitStart(tenant, key, attempt);
        return attempt;
    }

    private QueuedAttempt? TryReuseSlot(DequeueLane lane, WorkerGrant worker)
    {
        var reuse = this.workerReuse!;
        if (Volatile.Read(ref reuse.Lane) != lane) return null;
        // Full fence pairs with the writer's exchange of Lane. This worker either
        // observes closure or the writer observes its flag and waits.
        QueuedAttempt? attempt;
        Interlocked.Exchange(ref worker.InClaim, 1);
        try
        {
            if (Volatile.Read(ref reuse.Lane) != lane) return null;
            if (worker.Credits == 0 && !Refill(reuse, worker)) return null;

            attempt = PopLive(lane);
            if (attempt is null) return null;
            --worker.Credits;
            ExecutionTelemetry.ChangePending(-1);
            if (reuse.Blocked) ExecutionTelemetry.ChangeBlocked(-1);
        }
        finally
        {
            Volatile.Write(ref worker.InClaim, 0);
        }

        // Claim and capacity accounting are complete. Any queued cancellation callback
        // must win the same live-ticket removal before it can settle a pending attempt.
        attempt.LeaveQueue();
        return attempt;
    }

    private static bool Refill(WorkerReuse reuse, WorkerGrant worker)
    {
        int available = Volatile.Read(ref reuse.Remaining);
        while (available > 0)
        {
            int take = Math.Min(MaximumWorkerCredits, available);
            int observed = Interlocked.CompareExchange(ref reuse.Remaining, available - take, available);
            if (observed == available)
            {
                worker.Credits = take;
                return true;
            }

            available = observed;
        }

        return false;
    }

    private static QueuedAttempt? PopLive(DequeueLane lane)
    {
        while (lane.Queue.TryDequeue(out int slot, out var rank))
        {
            if (lane.Take(slot, rank) is { } attempt) return attempt;
        }

        return null;
    }
}
