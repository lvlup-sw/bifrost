using System.Numerics;
using System.Runtime.InteropServices;

namespace Strategos.Execution;

internal sealed partial class LocalPool
{
    // Observed/journaled transitions and shared dependency permits use their existing authority.
    private readonly WorkerReuse? workerReuse = topology is not null && dependencies.Count == 0 &&
        limits.Observation is null && limits.TerminalHistoryCapacity == 0 ? new() : null;

    private const int MaximumWorkerCredits = 16;

    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct PaddedWorkerState
    {
        [FieldOffset(0)]
        internal int InClaim;

        [FieldOffset(4)]
        internal int Credits;
    }

    // A claimer decrements Budget before popping and counts the pop in Claims. A writer commits Claims,
    // never Budget, so an over-decrement or a failed pop cannot skew the pending counts.
    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct PaddedKeyGrant
    {
        [FieldOffset(0)]
        internal int Budget;

        [FieldOffset(4)]
        internal int Claims;
    }

    // Only this worker spends State.Credits and updates ActiveTenant/ActiveKey while InClaim is set.
    // A writer reclaims unspent credits and reconciles active ownership after closing Window and waiting
    // for InClaim to clear. Handler execution never pins the grant window.
    private sealed class WorkerGrant(TenantQueue tenant, KeyQueue key)
    {
        internal PaddedWorkerState State;
        internal TenantQueue WindowStartTenant = tenant;
        internal KeyQueue WindowStartKey = key;
        internal TenantQueue ActiveTenant = tenant;
        internal KeyQueue ActiveKey = key;
    }

    private sealed class WorkerWindow
    {
        internal required TenantQueue Tenant { get; init; }

        internal KeyQueue? Key { get; init; }

        internal DequeueLane? SoleLane { get; init; }

        internal KeyQueue[]? Keys { get; init; }

        internal DequeueLane[]? Lanes { get; init; }

        internal PaddedKeyGrant[]? Grants { get; init; }

        internal int KeyMask { get; init; }

        internal int InitialGrants { get; init; }

        internal int Remaining;

        internal long NextTurn;

        internal bool Blocked { get; init; }
    }

    private sealed class WorkerReuse
    {
        internal WorkerWindow? Window;
        internal List<WorkerGrant> Workers { get; } = [];
        internal int Depth;
    }

    // All access to ordinary pool state goes through this scope. A caller that acquires
    // the pool gate closes the current grant window before observing any pending counts.
    private PoolScope EnterPool()
    {
        this.gate.Enter();
        if (this.workerReuse is { } reuse && reuse.Depth++ == 0 &&
            Interlocked.Exchange(ref reuse.Window, null) is { } window)
        {
            int unused = 0;
            foreach (var worker in reuse.Workers)
            {
                SpinWait spinner = default;
                while (Volatile.Read(ref worker.State.InClaim) != 0) spinner.SpinOnce();
                unused += worker.State.Credits;
                worker.State.Credits = 0;
            }

            var tenant = window.Tenant;
            foreach (var worker in reuse.Workers)
            {
                if (worker.WindowStartKey != worker.ActiveKey)
                {
                    var previousKey = worker.WindowStartKey;
                    --previousKey.Active;
                    ++worker.ActiveKey.Active;
                    worker.WindowStartKey = worker.ActiveKey;
                    if (previousKey.Active == 0 && previousKey.Count == 0)
                    {
                        this.UpdateTurn(tenant, previousKey);
                    }
                }
            }

            if (window.SoleLane is { } soleLane)
            {
                int claims = window.InitialGrants - Volatile.Read(ref window.Remaining) - unused;
                var key = window.Key!;
                key.Concurrent!.CommitReusedClaims(claims);
                soleLane.Count -= claims;
                tenant.Pending -= claims;
                this.pending -= claims;
                if (window.Blocked)
                {
                    tenant.Blocked -= claims;
                    this.blocked -= claims;
                }

                this.UpdateTurn(tenant, key);
            }
            else
            {
                var keys = window.Keys!;
                var lanes = window.Lanes!;
                var grants = window.Grants!;
                int keyCount = keys.Length;
                int totalClaims = 0;
                for (int i = 0; i < keyCount; i++)
                {
                    int keyClaims = grants[i].Claims;
                    if (keyClaims == 0) continue;
                    keys[i].Concurrent!.CommitReusedClaims(keyClaims);
                    lanes[i].Count -= keyClaims;
                    totalClaims += keyClaims;
                }

                tenant.Pending -= totalClaims;
                this.pending -= totalClaims;
                if (window.Blocked)
                {
                    tenant.Blocked -= totalClaims;
                    this.blocked -= totalClaims;
                }

                // Rebuild the rotation from the key the next ticket would have started on.
                int next = (int)((ulong)Volatile.Read(ref window.NextTurn) % (uint)keyCount);
                tenant.ReadyKeys.Clear();
                for (int step = 0; step < keyCount; step++)
                {
                    var key = keys[(next + step) % keyCount];
                    this.UpdateTurn(tenant, key);
                }
            }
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

        TenantQueue? singleTenant = null;
        foreach (var entry in this.tenants.Values) singleTenant = entry;
        var tenant = singleTenant!;

        if (tenant.Keys.Count == 1)
        {
            KeyQueue? singleKey = null;
            foreach (var entry in tenant.Keys.Values) singleKey = entry;
            var key = singleKey!;
            if (key.Concurrent?.SoleLane is not { Available: > 0 } lane) return;
            foreach (var worker in reuse.Workers)
            {
                worker.WindowStartTenant = worker.ActiveTenant;
                worker.WindowStartKey = worker.ActiveKey;
            }

            int grants = lane.Available;
            int keyLimit = limits.FairnessKey?.Concurrency ?? perTenantConcurrency;
            var window = new WorkerWindow
            {
                Tenant = tenant,
                Key = key,
                SoleLane = lane,
                InitialGrants = grants,
                Remaining = grants,
                Blocked = tenant.Active >= perTenantConcurrency || key.Active >= keyLimit,
            };
            Volatile.Write(ref reuse.Window, window);
            return;
        }

        int multiKeyLimit = limits.FairnessKey?.Concurrency ?? perTenantConcurrency;
        if (this.active > multiKeyLimit || (tenant.Active < perTenantConcurrency && this.active >= multiKeyLimit)) return;

        // The sole tenant owns every active slot and active <= multiKeyLimit, so a reused slot that moves to
        // any key keeps that key within its cap. A key held out of the rotation only by that cap may join
        // the window after the ready keys, where releasing its slot would have placed it. Any other key
        // with pending work outside the rotation keeps the window closed.
        List<KeyQueue>? capped = null;
        foreach (var candidate in tenant.Keys.Values)
        {
            if (candidate.Turn.List is not null || candidate.Count == 0) continue;
            if (candidate.Active < multiKeyLimit || candidate.Concurrent?.SoleLane is not { Available: > 0 }) return;
            (capped ??= []).Add(candidate);
        }

        int readyCount = tenant.ReadyKeys.Count + (capped?.Count ?? 0);
        if (readyCount == 0) return;

        if (readyCount == 1)
        {
            var onlyKey = tenant.ReadyKeys.First?.Value ?? capped![0];
            if (onlyKey.Concurrent?.SoleLane is not { Available: > 0 } onlyLane) return;
            foreach (var worker in reuse.Workers)
            {
                worker.WindowStartTenant = worker.ActiveTenant;
                worker.WindowStartKey = worker.ActiveKey;
            }

            int grants = onlyLane.Available;
            var singleReadyWindow = new WorkerWindow
            {
                Tenant = tenant,
                Key = onlyKey,
                SoleLane = onlyLane,
                InitialGrants = grants,
                Remaining = grants,
                Blocked = tenant.Active >= perTenantConcurrency,
            };
            Volatile.Write(ref reuse.Window, singleReadyWindow);
            return;
        }

        for (var node = tenant.ReadyKeys.First; node is not null; node = node.Next)
        {
            if (node.Value.Concurrent?.SoleLane is not { Available: > 0 }) return;
        }

        var keys = new KeyQueue[readyCount];
        var lanes = new DequeueLane[readyCount];
        var keyGrants = new PaddedKeyGrant[readyCount];
        int index = 0;
        for (var node = tenant.ReadyKeys.First; node is not null; node = node.Next)
        {
            AddWindowKey(node.Value);
        }

        if (capped is not null)
        {
            foreach (var cappedKey in capped) AddWindowKey(cappedKey);
        }

        foreach (var worker in reuse.Workers)
        {
            worker.WindowStartTenant = worker.ActiveTenant;
            worker.WindowStartKey = worker.ActiveKey;
        }

        var multiWindow = new WorkerWindow
        {
            Tenant = tenant,
            Keys = keys,
            Lanes = lanes,
            Grants = keyGrants,
            KeyMask = BitOperations.IsPow2(readyCount) ? readyCount - 1 : -1,
            Blocked = tenant.Active >= perTenantConcurrency,
        };
        Volatile.Write(ref reuse.Window, multiWindow);

        void AddWindowKey(KeyQueue windowKey)
        {
            var lane = windowKey.Concurrent!.SoleLane!;
            keys[index] = windowKey;
            lanes[index] = lane;
            keyGrants[index].Budget = lane.Available;
            ++index;
        }
    }

    // Wait for a writer that has temporarily closed a valid window, preserving the grant it publishes.
    private QueuedAttempt? RevalidateWorkerSlot(WorkerGrant worker)
    {
        bool published;
        using (this.gate.EnterScope())
        {
            published = Volatile.Read(ref this.workerReuse!.Window) is not null;
        }

        return published ? this.TryReuseSlot(worker) : null;
    }

    // The worker's full fence pairs with the writer's exchange of Window. Either the worker sees the
    // closure or the writer waits for its flag.
    private QueuedAttempt? TryReuseSlot(WorkerGrant worker)
    {
        var reuse = this.workerReuse!;
        var window = Volatile.Read(ref reuse.Window);
        if (window is null) return null;
        QueuedAttempt? attempt;
        Interlocked.Exchange(ref worker.State.InClaim, 1);
        try
        {
            if (Volatile.Read(ref reuse.Window) != window) return null;
            if (window.SoleLane is { } soleLane)
            {
                if (worker.State.Credits == 0 && !Refill(window, worker)) return null;

                attempt = PopLive(soleLane);
                if (attempt is null) return null;
                --worker.State.Credits;
                worker.ActiveTenant = window.Tenant;
                worker.ActiveKey = window.Key!;
            }
            else
            {
                // The ticket picks the rotation's starting key. A spent key passes the turn to the next,
                // so keys with uneven depths drain completely without the gate.
                var lanes = window.Lanes!;
                var grants = window.Grants!;
                int count = lanes.Length;
                long ticket = Interlocked.Increment(ref window.NextTurn) - 1;
                int index = window.KeyMask >= 0 ? (int)ticket & window.KeyMask : (int)((ulong)ticket % (uint)count);
                attempt = null;
                for (int step = 0; step < count; step++, index = index + 1 == count ? 0 : index + 1)
                {
                    ref var grant = ref grants[index];
                    if (Volatile.Read(ref grant.Budget) <= 0 || Interlocked.Decrement(ref grant.Budget) < 0) continue;
                    attempt = PopLive(lanes[index]);
                    if (attempt is null) return null;
                    Interlocked.Increment(ref grant.Claims);
                    break;
                }

                if (attempt is null) return null;
                worker.ActiveTenant = window.Tenant;
                worker.ActiveKey = window.Keys![index];
            }

            ExecutionTelemetry.ClaimPending(window.Blocked);
        }
        finally
        {
            Volatile.Write(ref worker.State.InClaim, 0);
        }

        attempt.LeaveQueue();
        return attempt;
    }

    private static bool Refill(WorkerWindow window, WorkerGrant worker)
    {
        int available = Volatile.Read(ref window.Remaining);
        while (available > 0)
        {
            int take = Math.Clamp(available >> 4, 1, MaximumWorkerCredits);
            if (take > available) take = available;
            int observed = Interlocked.CompareExchange(ref window.Remaining, available - take, available);
            if (observed == available)
            {
                worker.State.Credits = take;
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
