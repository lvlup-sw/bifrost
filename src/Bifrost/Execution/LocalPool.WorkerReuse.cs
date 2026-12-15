using System.Numerics;
using System.Runtime.InteropServices;

namespace Bifrost.Execution;

internal sealed partial class LocalPool
{
    // Observed/journaled transitions and shared dependency permits use their existing authority.
    private readonly WorkerReuse? workerReuse = topology is not null && dependencies.Count == 0 && limits.OperationQuotas is not { Count: > 0 } &&
        limits.Observation is null && limits.TerminalHistoryCapacity == 0 &&
        (limits.FairnessKey is not null || limits.Autoscaling is not null || topology.StripeCount == 1) ? new() : null;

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

    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct PaddedTenantSlice
    {
        [FieldOffset(0)]
        internal long NextKeyTurn;

        [FieldOffset(8)]
        internal int Remaining;

        [FieldOffset(12)]
        internal int KeyStart;

        [FieldOffset(16)]
        internal int KeyCount;

        [FieldOffset(20)]
        internal int KeyMask;

        [FieldOffset(24)]
        internal int Blocked;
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
        internal TenantQueue? Tenant { get; init; }

        internal KeyQueue? Key { get; init; }

        internal DequeueLane? SoleLane { get; init; }

        internal TenantQueue[]? Tenants { get; init; }

        internal PaddedTenantSlice[]? TenantSlices { get; init; }

        internal int TenantCount { get; init; }

        internal int TenantMask { get; init; }

        internal KeyQueue[]? Keys { get; init; }

        internal DequeueLane[]? Lanes { get; init; }

        internal PaddedKeyGrant[]? Grants { get; init; }

        internal int KeyCount { get; init; }

        internal int KeyMask { get; init; }

        internal int InitialGrants { get; init; }

        internal int Remaining;

        internal long NextTurn;

        internal bool Blocked { get; init; }
    }

    private sealed class WorkerReuse
    {
        internal WorkerWindow? Window;
        internal uint Epoch;
        internal List<WorkerGrant> Workers { get; } = [];
        internal int Depth;
        internal TenantQueue[]? TenantsBuffer;
        internal PaddedTenantSlice[]? TenantSlicesBuffer;
        internal KeyQueue[]? KeysBuffer;
        internal DequeueLane[]? LanesBuffer;
        internal PaddedKeyGrant[]? GrantsBuffer;
        internal List<KeyQueue>? CappedKeys;
        internal List<TenantQueue>? CappedTenants;

        internal void EnsureKeyCapacity(int required)
        {
            if (this.KeysBuffer is not null && this.KeysBuffer.Length >= required) return;
            int size = Math.Max(8, (int)BitOperations.RoundUpToPowerOf2((uint)required));
            Array.Resize(ref this.KeysBuffer, size);
            Array.Resize(ref this.LanesBuffer, size);
            Array.Resize(ref this.GrantsBuffer, size);
        }

        internal void EnsureTenantCapacity(int required)
        {
            if (this.TenantsBuffer is not null && this.TenantsBuffer.Length >= required) return;
            int size = Math.Max(4, (int)BitOperations.RoundUpToPowerOf2((uint)required));
            Array.Resize(ref this.TenantsBuffer, size);
            Array.Resize(ref this.TenantSlicesBuffer, size);
        }
    }

    // All access to ordinary pool state goes through this scope. A caller that acquires
    // the pool gate closes the current grant window before observing any pending counts.
    // Rotate back to the tenant and key where the next ticket would have started.
    private PoolScope EnterPool()
    {
        this.gate.Enter();
        this.GetFast()?.EnterGate();
        if (this.workerReuse is { } reuse && reuse.Depth++ == 0)
        {
            Volatile.Write(ref reuse.Epoch, reuse.Epoch + 1);
            if (Interlocked.Exchange(ref reuse.Window, null) is { } window)
            {
                int unused = 0;
                foreach (var worker in reuse.Workers)
                {
                    SpinWait spinner = default;
                    while (Volatile.Read(ref worker.State.InClaim) != 0) spinner.SpinOnce();
                    unused += worker.State.Credits;
                    worker.State.Credits = 0;
                }

                foreach (var worker in reuse.Workers)
                {
                    if (worker.WindowStartTenant != worker.ActiveTenant || worker.WindowStartKey != worker.ActiveKey)
                    {
                        var previousTenant = worker.WindowStartTenant;
                        var previousKey = worker.WindowStartKey;
                        --previousTenant.Active;
                        --previousKey.Active;
                        ++worker.ActiveTenant.Active;
                        ++worker.ActiveKey.Active;
                        worker.WindowStartTenant = worker.ActiveTenant;
                        worker.WindowStartKey = worker.ActiveKey;
                        if (previousKey.Active == 0 && previousKey.Count == 0)
                        {
                            this.UpdateTurn(previousTenant, previousKey);
                        }
                    }
                }

                if (window.SoleLane is { } soleLane)
                {
                    var tenant = window.Tenant!;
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
                else if (window.Tenants is { } tenants)
                {
                    var slices = window.TenantSlices!;
                    var keys = window.Keys!;
                    var lanes = window.Lanes!;
                    var grants = window.Grants!;
                    int tenantCount = window.TenantCount;
                    int totalKeys = window.KeyCount;
                    for (int t = 0; t < tenantCount; t++)
                    {
                        var tenant = tenants[t];
                        ref var slice = ref slices[t];
                        int totalClaims = 0;
                        for (int k = 0; k < slice.KeyCount; k++)
                        {
                            int idx = slice.KeyStart + k;
                            int keyClaims = grants[idx].Claims;
                            if (keyClaims == 0) continue;
                            keys[idx].Concurrent!.CommitReusedClaims(keyClaims);
                            lanes[idx].Count -= keyClaims;
                            totalClaims += keyClaims;
                        }

                        tenant.Pending -= totalClaims;
                        this.pending -= totalClaims;
                        if (slice.Blocked != 0)
                        {
                            tenant.Blocked -= totalClaims;
                            this.blocked -= totalClaims;
                        }
                    }

                    int nextTenant = (int)((ulong)Volatile.Read(ref window.NextTurn) % (uint)tenantCount);
                    this.turns.Clear();
                    for (int tStep = 0; tStep < tenantCount; tStep++)
                    {
                        int t = (nextTenant + tStep) % tenantCount;
                        var tenant = tenants[t];
                        ref var slice = ref slices[t];
                        int kCount = slice.KeyCount;
                        int nextKey = kCount == 1 ? 0 : (int)((ulong)Volatile.Read(ref slice.NextKeyTurn) % (uint)kCount);
                        tenant.ReadyKeys.Clear();
                        for (int kStep = 0; kStep < kCount; kStep++)
                        {
                            var key = keys[slice.KeyStart + ((nextKey + kStep) % kCount)];
                            this.UpdateTurn(tenant, key);
                        }
                    }

                    Array.Clear(tenants, 0, tenantCount);
                    Array.Clear(keys, 0, totalKeys);
                    Array.Clear(lanes, 0, totalKeys);
                }
                else
                {
                    var tenant = window.Tenant!;
                    var keys = window.Keys!;
                    var lanes = window.Lanes!;
                    var grants = window.Grants!;
                    int keyCount = window.KeyCount;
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

                    int next = (int)((ulong)Volatile.Read(ref window.NextTurn) % (uint)keyCount);
                    tenant.ReadyKeys.Clear();
                    for (int step = 0; step < keyCount; step++)
                    {
                        var key = keys[(next + step) % keyCount];
                        this.UpdateTurn(tenant, key);
                    }

                    Array.Clear(keys, 0, keyCount);
                    Array.Clear(lanes, 0, keyCount);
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
                    Volatile.Write(ref reuse.Epoch, reuse.Epoch + 1);
                }

                pool.GetFast()?.ExitGate(!pool.stopped && !pool.aborting && pool.waitingProducers == 0);
            }
            finally
            {
                pool.gate.Exit();
            }
        }
    }

    // In a multi-key or multi-tenant window, active workers fit under each participating scope's cap.
    // A scope blocked only by that cap joins after the ready ring, where releasing its slot would place it.
    // Any pending key outside concurrent sole-lane eligibility keeps the window closed.
    private void PublishWorkerGrants(WorkerReuse reuse)
    {
        if (this.stopped || this.active == 0 || this.active > this.concurrencyTarget ||
            this.pending == 0 || this.waitingProducers != 0) return;

        if (this.tenants.Count == 1)
        {
            TenantQueue? singleTenant = null;
            foreach (var entry in this.tenants.Values) singleTenant = entry;
            this.PublishSingleTenantGrants(reuse, singleTenant!);
            return;
        }

        this.PublishMultiTenantGrants(reuse);
    }

    private void PublishSingleTenantGrants(WorkerReuse reuse, TenantQueue tenant)
    {
        int keyLimit = limits.FairnessKey?.Concurrency ?? perTenantConcurrency;
        if (tenant.Keys.Count == 1)
        {
            KeyQueue? singleKey = null;
            foreach (var entry in tenant.Keys.Values) singleKey = entry;
            var key = singleKey!;
            if (key.Concurrent?.SoleLane is not { Available: > 0 } lane) return;
            SnapshotWorkerStarts(reuse);
            int grants = lane.Available;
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

        if (this.active > keyLimit || (tenant.Active < perTenantConcurrency && this.active >= keyLimit)) return;
        if (tenant.ReadyKeys.First is { } firstReady && firstReady.Value.Concurrent?.SoleLane is not { Available: > 0 }) return;

        List<KeyQueue>? capped = null;
        if (tenant.ReadyKeys.Count < tenant.Keys.Count)
        {
            capped = reuse.CappedKeys;
            capped?.Clear();
            foreach (var candidate in tenant.Keys.Values)
            {
                if (candidate.Turn.List is not null || candidate.Count == 0) continue;
                if (candidate.Active < keyLimit || candidate.Concurrent?.SoleLane is not { Available: > 0 }) return;
                (capped ??= reuse.CappedKeys = []).Add(candidate);
            }
        }

        int readyCount = tenant.ReadyKeys.Count + (capped?.Count ?? 0);
        if (readyCount == 0) return;

        if (readyCount == 1)
        {
            var onlyKey = tenant.ReadyKeys.First?.Value ?? capped![0];
            if (onlyKey.Concurrent?.SoleLane is not { Available: > 0 } onlyLane) return;
            SnapshotWorkerStarts(reuse);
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

        reuse.EnsureKeyCapacity(readyCount);
        var keys = reuse.KeysBuffer!;
        var lanes = reuse.LanesBuffer!;
        var keyGrants = reuse.GrantsBuffer!;
        int index = 0;
        for (var node = tenant.ReadyKeys.First; node is not null; node = node.Next)
        {
            AddWindowKey(node.Value);
        }

        if (capped is { Count: > 0 })
        {
            foreach (var cappedKey in capped) AddWindowKey(cappedKey);
        }

        SnapshotWorkerStarts(reuse);
        var multiWindow = new WorkerWindow
        {
            Tenant = tenant,
            Keys = keys,
            Lanes = lanes,
            Grants = keyGrants,
            KeyCount = readyCount,
            KeyMask = BitOperations.IsPow2(readyCount) ? readyCount - 1 : -1,
            Blocked = tenant.Active >= perTenantConcurrency,
        };
        Volatile.Write(ref reuse.Window, multiWindow);

        void AddWindowKey(KeyQueue windowKey)
        {
            var lane = windowKey.Concurrent!.SoleLane!;
            keys[index] = windowKey;
            lanes[index] = lane;
            keyGrants[index] = new() { Budget = lane.Available };
            ++index;
        }
    }

    private void PublishMultiTenantGrants(WorkerReuse reuse)
    {
        int keyLimit = limits.FairnessKey?.Concurrency ?? perTenantConcurrency;
        int maxSlotLimit = Math.Min(perTenantConcurrency, keyLimit);
        if (this.active > maxSlotLimit) return;
        if (this.turns.First is { } firstTurn && firstTurn.Value.ReadyKeys.First is { } firstKey &&
            firstKey.Value.Concurrent?.SoleLane is not { Available: > 0 }) return;

        List<TenantQueue>? cappedTenants = null;
        if (this.turns.Count < this.tenants.Count)
        {
            cappedTenants = reuse.CappedTenants;
            cappedTenants?.Clear();
            foreach (var candidateTenant in this.tenants.Values)
            {
                if (candidateTenant.Turn.List is not null || candidateTenant.Pending == 0) continue;
                if (candidateTenant.Active < perTenantConcurrency && this.active < keyLimit) return;
                (cappedTenants ??= reuse.CappedTenants = []).Add(candidateTenant);
            }
        }

        int tenantCount = this.turns.Count + (cappedTenants?.Count ?? 0);
        if (tenantCount == 0) return;

        if (tenantCount == 1)
        {
            var onlyTenant = this.turns.First?.Value ?? cappedTenants![0];
            this.PublishSingleTenantGrants(reuse, onlyTenant);
            return;
        }

        reuse.EnsureTenantCapacity(tenantCount);
        var tenants = reuse.TenantsBuffer!;
        var slices = reuse.TenantSlicesBuffer!;
        int totalKeys = 0;
        int tIndex = 0;

        for (var tNode = this.turns.First; tNode is not null; tNode = tNode.Next)
        {
            if (!TryAppendTenant(tNode.Value))
            {
                CleanupPartialBuffers();
                return;
            }
        }

        if (cappedTenants is { Count: > 0 })
        {
            foreach (var cappedTenant in cappedTenants)
            {
                if (!TryAppendTenant(cappedTenant))
                {
                    CleanupPartialBuffers();
                    return;
                }
            }
        }

        SnapshotWorkerStarts(reuse);
        var window = new WorkerWindow
        {
            Tenants = tenants,
            TenantSlices = slices,
            TenantCount = tenantCount,
            TenantMask = BitOperations.IsPow2(tenantCount) ? tenantCount - 1 : -1,
            Keys = reuse.KeysBuffer!,
            Lanes = reuse.LanesBuffer!,
            Grants = reuse.GrantsBuffer!,
            KeyCount = totalKeys,
        };
        Volatile.Write(ref reuse.Window, window);

        bool TryAppendTenant(TenantQueue tenant)
        {
            if (tenant.ReadyKeys.First is { } firstReady && firstReady.Value.Concurrent?.SoleLane is not { Available: > 0 })
                return false;

            List<KeyQueue>? cappedKeys = null;
            if (tenant.ReadyKeys.Count < tenant.Keys.Count)
            {
                cappedKeys = reuse.CappedKeys;
                cappedKeys?.Clear();
                foreach (var candidateKey in tenant.Keys.Values)
                {
                    if (candidateKey.Turn.List is not null || candidateKey.Count == 0) continue;
                    if (candidateKey.Active < keyLimit || candidateKey.Concurrent?.SoleLane is not { Available: > 0 }) return false;
                    (cappedKeys ??= reuse.CappedKeys = []).Add(candidateKey);
                }
            }

            int keyCount = tenant.ReadyKeys.Count + (cappedKeys?.Count ?? 0);
            if (keyCount == 0) return false;

            for (var kNode = tenant.ReadyKeys.First; kNode is not null; kNode = kNode.Next)
            {
                if (kNode.Value.Concurrent?.SoleLane is not { Available: > 0 }) return false;
            }

            reuse.EnsureKeyCapacity(totalKeys + keyCount);
            var keys = reuse.KeysBuffer!;
            var lanes = reuse.LanesBuffer!;
            var grants = reuse.GrantsBuffer!;
            int keyStart = totalKeys;
            int tenantAvailable = 0;

            for (var kNode = tenant.ReadyKeys.First; kNode is not null; kNode = kNode.Next)
            {
                var k = kNode.Value;
                var lane = k.Concurrent!.SoleLane!;
                keys[totalKeys] = k;
                lanes[totalKeys] = lane;
                grants[totalKeys] = new() { Budget = lane.Available };
                tenantAvailable += lane.Available;
                ++totalKeys;
            }

            if (cappedKeys is { Count: > 0 })
            {
                foreach (var k in cappedKeys)
                {
                    var lane = k.Concurrent!.SoleLane!;
                    keys[totalKeys] = k;
                    lanes[totalKeys] = lane;
                    grants[totalKeys] = new() { Budget = lane.Available };
                    tenantAvailable += lane.Available;
                    ++totalKeys;
                }
            }

            tenants[tIndex] = tenant;
            slices[tIndex] = new()
            {
                Remaining = tenantAvailable,
                KeyStart = keyStart,
                KeyCount = keyCount,
                KeyMask = BitOperations.IsPow2(keyCount) ? keyCount - 1 : -1,
                Blocked = tenant.Active >= perTenantConcurrency || tenant.ReadyKeys.Count == 0 ? 1 : 0,
            };
            ++tIndex;
            return true;
        }

        void CleanupPartialBuffers()
        {
            Array.Clear(tenants, 0, tIndex);
            if (totalKeys > 0)
            {
                Array.Clear(reuse.KeysBuffer!, 0, totalKeys);
                Array.Clear(reuse.LanesBuffer!, 0, totalKeys);
            }
        }
    }

    private static void SnapshotWorkerStarts(WorkerReuse reuse)
    {
        foreach (var worker in reuse.Workers)
        {
            worker.WindowStartTenant = worker.ActiveTenant;
            worker.WindowStartKey = worker.ActiveKey;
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
    // closure or the writer waits for its flag. Each ticket selects the starting scope in a multi-key
    // or multi-tenant rotation. Exhausted scopes pass the turn on so uneven depths drain without the gate.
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
                worker.ActiveTenant = window.Tenant!;
                worker.ActiveKey = window.Key!;
                ExecutionTelemetry.ClaimPending(window.Blocked);
            }
            else if (window.Tenants is { } tenants)
            {
                var slices = window.TenantSlices!;
                var keys = window.Keys!;
                var lanes = window.Lanes!;
                var grants = window.Grants!;
                int tenantCount = window.TenantCount;
                long tenantTicket = Interlocked.Increment(ref window.NextTurn) - 1;
                int tIndex = window.TenantMask >= 0 ? (int)tenantTicket & window.TenantMask : (int)((ulong)tenantTicket % (uint)tenantCount);
                attempt = null;
                TenantQueue? chosenTenant = null;
                KeyQueue? chosenKey = null;
                bool chosenBlocked = false;
                for (int tStep = 0; tStep < tenantCount; tStep++, tIndex = tIndex + 1 == tenantCount ? 0 : tIndex + 1)
                {
                    ref var slice = ref slices[tIndex];
                    if (Volatile.Read(ref slice.Remaining) <= 0) continue;
                    if (slice.KeyCount == 1)
                    {
                        int kIdx = slice.KeyStart;
                        ref var grant = ref grants[kIdx];
                        if (Volatile.Read(ref grant.Budget) <= 0 || Interlocked.Decrement(ref grant.Budget) < 0) continue;
                        Interlocked.Decrement(ref slice.Remaining);
                        attempt = PopLive(lanes[kIdx]);
                        if (attempt is null) return null;
                        Interlocked.Increment(ref grant.Claims);
                        chosenTenant = tenants[tIndex];
                        chosenKey = keys[kIdx];
                        chosenBlocked = slice.Blocked != 0;
                        if (tStep > 0)
                        {
                            AdvanceTurnPast(ref window.NextTurn, tenantTicket + tStep + 1);
                        }

                        break;
                    }

                    int kCount = slice.KeyCount;
                    int kStart = slice.KeyStart;
                    long kTicket = Interlocked.Increment(ref slice.NextKeyTurn) - 1;
                    int kOffset = slice.KeyMask >= 0 ? (int)kTicket & slice.KeyMask : (int)((ulong)kTicket % (uint)kCount);
                    for (int kStep = 0; kStep < kCount; kStep++, kOffset = kOffset + 1 == kCount ? 0 : kOffset + 1)
                    {
                        int kIdx = kStart + kOffset;
                        ref var grant = ref grants[kIdx];
                        if (Volatile.Read(ref grant.Budget) <= 0 || Interlocked.Decrement(ref grant.Budget) < 0) continue;
                        Interlocked.Decrement(ref slice.Remaining);
                        attempt = PopLive(lanes[kIdx]);
                        if (attempt is null) return null;
                        Interlocked.Increment(ref grant.Claims);
                        chosenTenant = tenants[tIndex];
                        chosenKey = keys[kIdx];
                        chosenBlocked = slice.Blocked != 0;
                        if (tStep > 0)
                        {
                            AdvanceTurnPast(ref window.NextTurn, tenantTicket + tStep + 1);
                        }

                        if (kStep > 0)
                        {
                            AdvanceTurnPast(ref slice.NextKeyTurn, kTicket + kStep + 1);
                        }

                        break;
                    }

                    if (attempt is not null) break;
                }

                if (attempt is null) return null;
                worker.ActiveTenant = chosenTenant!;
                worker.ActiveKey = chosenKey!;
                ExecutionTelemetry.ClaimPending(chosenBlocked);
            }
            else
            {
                var lanes = window.Lanes!;
                var grants = window.Grants!;
                int count = window.KeyCount;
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
                worker.ActiveTenant = window.Tenant!;
                worker.ActiveKey = window.Keys![index];
                ExecutionTelemetry.ClaimPending(window.Blocked);
            }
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

    private static void AdvanceTurnPast(ref long cursor, long expectedNext)
    {
        while (true)
        {
            long current = Volatile.Read(ref cursor);
            if (current >= expectedNext) return;
            if (Interlocked.CompareExchange(ref cursor, expectedNext, current) == current) return;
        }
    }
}
