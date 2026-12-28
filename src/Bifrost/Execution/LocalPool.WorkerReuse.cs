using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

using Bifrost.Collections;
using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Services;

namespace Bifrost.Execution;

/// <summary>
/// Worker-reuse grant publication and live admission windows whose scratch buffers and
/// published window slices are sized by <c>EnsureKeyCapacity</c> / <c>EnsureTenantCapacity</c> before access.
/// </summary>
internal sealed partial class LocalPool
{
    private readonly WorkerReuse? workerReuse = topology is not null && dependencies.Count == 0 && limits.OperationQuotas is not { Count: > 0 } &&
        limits.Observation is null && limits.TerminalHistoryCapacity == 0 &&
        (limits.FairnessKey is not null || limits.Autoscaling is not null || topology.StripeCount == 1) ? new() : null;

    private const int MaximumWorkerCredits = 16;
    private const int LiveGuardCount = 64;

    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct PaddedWorkerState
    {
        [FieldOffset(0)]
        internal int InClaim;

        [FieldOffset(4)]
        internal int Credits;
    }

    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct PaddedKeyGrant
    {
        [FieldOffset(0)]
        internal int Budget;

        [FieldOffset(4)]
        internal int Claims;

        [FieldOffset(8)]
        internal int Added;

        [FieldOffset(12)]
        internal int ReservedAdds;

        [FieldOffset(16)]
        internal int BaseKeyPending;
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

        [FieldOffset(28)]
        internal int ReservedAdds;

        [FieldOffset(32)]
        internal int BaseTenantPending;
    }

    private readonly struct WindowKeyLookupEntry(string? tenant, string? key, int tenantIndex, int keyIndex)
    {
        internal readonly string? Tenant = tenant;
        internal readonly string? Key = key;
        internal readonly int TenantIndex = tenantIndex;
        internal readonly int KeyIndex = keyIndex;
    }

    private sealed class WorkerGrant(TenantQueue tenant, KeyQueue key)
    {
        internal PaddedWorkerState State;
        internal TenantQueue WindowStartTenant = tenant;
        internal KeyQueue WindowStartKey = key;
        internal TenantQueue ActiveTenant = tenant;
        internal KeyQueue ActiveKey = key;
        private const int SessionCacheSize = 16;
        private const int SessionCacheMask = SessionCacheSize - 1;

        private ConcurrentPriorityQueue<int, DispatchRank>? activeQueue;
        private ConcurrentPriorityQueue<int, DispatchRank>.WorkerSession inlineSession;
        private int activeSlot = -1;
        private int evictToggle;
        private bool tablePopulated;
        private ConcurrentPriorityQueue<int, DispatchRank>?[]? sessionQueues;
        private ConcurrentPriorityQueue<int, DispatchRank>.WorkerSession[]? sessions;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void BindSession(ConcurrentPriorityQueue<int, DispatchRank> queue)
        {
            if (ReferenceEquals(this.activeQueue, queue))
            {
                return;
            }

            this.BindSessionSlow(queue);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private void BindSessionSlow(ConcurrentPriorityQueue<int, DispatchRank> queue)
        {
            if (this.activeQueue is null && !this.tablePopulated)
            {
                this.activeQueue = queue;
                this.inlineSession = queue.CreateSession();
                this.activeSlot = -1;
                return;
            }

            var queues = this.sessionQueues ??= new ConcurrentPriorityQueue<int, DispatchRank>?[SessionCacheSize];
            var slots = this.sessions ??= new ConcurrentPriorityQueue<int, DispatchRank>.WorkerSession[SessionCacheSize];
            if (this.activeSlot < 0 && this.activeQueue is { } firstQueue)
            {
                int firstIdx = (int)((uint)(RuntimeHelpers.GetHashCode(firstQueue) * -1640531527) >> 28) & SessionCacheMask;
                queues[firstIdx] = firstQueue;
                slots[firstIdx] = this.inlineSession;
                this.inlineSession = default;
            }

            this.tablePopulated = true;
            int idx0 = (int)((uint)(RuntimeHelpers.GetHashCode(queue) * -1640531527) >> 28) & SessionCacheMask;
            if (ReferenceEquals(queues[idx0], queue))
            {
                this.activeQueue = queue;
                this.activeSlot = idx0;
                return;
            }

            int idx1 = (idx0 + 1) & SessionCacheMask;
            if (ReferenceEquals(queues[idx1], queue))
            {
                this.activeQueue = queue;
                this.activeSlot = idx1;
                return;
            }

            int target = this.SelectSessionTarget(queues, idx0, idx1);
            queues[target] = queue;
            slots[target] = queue.CreateSession();
            this.activeQueue = queue;
            this.activeSlot = target;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int SelectSessionTarget(ConcurrentPriorityQueue<int, DispatchRank>?[] queues, int idx0, int idx1)
        {
            if (queues[idx0] is null)
            {
                return idx0;
            }

            if (queues[idx1] is null)
            {
                return idx1;
            }

            return (idx0 + (this.evictToggle ^= 1)) & SessionCacheMask;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool TryDequeueFrom(ConcurrentPriorityQueue<int, DispatchRank> queue, out int slot, out DispatchRank rank)
        {
            this.BindSession(queue);
            if (this.activeSlot < 0)
            {
                return this.inlineSession.TryDequeue(out slot, out rank);
            }

            var cachedSlots = this.sessions
                ?? throw new InvalidOperationException("WorkerGrant session cache was uninitialized for active slot.");
            return cachedSlots[this.activeSlot].TryDequeue(out slot, out rank);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void ClearSession()
        {
            this.activeQueue = null;
            this.inlineSession = default;
            this.activeSlot = -1;
            if (!this.tablePopulated)
            {
                return;
            }

            if (this.sessionQueues is { } queues)
            {
                Array.Clear(queues);
            }

            if (this.sessions is { } slots)
            {
                Array.Clear(slots);
            }

            this.tablePopulated = false;
        }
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

        internal WindowKeyLookupEntry[]? LookupTable { get; init; }

        internal int LookupMask { get; init; }

        internal int KeyCount { get; init; }

        internal int KeyMask { get; init; }

        internal int InitialGrants { get; init; }

        internal int BasePoolPending { get; init; }

        internal int BaseTenantPending { get; init; }

        internal int BaseKeyPending { get; init; }

        internal int MaxCreditSlack { get; init; }

        internal int Remaining;

        internal int CreditsTaken;

        internal int ReservedAdds;

        internal int AddedGrants;

        internal long NextTurn;

        internal bool Blocked { get; init; }

        internal int LiveMisses;
    }

    private sealed class WorkerReuse
    {
        internal WorkerWindow? Window;
        internal uint Epoch;
        internal int LiveAdmissionOpen;
        internal ulong TouchedLiveGuardsMask;
        internal readonly PaddedFastGuard[] LiveGuards = new PaddedFastGuard[LiveGuardCount];
        internal List<WorkerGrant> Workers { get; } = [];
        internal int Depth;
        internal TenantQueue[]? TenantsBuffer;
        internal PaddedTenantSlice[]? TenantSlicesBuffer;
        internal KeyQueue[]? KeysBuffer;
        internal DequeueLane[]? LanesBuffer;
        internal PaddedKeyGrant[]? GrantsBuffer;
        internal WindowKeyLookupEntry[]? LookupBuffer;
        internal List<KeyQueue>? CappedKeys;
        internal List<TenantQueue>? CappedTenants;

        internal void EnsureKeyCapacity(int required)
        {
            if (this.KeysBuffer is not null && this.KeysBuffer.Length >= required)
            {
                return;
            }

            int size = Math.Max(8, (int)BitOperations.RoundUpToPowerOf2((uint)required));
            Array.Resize(ref this.KeysBuffer, size);
            Array.Resize(ref this.LanesBuffer, size);
            Array.Resize(ref this.GrantsBuffer, size);
        }

        internal WindowKeyLookupEntry[] EnsureLookupCapacity(int keyCount, out int mask)
        {
            int size = Math.Max(16, (int)BitOperations.RoundUpToPowerOf2((uint)(keyCount * 2)));
            if (this.LookupBuffer is null || this.LookupBuffer.Length < size)
            {
                this.LookupBuffer = new WindowKeyLookupEntry[size];
            }
            else
            {
                Array.Clear(this.LookupBuffer, 0, size);
            }

            mask = size - 1;
            return this.LookupBuffer;
        }

        internal void EnsureTenantCapacity(int required)
        {
            if (this.TenantsBuffer is not null && this.TenantsBuffer.Length >= required)
            {
                return;
            }

            int size = Math.Max(4, (int)BitOperations.RoundUpToPowerOf2((uint)required));
            Array.Resize(ref this.TenantsBuffer, size);
            Array.Resize(ref this.TenantSlicesBuffer, size);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool TryEnterLiveAdmission(out int slot)
        {
            if (Volatile.Read(ref this.LiveAdmissionOpen) == 0)
            {
                slot = -1;
                return false;
            }

            slot = (int)((uint)(Environment.CurrentManagedThreadId * -1640531527) >> 26);
            ulong bit = 1UL << slot;
            if ((Volatile.Read(ref this.TouchedLiveGuardsMask) & bit) == 0)
            {
                Interlocked.Or(ref this.TouchedLiveGuardsMask, bit);
            }

            Interlocked.Increment(ref this.LiveGuards[slot].ActiveReaders);
            if (Volatile.Read(ref this.LiveAdmissionOpen) != 0)
            {
                return true;
            }

            Interlocked.Decrement(ref this.LiveGuards[slot].ActiveReaders);
            slot = -1;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void ExitLiveAdmission(int slot) => Interlocked.Decrement(ref this.LiveGuards[slot].ActiveReaders);

        internal void DrainLiveReaders()
        {
            ulong mask = Volatile.Read(ref this.TouchedLiveGuardsMask);
            foreach (int i in BitMask64.SetBits(mask))
            {
                SpinWait spinner = default;
                while (Volatile.Read(ref this.LiveGuards[i].ActiveReaders) != 0)
                {
                    spinner.SpinOnce();
                }
            }
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly ref struct LiveAdmissionScope
    {
        private readonly WorkerReuse owner;
        private readonly ref int activeSlot;
        private readonly ref CallerRelay? pendingRelay;
        private readonly byte relayShard;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal LiveAdmissionScope(WorkerReuse owner, ref int activeSlot, ref CallerRelay? pendingRelay, byte relayShard)
        {
            this.owner = owner;
            this.activeSlot = ref activeSlot;
            this.pendingRelay = ref pendingRelay;
            this.relayShard = relayShard;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void ExitWindowEarly()
        {
            int slot = this.activeSlot;
            if (slot < 0)
            {
                return;
            }

            this.activeSlot = -1;
            this.owner.ExitLiveAdmission(slot);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Dispose()
        {
            int slot = this.activeSlot;
            if (slot >= 0)
            {
                this.activeSlot = -1;
                this.owner.ExitLiveAdmission(slot);
            }

            if (this.pendingRelay is not { } relay)
            {
                return;
            }

            this.pendingRelay = null;
            relay.Release(this.relayShard);
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct WorkerClaimScope : IDisposable
    {
        private readonly WorkerGrant worker;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private WorkerClaimScope(WorkerGrant worker) => this.worker = worker;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static WorkerClaimScope Enter(WorkerGrant worker)
        {
            Interlocked.Exchange(ref worker.State.InClaim, 1);
            return new WorkerClaimScope(worker);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Dispose() => Volatile.Write(ref this.worker.State.InClaim, 0);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int HashWindowScope(string? tenant, string key) =>
        tenant is null
            ? StringComparer.Ordinal.GetHashCode(key)
            : (StringComparer.Ordinal.GetHashCode(tenant) * 397) ^ StringComparer.Ordinal.GetHashCode(key);

    private static void InsertLookupEntry(WindowKeyLookupEntry[] table, int mask, string? tenant, string key, int tenantIndex, int keyIndex)
    {
        int slot = HashWindowScope(tenant, key) & mask;
        while (table[slot].Key is not null)
        {
            slot = (slot + 1) & mask;
        }

        table[slot] = new(tenant, key, tenantIndex, keyIndex);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryLookupWindowKey(WindowKeyLookupEntry[] table, int mask, string? tenant, string key, out int tenantIndex, out int keyIndex)
    {
        int slot = HashWindowScope(tenant, key) & mask;
        while (true)
        {
            ref readonly var entry = ref table[slot];
            if (entry.Key is null)
            {
                tenantIndex = -1;
                keyIndex = -1;
                return false;
            }

            if (StringComparer.Ordinal.Equals(entry.Key, key) &&
                (tenant is null || StringComparer.Ordinal.Equals(entry.Tenant, tenant)))
            {
                tenantIndex = entry.TenantIndex;
                keyIndex = entry.KeyIndex;
                return true;
            }

            slot = (slot + 1) & mask;
        }
    }

    /// <summary>
    /// Enters the pool gate, closing and reconciling any active worker-reuse window before callers observe pending counts.
    /// </summary>
    private PoolScope EnterPool()
    {
        this.gate.Enter();
        this.GetFast()?.EnterGate();
        if (this.workerReuse is { } reuse && reuse.Depth++ == 0)
        {
            this.CloseReuseWindowOnEnter(reuse);
        }

        return new(this);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void CloseReuseWindowOnEnter(WorkerReuse reuse)
    {
        Volatile.Write(ref reuse.LiveAdmissionOpen, 0);
        Interlocked.MemoryBarrier();
        reuse.DrainLiveReaders();

        Volatile.Write(ref reuse.Epoch, reuse.Epoch + 1);
        if (Interlocked.Exchange(ref reuse.Window, null) is not { } window)
        {
            return;
        }

        int unused = DrainWorkerCredits(reuse.Workers);
        this.ReconcileWorkerActiveScopes(reuse.Workers);

        if (window.SoleLane is { } soleLane)
        {
            this.CommitSoleLaneWindow(window, soleLane, unused);
            return;
        }

        if (window.Tenants is { } tenants)
        {
            this.CommitMultiTenantWindow(window, tenants);
            return;
        }

        this.CommitSingleTenantMultiKeyWindow(window);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int DrainWorkerCredits(List<WorkerGrant> workers)
    {
        int unused = 0;
        foreach (var worker in workers)
        {
            SpinWait spinner = default;
            while (Volatile.Read(ref worker.State.InClaim) != 0)
            {
                spinner.SpinOnce();
            }

            unused += worker.State.Credits;
            worker.State.Credits = 0;
        }

        return unused;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ReconcileWorkerActiveScopes(List<WorkerGrant> workers)
    {
        foreach (var worker in workers)
        {
            if (worker.WindowStartTenant == worker.ActiveTenant && worker.WindowStartKey == worker.ActiveKey)
            {
                continue;
            }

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

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void CommitSoleLaneWindow(WorkerWindow window, DequeueLane soleLane, int unused)
    {
        var tenant = window.Tenant!;
        int added = Volatile.Read(ref window.AddedGrants);
        int claims = window.InitialGrants + added - Volatile.Read(ref window.Remaining) - unused;
        int netConsumed = claims - added;
        var key = window.Key!;
        if (netConsumed != 0)
        {
            key.Concurrent!.CommitReusedClaims(netConsumed);
            soleLane.Count -= netConsumed;
            tenant.Pending -= netConsumed;
            this.pending -= netConsumed;
            if (window.Blocked)
            {
                tenant.Blocked -= netConsumed;
                this.blocked -= netConsumed;
            }
        }

        this.UpdateTurn(tenant, key);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void CommitMultiTenantWindow(WorkerWindow window, TenantQueue[] tenants)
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
            int totalNetConsumed = CommitSliceKeyClaims(keys, lanes, grants, slice.KeyStart, slice.KeyCount);
            if (totalNetConsumed == 0)
            {
                continue;
            }

            tenant.Pending -= totalNetConsumed;
            this.pending -= totalNetConsumed;
            if (slice.Blocked == 0)
            {
                continue;
            }

            tenant.Blocked -= totalNetConsumed;
            this.blocked -= totalNetConsumed;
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
        if (window.LookupTable is { } lookupTable)
        {
            Array.Clear(lookupTable, 0, window.LookupMask + 1);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int CommitSliceKeyClaims(
        KeyQueue[] keys,
        DequeueLane[] lanes,
        PaddedKeyGrant[] grants,
        int start,
        int count)
    {
        int totalNetConsumed = 0;
        int end = start + count;
        for (int idx = start; idx < end; idx++)
        {
            int keyNetConsumed = grants[idx].Claims - grants[idx].Added;
            if (keyNetConsumed == 0)
            {
                continue;
            }

            keys[idx].Concurrent!.CommitReusedClaims(keyNetConsumed);
            lanes[idx].Count -= keyNetConsumed;
            totalNetConsumed += keyNetConsumed;
        }

        return totalNetConsumed;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void CommitSingleTenantMultiKeyWindow(WorkerWindow window)
    {
        var tenant = window.Tenant!;
        var keys = window.Keys!;
        var lanes = window.Lanes!;
        var grants = window.Grants!;
        int keyCount = window.KeyCount;
        int totalNetConsumed = CommitSliceKeyClaims(keys, lanes, grants, 0, keyCount);
        if (totalNetConsumed != 0)
        {
            tenant.Pending -= totalNetConsumed;
            this.pending -= totalNetConsumed;
            if (window.Blocked)
            {
                tenant.Blocked -= totalNetConsumed;
                this.blocked -= totalNetConsumed;
            }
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
        if (window.LookupTable is { } lookupTable)
        {
            Array.Clear(lookupTable, 0, window.LookupMask + 1);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void CompleteReuseExit(WorkerReuse reuse)
    {
        this.PublishWorkerGrants(reuse);
        Volatile.Write(ref reuse.Epoch, reuse.Epoch + 1);
        if (reuse.Window is { } publishedWindow &&
            this.CanOpenLiveAdmission() &&
            (publishedWindow.SoleLane is not null || publishedWindow.LookupTable is not null))
        {
            Volatile.Write(ref reuse.LiveAdmissionOpen, 1);
        }
    }

    [MustScopeResource]
    private readonly ref struct PoolScope(LocalPool pool)
    {
        public void Dispose()
        {
            try
            {
                if (pool.workerReuse is { } reuse && --reuse.Depth == 0)
                {
                    pool.CompleteReuseExit(reuse);
                }

                pool.GetFast()?.ExitGate(!pool.stopped && !pool.aborting && pool.waitingProducers == 0);
            }
            finally
            {
                pool.gate.Exit();
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool IsLiveAdmissionOpen() =>
        this.workerReuse is { } reuse && Volatile.Read(ref reuse.LiveAdmissionOpen) != 0;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool CanOpenLiveAdmission() =>
        !this.stopped && !this.aborting &&
        this.waitingProducers == 0 &&
        this.guarantees is null &&
        this.active >= this.concurrencyTarget &&
        this.pending >= Math.Max(8, this.concurrencyTarget * 2);

    private void PublishWorkerGrants(WorkerReuse reuse)
    {
        if (this.stopped || this.active == 0 || this.active > this.concurrencyTarget ||
            this.pending == 0 || this.waitingProducers != 0)
        {
            return;
        }

        if (this.tenants.Count == 1)
        {
            TenantQueue? singleTenant = null;
            foreach (var entry in this.tenants.Values)
            {
                singleTenant = entry;
            }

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
            foreach (var entry in tenant.Keys.Values)
            {
                singleKey = entry;
            }

            var key = singleKey!;
            if (key.Concurrent?.SoleLane is not { Available: > 0 } lane)
            {
                return;
            }

            SnapshotWorkerStarts(reuse);
            int grants = lane.Available;
            var window = new WorkerWindow
            {
                Tenant = tenant,
                Key = key,
                SoleLane = lane,
                InitialGrants = grants,
                BasePoolPending = this.pending,
                BaseTenantPending = tenant.Pending,
                BaseKeyPending = key.Count,
                MaxCreditSlack = reuse.Workers.Count * MaximumWorkerCredits,
                Remaining = grants,
                Blocked = tenant.Active >= perTenantConcurrency || key.Active >= keyLimit,
            };
            Volatile.Write(ref reuse.Window, window);
            return;
        }

        if (this.active > keyLimit || (tenant.Active < perTenantConcurrency && this.active >= keyLimit))
        {
            return;
        }

        if (tenant.ReadyKeys.First is { } firstReady && firstReady.Value.Concurrent?.SoleLane is not { Available: > 0 })
        {
            return;
        }

        List<KeyQueue>? capped = null;
        if (tenant.ReadyKeys.Count < tenant.Keys.Count)
        {
            capped = reuse.CappedKeys;
            capped?.Clear();
            foreach (var candidate in tenant.Keys.Values)
            {
                if (candidate.Turn.List is not null || candidate.Count == 0)
                {
                    continue;
                }

                if (candidate.Active < keyLimit || candidate.Concurrent?.SoleLane is not { Available: > 0 })
                {
                    return;
                }

                (capped ??= reuse.CappedKeys = []).Add(candidate);
            }
        }

        int readyCount = tenant.ReadyKeys.Count + (capped?.Count ?? 0);
        if (readyCount == 0)
        {
            return;
        }

        if (readyCount == 1)
        {
            var onlyKey = tenant.ReadyKeys.First?.Value ?? capped![0];
            if (onlyKey.Concurrent?.SoleLane is not { Available: > 0 } onlyLane)
            {
                return;
            }

            SnapshotWorkerStarts(reuse);
            int grants = onlyLane.Available;
            var singleReadyWindow = new WorkerWindow
            {
                Tenant = tenant,
                Key = onlyKey,
                SoleLane = onlyLane,
                InitialGrants = grants,
                BasePoolPending = this.pending,
                BaseTenantPending = tenant.Pending,
                BaseKeyPending = onlyKey.Count,
                MaxCreditSlack = reuse.Workers.Count * MaximumWorkerCredits,
                Remaining = grants,
                Blocked = tenant.Active >= perTenantConcurrency,
            };
            Volatile.Write(ref reuse.Window, singleReadyWindow);
            return;
        }

        for (var node = tenant.ReadyKeys.First; node is not null; node = node.Next)
        {
            if (node.Value.Concurrent?.SoleLane is not { Available: > 0 })
            {
                return;
            }
        }

        reuse.EnsureKeyCapacity(readyCount);
        var keys = reuse.KeysBuffer!;
        var lanes = reuse.LanesBuffer!;
        var keyGrants = reuse.GrantsBuffer!;
        bool buildLookup = this.CanOpenLiveAdmission();
        int lookupMask = 0;
        var lookup = buildLookup ? reuse.EnsureLookupCapacity(readyCount, out lookupMask) : null;
        int index = 0;
        for (var node = tenant.ReadyKeys.First; node is not null; node = node.Next)
        {
            AddSingleTenantWindowKey(keys, lanes, keyGrants, lookup, lookupMask, ref index, node.Value);
        }

        if (capped is { Count: > 0 })
        {
            foreach (var cappedKey in capped)
            {
                AddSingleTenantWindowKey(keys, lanes, keyGrants, lookup, lookupMask, ref index, cappedKey);
            }
        }

        SnapshotWorkerStarts(reuse);
        var multiWindow = new WorkerWindow
        {
            Tenant = tenant,
            Keys = keys,
            Lanes = lanes,
            Grants = keyGrants,
            LookupTable = lookup,
            LookupMask = lookupMask,
            KeyCount = readyCount,
            KeyMask = BitOperations.IsPow2(readyCount) ? readyCount - 1 : -1,
            BasePoolPending = this.pending,
            BaseTenantPending = tenant.Pending,
            Blocked = tenant.Active >= perTenantConcurrency,
        };
        Volatile.Write(ref reuse.Window, multiWindow);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddSingleTenantWindowKey(
        KeyQueue[] keys,
        DequeueLane[] lanes,
        PaddedKeyGrant[] keyGrants,
        WindowKeyLookupEntry[]? lookup,
        int lookupMask,
        ref int index,
        KeyQueue windowKey)
    {
        var lane = windowKey.Concurrent!.SoleLane!;
        keys[index] = windowKey;
        lanes[index] = lane;
        keyGrants[index] = new() { Budget = lane.Available, BaseKeyPending = windowKey.Count };
        if (lookup is not null)
        {
            InsertLookupEntry(lookup, lookupMask, null, windowKey.Name, -1, index);
        }

        ++index;
    }

    private void PublishMultiTenantGrants(WorkerReuse reuse)
    {
        int keyLimit = limits.FairnessKey?.Concurrency ?? perTenantConcurrency;
        int maxSlotLimit = Math.Min(perTenantConcurrency, keyLimit);
        if (this.active > maxSlotLimit)
        {
            return;
        }

        if (this.turns.First is { } firstTurn && firstTurn.Value.ReadyKeys.First is { } firstKey &&
            firstKey.Value.Concurrent?.SoleLane is not { Available: > 0 })
        {
            return;
        }

        List<TenantQueue>? cappedTenants = null;
        if (this.turns.Count < this.tenants.Count)
        {
            cappedTenants = reuse.CappedTenants;
            cappedTenants?.Clear();
            foreach (var candidateTenant in this.tenants.Values)
            {
                if (candidateTenant.Turn.List is not null || candidateTenant.Pending == 0)
                {
                    continue;
                }

                if (candidateTenant.Active < perTenantConcurrency && this.active < keyLimit)
                {
                    return;
                }

                (cappedTenants ??= reuse.CappedTenants = []).Add(candidateTenant);
            }
        }

        int tenantCount = this.turns.Count + (cappedTenants?.Count ?? 0);
        if (tenantCount == 0)
        {
            return;
        }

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

        if (!this.TryAppendTurnTenants(reuse, keyLimit, tenants, slices, ref tIndex, ref totalKeys) ||
            !this.TryAppendCappedTenants(reuse, cappedTenants, keyLimit, tenants, slices, ref tIndex, ref totalKeys))
        {
            CleanupPartialMultiTenantBuffers(reuse, tenants, tIndex, totalKeys);
            return;
        }

        var keysFinal = reuse.KeysBuffer!;
        bool buildLookup = this.CanOpenLiveAdmission();
        int lookupMask = 0;
        var lookup = buildLookup ? reuse.EnsureLookupCapacity(totalKeys, out lookupMask) : null;
        PopulateMultiTenantLookup(lookup, lookupMask, tenants, slices, tenantCount, keysFinal);

        SnapshotWorkerStarts(reuse);
        var window = new WorkerWindow
        {
            Tenants = tenants,
            TenantSlices = slices,
            TenantCount = tenantCount,
            TenantMask = BitOperations.IsPow2(tenantCount) ? tenantCount - 1 : -1,
            Keys = keysFinal,
            Lanes = reuse.LanesBuffer!,
            Grants = reuse.GrantsBuffer!,
            LookupTable = lookup,
            LookupMask = lookupMask,
            KeyCount = totalKeys,
            BasePoolPending = this.pending,
        };
        Volatile.Write(ref reuse.Window, window);
    }

    private bool TryAppendTurnTenants(
        WorkerReuse reuse,
        int keyLimit,
        TenantQueue[] tenants,
        PaddedTenantSlice[] slices,
        ref int tIndex,
        ref int totalKeys)
    {
        for (var tNode = this.turns.First; tNode is not null; tNode = tNode.Next)
        {
            if (!this.TryAppendMultiTenantSlice(reuse, keyLimit, tenants, slices, ref tIndex, ref totalKeys, tNode.Value))
            {
                return false;
            }
        }

        return true;
    }

    private bool TryAppendCappedTenants(
        WorkerReuse reuse,
        List<TenantQueue>? cappedTenants,
        int keyLimit,
        TenantQueue[] tenants,
        PaddedTenantSlice[] slices,
        ref int tIndex,
        ref int totalKeys)
    {
        if (cappedTenants is not { Count: > 0 })
        {
            return true;
        }

        foreach (var cappedTenant in cappedTenants)
        {
            if (!this.TryAppendMultiTenantSlice(reuse, keyLimit, tenants, slices, ref tIndex, ref totalKeys, cappedTenant))
            {
                return false;
            }
        }

        return true;
    }

    private bool TryAppendMultiTenantSlice(
        WorkerReuse reuse,
        int keyLimit,
        TenantQueue[] tenants,
        PaddedTenantSlice[] slices,
        ref int tIndex,
        ref int totalKeys,
        TenantQueue tenant)
    {
        if (tenant.ReadyKeys.First is { } firstReady && firstReady.Value.Concurrent?.SoleLane is not { Available: > 0 })
        {
            return false;
        }

        List<KeyQueue>? cappedKeys = null;
        if (tenant.ReadyKeys.Count < tenant.Keys.Count)
        {
            cappedKeys = reuse.CappedKeys;
            cappedKeys?.Clear();
            foreach (var candidateKey in tenant.Keys.Values)
            {
                if (candidateKey.Turn.List is not null || candidateKey.Count == 0)
                {
                    continue;
                }

                if (candidateKey.Active < keyLimit || candidateKey.Concurrent?.SoleLane is not { Available: > 0 })
                {
                    return false;
                }

                (cappedKeys ??= reuse.CappedKeys = []).Add(candidateKey);
            }
        }

        int keyCount = tenant.ReadyKeys.Count + (cappedKeys?.Count ?? 0);
        if (keyCount == 0)
        {
            return false;
        }

        for (var kNode = tenant.ReadyKeys.First; kNode is not null; kNode = kNode.Next)
        {
            if (kNode.Value.Concurrent?.SoleLane is not { Available: > 0 })
            {
                return false;
            }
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
            grants[totalKeys] = new() { Budget = lane.Available, BaseKeyPending = k.Count };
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
                grants[totalKeys] = new() { Budget = lane.Available, BaseKeyPending = k.Count };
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
            BaseTenantPending = tenant.Pending,
        };
        ++tIndex;
        return true;
    }

    private static void PopulateMultiTenantLookup(
        WindowKeyLookupEntry[]? lookup,
        int lookupMask,
        TenantQueue[] tenants,
        PaddedTenantSlice[] slices,
        int tenantCount,
        KeyQueue[] keysFinal)
    {
        if (lookup is null)
        {
            return;
        }

        for (int t = 0; t < tenantCount; t++)
        {
            string tName = tenants[t].Name;
            ref readonly var s = ref slices[t];
            for (int k = 0; k < s.KeyCount; k++)
            {
                int kIdx = s.KeyStart + k;
                InsertLookupEntry(lookup, lookupMask, tName, keysFinal[kIdx].Name, t, kIdx);
            }
        }
    }

    private static void CleanupPartialMultiTenantBuffers(
        WorkerReuse reuse,
        TenantQueue[] tenants,
        int tIndex,
        int totalKeys)
    {
        Array.Clear(tenants, 0, tIndex);
        if (totalKeys <= 0)
        {
            return;
        }

        Array.Clear(reuse.KeysBuffer!, 0, totalKeys);
        Array.Clear(reuse.LanesBuffer!, 0, totalKeys);
    }

    private static void SnapshotWorkerStarts(WorkerReuse reuse)
    {
        foreach (var worker in reuse.Workers)
        {
            worker.WindowStartTenant = worker.ActiveTenant;
            worker.WindowStartKey = worker.ActiveKey;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int SumGrantClaims(PaddedKeyGrant[] grants, int start, int end)
    {
        int total = 0;
        for (int i = start; i < end; i++)
        {
            total += Volatile.Read(ref grants[i].Claims);
        }

        return total;
    }

    private bool TryReserveLiveWindowSlot<TRequest>(WorkerWindow window, LocalDispatchRequest<TRequest> request, string fairnessKey,
        out TenantQueue tenant, out KeyQueue key, out DequeueLane lane, out int tenantSliceIndex, out int keyGrantIndex,
        out int upperKeyPending, out bool isBlocked)
    {
        int poolCeiling = limits.Pending;
        if (limits.PriorityAdmission is not null)
        {
            int classCeiling = request.Class switch
            {
                PoolWorkClass.Batch => this.batchCeiling,
                PoolWorkClass.Interactive => this.interactiveCeiling,
                _ => this.defaultCeiling,
            };
            if (classCeiling < poolCeiling)
            {
                poolCeiling = classCeiling;
            }
        }

        int tenantCeiling = request.Class == PoolWorkClass.Batch
            ? limits.BatchPendingPerTenant ?? limits.PendingPerTenant
            : limits.PendingPerTenant;
        int keyCeiling = limits.FairnessKey?.Pending ?? int.MaxValue;

        if (window.SoleLane is { } soleLane)
        {
            var soleTenant = window.Tenant!;
            var soleKey = window.Key!;
            if (!StringComparer.Ordinal.Equals(soleTenant.Name, request.Tenant) ||
                !StringComparer.Ordinal.Equals(soleKey.Name, fairnessKey))
            {
                tenant = null!;
                key = null!;
                lane = null!;
                tenantSliceIndex = -1;
                keyGrantIndex = -1;
                upperKeyPending = 0;
                isBlocked = false;
                return false;
            }

            int reserved = Interlocked.Increment(ref window.ReservedAdds);
            int guaranteedPopped = Math.Max(0, Volatile.Read(ref window.CreditsTaken) - window.MaxCreditSlack);
            int upperPool = window.BasePoolPending + reserved - guaranteedPopped;
            int upperTenant = window.BaseTenantPending + reserved - guaranteedPopped;
            int upperKey = window.BaseKeyPending + reserved - guaranteedPopped;
            if (upperPool > poolCeiling || upperTenant > tenantCeiling || upperKey > keyCeiling)
            {
                Interlocked.Decrement(ref window.ReservedAdds);
                tenant = null!;
                key = null!;
                lane = null!;
                tenantSliceIndex = -1;
                keyGrantIndex = -1;
                upperKeyPending = 0;
                isBlocked = false;
                return false;
            }

            tenant = soleTenant;
            key = soleKey;
            lane = soleLane;
            tenantSliceIndex = -1;
            keyGrantIndex = -1;
            upperKeyPending = upperKey;
            isBlocked = window.Blocked;
            return true;
        }

        if (window.Tenants is { } tenants)
        {
            if (window.LookupTable is not { } lookup ||
                !TryLookupWindowKey(lookup, window.LookupMask, request.Tenant, fairnessKey, out int tIdx, out int kIdx))
            {
                tenant = null!;
                key = null!;
                lane = null!;
                tenantSliceIndex = -1;
                keyGrantIndex = -1;
                upperKeyPending = 0;
                isBlocked = false;
                return false;
            }

            var slices = window.TenantSlices!;
            var grants = window.Grants!;
            int poolRes = Interlocked.Increment(ref window.ReservedAdds);
            int tenantRes = Interlocked.Increment(ref slices[tIdx].ReservedAdds);
            int keyRes = Interlocked.Increment(ref grants[kIdx].ReservedAdds);

            int keyClaimed = Volatile.Read(ref grants[kIdx].Claims);
            int upperKey = grants[kIdx].BaseKeyPending + keyRes - keyClaimed;
            bool fitsKey = upperKey <= keyCeiling;
            bool fitsPool = window.BasePoolPending + poolRes <= poolCeiling;
            bool fitsTenant = slices[tIdx].BaseTenantPending + tenantRes <= tenantCeiling;

            if (fitsKey && !fitsTenant)
            {
                int kStart = slices[tIdx].KeyStart;
                int tenantClaimed = SumGrantClaims(grants, kStart, kStart + slices[tIdx].KeyCount);
                fitsTenant = slices[tIdx].BaseTenantPending + tenantRes - tenantClaimed <= tenantCeiling;
            }

            if (fitsKey && fitsTenant && !fitsPool)
            {
                int poolClaimed = SumGrantClaims(grants, 0, window.KeyCount);
                fitsPool = window.BasePoolPending + poolRes - poolClaimed <= poolCeiling;
            }

            if (!fitsKey || !fitsTenant || !fitsPool)
            {
                Interlocked.Decrement(ref grants[kIdx].ReservedAdds);
                Interlocked.Decrement(ref slices[tIdx].ReservedAdds);
                Interlocked.Decrement(ref window.ReservedAdds);
                tenant = null!;
                key = null!;
                lane = null!;
                tenantSliceIndex = -1;
                keyGrantIndex = -1;
                upperKeyPending = 0;
                isBlocked = false;
                return false;
            }

            tenant = tenants[tIdx];
            key = window.Keys![kIdx];
            lane = window.Lanes![kIdx];
            tenantSliceIndex = tIdx;
            keyGrantIndex = kIdx;
            upperKeyPending = upperKey;
            isBlocked = slices[tIdx].Blocked != 0;
            return true;
        }

        var singleTenant = window.Tenant!;
        if (window.LookupTable is not { } singleLookup ||
            !StringComparer.Ordinal.Equals(singleTenant.Name, request.Tenant) ||
            !TryLookupWindowKey(singleLookup, window.LookupMask, null, fairnessKey, out _, out int singleKeyIdx))
        {
            tenant = null!;
            key = null!;
            lane = null!;
            tenantSliceIndex = -1;
            keyGrantIndex = -1;
            upperKeyPending = 0;
            isBlocked = false;
            return false;
        }

        var singleGrants = window.Grants!;
        int sPoolRes = Interlocked.Increment(ref window.ReservedAdds);
        int sKeyRes = Interlocked.Increment(ref singleGrants[singleKeyIdx].ReservedAdds);
        int sKeyClaimed = Volatile.Read(ref singleGrants[singleKeyIdx].Claims);
        int sUpperKey = singleGrants[singleKeyIdx].BaseKeyPending + sKeyRes - sKeyClaimed;
        bool sFitsKey = sUpperKey <= keyCeiling;
        bool sFitsPool = window.BasePoolPending + sPoolRes <= poolCeiling;
        bool sFitsTenant = window.BaseTenantPending + sPoolRes <= tenantCeiling;

        if (sFitsKey && (!sFitsPool || !sFitsTenant))
        {
            int totalClaimed = SumGrantClaims(singleGrants, 0, window.KeyCount);
            sFitsPool = window.BasePoolPending + sPoolRes - totalClaimed <= poolCeiling;
            sFitsTenant = window.BaseTenantPending + sPoolRes - totalClaimed <= tenantCeiling;
        }

        if (!sFitsKey || !sFitsTenant || !sFitsPool)
        {
            Interlocked.Decrement(ref singleGrants[singleKeyIdx].ReservedAdds);
            Interlocked.Decrement(ref window.ReservedAdds);
            tenant = null!;
            key = null!;
            lane = null!;
            tenantSliceIndex = -1;
            keyGrantIndex = -1;
            upperKeyPending = 0;
            isBlocked = false;
            return false;
        }

        tenant = singleTenant;
        key = window.Keys![singleKeyIdx];
        lane = window.Lanes![singleKeyIdx];
        tenantSliceIndex = -1;
        keyGrantIndex = singleKeyIdx;
        upperKeyPending = sUpperKey;
        isBlocked = window.Blocked;
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void PublishLiveWindowGrant(WorkerWindow window, int tenantSliceIndex, int keyGrantIndex, bool isBlocked)
    {
        ExecutionTelemetry.ChangePending(1);
        if (isBlocked)
        {
            ExecutionTelemetry.ChangeBlocked(1);
        }

        if (keyGrantIndex < 0)
        {
            Interlocked.Increment(ref window.AddedGrants);
            Interlocked.Increment(ref window.Remaining);
        }
        else
        {
            var grants = window.Grants!;
            Interlocked.Increment(ref grants[keyGrantIndex].Added);
            Interlocked.Increment(ref window.AddedGrants);
            Interlocked.Increment(ref grants[keyGrantIndex].Budget);
            if (tenantSliceIndex >= 0)
            {
                Interlocked.Increment(ref window.TenantSlices![tenantSliceIndex].Remaining);
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private long ComputeAdmittedAtMicroseconds(long timestamp)
    {
        if (ordering == PoolOrdering.FirstInFirstOut)
        {
            return 0;
        }

        long frequency = clock.TimestampFrequency;
        long delta = timestamp - this.clockOrigin;
        if (frequency == 1_000_000_000L && delta >= 0)
        {
            return delta / 1_000L;
        }

        if (frequency == 10_000_000L && delta >= 0)
        {
            return delta / 10L;
        }

        var elapsed = ((Int128)timestamp - this.clockOrigin) * 1_000_000 / frequency;
        return (long)Int128.Clamp(elapsed, long.MinValue, long.MaxValue);
    }

    internal int CurrentLiveGrants => this.workerReuse is { } reuse && Volatile.Read(ref reuse.Window) is { } window
        ? Volatile.Read(ref window.AddedGrants)
        : 0;

    private bool TryAdmitThroughLiveWindow<TRequest, TResult>(LocalDispatchRequest<TRequest> request, string fairnessKey,
        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
        CancellationToken cancellationToken, out LocalAdmission<TResult> admission)
    {
        if (this.workerReuse is not { } reuse || Volatile.Read(ref reuse.LiveAdmissionOpen) == 0 ||
            Volatile.Read(ref this.waitingProducers) != 0)
        {
            admission = default;
            return false;
        }

        CallerRelay? preRelay = null;
        byte preRelayShard = 0;
        if (cancellationToken.CanBeCanceled)
        {
            if (Volatile.Read(ref this.stopped))
            {
                admission = new(LocalAdmissionOutcome.Stopped);
                return true;
            }

            if (cancellationToken.IsCancellationRequested)
            {
                admission = new(Volatile.Read(ref this.stopped) ? LocalAdmissionOutcome.Stopped : LocalAdmissionOutcome.Cancelled);
                return true;
            }

            long hintSeq = Volatile.Read(ref this.admissionSequence) + 1;
            preRelay = this.RentCallerRelayFast(cancellationToken, hintSeq, out preRelayShard);
        }

        if (!reuse.TryEnterLiveAdmission(out int guardSlot))
        {
            preRelay?.Release(preRelayShard);
            admission = default;
            return false;
        }

        int activeGuardSlot = guardSlot;
        CallerRelay? pendingRelay = preRelay;
        using var admissionScope = new LiveAdmissionScope(reuse, ref activeGuardSlot, ref pendingRelay, preRelayShard);
        if (this.stopped || this.aborting || Volatile.Read(ref this.waitingProducers) != 0 ||
            Volatile.Read(ref reuse.Window) is not { } window)
        {
            admission = default;
            return false;
        }

        if (cancellationToken.IsCancellationRequested || (preRelay is not null && preRelay.IsCallerCancelled))
        {
            admission = new(LocalAdmissionOutcome.Cancelled);
            return true;
        }

        var now = clock.GetUtcNow();
        if (now >= request.Deadline)
        {
            admission = new(LocalAdmissionOutcome.DeadlineElapsed);
            return true;
        }

        long timestamp = clock.GetTimestamp();
        long admittedAt = this.ComputeAdmittedAtMicroseconds(timestamp);

        if (!this.TryReserveLiveWindowSlot(window, request, fairnessKey, out var tenant, out var key, out var lane,
            out int tSliceIdx, out int kGrantIdx, out int upperKeyPending, out bool isBlocked))
        {
            if (Interlocked.Increment(ref window.LiveMisses) >= 4)
            {
                Volatile.Write(ref reuse.LiveAdmissionOpen, 0);
            }

            admission = default;
            return false;
        }

        long sequence = Interlocked.Increment(ref this.admissionSequence);
        var rank = ordering == PoolOrdering.FirstInFirstOut
            ? new DispatchRank(0, sequence)
            : DispatchRank.Create(admittedAt, sequence, request.Class, limits.InteractiveBoost, limits.BatchPenalty);
        var attempt = new TypedAttempt<TRequest, TResult>(this, tenant, key, rank, request, handler, timestamp, cancellationToken)
        {
            CallerRelay = preRelay,
            RelayShard = preRelayShard,
        };
        var ticket = attempt.Ticket;
        lane.AddConcurrent(attempt, upperKeyPending);
        pendingRelay = null;
        PublishLiveWindowGrant(window, tSliceIdx, kGrantIdx, isBlocked);
        admissionScope.ExitWindowEarly();
        attempt.Watch(cancellationToken);
        if (preRelay is not null && preRelay.IsCallerCancelled)
        {
            this.CancelQueued(tenant, key, attempt);
        }

        admission = new(LocalAdmissionOutcome.Accepted, ticket);
        return true;
    }

    private bool TryAdmitValueThroughLiveWindow<TRequest, TResult>(LocalDispatchRequest<TRequest> request, string fairnessKey,
        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
        ValueAttemptSlab<TRequest, TResult> slab, CancellationToken cancellationToken,
        out LocalValueAdmission<TResult> admission)
    {
        if (this.workerReuse is not { } reuse || Volatile.Read(ref reuse.LiveAdmissionOpen) == 0 ||
            Volatile.Read(ref this.waitingProducers) != 0)
        {
            admission = default;
            return false;
        }

        CallerRelay? preRelay = null;
        byte preRelayShard = 0;
        if (cancellationToken.CanBeCanceled)
        {
            if (Volatile.Read(ref this.stopped))
            {
                admission = new(LocalAdmissionOutcome.Stopped);
                return true;
            }

            if (cancellationToken.IsCancellationRequested)
            {
                admission = new(Volatile.Read(ref this.stopped) ? LocalAdmissionOutcome.Stopped : LocalAdmissionOutcome.Cancelled);
                return true;
            }

            long hintSeq = Volatile.Read(ref this.admissionSequence) + 1;
            preRelay = this.RentCallerRelayFast(cancellationToken, hintSeq, out preRelayShard);
        }

        if (!reuse.TryEnterLiveAdmission(out int guardSlot))
        {
            preRelay?.Release(preRelayShard);
            admission = default;
            return false;
        }

        int activeGuardSlot = guardSlot;
        CallerRelay? pendingRelay = preRelay;
        using var admissionScope = new LiveAdmissionScope(reuse, ref activeGuardSlot, ref pendingRelay, preRelayShard);
        if (this.stopped || this.aborting || Volatile.Read(ref this.waitingProducers) != 0 ||
            Volatile.Read(ref reuse.Window) is not { } window)
        {
            admission = default;
            return false;
        }

        if (cancellationToken.IsCancellationRequested || (preRelay is not null && preRelay.IsCallerCancelled))
        {
            admission = new(LocalAdmissionOutcome.Cancelled);
            return true;
        }

        var now = clock.GetUtcNow();
        if (now >= request.Deadline)
        {
            admission = new(LocalAdmissionOutcome.DeadlineElapsed);
            return true;
        }

        long timestamp = ordering != PoolOrdering.FirstInFirstOut || ExecutionTelemetry.QueueWaitEnabled || ExecutionTelemetry.HandlerDurationEnabled
            ? clock.GetTimestamp()
            : 0;
        long admittedAt = this.ComputeAdmittedAtMicroseconds(timestamp);

        if (!this.TryReserveLiveWindowSlot(window, request, fairnessKey, out var tenant, out var key, out var lane,
            out int tSliceIdx, out int kGrantIdx, out int upperKeyPending, out bool isBlocked))
        {
            if (Interlocked.Increment(ref window.LiveMisses) >= 4)
            {
                Volatile.Write(ref reuse.LiveAdmissionOpen, 0);
            }

            admission = default;
            return false;
        }

        long sequence = Interlocked.Increment(ref this.admissionSequence);
        var rank = ordering == PoolOrdering.FirstInFirstOut
            ? new DispatchRank(0, sequence)
            : DispatchRank.Create(admittedAt, sequence, request.Class, limits.InteractiveBoost, limits.BatchPenalty);
        var attempt = slab.Rent(this, tenant, key, null, rank, request, handler, timestamp, cancellationToken);
        attempt.CallerRelay = preRelay;
        attempt.RelayShard = preRelayShard;
        var ticket = attempt.ValueTicket;
        lane.AddConcurrent(attempt, upperKeyPending);
        pendingRelay = null;
        PublishLiveWindowGrant(window, tSliceIdx, kGrantIdx, isBlocked);
        admissionScope.ExitWindowEarly();
        if (cancellationToken.CanBeCanceled)
        {
            attempt.Watch(cancellationToken);
            if (preRelay is not null && preRelay.IsCallerCancelled)
            {
                this.CancelQueued(tenant, key, attempt);
            }
        }

        admission = new(LocalAdmissionOutcome.Accepted, ticket);
        return true;
    }

    /// <summary>
    /// Attempts to claim the next granted ticket directly from the published reuse window without taking the pool gate.
    /// </summary>
    private QueuedAttempt? TryReuseSlot(WorkerGrant worker)
    {
        var reuse = this.workerReuse!;
        var window = Volatile.Read(ref reuse.Window);
        if (window is null)
        {
            return null;
        }

        var attempt = ClaimAttemptFromWindow(reuse, window, worker);
        if (attempt is null)
        {
            return null;
        }

        attempt.LeaveQueue();
        return attempt;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static QueuedAttempt? ClaimAttemptFromWindow(WorkerReuse reuse, WorkerWindow window, WorkerGrant worker)
    {
        using var claimScope = WorkerClaimScope.Enter(worker);
        if (Volatile.Read(ref reuse.Window) != window)
        {
            return null;
        }

        if (window.SoleLane is { } soleLane)
        {
            return ClaimFromSoleLaneWindow(window, soleLane, worker);
        }

        if (window.Tenants is { } tenants)
        {
            return ClaimFromMultiTenantWindow(window, tenants, worker);
        }

        return ClaimFromSingleTenantMultiKeyWindow(window, worker);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static QueuedAttempt? ClaimFromSoleLaneWindow(WorkerWindow window, DequeueLane soleLane, WorkerGrant worker)
    {
        if (worker.State.Credits == 0 && !Refill(window, worker))
        {
            return null;
        }

        var attempt = PopLive(soleLane, worker);
        if (attempt is null)
        {
            return null;
        }

        --worker.State.Credits;
        worker.ActiveTenant = window.Tenant!;
        worker.ActiveKey = window.Key!;
        ExecutionTelemetry.ClaimPending(window.Blocked);
        return attempt;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static QueuedAttempt? ClaimFromMultiTenantWindow(WorkerWindow window, TenantQueue[] tenants, WorkerGrant worker)
    {
        var slices = window.TenantSlices!;
        var keys = window.Keys!;
        var lanes = window.Lanes!;
        var grants = window.Grants!;
        int tenantCount = window.TenantCount;
        long tenantTicket = Interlocked.Increment(ref window.NextTurn) - 1;
        int tIndex = window.TenantMask >= 0 ? (int)tenantTicket & window.TenantMask : (int)((ulong)tenantTicket % (uint)tenantCount);
        for (int tStep = 0; tStep < tenantCount; tStep++, tIndex = tIndex + 1 == tenantCount ? 0 : tIndex + 1)
        {
            ref var slice = ref slices[tIndex];
            if (Volatile.Read(ref slice.Remaining) <= 0)
            {
                continue;
            }

            bool claimed = slice.KeyCount == 1
                ? TryClaimSingleKeyTenantSlice(window, tenants[tIndex], ref slice, keys, lanes, grants, worker, tenantTicket, tStep, out var attempt, out bool aborted)
                : TryClaimMultiKeyTenantSlice(window, tenants[tIndex], ref slice, keys, lanes, grants, worker, tenantTicket, tStep, out attempt, out aborted);
            if (aborted)
            {
                return null;
            }

            if (claimed)
            {
                return attempt;
            }
        }

        return null;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryClaimSingleKeyTenantSlice(
        WorkerWindow window,
        TenantQueue tenant,
        ref PaddedTenantSlice slice,
        KeyQueue[] keys,
        DequeueLane[] lanes,
        PaddedKeyGrant[] grants,
        WorkerGrant worker,
        long tenantTicket,
        int tStep,
        out QueuedAttempt? attempt,
        out bool aborted)
    {
        int kIdx = slice.KeyStart;
        ref var grant = ref grants[kIdx];
        if (!TryClaimBudget(ref grant.Budget))
        {
            attempt = null;
            aborted = false;
            return false;
        }

        Interlocked.Decrement(ref slice.Remaining);
        attempt = PopLive(lanes[kIdx], worker);
        if (attempt is null)
        {
            aborted = true;
            return false;
        }

        Interlocked.Increment(ref grant.Claims);
        if (tStep > 0)
        {
            AdvanceTurnPast(ref window.NextTurn, tenantTicket + tStep + 1);
        }

        worker.ActiveTenant = tenant;
        worker.ActiveKey = keys[kIdx];
        ExecutionTelemetry.ClaimPending(slice.Blocked != 0);
        aborted = false;
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryClaimMultiKeyTenantSlice(
        WorkerWindow window,
        TenantQueue tenant,
        ref PaddedTenantSlice slice,
        KeyQueue[] keys,
        DequeueLane[] lanes,
        PaddedKeyGrant[] grants,
        WorkerGrant worker,
        long tenantTicket,
        int tStep,
        out QueuedAttempt? attempt,
        out bool aborted)
    {
        int kCount = slice.KeyCount;
        int kStart = slice.KeyStart;
        long kTicket = Interlocked.Increment(ref slice.NextKeyTurn) - 1;
        int kOffset = slice.KeyMask >= 0 ? (int)kTicket & slice.KeyMask : (int)((ulong)kTicket % (uint)kCount);
        for (int kStep = 0; kStep < kCount; kStep++, kOffset = kOffset + 1 == kCount ? 0 : kOffset + 1)
        {
            int kIdx = kStart + kOffset;
            ref var grant = ref grants[kIdx];
            if (!TryClaimBudget(ref grant.Budget))
            {
                continue;
            }

            Interlocked.Decrement(ref slice.Remaining);
            attempt = PopLive(lanes[kIdx], worker);
            if (attempt is null)
            {
                aborted = true;
                return false;
            }

            Interlocked.Increment(ref grant.Claims);
            if (tStep > 0)
            {
                AdvanceTurnPast(ref window.NextTurn, tenantTicket + tStep + 1);
            }

            if (kStep > 0)
            {
                AdvanceTurnPast(ref slice.NextKeyTurn, kTicket + kStep + 1);
            }

            worker.ActiveTenant = tenant;
            worker.ActiveKey = keys[kIdx];
            ExecutionTelemetry.ClaimPending(slice.Blocked != 0);
            aborted = false;
            return true;
        }

        attempt = null;
        aborted = false;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static QueuedAttempt? ClaimFromSingleTenantMultiKeyWindow(WorkerWindow window, WorkerGrant worker)
    {
        var lanes = window.Lanes!;
        var grants = window.Grants!;
        int count = window.KeyCount;
        long ticket = Interlocked.Increment(ref window.NextTurn) - 1;
        int index = window.KeyMask >= 0 ? (int)ticket & window.KeyMask : (int)((ulong)ticket % (uint)count);
        for (int step = 0; step < count; step++, index = index + 1 == count ? 0 : index + 1)
        {
            ref var grant = ref grants[index];
            if (!TryClaimBudget(ref grant.Budget))
            {
                continue;
            }

            var attempt = PopLive(lanes[index], worker);
            if (attempt is null)
            {
                return null;
            }

            Interlocked.Increment(ref grant.Claims);
            worker.ActiveTenant = window.Tenant!;
            worker.ActiveKey = window.Keys![index];
            ExecutionTelemetry.ClaimPending(window.Blocked);
            return attempt;
        }

        return null;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryClaimBudget(ref int budget)
    {
        int current = Volatile.Read(ref budget);
        while (current > 0)
        {
            int observed = Interlocked.CompareExchange(ref budget, current - 1, current);
            if (observed == current)
            {
                return true;
            }

            current = observed;
        }

        return false;
    }

    private static bool Refill(WorkerWindow window, WorkerGrant worker)
    {
        int available = Volatile.Read(ref window.Remaining);
        while (available > 0)
        {
            int take = Math.Clamp(available >> 4, 1, MaximumWorkerCredits);
            if (take > available)
            {
                take = available;
            }

            int observed = Interlocked.CompareExchange(ref window.Remaining, available - take, available);
            if (observed == available)
            {
                Interlocked.Add(ref window.CreditsTaken, take);
                worker.State.Credits = take;
                return true;
            }

            available = observed;
        }

        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static QueuedAttempt? PopLive(DequeueLane lane, WorkerGrant worker)
    {
        while (worker.TryDequeueFrom(lane.Queue, out int slot, out var rank))
        {
            if (lane.Take(slot, rank) is { } attempt)
            {
                return attempt;
            }
        }

        return null;
    }

    private static void AdvanceTurnPast(ref long cursor, long expectedNext)
    {
        while (true)
        {
            long current = Volatile.Read(ref cursor);
            if (current >= expectedNext)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref cursor, expectedNext, current) == current)
            {
                return;
            }
        }
    }
}
