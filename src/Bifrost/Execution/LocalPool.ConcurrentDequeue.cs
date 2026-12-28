using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Threading.Tasks.Sources;

using Bifrost.Concurrency;
using Bifrost.Services;

namespace Bifrost.Execution;

/// <summary>
/// Concurrent dequeue lane and page-table machinery whose allocated pages, tenant maps,
/// FIFO stripes, and active request/handler slots are non-null under the lane/quiesce invariants.
/// </summary>
internal sealed partial class LocalPool
{
    private readonly record struct DequeueTurn(TenantQueue Tenant, KeyQueue Key, DequeueLane Lane, ConcurrentPriorityQueue<int, DispatchRank> Queue);

    // A worker can take a competing key's newly reserved fair turn directly after release and avoid
    // another ThreadPool dispatch.
    private async Task DequeueAndRunAsync(TenantQueue tenant, KeyQueue key, DequeueLane lane, ConcurrentPriorityQueue<int, DispatchRank> queue, int handoffs = 0)
    {
        var abort = this.abortSignal.Token;
        if (this.workerReuse is null)
        {
            WorkerGrant? unused = null;
            var initial = this.ClaimReservedTurn(tenant, key, lane, queue, ref unused, registerGrant: false);
            if (initial is null) return;
            await this.RunAsync(tenant, key, initial, handoffs);
            return;
        }

        using var shutdown = CancellationTokenSource.CreateLinkedTokenSource(abort);
        var workerShutdown = shutdown.Token;
        WorkerGrant? worker = null;
        bool completed = false;
        try
        {
            while (true)
            {
                completed = false;
                var attempt = this.ClaimReservedTurn(tenant, key, lane, queue, ref worker, registerGrant: true);
                if (attempt is null) return;

                do
                {
                    var run = attempt.RunAsync(abort, workerShutdown);
                    attempt = null;
                    if (!run.IsCompletedSuccessfully)
                    {
                        await run;
                    }
                }
                while ((attempt = this.TryReuseSlot(worker!) ?? await this.RevalidateWorkerSlotAsync(worker!)) is not null);

                completed = true;
#if NET11_0_OR_GREATER
                WorkTurn nextTurn;
                using (this.EnterPool())
                {
                    var activeTenant = worker!.ActiveTenant;
                    var activeKey = worker.ActiveKey;
                    var mode = handoffs < MaximumOrderedHandoffs ? Handoff.Any : Handoff.None;
                    nextTurn = this.ReleaseSlot(activeTenant, activeKey, lane.Dependency, mode);
                    if (nextTurn is not DequeueTurn)
                    {
                        this.workerReuse.Workers.Remove(worker);
                        worker.ClearSession();
                        worker = null;
                    }
                }

                switch (nextTurn)
                {
                    case OrderedTurn orderedTurn:
                        await this.RunAsync(orderedTurn.Tenant, orderedTurn.Key, orderedTurn.Attempt, handoffs + 1);
                        return;
                    case DequeueTurn turn:
                        (tenant, key, lane, queue) = turn;
                        ++handoffs;
                        break;
                    case NoWorkTurn:
                        return;
                }
#else
                OrderedTurn? ordered;
                DequeueTurn? next;
                await this.WaitForGateAsync();
                using (this.EnterPool())
                {
                    var activeTenant = worker!.ActiveTenant;
                    var activeKey = worker.ActiveKey;
                    var mode = handoffs < MaximumOrderedHandoffs ? Handoff.Any : Handoff.None;
                    next = this.ReleaseSlot(activeTenant, activeKey, lane.Dependency, mode, out ordered);
                    if (next is null)
                    {
                        this.workerReuse.Workers.Remove(worker);
                        worker.ClearSession();
                        worker = null;
                    }
                }

                if (ordered is { } orderedTurn)
                {
                    await this.RunAsync(orderedTurn.Tenant, orderedTurn.Key, orderedTurn.Attempt, handoffs + 1);
                    return;
                }

                if (next is not { } turn) return;
                (tenant, key, lane, queue) = turn;
                ++handoffs;
#endif
            }
        }
        finally
        {
            if (worker is not null)
            {
                await this.WaitForGateAsync();
                using (this.EnterPool())
                {
                    var activeTenant = worker.ActiveTenant;
                    var activeKey = worker.ActiveKey;
                    this.workerReuse.Workers.Remove(worker);
                    worker.ClearSession();
                    this.ReleaseSlot(activeTenant, activeKey, lane.Dependency, handoff: completed && handoffs < MaximumOrderedHandoffs);
                }
            }
        }
    }

    // A warm worker must not block a ThreadPool thread on a held gate. Workers that still hold
    // credits need those threads to finish the backlog, and on a small machine one blocked thread
    // per spent worker starves them until the pool injects more. Yield until the gate is free.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private ValueTask WaitForGateAsync()
    {
        if (this.gate.TryEnter())
        {
            this.gate.Exit();
            return ValueTask.CompletedTask;
        }

        return this.WaitForGateContendedAsync();
    }

    private async ValueTask WaitForGateContendedAsync()
    {
        while (!this.gate.TryEnter())
        {
            await Task.Yield();
        }

        this.gate.Exit();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private ValueTask<QueuedAttempt?> RevalidateWorkerSlotAsync(WorkerGrant worker)
    {
        if (Volatile.Read(ref this.workerReuse!.Window) is not null)
        {
            var immediate = this.TryReuseSlot(worker);
            if (immediate is not null)
            {
                return new(immediate);
            }
        }

        if (this.gate.TryEnter())
        {
            bool published = Volatile.Read(ref this.workerReuse.Window) is not null;
            this.gate.Exit();
            return new(published ? this.TryReuseSlot(worker) : null);
        }

        return this.RevalidateWorkerSlotContendedAsync(worker);
    }

    private async ValueTask<QueuedAttempt?> RevalidateWorkerSlotContendedAsync(WorkerGrant worker)
    {
        while (!this.gate.TryEnter())
        {
            await Task.Yield();
        }

        bool published = Volatile.Read(ref this.workerReuse!.Window) is not null;
        this.gate.Exit();
        return published ? this.TryReuseSlot(worker) : null;
    }

    // A claim requires a current queue generation and a live slot.
    private QueuedAttempt? ClaimReservedTurn(TenantQueue tenant, KeyQueue key,
        DequeueLane lane, ConcurrentPriorityQueue<int, DispatchRank> queue, ref WorkerGrant? worker, bool registerGrant)
    {
        while (true)
        {
            int slot;
            DispatchRank rank;
            bool found = worker is not null
                ? worker.TryDequeueFrom(queue, out slot, out rank)
                : queue.TryDequeue(out slot, out rank);
            using (this.EnterPool())
            {
                if (!this.stopped && this.active > this.concurrencyTarget)
                {
                    if (found && queue == lane.Queue) queue.Enqueue(slot, rank);
                    key.Concurrent!.ReturnReservation(lane);
                    this.ReleaseSlot(tenant, key, lane.Dependency);
                    return default;
                }

                if (found && queue == lane.Queue && lane.Take(slot, rank) is { } attempt)
                {
                    key.Concurrent!.Claim(lane);
                    this.CommitStart(tenant, key, attempt);
                    this.Transition(attempt, LocalWorkState.Running);
                    if (registerGrant)
                    {
                        if (worker is null)
                        {
                            worker = new(tenant, key);
                            worker.BindSession(queue);
                            this.workerReuse!.Workers.Add(worker);
                        }
                        else
                        {
                            worker.WindowStartTenant = worker.ActiveTenant = tenant;
                            worker.WindowStartKey = worker.ActiveKey = key;
                            worker.BindSession(queue);
                        }
                    }

                    return attempt;
                }

                if (lane.Count > 0 && (found || queue != lane.Queue))
                {
                    queue = lane.Queue;
                    continue;
                }

                key.Concurrent!.ReturnReservation(lane);
                if (worker is not null)
                {
                    this.workerReuse!.Workers.Remove(worker);
                    worker.ClearSession();
                    worker = null;
                }

                this.ReleaseSlot(tenant, key, lane.Dependency);
                return null;
            }
        }
    }

    // The gate owns lane membership and counters. Ticket removal can also occur under a live grant.
    // Separate lanes let a reservation own
    // exactly one dependency permit even if a key mixes guarded and unguarded jobs.
    private sealed class ConcurrentKeyQueue(LocalPool pool, int stripes)
    {
        private readonly List<DequeueLane> lanes = [];
        private DequeueLane? nullDependencyLane;
        private DequeueLane? idleNullLane;

        internal int Count { get; private set; }

        internal void CommitReusedClaims(int claims) => this.Count -= claims;

        internal DequeueLane? SoleLane => this.lanes.Count == 1 ? this.lanes[0] : null;

        internal int Available
        {
            get
            {
                if (this.lanes.Count == 1)
                {
                    return this.lanes[0].Available;
                }

                int available = 0;
                for (int i = 0; i < this.lanes.Count; i++) available += this.lanes[i].Available;
                return available;
            }
        }

        internal void Add(QueuedAttempt attempt)
        {
            var lane = this.GetOrCreateLane(attempt.Dependency);
            lane.Add(attempt);
            ++lane.Count;
            ++this.Count;
        }

        internal void AddRange(LocalDependency? dependency, ReadOnlySpan<QueuedAttempt> attempts)
        {
            if (attempts.IsEmpty) return;
            var lane = this.GetOrCreateLane(dependency);
            lane.AddRange(attempts);
            lane.Count += attempts.Length;
            this.Count += attempts.Length;
        }

        private DequeueLane GetOrCreateLane(LocalDependency? dependency)
        {
            if (dependency is null && this.nullDependencyLane is { } cachedNull)
            {
                return cachedNull;
            }

            var lane = this.Find(dependency);
            if (lane is null)
            {
                if (dependency is null)
                {
                    if (this.idleNullLane is { } recycled)
                    {
                        this.idleNullLane = null;
                        lane = recycled;
                    }
                    else
                    {
                        lane = pool.RentNullLane(stripes);
                    }
                }
                else
                {
                    lane = new(dependency, stripes, PriorityQueueStripeAllocation.Lazy, arenaPooled: false);
                }

                this.lanes.Add(lane);
                if (dependency is null)
                {
                    this.nullDependencyLane = lane;
                }
            }

            return lane;
        }

        internal DequeueLane Reserve()
        {
            if (this.lanes.Count == 1)
            {
                var sole = this.lanes[0];
                if (sole.Available == 0) throw new InvalidOperationException("A ready key needs an eligible lane.");
                sole.Reserved++;
                return sole;
            }

            DequeueLane? best = null;
            DispatchRank bestRank = default;
            for (int i = 0; i < this.lanes.Count; i++)
            {
                var lane = this.lanes[i];
                if (lane.Available == 0) continue;
                if (best is null)
                {
                    best = lane;
                    continue;
                }

                if (bestRank.Equals(default)) bestRank = best.NextAvailableRank();
                var candidateRank = lane.NextAvailableRank();
                if (candidateRank < bestRank)
                {
                    best = lane;
                    bestRank = candidateRank;
                }
            }

            var selected = best ?? throw new InvalidOperationException("A ready key needs an eligible lane.");
            selected.Reserved++;
            return selected;
        }

        internal bool Cancel(QueuedAttempt attempt)
        {
            var lane = this.Find(attempt.Dependency);
            if (lane is null || !lane.Cancel(attempt)) return false;
            --this.Count;
            --lane.Count;
            if (lane.Count == 0 && lane.Reserved == 0)
            {
                this.RemoveEmptyLane(lane);
            }
            else
            {
                lane.CompactAfterCancel();
            }

            return true;
        }

        internal QueuedAttempt Any() => this.lanes.First(lane => lane.Count > 0).Any();

        internal int CancelMatching(CallerRelay? relay, LocalPool ownerPool)
        {
            int cancelled = 0;
            for (int i = this.lanes.Count - 1; i >= 0; i--)
            {
                var lane = this.lanes[i];
                int laneCancelled = lane.CancelMatching(relay, ownerPool);
                if (laneCancelled == 0) continue;
                lane.Count -= laneCancelled;
                this.Count -= laneCancelled;
                cancelled += laneCancelled;
                if (lane.Count == 0 && lane.Reserved == 0)
                {
                    this.lanes.RemoveAt(i);
                    if (ReferenceEquals(this.nullDependencyLane, lane))
                    {
                        this.nullDependencyLane = null;
                    }

                    this.RecycleNullLane(lane);
                }
                else
                {
                    lane.CompactAfterBatchCancel(laneCancelled);
                }
            }

            return cancelled;
        }

        internal void Claim(DequeueLane lane)
        {
            --this.Count;
            --lane.Count;
            this.ReturnReservation(lane);
        }

        internal void ReturnReservation(DequeueLane lane)
        {
            --lane.Reserved;
            if (lane.Reserved == 0 && lane.Count == 0)
            {
                this.RemoveEmptyLane(lane);
            }
        }

        internal void ReleaseIdleLanes(LocalPool ownerPool)
        {
            if (this.idleNullLane is { } idle)
            {
                this.idleNullLane = null;
                ownerPool.ReturnNullLane(idle);
            }

            if (this.nullDependencyLane is { } activeNull && activeNull.Count == 0 && activeNull.Reserved == 0)
            {
                this.lanes.Remove(activeNull);
                this.nullDependencyLane = null;
                ownerPool.ReturnNullLane(activeNull);
            }
        }

        private void RemoveEmptyLane(DequeueLane lane)
        {
            this.lanes.Remove(lane);
            if (ReferenceEquals(this.nullDependencyLane, lane))
            {
                this.nullDependencyLane = null;
            }

            this.RecycleNullLane(lane);
        }

        private void RecycleNullLane(DequeueLane lane)
        {
            if (lane.Dependency is null)
            {
                if (this.idleNullLane is { } previous && !ReferenceEquals(previous, lane))
                {
                    pool.ReturnNullLane(previous);
                }

                lane.ResetIdle(retainSinglePage: false);
                this.idleNullLane = lane;
            }
        }

        private DequeueLane? Find(LocalDependency? dependency)
        {
            if (dependency is null)
            {
                return this.nullDependencyLane;
            }

            for (int i = 0; i < this.lanes.Count; i++)
            {
                var lane = this.lanes[i];
                if (lane.Dependency == dependency) return lane;
            }

            return null;
        }
    }

    private sealed class DequeueLane
    {
        private const int PageShift = 8;
        private const int PageSize = 1 << PageShift;
        private const int PageMask = PageSize - 1;
        private const int MaxRetainedIdlePages = 4;
        private const int StackBatchThreshold = 64;

        private readonly int stripes;
        private readonly PriorityQueueStripeAllocation allocation;
        private readonly Lock slotGate = new();
        private QueuedAttempt?[][] pages = [new QueuedAttempt?[PageSize]];
        private int pageCount = 1;
        private int nextSlot;
        private int abortSlot;
        private int cancellations;
        private ConcurrentPriorityQueue<int, DispatchRank>.WorkerSession producerSession;

        internal DequeueLane(LocalDependency? dependency, int stripes, PriorityQueueStripeAllocation allocation, bool arenaPooled)
        {
            this.Dependency = dependency;
            this.stripes = stripes;
            this.allocation = allocation;
            this.IsArenaPooled = arenaPooled;
            var created = Create(stripes, allocation);
            this.Queue = created;
            this.producerSession = created.CreateSession();
        }

        internal LocalDependency? Dependency { get; }

        internal int Stripes => this.stripes;

        internal bool IsArenaPooled { get; }

        internal ConcurrentPriorityQueue<int, DispatchRank> Queue { get; private set; }

        internal int Count { get; set; }

        internal int Reserved { get; set; }

        internal int Available => this.Dependency?.IsAvailable == false ? 0 : Math.Max(0, this.Count - this.Reserved);

        internal void Add(QueuedAttempt attempt)
        {
            int slot;
            using (this.slotGate.EnterScope())
            {
                this.EnsureSlotHeadroomLocked(this.Count + 1);
                slot = this.AllocateSlotLocked(attempt);
            }

            this.producerSession.Enqueue(slot, attempt.Rank);
        }

        internal void AddConcurrent(QueuedAttempt attempt, int liveOccupiedUpperBound)
        {
            int slot;
            ConcurrentPriorityQueue<int, DispatchRank> targetQueue;
            using (this.slotGate.EnterScope())
            {
                this.EnsureSlotHeadroomLocked(liveOccupiedUpperBound);
                slot = this.AllocateSlotLocked(attempt);
                targetQueue = this.Queue;
            }

            targetQueue.Enqueue(slot, attempt.Rank);
        }

        internal void AddRange(ReadOnlySpan<QueuedAttempt> attempts)
        {
            if (attempts.Length == 1)
            {
                this.Add(attempts[0]);
                return;
            }

            if (attempts.Length <= StackBatchThreshold)
            {
                Span<(int Element, DispatchRank Priority)> stackPairs = stackalloc (int, DispatchRank)[attempts.Length];
                using (this.slotGate.EnterScope())
                {
                    this.EnsureSlotHeadroomLocked(this.Count + attempts.Length);
                    for (int i = 0; i < attempts.Length; i++)
                    {
                        var item = attempts[i];
                        int slot = this.AllocateSlotLocked(item);
                        stackPairs[i] = (slot, item.Rank);
                    }
                }

                this.Queue.EnqueueRange(stackPairs);
                return;
            }

            var rented = System.Buffers.ArrayPool<(int Element, DispatchRank Priority)>.Shared.Rent(attempts.Length);
            try
            {
                var span = rented.AsSpan(0, attempts.Length);
                using (this.slotGate.EnterScope())
                {
                    this.EnsureSlotHeadroomLocked(this.Count + attempts.Length);
                    for (int i = 0; i < attempts.Length; i++)
                    {
                        var item = attempts[i];
                        int slot = this.AllocateSlotLocked(item);
                        span[i] = (slot, item.Rank);
                    }
                }

                this.Queue.EnqueueRange(span);
            }
            finally
            {
                System.Buffers.ArrayPool<(int Element, DispatchRank Priority)>.Shared.Return(rented);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void EnsureSlotHeadroomLocked(int requiredLiveItems)
        {
            while (requiredLiveItems > (this.pageCount << (PageShift - 1)))
            {
                this.AppendPageLocked();
            }
        }

        private void AppendPageLocked()
        {
            int currentPages = this.pageCount;
            if ((long)(currentPages + 1) * PageSize > Array.MaxLength)
            {
                throw new InvalidOperationException("The lane reached the maximum array length.");
            }

            var table = this.pages;
            if (currentPages == table.Length)
            {
                var expanded = new QueuedAttempt?[table.Length * 2][];
                Array.Copy(table, expanded, currentPages);
                Volatile.Write(ref this.pages, expanded);
                table = expanded;
            }

            table[currentPages] = new QueuedAttempt?[PageSize];
            Volatile.Write(ref this.pageCount, currentPages + 1);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int AllocateSlotLocked(QueuedAttempt attempt)
        {
            var table = this.pages;
            int capacity = this.pageCount << PageShift;
            int cursor = this.nextSlot;
            if ((uint)cursor >= (uint)capacity)
            {
                cursor = 0;
            }

            for (int probed = 0; probed < capacity; probed++)
            {
                var page = table[cursor >> PageShift]!;
                int offset = cursor & PageMask;
                if (Volatile.Read(ref page[offset]) is null)
                {
                    int next = cursor + 1;
                    this.nextSlot = next == capacity ? 0 : next;
                    attempt.LaneSlot = cursor;
                    Volatile.Write(ref page[offset], attempt);
                    return cursor;
                }

                if (++cursor == capacity)
                {
                    cursor = 0;
                }
            }

            int appendedSlot = capacity;
            this.AppendPageLocked();
            table = this.pages;
            var freshPage = table[appendedSlot >> PageShift]!;
            this.nextSlot = appendedSlot + 1;
            attempt.LaneSlot = appendedSlot;
            Volatile.Write(ref freshPage[0], attempt);
            return appendedSlot;
        }

        // A late cancellation can refer to an old lane whose replacement has fewer slots.
        internal bool Cancel(QueuedAttempt attempt) =>
            attempt.LaneSlot >= 0 && this.Take(attempt.LaneSlot, attempt.Rank) is not null;

        // A cancelled entry can outlive its slot. The admission sequence identifies the occupant that
        // the heap entry may claim. Fixed-size pages keep Take lock-free even during concurrent page growth.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal QueuedAttempt? Take(int slot, DispatchRank rank)
        {
            var table = Volatile.Read(ref this.pages);
            int pageIndex = slot >> PageShift;
            if ((uint)pageIndex >= (uint)table.Length) return null;
            var page = Volatile.Read(ref table[pageIndex]);
            if (page is null) return null;
            ref var cell = ref page[slot & PageMask];
            var attempt = Volatile.Read(ref cell);
            if (attempt is null || attempt.Rank.AdmissionSequence != rank.AdmissionSequence) return null;
            return Interlocked.CompareExchange(ref cell, null, attempt) == attempt ? attempt : null;
        }

        // Only pool abort enumerates tickets, after new admissions have stopped.
        internal QueuedAttempt Any()
        {
            var table = this.pages;
            int capacity = this.pageCount << PageShift;
            while (this.abortSlot < capacity)
            {
                var candidate = Volatile.Read(ref table[this.abortSlot >> PageShift]![this.abortSlot & PageMask]);
                if (candidate is not null)
                {
                    return candidate;
                }

                ++this.abortSlot;
            }

            throw new InvalidOperationException("Expected at least one queued attempt in non-empty lane.");
        }

        internal int CancelMatching(CallerRelay? relay, LocalPool pool)
        {
            if (this.Count == 0) return 0;
            int cancelled = 0;
            var table = this.pages;
            int activePages = this.pageCount;
            for (int p = 0; p < activePages; p++)
            {
                var page = table[p]!;
                int baseSlot = p << PageShift;
                for (int offset = 0; offset < PageSize; offset++)
                {
                    if (Volatile.Read(ref page[offset]) is { } attempt && (relay is null || attempt.CallerRelay == relay) &&
                        this.Take(baseSlot + offset, attempt.Rank) is not null)
                    {
                        ++cancelled;
                        pool.FinalizeCancelledAttempt(attempt);
                    }
                }
            }

            return cancelled;
        }

        internal DispatchRank NextAvailableRank()
        {
            var table = this.pages;
            int activePages = this.pageCount;
            if (this.Reserved == 0)
            {
                DispatchRank best = default;
                bool any = false;
                for (int p = 0; p < activePages; p++)
                {
                    var page = table[p]!;
                    for (int offset = 0; offset < PageSize; offset++)
                    {
                        var item = Volatile.Read(ref page[offset]);
                        if (item is null) continue;
                        if (!any || item.Rank < best)
                        {
                            best = item.Rank;
                            any = true;
                        }
                    }
                }

                return any ? best : throw new InvalidOperationException("An available lane needs a queued ticket.");
            }

            var ranks = new List<DispatchRank>(this.Count);
            for (int p = 0; p < activePages; p++)
            {
                var page = table[p]!;
                for (int offset = 0; offset < PageSize; offset++)
                {
                    var item = Volatile.Read(ref page[offset]);
                    if (item is not null) ranks.Add(item.Rank);
                }
            }

            ranks.Sort();
            return ranks[this.Reserved];
        }

        // Bound cancelled IDs even while dispatch is paused. In-flight readers of the old
        // generation must retry against the replacement before committing a claim.
        internal void CompactAfterCancel()
        {
            if (++this.cancellations < Math.Max(256, this.Count)) return;
            this.RebuildQueue();
        }

        internal void CompactAfterBatchCancel(int cancelledCount)
        {
            this.cancellations += cancelledCount;
            if (this.cancellations < Math.Max(256, this.Count)) return;
            this.RebuildQueue();
        }

        private void RebuildQueue()
        {
            var replacement = Create(this.stripes, this.allocation);
            if (this.Count > 0)
            {
                var table = this.pages;
                int activePages = this.pageCount;
                var rented = System.Buffers.ArrayPool<(int Element, DispatchRank Priority)>.Shared.Rent(Math.Max(this.Count, PageSize));
                try
                {
                    int count = 0;
                    for (int p = 0; p < activePages; p++)
                    {
                        var page = table[p]!;
                        for (int offset = 0; offset < PageSize; offset++)
                        {
                            var item = Volatile.Read(ref page[offset]);
                            if (item is null) continue;
                            if (count == rented.Length)
                            {
                                var larger = System.Buffers.ArrayPool<(int Element, DispatchRank Priority)>.Shared.Rent(rented.Length * 2);
                                Array.Copy(rented, larger, count);
                                System.Buffers.ArrayPool<(int Element, DispatchRank Priority)>.Shared.Return(rented);
                                rented = larger;
                            }

                            rented[count++] = (item.LaneSlot, item.Rank);
                        }
                    }

                    if (count > 0)
                    {
                        replacement.EnqueueRange(rented.AsSpan(0, count));
                    }
                }
                finally
                {
                    System.Buffers.ArrayPool<(int Element, DispatchRank Priority)>.Shared.Return(rented);
                }
            }

            this.Queue = replacement;
            this.producerSession = replacement.CreateSession();
            this.cancellations = 0;
        }

        private static ConcurrentPriorityQueue<int, DispatchRank> Create(int stripes, PriorityQueueStripeAllocation allocation) =>
            ConcurrentPriorityQueue<int, DispatchRank>.Create(new()
            {
                StripeCount = stripes,
                BufferCapacity = stripes > 1 ? null : 0,
                LocalityMode = PriorityQueueLocalityMode.Auto,
                StripeAllocation = allocation,
            });

        internal void ResetIdle(bool retainSinglePage)
        {
            this.nextSlot = 0;
            this.abortSlot = 0;
            int maxPages = retainSinglePage ? 1 : MaxRetainedIdlePages;
            if (this.pageCount > maxPages)
            {
                Array.Clear(this.pages, maxPages, this.pageCount - maxPages);
                this.pageCount = maxPages;
            }

            if (this.cancellations > 0 || !this.Queue.IsEmpty)
            {
                this.Queue.Clear();
                this.cancellations = 0;
            }
        }
    }

    internal static object CreateValueSlab<TRequest, TResult>() => new ValueAttemptSlab<TRequest, TResult>();

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static Guid NextEphemeralGuid() => FastEphemeralGuid.NewGuid();

    private static class FastEphemeralGuid
    {
        private const uint BatchSize = 4096;
        private static readonly ulong SeedLo;
        private static readonly ulong SeedHi;
        private static ulong globalCounter = 1;

        [ThreadStatic]
        private static ulong localNext;

        [ThreadStatic]
        private static uint localRemaining;

        static FastEphemeralGuid()
        {
            Span<byte> randomBytes = stackalloc byte[16];
            RandomNumberGenerator.Fill(randomBytes);
            SeedLo = MemoryMarshal.Read<ulong>(randomBytes[..8]);
            SeedHi = MemoryMarshal.Read<ulong>(randomBytes[8..]);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static Guid NewGuid()
        {
            uint rem = localRemaining;
            if (rem == 0)
            {
                return AllocateBatchAndNext();
            }

            localRemaining = rem - 1;
            ulong seq = localNext++;
            return Encode(seq);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static Guid AllocateBatchAndNext()
        {
            ulong start = Interlocked.Add(ref globalCounter, BatchSize) - BatchSize;
            localNext = start + 1;
            localRemaining = BatchSize - 1;
            return Encode(start);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static Guid Encode(ulong seq)
        {
            ulong lo = Mix(seq) ^ SeedLo;
            ulong hiRaw = Mix(unchecked(seq + 0x9e3779b97f4a7c15UL)) ^ SeedHi;
            ulong hi = (hiRaw & ~0xC000_0000_0000_F000UL) | 0x8000_0000_0000_8000UL;
            RawGuid raw = new() { Lo = lo, Hi = hi };
            return Unsafe.BitCast<RawGuid, Guid>(raw);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static ulong Mix(ulong value)
        {
            unchecked
            {
                value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9UL;
                value = (value ^ (value >> 27)) * 0x94d049bb133111ebUL;
                return value ^ (value >> 31);
            }
        }

        [StructLayout(LayoutKind.Sequential)]
        private struct RawGuid
        {
            internal ulong Lo;
            internal ulong Hi;
        }
    }

    private sealed class ValueAttemptSlab<TRequest, TResult>
    {
        private const int StripeCount = 64;
        private const int PerStripeCapacity = 16;
        private readonly SlabStripe[] stripes;
        private ulong nonEmptyMask;

        internal ValueAttemptSlab()
        {
            this.stripes = new SlabStripe[StripeCount];
            for (int i = 0; i < StripeCount; i++)
            {
                this.stripes[i].Gate = new Lock();
                this.stripes[i].Items = new PooledValueAttempt<TRequest, TResult>?[PerStripeCapacity];
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal PooledValueAttempt<TRequest, TResult> Rent(LocalPool pool, TenantQueue? tenant, KeyQueue? key,
            FastTenantQueue? fastTenant, DispatchRank rank, LocalDispatchRequest<TRequest> request,
            Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler, long queuedAt,
            CancellationToken cancellationToken = default)
        {
            int stripe = (int)((uint)(Environment.CurrentManagedThreadId * -1640531527) >> 26);
            PooledValueAttempt<TRequest, TResult>? instance = this.TryPopFrom(stripe) ?? this.RentSlow(pool, stripe);
            instance.Initialize(pool, tenant, key, fastTenant, rank, request, handler, queuedAt, cancellationToken);
            return instance;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private PooledValueAttempt<TRequest, TResult> RentSlow(LocalPool pool, int stripe)
        {
            ulong mask = Volatile.Read(ref this.nonEmptyMask);
            while (mask != 0)
            {
                ulong rotated = BitOperations.RotateRight(mask, stripe);
                int donor = (BitOperations.TrailingZeroCount(rotated) + stripe) & (StripeCount - 1);
                if (this.TryPopFrom(donor) is { } stolen)
                {
                    stolen.HomeStripe = (byte)stripe;
                    return stolen;
                }

                mask &= ~(1UL << donor);
            }

            return new PooledValueAttempt<TRequest, TResult>(pool, this, (byte)stripe);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private PooledValueAttempt<TRequest, TResult>? TryPopFrom(int stripe)
        {
            ref var slot = ref this.stripes[stripe];
            if (Volatile.Read(ref slot.Count) == 0)
            {
                return null;
            }

            using (slot.Gate.EnterScope())
            {
                int count = slot.Count;
                if (count == 0)
                {
                    return null;
                }

                int top = count - 1;
                var item = slot.Items[top];
                slot.Items[top] = null;
                slot.Count = top;
                if (top == 0)
                {
                    Interlocked.And(ref this.nonEmptyMask, ~(1UL << stripe));
                }

                return item;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void Return(PooledValueAttempt<TRequest, TResult> attempt)
        {
            int home = attempt.HomeStripe;
            if (this.TryPushTo(home, attempt))
            {
                return;
            }

            int localStripe = (int)((uint)(Environment.CurrentManagedThreadId * -1640531527) >> 26);
            if (localStripe != home)
            {
                this.TryPushTo(localStripe, attempt);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryPushTo(int stripe, PooledValueAttempt<TRequest, TResult> attempt)
        {
            ref var slot = ref this.stripes[stripe];
            if (Volatile.Read(ref slot.Count) >= PerStripeCapacity)
            {
                return false;
            }

            using (slot.Gate.EnterScope())
            {
                int count = slot.Count;
                if (count >= PerStripeCapacity)
                {
                    return false;
                }

                slot.Items[count] = attempt;
                slot.Count = count + 1;
                if (count == 0)
                {
                    Interlocked.Or(ref this.nonEmptyMask, 1UL << stripe);
                }

                return true;
            }
        }

        [StructLayout(LayoutKind.Sequential)]
        private struct SlabStripe
        {
            internal Lock Gate;
            internal PooledValueAttempt<TRequest, TResult>?[] Items;
            internal int Count;
            private readonly long pad0;
            private readonly long pad1;
            private readonly long pad2;
            private readonly long pad3;
            private readonly long pad4;
            private readonly long pad5;
        }
    }

    private sealed class PooledValueAttempt<TRequest, TResult> : QueuedAttempt, IValueTaskSource<TResult>
    {
        private readonly ValueAttemptSlab<TRequest, TResult> slab;
        private ManualResetValueTaskSourceCore<TResult> core;
        private LocalDispatchRequest<TRequest>? request;
        private Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>>? handler;
        private CancellationToken callerToken;
        private long queuedAt;
        private int claimToken = -1;

        internal PooledValueAttempt(LocalPool pool, ValueAttemptSlab<TRequest, TResult> slab, byte homeStripe)
            : base(pool, null, null, default)
        {
            this.slab = slab;
            this.HomeStripe = homeStripe;
            this.core.RunContinuationsAsynchronously = true;
        }

        internal override string QueuedTenant => this.request!.Tenant;

        internal byte HomeStripe { get; set; }

        internal LocalValueTicket<TResult> ValueTicket =>
            new(this.WorkId, new ValueTask<TResult>(this, this.core.Version));

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void Initialize(LocalPool pool, TenantQueue? tenant, KeyQueue? key,
            FastTenantQueue? fastTenant, DispatchRank rank, LocalDispatchRequest<TRequest> request,
            Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler, long queuedAt,
            CancellationToken cancellationToken)
        {
            this.ResetForReuse(pool, tenant, key, fastTenant, rank);
            this.request = request;
            this.handler = handler;
            this.queuedAt = queuedAt;
            if (cancellationToken.CanBeCanceled)
            {
                this.callerToken = cancellationToken;
            }

            Volatile.Write(ref this.claimToken, (ushort)this.core.Version);
        }

        internal override void Cancel()
        {
            var tok = this.callerToken;
            this.callerToken = default;
            this.request = null;
            this.handler = null;
            this.core.SetException(tok.CanBeCanceled ? new OperationCanceledException(tok) : new OperationCanceledException());
        }

        internal override ValueTask RunAsync(CancellationToken abort, CancellationToken workerShutdown = default)
        {
            if (this.callerToken.CanBeCanceled || this.CallerRelay is not null)
            {
                return this.RunCancellableAsync(abort, workerShutdown);
            }

            var pool = this.Pool;
            var req = this.request!;
            var fn = this.handler!;
            long enqueuedAt = this.queuedAt;
            Guid workId = this.WorkId;
            this.request = null;
            this.handler = null;

            if (abort.IsCancellationRequested)
            {
                ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Abandoned);
                this.core.SetException(new OperationCanceledException(abort));
                return ValueTask.CompletedTask;
            }

            bool measureTime = ExecutionTelemetry.QueueWaitEnabled || ExecutionTelemetry.HandlerDurationEnabled;
            var clock = measureTime ? pool.Clock : null;
            long started = clock is not null ? clock.GetTimestamp() : 0;
            if (clock is not null)
            {
                ExecutionTelemetry.StartHandler(req.Class, clock.GetElapsedTime(enqueuedAt, started));
            }
            else
            {
                ExecutionTelemetry.StartAttemptFast();
            }

            this.AttemptCount = 1;
            try
            {
                var context = new JobAttemptContext(
                    req.Tenant, req.InvocationId, FastEphemeralGuid.NewGuid(), req.EffectId ?? req.InvocationId, req.Operation)
                {
                    WorkId = workId,
                    ActivationId = req.ActivationId,
                    Executable = req.Executable,
                    ResultSnapshot = req.ResultSnapshot,
                    StepMemoizer = pool.StepMemoizer,
                };
                var pendingTask = fn(context, req.Input, abort);
                if (!pendingTask.IsCompletedSuccessfully)
                {
                    return this.AwaitHandlerAsync(pendingTask, clock, started, abort, default, null, null, 0);
                }

                TResult result = pendingTask.Result;
                if (abort.IsCancellationRequested)
                {
                    TimeSpan? cancelElapsed = clock?.GetElapsedTime(started);
                    ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Canceled, cancelElapsed);
                    this.core.SetException(new OperationCanceledException(abort));
                    return ValueTask.CompletedTask;
                }

                if (clock is not null)
                {
                    ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Succeeded, clock.GetElapsedTime(started));
                }
                else
                {
                    ExecutionTelemetry.FinishSucceededFast();
                }

                this.core.SetResult(result);
                return ValueTask.CompletedTask;
            }
            catch (Exception failure)
            {
                this.CompleteFailure(failure, clock, started, abort, default);
                return ValueTask.CompletedTask;
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private ValueTask RunCancellableAsync(CancellationToken abort, CancellationToken workerShutdown)
        {
            var pool = this.Pool;
            var req = this.request!;
            var fn = this.handler!;
            long enqueuedAt = this.queuedAt;
            Guid workId = this.WorkId;
            var caller = this.callerToken;
            var relay = this.CallerRelay;
            byte relayShard = this.RelayShard;
            this.request = null;
            this.handler = null;
            this.callerToken = default;
            this.CallerRelay = null;
            this.RelayShard = 0;

            if (abort.IsCancellationRequested || caller.IsCancellationRequested)
            {
                relay?.Release(relayShard);
                bool abandoned = abort.IsCancellationRequested && !caller.IsCancellationRequested;
                ExecutionTelemetry.Finish(abandoned ? ExecutionTelemetry.Terminal.Abandoned : ExecutionTelemetry.Terminal.Canceled);
                this.core.SetException(new OperationCanceledException(caller.IsCancellationRequested ? caller : abort));
                return ValueTask.CompletedTask;
            }

            bool measureTime = ExecutionTelemetry.QueueWaitEnabled || ExecutionTelemetry.HandlerDurationEnabled;
            var clock = measureTime ? pool.Clock : null;
            long started = clock is not null ? clock.GetTimestamp() : 0;
            if (clock is not null)
            {
                ExecutionTelemetry.StartHandler(req.Class, clock.GetElapsedTime(enqueuedAt, started));
            }
            else
            {
                ExecutionTelemetry.StartAttemptFast();
            }

            this.AttemptCount = 1;
            CancellationTokenSource? linkedSignal = null;
            CancellationToken handlerToken;
            if (relay is not null)
            {
                handlerToken = relay.Token;
            }
            else if (!caller.CanBeCanceled)
            {
                handlerToken = abort;
            }
            else
            {
                var shutdownSignal = workerShutdown.CanBeCanceled ? workerShutdown : abort;
                linkedSignal = CancellationTokenSource.CreateLinkedTokenSource(caller, shutdownSignal);
                handlerToken = linkedSignal.Token;
            }

            try
            {
                if (abort.IsCancellationRequested || caller.IsCancellationRequested)
                {
                    linkedSignal?.Dispose();
                    linkedSignal = null;
                    relay?.Release(relayShard);
                    relay = null;
                    TimeSpan? cancelElapsed = clock?.GetElapsedTime(started);
                    ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Canceled, cancelElapsed);
                    this.core.SetException(new OperationCanceledException(caller.IsCancellationRequested ? caller : abort));
                    return ValueTask.CompletedTask;
                }

                var context = new JobAttemptContext(
                    req.Tenant, req.InvocationId, FastEphemeralGuid.NewGuid(), req.EffectId ?? req.InvocationId, req.Operation)
                {
                    WorkId = workId,
                    ActivationId = req.ActivationId,
                    Executable = req.Executable,
                    ResultSnapshot = req.ResultSnapshot,
                    StepMemoizer = pool.StepMemoizer,
                };
                var pendingTask = fn(context, req.Input, handlerToken);
                if (!pendingTask.IsCompletedSuccessfully)
                {
                    return this.AwaitHandlerAsync(pendingTask, clock, started, abort, caller, linkedSignal, relay, relayShard);
                }

                TResult result = pendingTask.Result;
                linkedSignal?.Dispose();
                linkedSignal = null;
                relay?.Release(relayShard);
                relay = null;
                if (abort.IsCancellationRequested || caller.IsCancellationRequested)
                {
                    TimeSpan? cancelElapsed = clock?.GetElapsedTime(started);
                    ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Canceled, cancelElapsed);
                    this.core.SetException(new OperationCanceledException(caller.IsCancellationRequested ? caller : abort));
                    return ValueTask.CompletedTask;
                }

                if (clock is not null)
                {
                    ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Succeeded, clock.GetElapsedTime(started));
                }
                else
                {
                    ExecutionTelemetry.FinishSucceededFast();
                }

                this.core.SetResult(result);
                return ValueTask.CompletedTask;
            }
            catch (Exception failure)
            {
                linkedSignal?.Dispose();
                relay?.Release(relayShard);
                this.CompleteFailure(failure, clock, started, abort, caller);
                return ValueTask.CompletedTask;
            }
        }

        private async ValueTask AwaitHandlerAsync(ValueTask<TResult> pendingTask, TimeProvider? clock, long started,
            CancellationToken abort, CancellationToken caller, CancellationTokenSource? linkedSignal,
            CallerRelay? relay, byte relayShard)
        {
            TResult result = default!;
            Exception? caught = null;
            try
            {
                result = await pendingTask;
            }
            catch (Exception failure)
            {
                caught = failure;
            }
            finally
            {
                linkedSignal?.Dispose();
                relay?.Release(relayShard);
            }

            if (caught is not null)
            {
                this.CompleteFailure(caught, clock, started, abort, caller);
                return;
            }

            if (abort.IsCancellationRequested || caller.IsCancellationRequested)
            {
                TimeSpan? cancelElapsed = clock?.GetElapsedTime(started);
                ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Canceled, cancelElapsed);
                this.core.SetException(new OperationCanceledException(caller.IsCancellationRequested ? caller : abort));
                return;
            }

            if (clock is not null)
            {
                ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Succeeded, clock.GetElapsedTime(started));
            }
            else
            {
                ExecutionTelemetry.FinishSucceededFast();
            }

            this.core.SetResult(result);
        }

        private void CompleteFailure(Exception failure, TimeProvider? clock, long started, CancellationToken abort, CancellationToken caller)
        {
            TimeSpan? elapsed = clock?.GetElapsedTime(started);
            if (caller.IsCancellationRequested || abort.IsCancellationRequested)
            {
                ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Canceled, elapsed);
                this.core.SetException(new OperationCanceledException(caller.IsCancellationRequested ? caller : abort));
                return;
            }

            ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Failed, elapsed);
            this.core.SetException(failure);
        }

        TResult IValueTaskSource<TResult>.GetResult(short token)
        {
            if (this.core.GetStatus(token) == ValueTaskSourceStatus.Pending)
            {
                throw new InvalidOperationException("The local value-task attempt has not completed.");
            }

            int expected = (ushort)token;
            if (Interlocked.CompareExchange(ref this.claimToken, -1, expected) != expected)
            {
                throw new InvalidOperationException("The local value-task ticket has already been consumed.");
            }

            try
            {
                return this.core.GetResult(token);
            }
            finally
            {
                this.core.Reset();
                if (this.callerToken.CanBeCanceled)
                {
                    this.callerToken = default;
                }

                this.ClearForSlabReturn();
                this.slab.Return(this);
            }
        }

        ValueTaskSourceStatus IValueTaskSource<TResult>.GetStatus(short token) => this.core.GetStatus(token);

        void IValueTaskSource<TResult>.OnCompleted(Action<object?> continuation, object? state, short token,
            ValueTaskSourceOnCompletedFlags flags) => this.core.OnCompleted(continuation, state, token, flags);
    }

    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct PaddedCounter
    {
        [FieldOffset(0)]
        internal int Value;
    }

    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct PaddedUlong
    {
        [FieldOffset(0)]
        internal ulong Value;
    }

    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct PaddedFastGuard
    {
        [FieldOffset(0)]
        internal int ActiveReaders;
    }

#if NET11_0_OR_GREATER
    private readonly record struct DirectTenantReserved;

    private readonly record struct DirectTenantBusy;

    private readonly record struct DirectTenantRetired;

    [Union]
    private readonly struct DirectTenantResult
    {
        private readonly byte state;

        public DirectTenantResult(DirectTenantReserved value) => this.state = 0;

        public DirectTenantResult(DirectTenantBusy value) => this.state = 1;

        public DirectTenantResult(DirectTenantRetired value) => this.state = 2;

        public object Value => this.state switch
        {
            0 => default(DirectTenantReserved),
            1 => default(DirectTenantBusy),
            _ => default(DirectTenantRetired),
        };

        public bool HasValue => true;

        internal static DirectTenantResult Reserved => new(default(DirectTenantReserved));

        internal static DirectTenantResult Busy => new(default(DirectTenantBusy));

        internal static DirectTenantResult Retired => new(default(DirectTenantRetired));

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out DirectTenantReserved value)
        {
            value = default;
            return this.state == 0;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out DirectTenantBusy value)
        {
            value = default;
            return this.state == 1;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out DirectTenantRetired value)
        {
            value = default;
            return this.state == 2;
        }
    }

    private readonly record struct TenantReserveAccepted;

    private readonly record struct TenantReserveFull;

    private readonly record struct TenantReserveRetired;

    [Union]
    private readonly struct TenantReserveResult
    {
        private readonly byte state;

        public TenantReserveResult(TenantReserveAccepted value) => this.state = 0;

        public TenantReserveResult(TenantReserveFull value) => this.state = 1;

        public TenantReserveResult(TenantReserveRetired value) => this.state = 2;

        public object Value => this.state switch
        {
            0 => default(TenantReserveAccepted),
            1 => default(TenantReserveFull),
            _ => default(TenantReserveRetired),
        };

        public bool HasValue => true;

        internal static TenantReserveResult Accepted => new(default(TenantReserveAccepted));

        internal static TenantReserveResult TenantFull => new(default(TenantReserveFull));

        internal static TenantReserveResult Retired => new(default(TenantReserveRetired));

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out TenantReserveAccepted value)
        {
            value = default;
            return this.state == 0;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out TenantReserveFull value)
        {
            value = default;
            return this.state == 1;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out TenantReserveRetired value)
        {
            value = default;
            return this.state == 2;
        }
    }
#else
    private enum DirectTenantResult
    {
        Reserved,
        Busy,
        Retired,
    }

    private enum TenantReserveResult
    {
        Accepted,
        TenantFull,
        Retired,
    }
#endif

    private sealed class FastTenantQueue
    {
        private const ulong CountMask = 0x7FFF_FFFFUL;
        private const ulong RetiredBit = 1UL << 63;

        private ConcurrentPriorityQueue<int, DispatchRank>? priorityQueue;
        private ShardedAttemptTable? prioritySlots;
        private int priorityCancellations;
        private FifoStripe[]? fifoStripes;
        private readonly int stripeMask;
        private readonly bool isFifo;
        private ulong occupiedMask;
        private PaddedUlong packedCounts;

        internal FastTenantQueue(string name, int stripeCount, bool isFifo)
        {
            this.Name = name;
            this.isFifo = isFifo;
            this.stripeMask = stripeCount - 1;
        }

        internal string Name { get; }

        internal PaddedCounter ReservedPending;

        internal int ActiveCount => UnpackActive(Volatile.Read(ref this.packedCounts.Value));

        internal int PublishedPendingCount => UnpackPending(Volatile.Read(ref this.packedCounts.Value));

        internal bool HasPriorityTopArenaForTest => Volatile.Read(ref this.priorityQueue)?.HasTopArena ?? false;

        internal bool IsRetired => (Volatile.Read(ref this.packedCounts.Value) & RetiredBit) != 0;

        internal bool IsIdle =>
            Volatile.Read(ref this.packedCounts.Value) == 0UL &&
            Volatile.Read(ref this.ReservedPending.Value) == 0;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool IsEligibleForPop(int perTenantCap, bool enforceCap)
        {
            ulong s = Volatile.Read(ref this.packedCounts.Value);
            return (s & RetiredBit) == 0 && UnpackPending(s) > 0 && (!enforceCap || UnpackActive(s) < perTenantCap);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int UnpackPending(ulong s) => (int)(s & CountMask);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int UnpackActive(ulong s) => (int)((s >> 32) & CountMask);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static ulong PackCounts(int pending, int active) => ((ulong)(uint)active << 32) | (uint)pending;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int BlockedFor(int pending, int active, int perTenantCap) => active >= perTenantCap ? pending : 0;

        internal bool TryRetireIdle()
        {
            if (Volatile.Read(ref this.packedCounts.Value) != 0UL ||
                Interlocked.CompareExchange(ref this.ReservedPending.Value, -1, 0) != 0)
            {
                return false;
            }

            if (Interlocked.CompareExchange(ref this.packedCounts.Value, RetiredBit, 0UL) == 0UL)
            {
                if (this.priorityQueue is { } queue && (!queue.IsEmpty || Volatile.Read(ref this.priorityCancellations) > 0))
                {
                    queue.Clear();
                    Volatile.Write(ref this.priorityCancellations, 0);
                }

                return true;
            }

            Interlocked.Exchange(ref this.ReservedPending.Value, 0);
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal TenantReserveResult TryIncrementReservedPending(int ceiling)
        {
            int cur = Volatile.Read(ref this.ReservedPending.Value);
            while (cur >= 0 && cur < ceiling)
            {
                int obs = Interlocked.CompareExchange(ref this.ReservedPending.Value, cur + 1, cur);
                if (obs == cur)
                {
                    return TenantReserveResult.Accepted;
                }

                cur = obs;
            }

            return cur < 0 ? TenantReserveResult.Retired : TenantReserveResult.TenantFull;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal DirectTenantResult TryIncrementActiveForDirectStart(int perTenantCap, bool enforceCap)
        {
            ulong s = Volatile.Read(ref this.packedCounts.Value);
            while (true)
            {
                if ((s & RetiredBit) != 0)
                {
                    return DirectTenantResult.Retired;
                }

                int p = UnpackPending(s);
                int a = UnpackActive(s);
                if (p != 0 || (enforceCap && a >= perTenantCap))
                {
                    return DirectTenantResult.Busy;
                }

                ulong next = PackCounts(0, a + 1);
                ulong obs = Interlocked.CompareExchange(ref this.packedCounts.Value, next, s);
                if (obs == s)
                {
                    return DirectTenantResult.Reserved;
                }

                s = obs;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool TryIncrementActiveForPop(int perTenantCap, bool enforceCap)
        {
            ulong s = Volatile.Read(ref this.packedCounts.Value);
            while (true)
            {
                if ((s & RetiredBit) != 0)
                {
                    return false;
                }

                int p = UnpackPending(s);
                int a = UnpackActive(s);
                if (p <= 0 || (enforceCap && a >= perTenantCap))
                {
                    return false;
                }

                int nextA = a + 1;
                ulong next = PackCounts(p, nextA);
                ulong obs = Interlocked.CompareExchange(ref this.packedCounts.Value, next, s);
                if (obs == s)
                {
                    int deltaBlocked = BlockedFor(p, nextA, perTenantCap) - BlockedFor(p, a, perTenantCap);
                    if (deltaBlocked != 0)
                    {
                        ExecutionTelemetry.ChangeBlocked(deltaBlocked);
                    }

                    return true;
                }

                s = obs;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool DecrementActive(int perTenantCap)
        {
            ulong s = Volatile.Read(ref this.packedCounts.Value);
            while (true)
            {
                int p = UnpackPending(s);
                int a = UnpackActive(s);
                int nextA = a - 1;
                ulong next = PackCounts(p, nextA);
                ulong obs = Interlocked.CompareExchange(ref this.packedCounts.Value, next, s);
                if (obs == s)
                {
                    int deltaBlocked = BlockedFor(p, nextA, perTenantCap) - BlockedFor(p, a, perTenantCap);
                    if (deltaBlocked != 0)
                    {
                        ExecutionTelemetry.ChangeBlocked(deltaBlocked);
                    }

                    return p == 0 && nextA == 0 && Volatile.Read(ref this.ReservedPending.Value) == 0;
                }

                s = obs;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void IncrementPublishedPending(int perTenantCap)
        {
            ulong s = Volatile.Read(ref this.packedCounts.Value);
            while (true)
            {
                int p = UnpackPending(s);
                int a = UnpackActive(s);
                int nextP = p + 1;
                ulong next = PackCounts(nextP, a);
                ulong obs = Interlocked.CompareExchange(ref this.packedCounts.Value, next, s);
                if (obs == s)
                {
                    int deltaBlocked = BlockedFor(nextP, a, perTenantCap) - BlockedFor(p, a, perTenantCap);
                    if (deltaBlocked != 0)
                    {
                        ExecutionTelemetry.ChangeBlocked(deltaBlocked);
                    }

                    return;
                }

                s = obs;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool DecrementPublishedPending(int count, int perTenantCap)
        {
            ulong s = Volatile.Read(ref this.packedCounts.Value);
            while (true)
            {
                int p = UnpackPending(s);
                int a = UnpackActive(s);
                int nextP = p - count;
                ulong next = PackCounts(nextP, a);
                ulong obs = Interlocked.CompareExchange(ref this.packedCounts.Value, next, s);
                if (obs == s)
                {
                    int deltaBlocked = BlockedFor(nextP, a, perTenantCap) - BlockedFor(p, a, perTenantCap);
                    if (deltaBlocked != 0)
                    {
                        ExecutionTelemetry.ChangeBlocked(deltaBlocked);
                    }

                    return nextP == 0 && a == 0 && Volatile.Read(ref this.ReservedPending.Value) == 0;
                }

                s = obs;
            }
        }

        internal void EnqueuePriority(QueuedAttempt attempt, int perTenantCap, ref int poolPublishedPending)
        {
            var slots = Volatile.Read(ref this.prioritySlots) ?? this.InitPrioritySlots();
            var queue = Volatile.Read(ref this.priorityQueue) ?? this.InitPriorityQueue();
            attempt.FastTenant = this;
            attempt.FastStripe = 0;
            int slot = slots.AllocateSlot(attempt);
            ExecutionTelemetry.ChangePending(1);
            this.IncrementPublishedPending(perTenantCap);
            Interlocked.Increment(ref poolPublishedPending);
            queue.Enqueue(slot, attempt.Rank);
        }

        internal void EnqueueFifo(int stripe, QueuedAttempt attempt, ref long admissionSequence, int perTenantCap, ref int poolPublishedPending)
        {
            var stripes = Volatile.Read(ref this.fifoStripes) ?? this.InitFifoStripes();
            var bucket = stripes[stripe];
            using (bucket.Gate.EnterScope())
            {
                long seq = Interlocked.Increment(ref admissionSequence);
                attempt.Rank = new DispatchRank(0, seq);
                attempt.FastStripe = (short)stripe;
                attempt.FastTenant = this;
                bool wasEmpty = bucket.Count == 0;
                bucket.Push(attempt);
                if (wasEmpty)
                {
                    Interlocked.Or(ref this.occupiedMask, 1UL << stripe);
                }

                ExecutionTelemetry.ChangePending(1);
                this.IncrementPublishedPending(perTenantCap);
                Interlocked.Increment(ref poolPublishedPending);
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private ConcurrentPriorityQueue<int, DispatchRank> InitPriorityQueue()
        {
            int count = this.stripeMask + 1;
            var created = ConcurrentPriorityQueue<int, DispatchRank>.Create(new()
            {
                StripeCount = count,
                BufferCapacity = count > 1 ? null : 0,
                LocalityMode = PriorityQueueLocalityMode.Auto,
                StripeAllocation = PriorityQueueStripeAllocation.Eager,
            });
            return Interlocked.CompareExchange(ref this.priorityQueue, created, null) ?? created;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private ShardedAttemptTable InitPrioritySlots()
        {
            var created = new ShardedAttemptTable(this.stripeMask + 1);
            return Interlocked.CompareExchange(ref this.prioritySlots, created, null) ?? created;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private FifoStripe[] InitFifoStripes()
        {
            int count = this.stripeMask + 1;
            var created = new FifoStripe[count];
            for (int i = 0; i < count; i++)
            {
                created[i] = new FifoStripe();
            }

            return Interlocked.CompareExchange(ref this.fifoStripes, created, null) ?? created;
        }

        internal bool TryRemove(int stripe, QueuedAttempt attempt)
        {
            if (this.isFifo)
            {
                var fifoArray = Volatile.Read(ref this.fifoStripes);
                if (fifoArray is null)
                {
                    return false;
                }

                var fifoBucket = fifoArray[stripe];
                using (fifoBucket.Gate.EnterScope())
                {
                    if (!fifoBucket.Remove(attempt))
                    {
                        return false;
                    }

                    if (fifoBucket.Count == 0)
                    {
                        Interlocked.And(ref this.occupiedMask, ~(1UL << stripe));
                    }

                    return true;
                }
            }

            var slots = Volatile.Read(ref this.prioritySlots);
            if (slots is null || !slots.Cancel(attempt))
            {
                return false;
            }

            Interlocked.Increment(ref this.priorityCancellations);
            return true;
        }

        internal bool NeedsPriorityCompaction() =>
            !this.isFifo && Volatile.Read(ref this.priorityCancellations) >= Math.Max(512, this.PublishedPendingCount * 2);

        internal void CompactPriorityQuiesced()
        {
            if (this.isFifo || this.priorityQueue is not { } queue || this.prioritySlots is not { } slots)
            {
                return;
            }

            queue.Clear();
            if (this.PublishedPendingCount > 0)
            {
                slots.RebuildInto(queue);
            }

            Volatile.Write(ref this.priorityCancellations, 0);
        }

        internal long PeekBestSequenceHint()
        {
            ulong mask = Volatile.Read(ref this.occupiedMask);
            if (mask == 0)
            {
                return long.MaxValue;
            }

            var stripes = Volatile.Read(ref this.fifoStripes);
            if (stripes is null)
            {
                return long.MaxValue;
            }

            long best = long.MaxValue;
            while (mask != 0)
            {
                int bit = BitOperations.TrailingZeroCount(mask);
                mask &= mask - 1;
                long seq = Volatile.Read(ref stripes[bit].HeadSequence);
                if (seq < best)
                {
                    best = seq;
                }
            }

            return best;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool HasOlderFifoStripe(FifoStripe[] stripes, ulong otherMask, long currentHead)
        {
            while (otherMask != 0)
            {
                int s = BitOperations.TrailingZeroCount(otherMask);
                otherMask &= otherMask - 1;
                if (Volatile.Read(ref stripes[s].HeadSequence) < currentHead)
                {
                    return true;
                }
            }

            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool HasFifoStripeAtOrBelow(FifoStripe[] stripes, ulong otherMask, long maxAllowedSequence)
        {
            while (otherMask != 0)
            {
                int s = BitOperations.TrailingZeroCount(otherMask);
                otherMask &= otherMask - 1;
                if (Volatile.Read(ref stripes[s].HeadSequence) <= maxAllowedSequence)
                {
                    return true;
                }
            }

            return false;
        }

        internal QueuedAttempt? TryPopFifoBounded(long maxAllowedSequence)
        {
            var stripes = Volatile.Read(ref this.fifoStripes);
            if (stripes is null)
            {
                return null;
            }

            while (true)
            {
                ulong mask = Volatile.Read(ref this.occupiedMask);
                if (mask == 0)
                {
                    return null;
                }

                int bestStripe;
                long bestSeq;
                if ((mask & (mask - 1)) == 0)
                {
                    bestStripe = BitOperations.TrailingZeroCount(mask);
                    bestSeq = Volatile.Read(ref stripes[bestStripe].HeadSequence);
                    if (bestSeq > maxAllowedSequence)
                    {
                        if ((Volatile.Read(ref this.occupiedMask) & ~mask) != 0)
                        {
                            continue;
                        }

                        return null;
                    }
                }
                else
                {
                    bestStripe = -1;
                    bestSeq = long.MaxValue;
                    ulong scan = mask;
                    while (scan != 0)
                    {
                        int s = BitOperations.TrailingZeroCount(scan);
                        scan &= scan - 1;
                        long seq = Volatile.Read(ref stripes[s].HeadSequence);
                        if (seq < bestSeq)
                        {
                            bestSeq = seq;
                            bestStripe = s;
                        }
                    }

                    if (bestStripe < 0 || bestSeq > maxAllowedSequence)
                    {
                        if ((Volatile.Read(ref this.occupiedMask) & ~mask) != 0)
                        {
                            continue;
                        }

                        return null;
                    }
                }

                var bucket = stripes[bestStripe];
                using (bucket.Gate.EnterScope())
                {
                    if (bucket.Count == 0)
                    {
                        Interlocked.And(ref this.occupiedMask, ~(1UL << bestStripe));
                        continue;
                    }

                    long currentHead = bucket.HeadSequence;
                    if (currentHead > maxAllowedSequence)
                    {
                        ulong remMask = Volatile.Read(ref this.occupiedMask) & ~(1UL << bestStripe);
                        if (remMask == 0 || !HasFifoStripeAtOrBelow(stripes, remMask, maxAllowedSequence))
                        {
                            return null;
                        }

                        continue;
                    }

                    if (currentHead != bestSeq)
                    {
                        continue;
                    }

                    ulong otherMask = Volatile.Read(ref this.occupiedMask) & ~(1UL << bestStripe);
                    if (otherMask != 0 && HasOlderFifoStripe(stripes, otherMask, currentHead))
                    {
                        continue;
                    }

                    if (bucket.TryPop(out var popped))
                    {
                        if (bucket.Count == 0)
                        {
                            Interlocked.And(ref this.occupiedMask, ~(1UL << bestStripe));
                        }

                        return popped;
                    }
                }
            }
        }

        internal QueuedAttempt? TryPopRelaxed(FastPoolEngine.FastWorker worker)
        {
            var queue = Volatile.Read(ref this.priorityQueue);
            var slots = Volatile.Read(ref this.prioritySlots);
            if (queue is null || slots is null)
            {
                return null;
            }

            while (worker.TryDequeueFrom(queue, out int slot, out var rank))
            {
                if (slots.Take(slot, rank) is { } attempt)
                {
                    attempt.LaneSlot = -1;
                    attempt.FastStripe = -1;
                    return attempt;
                }
            }

            return null;
        }

        internal int CancelMatchingQuiesced(CallerRelay? relay, LocalPool pool, int perTenantCap)
        {
            int totalCancelled = 0;
            if (this.isFifo)
            {
                ulong mask = this.occupiedMask;
                if (mask == 0)
                {
                    return 0;
                }

                var fStripes = this.fifoStripes;
                if (fStripes is null)
                {
                    return 0;
                }

                while (mask != 0)
                {
                    int s = BitOperations.TrailingZeroCount(mask);
                    mask &= mask - 1;
                    var bucket = fStripes[s];
                    int removed = bucket.CancelMatching(relay, pool);
                    if (removed > 0)
                    {
                        totalCancelled += removed;
                        if (bucket.Count == 0)
                        {
                            this.occupiedMask &= ~(1UL << s);
                        }
                    }
                }
            }
            else if (this.prioritySlots is { } slots && this.priorityQueue is { } queue)
            {
                totalCancelled = slots.CancelMatchingQuiesced(relay, pool);
                if (totalCancelled > 0 || this.priorityCancellations > 0)
                {
                    queue.Clear();
                    if (this.PublishedPendingCount - totalCancelled > 0)
                    {
                        slots.RebuildInto(queue);
                    }

                    this.priorityCancellations = 0;
                }
            }

            if (totalCancelled > 0)
            {
                Interlocked.Add(ref this.ReservedPending.Value, -totalCancelled);
                this.DecrementPublishedPending(totalCancelled, perTenantCap);
            }

            return totalCancelled;
        }
    }

    private sealed class ShardedAttemptTable
    {
        private const int PageShift = 8;
        private const int PageSize = 1 << PageShift;
        private const int PageMask = PageSize - 1;

        private readonly Lock growthGate = new();
        private readonly AllocatorShard[] shards;
        private readonly int shardMask;
        private QueuedAttempt?[][] pages;
        private int pageCount;

        internal ShardedAttemptTable(int stripeCount)
        {
            int shardCount = Math.Clamp((int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(4, stripeCount)), 4, 16);
            this.shardMask = shardCount - 1;
            this.shards = new AllocatorShard[shardCount];
            for (int i = 0; i < shardCount; i++)
            {
                this.shards[i] = new AllocatorShard();
            }

            this.pages = new QueuedAttempt?[Math.Max(16, shardCount * 2)][];
        }

        internal int AllocateSlot(QueuedAttempt attempt)
        {
            int shardIndex = (int)((uint)(Environment.CurrentManagedThreadId * -1640531527) >> 24) & this.shardMask;
            var shard = this.shards[shardIndex];
            using (shard.Gate.EnterScope())
            {
                if (shard.OwnedCount == 0)
                {
                    int firstPage = this.AllocatePage(out var firstArray);
                    shard.AddOwnedPage(firstPage);
                    attempt.LaneSlot = firstPage << PageShift;
                    Volatile.Write(ref firstArray[0], attempt);
                    shard.PageCursor = 0;
                    shard.SlotCursor = 1;
                    return firstPage << PageShift;
                }

                var table = Volatile.Read(ref this.pages);
                int ownedCount = shard.OwnedCount;
                int pageCursor = shard.PageCursor;
                int slotCursor = shard.SlotCursor;
                int totalOwnedSlots = ownedCount << PageShift;
                int pageIdx = shard.OwnedPages[pageCursor];
                var page = table[pageIdx]
                    ?? throw new InvalidOperationException("Owned attempt page was null.");
                for (int probed = 0; probed < totalOwnedSlots; probed++)
                {
                    if (Volatile.Read(ref page[slotCursor]) is null)
                    {
                        int slot = (pageIdx << PageShift) | slotCursor;
                        attempt.LaneSlot = slot;
                        Volatile.Write(ref page[slotCursor], attempt);
                        int nextSlot = slotCursor + 1;
                        if (nextSlot == PageSize)
                        {
                            shard.SlotCursor = 0;
                            shard.PageCursor = pageCursor + 1 == ownedCount ? 0 : pageCursor + 1;
                        }
                        else
                        {
                            shard.SlotCursor = nextSlot;
                            shard.PageCursor = pageCursor;
                        }

                        return slot;
                    }

                    if (++slotCursor == PageSize)
                    {
                        slotCursor = 0;
                        pageCursor = pageCursor + 1 == ownedCount ? 0 : pageCursor + 1;
                        pageIdx = shard.OwnedPages[pageCursor];
                        page = table[pageIdx]
                            ?? throw new InvalidOperationException("Owned attempt page was null.");
                    }
                }

                int newPageIdx = this.AllocatePage(out var freshPage);
                shard.AddOwnedPage(newPageIdx);
                int freshSlot = newPageIdx << PageShift;
                attempt.LaneSlot = freshSlot;
                Volatile.Write(ref freshPage[0], attempt);
                shard.PageCursor = shard.OwnedCount - 1;
                shard.SlotCursor = 1;
                return freshSlot;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal QueuedAttempt? Take(int slot, DispatchRank rank)
        {
            var table = Volatile.Read(ref this.pages);
            int pageIndex = slot >> PageShift;
            if ((uint)pageIndex >= (uint)table.Length)
            {
                return null;
            }

            var page = Volatile.Read(ref table[pageIndex]);
            if (page is null)
            {
                return null;
            }

            ref var cell = ref page[slot & PageMask];
            var attempt = Volatile.Read(ref cell);
            if (attempt is null || attempt.Rank.AdmissionSequence != rank.AdmissionSequence)
            {
                return null;
            }

            return Interlocked.CompareExchange(ref cell, null, attempt) == attempt ? attempt : null;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool Cancel(QueuedAttempt attempt)
        {
            int slot = attempt.LaneSlot;
            if (slot < 0 || this.Take(slot, attempt.Rank) is null)
            {
                return false;
            }

            attempt.LaneSlot = -1;
            attempt.FastStripe = -1;
            return true;
        }

        internal int CancelMatchingQuiesced(CallerRelay? relay, LocalPool pool)
        {
            int cancelled = 0;
            var table = this.pages;
            int activePages = this.pageCount;
            for (int p = 0; p < activePages; p++)
            {
                var page = table[p]
                    ?? throw new InvalidOperationException("Active attempt page was null during quiesced cancellation.");
                for (int offset = 0; offset < PageSize; offset++)
                {
                    if (Volatile.Read(ref page[offset]) is { } attempt && (relay is null || attempt.CallerRelay == relay))
                    {
                        Volatile.Write(ref page[offset], null);
                        attempt.LaneSlot = -1;
                        attempt.FastStripe = -1;
                        ++cancelled;
                        pool.FinalizeCancelledAttempt(attempt);
                    }
                }
            }

            return cancelled;
        }

        internal void RebuildInto(ConcurrentPriorityQueue<int, DispatchRank> queue)
        {
            var table = this.pages;
            int activePages = this.pageCount;
            if (activePages == 0)
            {
                return;
            }

            var rented = System.Buffers.ArrayPool<(int Element, DispatchRank Priority)>.Shared.Rent(PageSize);
            try
            {
                int batchCount = 0;
                for (int p = 0; p < activePages; p++)
                {
                    var page = table[p]
                        ?? throw new InvalidOperationException("Active attempt page was null during queue rebuild.");
                    int baseSlot = p << PageShift;
                    for (int offset = 0; offset < PageSize; offset++)
                    {
                        if (Volatile.Read(ref page[offset]) is { } live)
                        {
                            rented[batchCount++] = (baseSlot + offset, live.Rank);
                            if (batchCount == rented.Length)
                            {
                                queue.EnqueueRange(rented.AsSpan(0, batchCount));
                                batchCount = 0;
                            }
                        }
                    }
                }

                if (batchCount > 0)
                {
                    queue.EnqueueRange(rented.AsSpan(0, batchCount));
                }
            }
            finally
            {
                System.Buffers.ArrayPool<(int Element, DispatchRank Priority)>.Shared.Return(rented);
            }
        }

        private int AllocatePage(out QueuedAttempt?[] freshPage)
        {
            using (this.growthGate.EnterScope())
            {
                int current = this.pageCount;
                if ((long)(current + 1) * PageSize > Array.MaxLength)
                {
                    throw new InvalidOperationException("The attempt table reached the maximum array length.");
                }

                var table = this.pages;
                if (current == table.Length)
                {
                    var expanded = new QueuedAttempt?[table.Length * 2][];
                    Array.Copy(table, expanded, current);
                    Volatile.Write(ref this.pages, expanded);
                    table = expanded;
                }

                freshPage = new QueuedAttempt?[PageSize];
                Volatile.Write(ref table[current], freshPage);
                Volatile.Write(ref this.pageCount, current + 1);
                return current;
            }
        }

        private sealed class AllocatorShard
        {
            internal readonly Lock Gate = new();
            internal int[] OwnedPages = new int[4];
            internal int OwnedCount;
            internal int PageCursor;
            internal int SlotCursor;

            internal void AddOwnedPage(int pageIndex)
            {
                if (this.OwnedCount == this.OwnedPages.Length)
                {
                    Array.Resize(ref this.OwnedPages, this.OwnedPages.Length * 2);
                }

                this.OwnedPages[this.OwnedCount++] = pageIndex;
            }
        }
    }

    private sealed class FifoStripe
    {
        internal readonly Lock Gate = new();
        private QueuedAttempt?[] ring = new QueuedAttempt?[16];
        private int head;
        private int tail;
        private int occupied;
        internal int Count;
        internal long HeadSequence = long.MaxValue;

        internal void Push(QueuedAttempt attempt)
        {
            var items = this.ring;
            if (this.occupied == items.Length)
            {
                int nextCap = this.Count <= items.Length / 2 ? items.Length : items.Length * 2;
                var nextRing = new QueuedAttempt?[nextCap];
                int mask = items.Length - 1;
                int pos = this.head;
                int write = 0;
                for (int step = 0; step < this.occupied; step++, pos = (pos + 1) & mask)
                {
                    if (items[pos] is { } live)
                    {
                        live.LaneSlot = write;
                        nextRing[write++] = live;
                    }
                }

                this.ring = items = nextRing;
                this.head = 0;
                this.tail = write;
                this.occupied = write;
            }

            int slot = this.tail;
            items[slot] = attempt;
            attempt.LaneSlot = slot;
            this.tail = (slot + 1) & (items.Length - 1);
            ++this.occupied;
            if (++this.Count == 1)
            {
                Volatile.Write(ref this.HeadSequence, attempt.Rank.AdmissionSequence);
            }
        }

        internal bool TryPop(out QueuedAttempt? popped)
        {
            if (this.Count == 0)
            {
                popped = null;
                return false;
            }

            var items = this.ring;
            int mask = items.Length - 1;
            while (this.occupied > 0 && items[this.head] is null)
            {
                this.head = (this.head + 1) & mask;
                --this.occupied;
            }

            popped = items[this.head]!;
            items[this.head] = null;
            popped.LaneSlot = -1;
            popped.FastStripe = -1;
            this.head = (this.head + 1) & mask;
            --this.occupied;
            if (--this.Count == 0)
            {
                this.head = 0;
                this.tail = 0;
                this.occupied = 0;
                Volatile.Write(ref this.HeadSequence, long.MaxValue);
                return true;
            }

            while (this.occupied > 0 && items[this.head] is null)
            {
                this.head = (this.head + 1) & mask;
                --this.occupied;
            }

            Volatile.Write(ref this.HeadSequence, items[this.head]!.Rank.AdmissionSequence);
            return true;
        }

        internal bool Remove(QueuedAttempt attempt)
        {
            var items = this.ring;
            int slot = attempt.LaneSlot;
            if ((uint)slot >= (uint)items.Length || !ReferenceEquals(items[slot], attempt))
            {
                return false;
            }

            items[slot] = null;
            attempt.LaneSlot = -1;
            attempt.FastStripe = -1;
            if (--this.Count == 0)
            {
                this.head = 0;
                this.tail = 0;
                this.occupied = 0;
                Volatile.Write(ref this.HeadSequence, long.MaxValue);
                return true;
            }

            if (slot == this.head)
            {
                int mask = items.Length - 1;
                do
                {
                    this.head = (this.head + 1) & mask;
                    --this.occupied;
                }
                while (this.occupied > 0 && items[this.head] is null);

                Volatile.Write(ref this.HeadSequence, items[this.head]!.Rank.AdmissionSequence);
            }

            return true;
        }

        internal int CountTenant(string tenant)
        {
            if (this.Count == 0)
            {
                return 0;
            }

            int matched = 0;
            var items = this.ring;
            int mask = items.Length - 1;
            int pos = this.head;
            for (int step = 0; step < this.occupied; step++, pos = (pos + 1) & mask)
            {
                if (items[pos] is { } live && StringComparer.Ordinal.Equals(live.QueuedTenant, tenant))
                {
                    ++matched;
                }
            }

            return matched;
        }

        internal int CancelMatching(CallerRelay? relay, LocalPool pool)
        {
            if (this.Count == 0)
            {
                return 0;
            }

            int cancelled = 0;
            var items = this.ring;
            int mask = items.Length - 1;
            int pos = this.head;
            for (int step = 0; step < this.occupied; step++, pos = (pos + 1) & mask)
            {
                if (items[pos] is { } item && (relay is null || item.CallerRelay == relay))
                {
                    items[pos] = null;
                    item.LaneSlot = -1;
                    item.FastStripe = -1;
                    --this.Count;
                    ++cancelled;
                    pool.FinalizeCancelledAttempt(item);
                }
            }

            if (cancelled == 0)
            {
                return 0;
            }

            if (this.Count == 0)
            {
                this.head = 0;
                this.tail = 0;
                this.occupied = 0;
                Volatile.Write(ref this.HeadSequence, long.MaxValue);
            }
            else
            {
                while (this.occupied > 0 && items[this.head] is null)
                {
                    this.head = (this.head + 1) & mask;
                    --this.occupied;
                }

                Volatile.Write(ref this.HeadSequence, items[this.head]!.Rank.AdmissionSequence);
            }

            return cancelled;
        }
    }

    private sealed class FastPoolEngine
    {
        private const int GuardCount = 64;
        private const int WorkerPoolShards = 16;
        private const int WorkerPoolCapPerShard = 8;
        private const int MaxSyncBurstPerTurn = 256;
        private const int HotTenantCacheLimit = 32;
        private const int TenantCompactionThreshold = 64;

        private readonly LocalPool pool;
        private readonly LocalPoolLimits limits;
        private readonly int perTenantConcurrency;
        private readonly bool isFifo;
        private readonly bool uncappedPoolWideFifo;
        private readonly bool hasPerTenantActiveCap;
        private readonly int batchTenantCeiling;
        private readonly int stripeCount;
        private readonly int stripeMask;
        private readonly PaddedFastGuard[] guards = new PaddedFastGuard[GuardCount];
        private readonly FifoStripe[]? fifoStripes;
        private readonly ConcurrentDictionary<string, FastTenantQueue>? tenantMap;
        private readonly Lock tenantListGate = new();
        private readonly WorkerPoolShard[] workerPool = new WorkerPoolShard[WorkerPoolShards];

        private ulong fifoOccupiedMask;
        private ulong touchedGuardsMask;
        private FastTenantQueue? primaryTenant;
        private ImmutableList<FastTenantQueue> tenantList = ImmutableList<FastTenantQueue>.Empty;
        private int nextTenantCompactionCount = TenantCompactionThreshold;
        private long tenantTurnCursor;
        private int stripeEpochOpen = 1;
        private int acceptingFast = 1;
        private int gateDepth;
        private int needsDrainCheck;
        private int tenantRetirementEpoch;
        private PaddedCounter activeCounter;
        private PaddedCounter reservedPendingCounter;
        private PaddedCounter publishedPendingCounter;

        internal int TenantRetirementEpoch => Volatile.Read(ref this.tenantRetirementEpoch);

        internal FastPoolEngine(LocalPool pool, int perTenantConcurrency, LocalPoolLimits limits, PoolOrdering ordering, RelaxedDispatchTopology? topology)
        {
            this.pool = pool;
            this.perTenantConcurrency = perTenantConcurrency;
            this.limits = limits;
            this.isFifo = ordering == PoolOrdering.FirstInFirstOut;
            this.hasPerTenantActiveCap = perTenantConcurrency < limits.Concurrency;
            bool canEverBlockTenant = perTenantConcurrency <= limits.Concurrency;
            this.batchTenantCeiling = limits.BatchPendingPerTenant ?? limits.PendingPerTenant;
            bool hasTenantPendingCap = limits.PendingPerTenant < limits.Pending || this.batchTenantCeiling < limits.Pending;
            this.uncappedPoolWideFifo = this.isFifo && !canEverBlockTenant && !hasTenantPendingCap;
            this.stripeCount = this.isFifo
                ? Math.Clamp((int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(2, Math.Min(limits.Pending, Environment.ProcessorCount))), 2, 16)
                : Math.Min(64, topology!.StripeCount);
            this.stripeMask = this.stripeCount - 1;

            if (this.uncappedPoolWideFifo)
            {
                var stripes = new FifoStripe[this.stripeCount];
                for (int i = 0; i < stripes.Length; i++)
                {
                    stripes[i] = new FifoStripe();
                }

                this.fifoStripes = stripes;
            }
            else
            {
                this.tenantMap = new ConcurrentDictionary<string, FastTenantQueue>(StringComparer.Ordinal);
            }

            for (int i = 0; i < WorkerPoolShards; i++)
            {
                this.workerPool[i].Gate = new Lock();
                this.workerPool[i].Items = new FastWorker?[WorkerPoolCapPerShard];
            }
        }

        internal bool HasTenantPriorityTopArenaForTest(string tenant) =>
            this.tenantMap is { } map && map.TryGetValue(tenant, out var queue) && queue.HasPriorityTopArenaForTest;

        internal int Active => Volatile.Read(ref this.activeCounter.Value);

        internal int ReservedPending => Volatile.Read(ref this.reservedPendingCounter.Value);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int ReadPublishedPending() => Volatile.Read(ref this.publishedPendingCounter.Value);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void DecrementBothPending()
        {
            Interlocked.Decrement(ref this.publishedPendingCounter.Value);
            Interlocked.Decrement(ref this.reservedPendingCounter.Value);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void DecrementBothPending(int count)
        {
            Interlocked.Add(ref this.publishedPendingCounter.Value, -count);
            Interlocked.Add(ref this.reservedPendingCounter.Value, -count);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryIncrementReservedPending(int ceiling, out int observedOrNew) =>
            TryIncrementBounded(ref this.reservedPendingCounter.Value, ceiling, out observedOrNew);

        internal int RetainedTenantCount => this.tenantMap?.Count ?? 0;

        internal void MarkDrainObserver() => Interlocked.Exchange(ref this.needsDrainCheck, 1);

        internal void ClearDrainObserver() => Volatile.Write(ref this.needsDrainCheck, 0);

        internal void SweepDrainedTenants(bool clearAll)
        {
            if (this.tenantMap is null)
            {
                return;
            }

            if (clearAll)
            {
                this.CompactIdleTenants(keepHot: 0);
            }
            else if (Volatile.Read(ref this.tenantList).Count > HotTenantCacheLimit)
            {
                this.CompactIdleTenants(keepHot: HotTenantCacheLimit);
            }
        }

        internal void EnterGate()
        {
            if (this.gateDepth++ != 0)
            {
                return;
            }

            Volatile.Write(ref this.stripeEpochOpen, 0);
            Volatile.Write(ref this.acceptingFast, 0);
            Interlocked.MemoryBarrier();
            ulong mask = Volatile.Read(ref this.touchedGuardsMask);
            while (mask != 0)
            {
                int i = BitOperations.TrailingZeroCount(mask);
                mask &= mask - 1;
                SpinWait spinner = default;
                while (Volatile.Read(ref this.guards[i].ActiveReaders) != 0)
                {
                    spinner.SpinOnce();
                }
            }
        }

        internal void ExitGate(bool canAcceptFast)
        {
            if (--this.gateDepth != 0)
            {
                return;
            }

            Volatile.Write(ref this.stripeEpochOpen, 1);
            if (canAcceptFast)
            {
                Volatile.Write(ref this.acceptingFast, 1);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryEnterFastSection(out int slot)
        {
            if (Volatile.Read(ref this.stripeEpochOpen) == 0)
            {
                slot = -1;
                return false;
            }

            slot = (int)((uint)(Environment.CurrentManagedThreadId * -1640531527) >> 26);
            ulong bit = 1UL << slot;
            if ((Volatile.Read(ref this.touchedGuardsMask) & bit) == 0)
            {
                Interlocked.Or(ref this.touchedGuardsMask, bit);
            }

            Interlocked.Increment(ref this.guards[slot].ActiveReaders);
            if (Volatile.Read(ref this.stripeEpochOpen) != 0)
            {
                return true;
            }

            Interlocked.Decrement(ref this.guards[slot].ActiveReaders);
            slot = -1;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ExitFastSection(int slot) => Interlocked.Decrement(ref this.guards[slot].ActiveReaders);

        private ref struct FastAdmissionScope(FastPoolEngine owner, int slot)
        {
            private int activeSlot = slot;

            public void Dispose()
            {
                if (this.activeSlot >= 0)
                {
                    owner.ExitFastSection(this.activeSlot);
                    this.activeSlot = -1;
                }
            }
        }

        private WorkerSection EnterWorkerSection() =>
            this.TryEnterFastSection(out int slot) ? new(this, slot, default) : new(this, -1, this.pool.EnterPool());

        private readonly ref struct WorkerSection(FastPoolEngine owner, int slot, PoolScope poolScope)
        {
            private readonly PoolScope scope = poolScope;

            public void Dispose()
            {
                if (slot >= 0)
                {
                    owner.ExitFastSection(slot);
                }
                else
                {
                    this.scope.Dispose();
                }
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int AvailableSlots() =>
            this.pool.stopped ? Math.Max(1, Volatile.Read(ref this.pool.concurrencyTarget)) : Volatile.Read(ref this.pool.concurrencyTarget);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool TryIncrementBounded(ref int location, int ceiling, out int observedOrNew)
        {
            int current = Volatile.Read(ref location);
            while (current < ceiling)
            {
                int observed = Interlocked.CompareExchange(ref location, current + 1, current);
                if (observed == current)
                {
                    observedOrNew = current + 1;
                    return true;
                }

                current = observed;
            }

            observedOrNew = current;
            return false;
        }

        internal LocalAdmission<TResult> Admit<TRequest, TResult>(LocalDispatchRequest<TRequest> request,
            Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
            CancellationToken cancellationToken)
        {
            CallerRelay? preRelay = null;
            byte preRelayShard = 0;
            if (cancellationToken.CanBeCanceled)
            {
                if (Volatile.Read(ref this.pool.stopped))
                {
                    return new(LocalAdmissionOutcome.Stopped);
                }

                if (cancellationToken.IsCancellationRequested)
                {
                    return new(Volatile.Read(ref this.pool.stopped) ? LocalAdmissionOutcome.Stopped : LocalAdmissionOutcome.Cancelled);
                }

                if (this.pool.Clock.GetUtcNow() >= request.Deadline)
                {
                    return new(Volatile.Read(ref this.pool.stopped) ? LocalAdmissionOutcome.Stopped : LocalAdmissionOutcome.DeadlineElapsed);
                }

                long hintSeq = Volatile.Read(ref this.pool.admissionSequence) + 1;
                preRelay = this.pool.RentCallerRelayFast(cancellationToken, hintSeq, out preRelayShard);
            }

            if (Volatile.Read(ref this.acceptingFast) != 0 && this.TryEnterFastSection(out int guardSlot))
            {
                var guard = new FastAdmissionScope(this, guardSlot);
                try
                {
                    if (!this.pool.stopped && !this.pool.aborting && Volatile.Read(ref this.pool.waitingProducers) == 0)
                    {
                        return this.AdmitCoreTask(request, handler, cancellationToken, preRelay, preRelayShard, ref guard);
                    }
                }
                finally
                {
                    guard.Dispose();
                }
            }

            using (this.pool.EnterPool())
            {
                return this.AdmitQuiescedTask(request, handler, cancellationToken, preRelay, preRelayShard);
            }
        }

        internal LocalValueAdmission<TResult> AdmitValue<TRequest, TResult>(LocalDispatchRequest<TRequest> request,
            Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
            ValueAttemptSlab<TRequest, TResult> slab, CancellationToken cancellationToken = default)
        {
            CallerRelay? preRelay = null;
            byte preRelayShard = 0;
            if (cancellationToken.CanBeCanceled)
            {
                if (Volatile.Read(ref this.pool.stopped))
                {
                    return new(LocalAdmissionOutcome.Stopped);
                }

                if (cancellationToken.IsCancellationRequested)
                {
                    return new(Volatile.Read(ref this.pool.stopped) ? LocalAdmissionOutcome.Stopped : LocalAdmissionOutcome.Cancelled);
                }

                if (this.pool.Clock.GetUtcNow() >= request.Deadline)
                {
                    return new(Volatile.Read(ref this.pool.stopped) ? LocalAdmissionOutcome.Stopped : LocalAdmissionOutcome.DeadlineElapsed);
                }

                long hintSeq = Volatile.Read(ref this.pool.admissionSequence) + 1;
                preRelay = this.pool.RentCallerRelayFast(cancellationToken, hintSeq, out preRelayShard);
            }

            if (Volatile.Read(ref this.acceptingFast) != 0 && this.TryEnterFastSection(out int guardSlot))
            {
                var guard = new FastAdmissionScope(this, guardSlot);
                try
                {
                    if (!this.pool.stopped && !this.pool.aborting && Volatile.Read(ref this.pool.waitingProducers) == 0)
                    {
                        return this.AdmitCoreValue(request, handler, slab, cancellationToken, preRelay, preRelayShard, ref guard);
                    }
                }
                finally
                {
                    guard.Dispose();
                }
            }

            using (this.pool.EnterPool())
            {
                return this.AdmitQuiescedValue(request, handler, slab, cancellationToken, preRelay, preRelayShard);
            }
        }

        private LocalAdmission<TResult> AdmitCoreTask<TRequest, TResult>(LocalDispatchRequest<TRequest> request,
            Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
            CancellationToken cancellationToken, CallerRelay? preRelay, byte preRelayShard, ref FastAdmissionScope guard)
        {
            if (cancellationToken.IsCancellationRequested || (preRelay is not null && preRelay.IsCallerCancelled))
            {
                guard.Dispose();
                preRelay?.Release(preRelayShard);
                return new(LocalAdmissionOutcome.Cancelled);
            }

            DateTimeOffset now;
            long timestamp;
            long admittedAt;
            try
            {
                (now, timestamp, admittedAt) = this.ReadAdmissionClock(request.Deadline);
            }
            catch
            {
                guard.Dispose();
                preRelay?.Release(preRelayShard);
                throw;
            }

            if (now >= request.Deadline)
            {
                guard.Dispose();
                preRelay?.Release(preRelayShard);
                return new(LocalAdmissionOutcome.DeadlineElapsed);
            }

            FastTenantQueue? tenant = this.uncappedPoolWideFifo ? null : this.GetOrAddTenant(request.Tenant);
            if (this.TryReserveDirectStart(ref tenant, request.Tenant, out bool rolledBack, out bool droppedPoolActiveToZero))
            {
                ExecutionTelemetry.ChangeActive(1);
                guard.Dispose();
                var attempt = new TypedAttempt<TRequest, TResult>(this.pool, tenant, null, default, request, handler, timestamp, cancellationToken);
                attempt.MarkLeftQueueFast();
                attempt.CallerRelay = preRelay;
                attempt.RelayShard = preRelayShard;
                var ticket = attempt.Ticket;
                this.SpawnWorkerWithAttempt(tenant, attempt);
                return new(LocalAdmissionOutcome.Accepted, ticket);
            }

            var reject = this.TryReservePendingSlots(request, ref tenant);
            if (reject != LocalAdmissionOutcome.Accepted)
            {
                guard.Dispose();
                if (rolledBack)
                {
                    this.FinishDirectRollback(droppedPoolActiveToZero);
                }

                preRelay?.Release(preRelayShard);
                return new(reject);
            }

            long queueSeq = this.isFifo ? 0 : Interlocked.Increment(ref this.pool.admissionSequence);
            var rank = this.isFifo ? default : this.CreateRank(admittedAt, queueSeq, request.Class);
            var queuedAttempt = new TypedAttempt<TRequest, TResult>(this.pool, tenant, null, rank, request, handler, timestamp, cancellationToken)
            {
                CallerRelay = preRelay,
                RelayShard = preRelayShard,
            };
            var acceptedTicket = queuedAttempt.Ticket;
            int stripe = this.SelectEnqueueStripe(queueSeq);
            this.EnqueueToStripe(tenant, stripe, queuedAttempt);
            guard.Dispose();
            queuedAttempt.Watch(cancellationToken);
            if (preRelay is not null && preRelay.IsCallerCancelled)
            {
                this.CancelQueued(queuedAttempt);
            }

            this.EnsureWorkersRunning(rolledBack ? null : tenant);
            if (droppedPoolActiveToZero)
            {
                this.CheckDrainAfterActiveDrop();
            }

            return new(LocalAdmissionOutcome.Accepted, acceptedTicket);
        }

        private LocalValueAdmission<TResult> AdmitCoreValue<TRequest, TResult>(LocalDispatchRequest<TRequest> request,
            Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
            ValueAttemptSlab<TRequest, TResult> slab, CancellationToken cancellationToken,
            CallerRelay? preRelay, byte preRelayShard, ref FastAdmissionScope guard)
        {
            if (cancellationToken.IsCancellationRequested || (preRelay is not null && preRelay.IsCallerCancelled))
            {
                guard.Dispose();
                preRelay?.Release(preRelayShard);
                return new(LocalAdmissionOutcome.Cancelled);
            }

            DateTimeOffset now;
            long timestamp;
            long admittedAt;
            try
            {
                (now, timestamp, admittedAt) = this.ReadAdmissionClock(request.Deadline);
            }
            catch
            {
                guard.Dispose();
                preRelay?.Release(preRelayShard);
                throw;
            }

            if (now >= request.Deadline)
            {
                guard.Dispose();
                preRelay?.Release(preRelayShard);
                return new(LocalAdmissionOutcome.DeadlineElapsed);
            }

            FastTenantQueue? tenant = this.uncappedPoolWideFifo ? null : this.GetOrAddTenant(request.Tenant);
            if (this.TryReserveDirectStart(ref tenant, request.Tenant, out bool rolledBack, out bool droppedPoolActiveToZero))
            {
                ExecutionTelemetry.ChangeActive(1);
                guard.Dispose();
                var attempt = slab.Rent(this.pool, null, null, tenant, default, request, handler, timestamp, cancellationToken);
                attempt.MarkLeftQueueFast();
                attempt.CallerRelay = preRelay;
                attempt.RelayShard = preRelayShard;
                var ticket = attempt.ValueTicket;
                this.SpawnWorkerWithAttempt(tenant, attempt);
                return new(LocalAdmissionOutcome.Accepted, ticket);
            }

            var reject = this.TryReservePendingSlots(request, ref tenant);
            if (reject != LocalAdmissionOutcome.Accepted)
            {
                guard.Dispose();
                if (rolledBack)
                {
                    this.FinishDirectRollback(droppedPoolActiveToZero);
                }

                preRelay?.Release(preRelayShard);
                return new(reject);
            }

            long queueSeq = this.isFifo ? 0 : Interlocked.Increment(ref this.pool.admissionSequence);
            var rank = this.isFifo ? default : this.CreateRank(admittedAt, queueSeq, request.Class);
            var queuedAttempt = slab.Rent(this.pool, null, null, tenant, rank, request, handler, timestamp, cancellationToken);
            queuedAttempt.CallerRelay = preRelay;
            queuedAttempt.RelayShard = preRelayShard;
            var acceptedTicket = queuedAttempt.ValueTicket;
            int stripe = this.SelectEnqueueStripe(queueSeq);
            this.EnqueueToStripe(tenant, stripe, queuedAttempt);
            guard.Dispose();
            if (cancellationToken.CanBeCanceled)
            {
                queuedAttempt.Watch(cancellationToken);
                if (preRelay is not null && preRelay.IsCallerCancelled)
                {
                    this.CancelQueued(queuedAttempt);
                }
            }

            this.EnsureWorkersRunning(rolledBack ? null : tenant);
            if (droppedPoolActiveToZero)
            {
                this.CheckDrainAfterActiveDrop();
            }

            return new(LocalAdmissionOutcome.Accepted, acceptedTicket);
        }

        private LocalAdmission<TResult> AdmitQuiescedTask<TRequest, TResult>(LocalDispatchRequest<TRequest> request,
            Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
            CancellationToken cancellationToken, CallerRelay? preRelay, byte preRelayShard)
        {
            if (this.pool.stopped)
            {
                preRelay?.Release(preRelayShard);
                return new(LocalAdmissionOutcome.Stopped);
            }

            if (cancellationToken.IsCancellationRequested || (preRelay is not null && preRelay.IsCallerCancelled))
            {
                preRelay?.Release(preRelayShard);
                return new(LocalAdmissionOutcome.Cancelled);
            }

            DateTimeOffset now;
            long timestamp;
            long admittedAt;
            try
            {
                (now, timestamp, admittedAt) = this.ReadAdmissionClock(request.Deadline);
            }
            catch
            {
                preRelay?.Release(preRelayShard);
                throw;
            }

            if (now >= request.Deadline)
            {
                preRelay?.Release(preRelayShard);
                return new(LocalAdmissionOutcome.DeadlineElapsed);
            }

            FastTenantQueue? tenant = this.uncappedPoolWideFifo ? null : this.GetOrAddTenant(request.Tenant);
            var reject = this.TryReservePendingSlots(request, ref tenant);
            if (reject != LocalAdmissionOutcome.Accepted)
            {
                preRelay?.Release(preRelayShard);
                return new(reject);
            }

            long seq = this.isFifo ? 0 : Interlocked.Increment(ref this.pool.admissionSequence);
            var rank = this.isFifo ? default : this.CreateRank(admittedAt, seq, request.Class);
            var attempt = new TypedAttempt<TRequest, TResult>(this.pool, tenant, null, rank, request, handler, timestamp, cancellationToken)
            {
                CallerRelay = preRelay,
                RelayShard = preRelayShard,
            };
            var ticket = attempt.Ticket;
            int stripe = this.SelectEnqueueStripe(seq);
            this.EnqueueToStripe(tenant, stripe, attempt);
            attempt.Watch(cancellationToken);
            if (preRelay is not null && preRelay.IsCallerCancelled)
            {
                this.CancelQuiesced(attempt);
                return new(LocalAdmissionOutcome.Accepted, ticket);
            }

            this.EnsureWorkersRunning(tenant);
            return new(LocalAdmissionOutcome.Accepted, ticket);
        }

        private LocalValueAdmission<TResult> AdmitQuiescedValue<TRequest, TResult>(LocalDispatchRequest<TRequest> request,
            Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
            ValueAttemptSlab<TRequest, TResult> slab, CancellationToken cancellationToken,
            CallerRelay? preRelay, byte preRelayShard)
        {
            if (this.pool.stopped)
            {
                preRelay?.Release(preRelayShard);
                return new(LocalAdmissionOutcome.Stopped);
            }

            if (cancellationToken.IsCancellationRequested || (preRelay is not null && preRelay.IsCallerCancelled))
            {
                preRelay?.Release(preRelayShard);
                return new(LocalAdmissionOutcome.Cancelled);
            }

            DateTimeOffset now;
            long timestamp;
            long admittedAt;
            try
            {
                (now, timestamp, admittedAt) = this.ReadAdmissionClock(request.Deadline);
            }
            catch
            {
                preRelay?.Release(preRelayShard);
                throw;
            }

            if (now >= request.Deadline)
            {
                preRelay?.Release(preRelayShard);
                return new(LocalAdmissionOutcome.DeadlineElapsed);
            }

            FastTenantQueue? tenant = this.uncappedPoolWideFifo ? null : this.GetOrAddTenant(request.Tenant);
            var reject = this.TryReservePendingSlots(request, ref tenant);
            if (reject != LocalAdmissionOutcome.Accepted)
            {
                preRelay?.Release(preRelayShard);
                return new(reject);
            }

            long seq = this.isFifo ? 0 : Interlocked.Increment(ref this.pool.admissionSequence);
            var rank = this.isFifo ? default : this.CreateRank(admittedAt, seq, request.Class);
            var attempt = slab.Rent(this.pool, null, null, tenant, rank, request, handler, timestamp, cancellationToken);
            attempt.CallerRelay = preRelay;
            attempt.RelayShard = preRelayShard;
            var ticket = attempt.ValueTicket;
            int stripe = this.SelectEnqueueStripe(seq);
            this.EnqueueToStripe(tenant, stripe, attempt);
            if (cancellationToken.CanBeCanceled)
            {
                attempt.Watch(cancellationToken);
                if (preRelay is not null && preRelay.IsCallerCancelled)
                {
                    this.CancelQuiesced(attempt);
                    return new(LocalAdmissionOutcome.Accepted, ticket);
                }
            }

            this.EnsureWorkersRunning(tenant);
            return new(LocalAdmissionOutcome.Accepted, ticket);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private void FinishDirectRollback(bool droppedPoolActiveToZero)
        {
            if (this.ReadPublishedPending() > 0)
            {
                this.EnsureWorkersRunning(null);
            }

            if (droppedPoolActiveToZero)
            {
                this.CheckDrainAfterActiveDrop();
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int SelectEnqueueStripe(long queueSeq)
        {
            if (this.isFifo)
            {
                return (int)((uint)(Environment.CurrentManagedThreadId * -1640531527) & (uint)this.stripeMask);
            }

            return (int)(FastEphemeralGuid.Mix((ulong)queueSeq) & (uint)this.stripeMask);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryReserveDirectStart(ref FastTenantQueue? tenant, string tenantName, out bool rolledBack, out bool droppedPoolActiveToZero)
        {
            rolledBack = false;
            droppedPoolActiveToZero = false;
            while (true)
            {
                if (this.ReservedPending != 0)
                {
                    if (tenant is not null && tenant.IsRetired)
                    {
                        tenant = this.AddTenantSlow(tenantName);
                    }

                    return false;
                }

                int avail = this.AvailableSlots();
                if (Volatile.Read(ref this.activeCounter.Value) >= avail)
                {
                    if (tenant is not null && tenant.IsRetired)
                    {
                        tenant = this.AddTenantSlow(tenantName);
                    }

                    return false;
                }

                if (tenant is not null)
                {
#if NET11_0_OR_GREATER
                    bool retryDirect = false;
                    switch (tenant.TryIncrementActiveForDirectStart(this.perTenantConcurrency, this.hasPerTenantActiveCap))
                    {
                        case DirectTenantReserved:
                            break;
                        case DirectTenantRetired:
                            tenant = this.AddTenantSlow(tenantName);
                            retryDirect = true;
                            break;
                        case DirectTenantBusy:
                            return false;
                    }

                    if (retryDirect)
                    {
                        continue;
                    }
#else
                    var tenantStatus = tenant.TryIncrementActiveForDirectStart(this.perTenantConcurrency, this.hasPerTenantActiveCap);
                    if (tenantStatus == DirectTenantResult.Retired)
                    {
                        tenant = this.AddTenantSlow(tenantName);
                        continue;
                    }

                    if (tenantStatus != DirectTenantResult.Reserved)
                    {
                        return false;
                    }
#endif

                    if (!TryIncrementBounded(ref this.activeCounter.Value, avail, out _))
                    {
                        this.ReleaseTenantActive(tenant);
                        rolledBack = true;
                        return false;
                    }

                    if (this.ReservedPending != 0 || this.pool.stopped || this.pool.aborting)
                    {
                        int rem = Interlocked.Decrement(ref this.activeCounter.Value);
                        this.ReleaseTenantActive(tenant);
                        rolledBack = true;
                        droppedPoolActiveToZero = rem == 0;
                        return false;
                    }

                    return true;
                }

                if (!TryIncrementBounded(ref this.activeCounter.Value, avail, out _))
                {
                    return false;
                }

                if (this.ReservedPending != 0 || this.pool.stopped || this.pool.aborting)
                {
                    int rem = Interlocked.Decrement(ref this.activeCounter.Value);
                    rolledBack = true;
                    droppedPoolActiveToZero = rem == 0;
                    return false;
                }

                return true;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private LocalAdmissionOutcome TryReservePendingSlots<TRequest>(LocalDispatchRequest<TRequest> request, ref FastTenantQueue? tenant)
        {
            int poolCeiling = this.limits.Pending;
            bool watermarkLimited = false;
            if (this.limits.PriorityAdmission is not null)
            {
                int classCeiling = request.Class switch
                {
                    PoolWorkClass.Batch => this.pool.batchCeiling,
                    PoolWorkClass.Interactive => this.pool.interactiveCeiling,
                    _ => this.pool.defaultCeiling,
                };
                if (classCeiling < poolCeiling)
                {
                    poolCeiling = classCeiling;
                    watermarkLimited = true;
                }
            }

            int currentPool = this.ReservedPending;
            if (currentPool >= poolCeiling)
            {
                if (tenant is not null && tenant.IsRetired)
                {
                    tenant = this.AddTenantSlow(request.Tenant);
                }

                return currentPool >= this.limits.Pending || !watermarkLimited
                    ? LocalAdmissionOutcome.PoolFull
                    : LocalAdmissionOutcome.WatermarkExceeded;
            }

            if (tenant is not null)
            {
                int tenantCeiling = request.Class == PoolWorkClass.Batch ? this.batchTenantCeiling : this.limits.PendingPerTenant;
#if NET11_0_OR_GREATER
                bool reserved = false;
                while (!reserved)
                {
                    switch (tenant.TryIncrementReservedPending(tenantCeiling))
                    {
                        case TenantReserveAccepted:
                            reserved = true;
                            break;
                        case TenantReserveFull:
                            return LocalAdmissionOutcome.TenantFull;
                        case TenantReserveRetired:
                            tenant = this.AddTenantSlow(request.Tenant);
                            break;
                    }
                }
#else
                while (true)
                {
                    var tRes = tenant.TryIncrementReservedPending(tenantCeiling);
                    if (tRes == TenantReserveResult.Accepted)
                    {
                        break;
                    }

                    if (tRes == TenantReserveResult.TenantFull)
                    {
                        return LocalAdmissionOutcome.TenantFull;
                    }

                    tenant = this.AddTenantSlow(request.Tenant);
                }
#endif
            }

            if (!this.TryIncrementReservedPending(poolCeiling, out int observedPool))
            {
                if (tenant is not null)
                {
                    Interlocked.Decrement(ref tenant.ReservedPending.Value);
                }

                return observedPool >= this.limits.Pending || !watermarkLimited
                    ? LocalAdmissionOutcome.PoolFull
                    : LocalAdmissionOutcome.WatermarkExceeded;
            }

            return LocalAdmissionOutcome.Accepted;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private (DateTimeOffset Now, long Timestamp, long AdmittedAt) ReadAdmissionClock(DateTimeOffset deadline)
        {
            DateTimeOffset now = this.pool.Clock.GetUtcNow();
            if (now >= deadline || (this.isFifo && !ExecutionTelemetry.QueueWaitEnabled && !ExecutionTelemetry.HandlerDurationEnabled))
            {
                return (now, 0, 0);
            }

            long timestamp = this.pool.Clock.GetTimestamp();
            return (now, timestamp, this.pool.ComputeAdmittedAtMicroseconds(timestamp));
        }

        private DispatchRank CreateRank(long admittedAt, long sequence, PoolWorkClass workClass)
        {
            return DispatchRank.Create(admittedAt, sequence, workClass, this.limits.InteractiveBoost, this.limits.BatchPenalty);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private FastTenantQueue GetOrAddTenant(string tenantName)
        {
            if (Volatile.Read(ref this.primaryTenant) is { } first && StringComparer.Ordinal.Equals(first.Name, tenantName) && !first.IsRetired)
            {
                return first;
            }

            var map = this.tenantMap!;
            if (map.TryGetValue(tenantName, out var existing) && !existing.IsRetired)
            {
                return existing;
            }

            return this.AddTenantSlow(tenantName);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private FastTenantQueue AddTenantSlow(string tenantName)
        {
            var map = this.tenantMap!;
            using (this.tenantListGate.EnterScope())
            {
                if (map.TryGetValue(tenantName, out var existing) && !existing.IsRetired)
                {
                    return existing;
                }

                var current = this.tenantList;
                if (current.Count >= this.nextTenantCompactionCount)
                {
                    current = this.CompactIdleTenantsLocked(current, keepHot: HotTenantCacheLimit / 2);
                    this.nextTenantCompactionCount = (int)Math.Clamp(2L * current.Count, TenantCompactionThreshold, int.MaxValue);
                }

                var created = new FastTenantQueue(tenantName, this.stripeCount, this.isFifo);
                map[tenantName] = created;
                var updated = current.Add(created);
                Volatile.Write(ref this.tenantList, updated);
                if (current.Count == 0)
                {
                    Volatile.Write(ref this.primaryTenant, created);
                }

                return created;
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private void CompactIdleTenants(int keepHot)
        {
            if (this.tenantMap is null)
            {
                return;
            }

            using (this.tenantListGate.EnterScope())
            {
                var current = this.tenantList;
                if (current.Count > keepHot)
                {
                    this.CompactIdleTenantsLocked(current, keepHot);
                }
            }
        }

        private ImmutableList<FastTenantQueue> CompactIdleTenantsLocked(ImmutableList<FastTenantQueue> current, int keepHot)
        {
            var map = (ICollection<KeyValuePair<string, FastTenantQueue>>)this.tenantMap!;
            var updated = current;
            int index = 0;
            int idleKept = 0;
            foreach (var candidate in current)
            {
                if (candidate.IsIdle)
                {
                    if (idleKept < keepHot)
                    {
                        idleKept++;
                    }
                    else if (candidate.TryRetireIdle())
                    {
                        map.Remove(new KeyValuePair<string, FastTenantQueue>(candidate.Name, candidate));
                        updated = updated.RemoveAt(index);
                        continue;
                    }
                }

                index++;
            }

            if (!ReferenceEquals(updated, current))
            {
                Volatile.Write(ref this.tenantList, updated);
                Volatile.Write(ref this.primaryTenant, updated.IsEmpty ? null : updated[0]);
                int nextEpoch = Interlocked.Increment(ref this.tenantRetirementEpoch);
                this.PurgePooledWorkerSessions(nextEpoch);
            }

            return updated;
        }

        private void PurgePooledWorkerSessions(int epoch)
        {
            for (int i = 0; i < WorkerPoolShards; i++)
            {
                ref var slot = ref this.workerPool[i];
                if (Volatile.Read(ref slot.Count) == 0)
                {
                    continue;
                }

                using (slot.Gate.EnterScope())
                {
                    int c = slot.Count;
                    for (int j = 0; j < c; j++)
                    {
                        slot.Items[j]?.PurgeForEpoch(epoch);
                    }
                }
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ReleaseTenantActive(FastTenantQueue tenant)
        {
            bool nowIdle = tenant.DecrementActive(this.perTenantConcurrency);
            if (nowIdle && Volatile.Read(ref this.tenantList).Count >= TenantCompactionThreshold)
            {
                this.CompactIdleTenants(keepHot: HotTenantCacheLimit / 2);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void EnqueueToStripe(FastTenantQueue? tenant, int stripe, QueuedAttempt attempt)
        {
            if (tenant is not null)
            {
                if (this.isFifo)
                {
                    tenant.EnqueueFifo(stripe, attempt, ref this.pool.admissionSequence, this.perTenantConcurrency, ref this.publishedPendingCounter.Value);
                }
                else
                {
                    tenant.EnqueuePriority(attempt, this.perTenantConcurrency, ref this.publishedPendingCounter.Value);
                }

                return;
            }

            var bucket = this.fifoStripes![stripe];
            using (bucket.Gate.EnterScope())
            {
                long seq = Interlocked.Increment(ref this.pool.admissionSequence);
                attempt.Rank = new DispatchRank(0, seq);
                attempt.FastStripe = (short)stripe;
                bool wasEmpty = bucket.Count == 0;
                bucket.Push(attempt);
                if (wasEmpty)
                {
                    Interlocked.Or(ref this.fifoOccupiedMask, 1UL << stripe);
                }

                ExecutionTelemetry.ChangePending(1);
                Interlocked.Increment(ref this.publishedPendingCounter.Value);
            }
        }

        internal void EnsureWorkersRunningFromControl() => this.EnsureWorkersRunning(null);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void EnsureWorkersRunning(FastTenantQueue? hintedTenant)
        {
            if (this.pool.aborting || Volatile.Read(ref this.activeCounter.Value) >= this.AvailableSlots())
            {
                return;
            }

            if (hintedTenant is not null && this.hasPerTenantActiveCap &&
                hintedTenant.ActiveCount >= this.perTenantConcurrency)
            {
                var tenants = Volatile.Read(ref this.tenantList);
                if (tenants.Count == 0 || (tenants.Count == 1 && ReferenceEquals(tenants[0], hintedTenant)))
                {
                    return;
                }
            }

            if (this.ReadPublishedPending() == 0)
            {
                return;
            }

            using var section = this.EnterWorkerSection();
            while (this.TryReserveQueuedWorkerSlot())
            {
                this.SpawnWorkerEmpty();
            }
        }

        private bool TryReserveQueuedWorkerSlot()
        {
            while (!this.pool.aborting && this.ReadPublishedPending() > 0)
            {
                int active = Volatile.Read(ref this.activeCounter.Value);
                if (active >= this.AvailableSlots() || (this.hasPerTenantActiveCap && !this.HasAnyEligibleTenant()))
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref this.activeCounter.Value, active + 1, active) == active)
                {
                    ExecutionTelemetry.ChangeActive(1);
                    return true;
                }
            }

            return false;
        }

        private bool HasAnyEligibleTenant()
        {
            var tenants = Volatile.Read(ref this.tenantList);
            for (int i = 0; i < tenants.Count; i++)
            {
                if (tenants[i].IsEligibleForPop(this.perTenantConcurrency, enforceCap: true))
                {
                    return true;
                }
            }

            return false;
        }

        internal void CancelQueued(QueuedAttempt attempt)
        {
            int stripe = attempt.FastStripe;
            if (stripe < 0)
            {
                return;
            }

            bool tenantIdle = false;
            FastTenantQueue? compactTenant = null;
            if (this.TryEnterFastSection(out int guardSlot))
            {
                try
                {
                    if (!this.TryDetachFromStripe(stripe, attempt, out var tenant))
                    {
                        return;
                    }

                    try
                    {
                        this.pool.FinalizeCancelledAttempt(attempt);
                    }
                    finally
                    {
                        this.CommitDetachedReservation(tenant, out tenantIdle);
                    }

                    if (tenant is not null && tenant.NeedsPriorityCompaction())
                    {
                        compactTenant = tenant;
                    }
                }
                finally
                {
                    this.ExitFastSection(guardSlot);
                }

                if (compactTenant is not null)
                {
                    using (this.pool.EnterPool())
                    {
                        if (compactTenant.NeedsPriorityCompaction())
                        {
                            compactTenant.CompactPriorityQuiesced();
                        }
                    }
                }

                if (tenantIdle && Volatile.Read(ref this.tenantList).Count >= TenantCompactionThreshold)
                {
                    this.CompactIdleTenants(keepHot: HotTenantCacheLimit / 2);
                }

                this.NotifyPostPendingDecrement();
                return;
            }

            using (this.pool.EnterPool())
            {
                if (!this.TryDetachFromStripe(stripe, attempt, out var tenant))
                {
                    return;
                }

                try
                {
                    this.pool.FinalizeCancelledAttempt(attempt);
                }
                finally
                {
                    this.CommitDetachedReservation(tenant, out tenantIdle);
                }

                if (tenant is not null && tenant.NeedsPriorityCompaction())
                {
                    tenant.CompactPriorityQuiesced();
                }

                this.pool.SignalCapacity();
                this.pool.SignalDrained();
            }

            if (tenantIdle && Volatile.Read(ref this.tenantList).Count >= TenantCompactionThreshold)
            {
                this.CompactIdleTenants(keepHot: HotTenantCacheLimit / 2);
            }
        }

        private void CancelQuiesced(QueuedAttempt attempt)
        {
            int stripe = attempt.FastStripe;
            if (stripe < 0 || !this.TryDetachFromStripe(stripe, attempt, out var tenant))
            {
                return;
            }

            try
            {
                this.pool.FinalizeCancelledAttempt(attempt);
            }
            finally
            {
                this.CommitDetachedReservation(tenant, out _);
            }

            if (tenant is not null && tenant.NeedsPriorityCompaction())
            {
                tenant.CompactPriorityQuiesced();
            }

            this.pool.SignalCapacity();
            this.pool.SignalDrained();
        }

        private bool TryDetachFromStripe(int stripe, QueuedAttempt attempt, out FastTenantQueue? tenant)
        {
            if (attempt.FastTenant is { } fastTenant)
            {
                if (!fastTenant.TryRemove(stripe, attempt))
                {
                    tenant = null;
                    return false;
                }

                fastTenant.DecrementPublishedPending(1, this.perTenantConcurrency);
                Interlocked.Decrement(ref this.publishedPendingCounter.Value);
                ExecutionTelemetry.ChangePending(-1);
                tenant = fastTenant;
                return true;
            }

            tenant = null;
            var bucket = this.fifoStripes![stripe];
            using (bucket.Gate.EnterScope())
            {
                if (!bucket.Remove(attempt))
                {
                    return false;
                }

                if (bucket.Count == 0)
                {
                    Interlocked.And(ref this.fifoOccupiedMask, ~(1UL << stripe));
                }
            }

            Interlocked.Decrement(ref this.publishedPendingCounter.Value);
            ExecutionTelemetry.ChangePending(-1);
            return true;
        }

        private void CommitDetachedReservation(FastTenantQueue? tenant, out bool tenantIdle)
        {
            if (tenant is not null)
            {
                int remainingReserved = Interlocked.Decrement(ref tenant.ReservedPending.Value);
                tenantIdle = remainingReserved == 0 && tenant.IsIdle;
            }
            else
            {
                tenantIdle = false;
            }

            Interlocked.Decrement(ref this.reservedPendingCounter.Value);
        }

        internal int CancelMatchingQuiesced(CallerRelay? relay)
        {
            if (this.ReservedPending == 0)
            {
                return 0;
            }

            int totalCancelled = 0;
            if (this.uncappedPoolWideFifo)
            {
                ulong mask = this.fifoOccupiedMask;
                var stripes = this.fifoStripes!;
                while (mask != 0)
                {
                    int s = BitOperations.TrailingZeroCount(mask);
                    mask &= mask - 1;
                    var bucket = stripes[s];
                    int removed = bucket.CancelMatching(relay, this.pool);
                    if (removed > 0)
                    {
                        totalCancelled += removed;
                        if (bucket.Count == 0)
                        {
                            this.fifoOccupiedMask &= ~(1UL << s);
                        }
                    }
                }
            }
            else
            {
                var tenants = this.tenantList;
                for (int i = 0; i < tenants.Count; i++)
                {
                    totalCancelled += tenants[i].CancelMatchingQuiesced(relay, this.pool, this.perTenantConcurrency);
                }
            }

            if (totalCancelled > 0)
            {
                this.DecrementBothPending(totalCancelled);
            }

            return totalCancelled;
        }

        internal int ReadTenantPendingQuiesced(string tenant)
        {
            if (this.ReservedPending == 0)
            {
                return 0;
            }

            if (!this.uncappedPoolWideFifo)
            {
                return this.tenantMap!.TryGetValue(tenant, out var tq) ? Math.Max(0, Volatile.Read(ref tq.ReservedPending.Value)) : 0;
            }

            int count = 0;
            ulong mask = this.fifoOccupiedMask;
            var stripes = this.fifoStripes!;
            while (mask != 0)
            {
                int s = BitOperations.TrailingZeroCount(mask);
                mask &= mask - 1;
                count += stripes[s].CountTenant(tenant);
            }

            return count;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void NotifyPostPendingDecrement()
        {
            if (Volatile.Read(ref this.pool.waitingProducers) > 0)
            {
                this.pool.SignalCapacityFromFast();
            }

            if (Volatile.Read(ref this.needsDrainCheck) != 0 &&
                Volatile.Read(ref this.activeCounter.Value) == 0 &&
                this.ReservedPending == 0)
            {
                this.pool.SignalDrainedFromFast();
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void SpawnWorkerWithAttempt(FastTenantQueue? tenant, QueuedAttempt attempt)
        {
            var worker = this.RentWorker();
            worker.Prepare(tenant, attempt);
            ThreadPool.UnsafeQueueUserWorkItem(worker, preferLocal: false);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void SpawnWorkerEmpty()
        {
            var worker = this.RentWorker();
            worker.Prepare(null, null);
            ThreadPool.UnsafeQueueUserWorkItem(worker, preferLocal: false);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private FastWorker RentWorker()
        {
            int shard = (int)((uint)(Environment.CurrentManagedThreadId * -1640531527) >> 28);
            ref var slot = ref this.workerPool[shard];
            if (Volatile.Read(ref slot.Count) > 0)
            {
                using (slot.Gate.EnterScope())
                {
                    int c = slot.Count;
                    if (c > 0)
                    {
                        int top = c - 1;
                        var w = slot.Items[top]!;
                        slot.Items[top] = null;
                        slot.Count = top;
                        return w;
                    }
                }
            }

            return new FastWorker(this);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ReturnWorker(FastWorker worker)
        {
            int shard = (int)((uint)(Environment.CurrentManagedThreadId * -1640531527) >> 28);
            ref var slot = ref this.workerPool[shard];
            if (Volatile.Read(ref slot.Count) >= WorkerPoolCapPerShard)
            {
                worker.ClearSession();
                return;
            }

            using (slot.Gate.EnterScope())
            {
                int c = slot.Count;
                if (c < WorkerPoolCapPerShard)
                {
                    worker.OnReturnToPool(this.TenantRetirementEpoch);
                    slot.Items[c] = worker;
                    slot.Count = c + 1;
                    return;
                }
            }

            worker.ClearSession();
        }

#if NET11_0_OR_GREATER
        private PopAttemptResult TryPopNextAttempt(FastWorker worker)
        {
            if (Volatile.Read(ref this.pool.waitingProducers) == 0 && this.TryEnterFastSection(out int guardSlot))
            {
                PopAttemptResult result;
                try
                {
                    result = this.TryPopNextCore(worker);
                }
                finally
                {
                    this.ExitFastSection(guardSlot);
                }

                if (result is PoppedAttempt popped)
                {
                    popped.Attempt.LeaveQueue();
                    this.NotifyPostPendingDecrement();
                }

                return result;
            }

            using (this.pool.EnterPool())
            {
                var result = this.TryPopNextCore(worker);
                if (result is PoppedAttempt popped)
                {
                    popped.Attempt.LeaveQueue();
                    this.pool.SignalCapacity();
                    if (Volatile.Read(ref this.needsDrainCheck) != 0 &&
                        Volatile.Read(ref this.activeCounter.Value) == 0 &&
                        this.ReservedPending == 0)
                    {
                        this.pool.SignalDrained();
                    }
                }

                return result;
            }
        }

        private PopAttemptResult TryPopNextCore(FastWorker worker)
        {
            if (this.pool.aborting || Volatile.Read(ref this.activeCounter.Value) > this.AvailableSlots()
                || this.ReadPublishedPending() <= 0)
            {
                return default(NoAttempt);
            }

            if (this.uncappedPoolWideFifo)
            {
                var attempt = this.TryPopPoolFifo();
                if (attempt is null)
                {
                    return default(NoAttempt);
                }

                this.DecrementBothPending();
                ExecutionTelemetry.ChangePending(-1);
                return new PoppedAttempt(null, attempt);
            }

            if (this.isFifo)
            {
                return this.TryPopMultiTenantFifo();
            }

            while (true)
            {
                var tenants = Volatile.Read(ref this.tenantList);
                int count = tenants.Count;
                if (count == 0)
                {
                    return default(NoAttempt);
                }

                if (count == 1)
                {
                    var sole = tenants[0];
                    if (!sole.TryIncrementActiveForPop(this.perTenantConcurrency, this.hasPerTenantActiveCap))
                    {
                        if (!ReferenceEquals(Volatile.Read(ref this.tenantList), tenants))
                        {
                            continue;
                        }

                        return default(NoAttempt);
                    }

                    var popped = sole.TryPopRelaxed(worker);
                    if (popped is null && sole.PublishedPendingCount > 0)
                    {
                        Thread.SpinWait(1);
                        popped = sole.TryPopRelaxed(worker);
                    }

                    if (popped is null)
                    {
                        this.ReleaseTenantActive(sole);
                        if (!ReferenceEquals(Volatile.Read(ref this.tenantList), tenants))
                        {
                            continue;
                        }

                        return default(NoAttempt);
                    }

                    Interlocked.Decrement(ref sole.ReservedPending.Value);
                    sole.DecrementPublishedPending(1, this.perTenantConcurrency);
                    this.DecrementBothPending();
                    ExecutionTelemetry.ChangePending(-1);
                    return new PoppedAttempt(sole, popped);
                }

                ulong ticket = (ulong)Interlocked.Increment(ref this.tenantTurnCursor) - 1;
                int idx = BitOperations.IsPow2(count) ? (int)ticket & (count - 1) : (int)(ticket % (uint)count);
                for (int step = 0; step < count; step++, idx = idx + 1 == count ? 0 : idx + 1)
                {
                    var candidate = tenants[idx];
                    if (!candidate.TryIncrementActiveForPop(this.perTenantConcurrency, this.hasPerTenantActiveCap))
                    {
                        continue;
                    }

                    var popped = candidate.TryPopRelaxed(worker);
                    if (popped is null && candidate.PublishedPendingCount > 0)
                    {
                        Thread.SpinWait(1);
                        popped = candidate.TryPopRelaxed(worker);
                    }

                    if (popped is not null)
                    {
                        Interlocked.Decrement(ref candidate.ReservedPending.Value);
                        candidate.DecrementPublishedPending(1, this.perTenantConcurrency);
                        this.DecrementBothPending();
                        ExecutionTelemetry.ChangePending(-1);
                        return new PoppedAttempt(candidate, popped);
                    }

                    this.ReleaseTenantActive(candidate);
                }

                if (ReferenceEquals(Volatile.Read(ref this.tenantList), tenants))
                {
                    return default(NoAttempt);
                }
            }
        }

        private PopAttemptResult TryPopMultiTenantFifo()
        {
            while (true)
            {
                if (this.pool.aborting || this.ReadPublishedPending() <= 0)
                {
                    return default(NoAttempt);
                }

                var tenants = Volatile.Read(ref this.tenantList);
                int count = tenants.Count;
                if (count == 0)
                {
                    return default(NoAttempt);
                }

                FastTenantQueue? bestTenant = null;
                long bestSeq = long.MaxValue;
                for (int i = 0; i < count; i++)
                {
                    var candidate = tenants[i];
                    if (!candidate.IsEligibleForPop(this.perTenantConcurrency, this.hasPerTenantActiveCap))
                    {
                        continue;
                    }

                    long seq = candidate.PeekBestSequenceHint();
                    if (seq < bestSeq)
                    {
                        bestSeq = seq;
                        bestTenant = candidate;
                    }
                }

                if (bestTenant is null)
                {
                    if (!ReferenceEquals(Volatile.Read(ref this.tenantList), tenants))
                    {
                        continue;
                    }

                    return default(NoAttempt);
                }

                if (!bestTenant.TryIncrementActiveForPop(this.perTenantConcurrency, this.hasPerTenantActiveCap))
                {
                    continue;
                }

                var verifyTenants = Volatile.Read(ref this.tenantList);
                bool olderEligibleFound = false;
                for (int i = 0; i < verifyTenants.Count; i++)
                {
                    var other = verifyTenants[i];
                    if (ReferenceEquals(other, bestTenant) ||
                        !other.IsEligibleForPop(this.perTenantConcurrency, this.hasPerTenantActiveCap))
                    {
                        continue;
                    }

                    if (other.PeekBestSequenceHint() < bestSeq)
                    {
                        olderEligibleFound = true;
                        break;
                    }
                }

                if (olderEligibleFound)
                {
                    this.ReleaseTenantActive(bestTenant);
                    continue;
                }

                var popped = bestTenant.TryPopFifoBounded(bestSeq);
                if (popped is not null)
                {
                    Interlocked.Decrement(ref bestTenant.ReservedPending.Value);
                    bestTenant.DecrementPublishedPending(1, this.perTenantConcurrency);
                    this.DecrementBothPending();
                    ExecutionTelemetry.ChangePending(-1);
                    return new PoppedAttempt(bestTenant, popped);
                }

                this.ReleaseTenantActive(bestTenant);
            }
        }
#else
        private bool TryPopNextAttempt(FastWorker worker, out FastTenantQueue? tenant, out QueuedAttempt? attempt)
        {
            if (Volatile.Read(ref this.pool.waitingProducers) == 0 && this.TryEnterFastSection(out int guardSlot))
            {
                bool ok;
                try
                {
                    ok = this.TryPopNextCore(worker, out tenant, out attempt);
                }
                finally
                {
                    this.ExitFastSection(guardSlot);
                }

                if (ok)
                {
                    attempt!.LeaveQueue();
                    this.NotifyPostPendingDecrement();
                }

                return ok;
            }

            using (this.pool.EnterPool())
            {
                bool ok = this.TryPopNextCore(worker, out tenant, out attempt);
                if (ok)
                {
                    attempt!.LeaveQueue();
                    this.pool.SignalCapacity();
                    if (Volatile.Read(ref this.needsDrainCheck) != 0 &&
                        Volatile.Read(ref this.activeCounter.Value) == 0 &&
                        this.ReservedPending == 0)
                    {
                        this.pool.SignalDrained();
                    }
                }

                return ok;
            }
        }

        private bool TryPopNextCore(FastWorker worker, out FastTenantQueue? tenant, out QueuedAttempt? attempt)
        {
            if (this.pool.aborting || Volatile.Read(ref this.activeCounter.Value) > this.AvailableSlots()
                || this.ReadPublishedPending() <= 0)
            {
                tenant = null;
                attempt = null;
                return false;
            }

            if (this.uncappedPoolWideFifo)
            {
                tenant = null;
                attempt = this.TryPopPoolFifo();
                if (attempt is null)
                {
                    return false;
                }

                this.DecrementBothPending();
                ExecutionTelemetry.ChangePending(-1);
                return true;
            }

            if (this.isFifo)
            {
                return this.TryPopMultiTenantFifo(out tenant, out attempt);
            }

            while (true)
            {
                var tenants = Volatile.Read(ref this.tenantList);
                int count = tenants.Count;
                if (count == 0)
                {
                    tenant = null;
                    attempt = null;
                    return false;
                }

                if (count == 1)
                {
                    var sole = tenants[0];
                    if (!sole.TryIncrementActiveForPop(this.perTenantConcurrency, this.hasPerTenantActiveCap))
                    {
                        if (!ReferenceEquals(Volatile.Read(ref this.tenantList), tenants))
                        {
                            continue;
                        }

                        tenant = null;
                        attempt = null;
                        return false;
                    }

                    var popped = sole.TryPopRelaxed(worker);
                    if (popped is null && sole.PublishedPendingCount > 0)
                    {
                        Thread.SpinWait(1);
                        popped = sole.TryPopRelaxed(worker);
                    }

                    if (popped is null)
                    {
                        this.ReleaseTenantActive(sole);
                        if (!ReferenceEquals(Volatile.Read(ref this.tenantList), tenants))
                        {
                            continue;
                        }

                        tenant = null;
                        attempt = null;
                        return false;
                    }

                    Interlocked.Decrement(ref sole.ReservedPending.Value);
                    sole.DecrementPublishedPending(1, this.perTenantConcurrency);
                    this.DecrementBothPending();
                    ExecutionTelemetry.ChangePending(-1);
                    tenant = sole;
                    attempt = popped;
                    return true;
                }

                ulong ticket = (ulong)Interlocked.Increment(ref this.tenantTurnCursor) - 1;
                int idx = BitOperations.IsPow2(count) ? (int)ticket & (count - 1) : (int)(ticket % (uint)count);
                for (int step = 0; step < count; step++, idx = idx + 1 == count ? 0 : idx + 1)
                {
                    var candidate = tenants[idx];
                    if (!candidate.TryIncrementActiveForPop(this.perTenantConcurrency, this.hasPerTenantActiveCap))
                    {
                        continue;
                    }

                    var popped = candidate.TryPopRelaxed(worker);
                    if (popped is null && candidate.PublishedPendingCount > 0)
                    {
                        Thread.SpinWait(1);
                        popped = candidate.TryPopRelaxed(worker);
                    }

                    if (popped is not null)
                    {
                        Interlocked.Decrement(ref candidate.ReservedPending.Value);
                        candidate.DecrementPublishedPending(1, this.perTenantConcurrency);
                        this.DecrementBothPending();
                        ExecutionTelemetry.ChangePending(-1);
                        tenant = candidate;
                        attempt = popped;
                        return true;
                    }

                    this.ReleaseTenantActive(candidate);
                }

                if (ReferenceEquals(Volatile.Read(ref this.tenantList), tenants))
                {
                    tenant = null;
                    attempt = null;
                    return false;
                }
            }
        }

        private bool TryPopMultiTenantFifo(out FastTenantQueue? tenant, out QueuedAttempt? attempt)
        {
            while (true)
            {
                if (this.pool.aborting || this.ReadPublishedPending() <= 0)
                {
                    tenant = null;
                    attempt = null;
                    return false;
                }

                var tenants = Volatile.Read(ref this.tenantList);
                int count = tenants.Count;
                if (count == 0)
                {
                    tenant = null;
                    attempt = null;
                    return false;
                }

                FastTenantQueue? bestTenant = null;
                long bestSeq = long.MaxValue;
                for (int i = 0; i < count; i++)
                {
                    var candidate = tenants[i];
                    if (!candidate.IsEligibleForPop(this.perTenantConcurrency, this.hasPerTenantActiveCap))
                    {
                        continue;
                    }

                    long seq = candidate.PeekBestSequenceHint();
                    if (seq < bestSeq)
                    {
                        bestSeq = seq;
                        bestTenant = candidate;
                    }
                }

                if (bestTenant is null)
                {
                    if (!ReferenceEquals(Volatile.Read(ref this.tenantList), tenants))
                    {
                        continue;
                    }

                    tenant = null;
                    attempt = null;
                    return false;
                }

                if (!bestTenant.TryIncrementActiveForPop(this.perTenantConcurrency, this.hasPerTenantActiveCap))
                {
                    continue;
                }

                var verifyTenants = Volatile.Read(ref this.tenantList);
                bool olderEligibleFound = false;
                for (int i = 0; i < verifyTenants.Count; i++)
                {
                    var other = verifyTenants[i];
                    if (ReferenceEquals(other, bestTenant) ||
                        !other.IsEligibleForPop(this.perTenantConcurrency, this.hasPerTenantActiveCap))
                    {
                        continue;
                    }

                    if (other.PeekBestSequenceHint() < bestSeq)
                    {
                        olderEligibleFound = true;
                        break;
                    }
                }

                if (olderEligibleFound)
                {
                    this.ReleaseTenantActive(bestTenant);
                    continue;
                }

                var popped = bestTenant.TryPopFifoBounded(bestSeq);
                if (popped is not null)
                {
                    Interlocked.Decrement(ref bestTenant.ReservedPending.Value);
                    bestTenant.DecrementPublishedPending(1, this.perTenantConcurrency);
                    this.DecrementBothPending();
                    ExecutionTelemetry.ChangePending(-1);
                    tenant = bestTenant;
                    attempt = popped;
                    return true;
                }

                this.ReleaseTenantActive(bestTenant);
            }
        }
#endif

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool HasOlderPoolFifoStripe(ulong otherMask, long currentHead)
        {
            var stripes = this.fifoStripes!;
            while (otherMask != 0)
            {
                int s = BitOperations.TrailingZeroCount(otherMask);
                otherMask &= otherMask - 1;
                if (Volatile.Read(ref stripes[s].HeadSequence) < currentHead)
                {
                    return true;
                }
            }

            return false;
        }

        private QueuedAttempt? TryPopPoolFifo()
        {
            var stripes = this.fifoStripes!;
            while (true)
            {
                ulong mask = Volatile.Read(ref this.fifoOccupiedMask);
                if (mask == 0)
                {
                    return null;
                }

                int bestStripe;
                long bestSeq = long.MaxValue;
                if ((mask & (mask - 1)) == 0)
                {
                    bestStripe = BitOperations.TrailingZeroCount(mask);
                    bestSeq = Volatile.Read(ref stripes[bestStripe].HeadSequence);
                    if (bestSeq == long.MaxValue)
                    {
                        if (Volatile.Read(ref this.fifoOccupiedMask) == 0)
                        {
                            return null;
                        }

                        continue;
                    }
                }
                else
                {
                    bestStripe = -1;
                    ulong scan = mask;
                    while (scan != 0)
                    {
                        int s = BitOperations.TrailingZeroCount(scan);
                        scan &= scan - 1;
                        long seq = Volatile.Read(ref stripes[s].HeadSequence);
                        if (seq < bestSeq)
                        {
                            bestSeq = seq;
                            bestStripe = s;
                        }
                    }

                    if (bestStripe < 0)
                    {
                        if (Volatile.Read(ref this.fifoOccupiedMask) == 0)
                        {
                            return null;
                        }

                        continue;
                    }
                }

                var bucket = stripes[bestStripe];
                using (bucket.Gate.EnterScope())
                {
                    if (bucket.Count == 0)
                    {
                        Interlocked.And(ref this.fifoOccupiedMask, ~(1UL << bestStripe));
                        continue;
                    }

                    long currentHead = bucket.HeadSequence;
                    if (currentHead != bestSeq)
                    {
                        continue;
                    }

                    ulong otherMask = Volatile.Read(ref this.fifoOccupiedMask) & ~(1UL << bestStripe);
                    if (otherMask != 0 && this.HasOlderPoolFifoStripe(otherMask, currentHead))
                    {
                        continue;
                    }

                    if (bucket.TryPop(out var popped))
                    {
                        if (bucket.Count == 0)
                        {
                            Interlocked.And(ref this.fifoOccupiedMask, ~(1UL << bestStripe));
                        }

                        return popped;
                    }
                }
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryShedExcessOrAbortedSlot()
        {
            using (this.EnterWorkerSection())
            {
                while (true)
                {
                    int active = Volatile.Read(ref this.activeCounter.Value);
                    if (!this.pool.aborting && active <= this.AvailableSlots())
                    {
                        return false;
                    }

                    if (Interlocked.CompareExchange(ref this.activeCounter.Value, active - 1, active) == active)
                    {
                        ExecutionTelemetry.ChangeActive(-1);
                        break;
                    }
                }
            }

            this.CheckDrainAfterActiveDrop();
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool ReleaseOrReclaimWorkerSlot()
        {
            int remainingActive;
            using (this.EnterWorkerSection())
            {
                remainingActive = Interlocked.Decrement(ref this.activeCounter.Value);
                ExecutionTelemetry.ChangeActive(-1);
                if (this.TryReserveQueuedWorkerSlot())
                {
                    return true;
                }
            }

            if (remainingActive == 0)
            {
                this.CheckDrainAfterActiveDrop();
            }

            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ReleaseActiveWorkerSlot()
        {
            int remaining = Interlocked.Decrement(ref this.activeCounter.Value);
            ExecutionTelemetry.ChangeActive(-1);
            if (remaining == 0)
            {
                this.CheckDrainAfterActiveDrop();
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void CheckDrainAfterActiveDrop()
        {
            if (Volatile.Read(ref this.needsDrainCheck) != 0 &&
                Volatile.Read(ref this.activeCounter.Value) == 0 &&
                this.ReservedPending == 0)
            {
                this.pool.SignalDrainedFromFast();
            }
        }

#if NET11_0_OR_GREATER
        private readonly record struct PoppedAttempt(FastTenantQueue? Tenant, QueuedAttempt Attempt);

        private readonly record struct NoAttempt;

        [Union]
        private readonly struct PopAttemptResult
        {
            private readonly FastTenantQueue? tenant;
            private readonly QueuedAttempt? attempt;

            public PopAttemptResult(PoppedAttempt value)
            {
                this.tenant = value.Tenant;
                this.attempt = value.Attempt;
            }

            public PopAttemptResult(NoAttempt value)
            {
                this.tenant = null;
                this.attempt = null;
            }

            public object Value => this.attempt is not null
                ? new PoppedAttempt(this.tenant, this.attempt)
                : default(NoAttempt);

            public bool HasValue => true;

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public bool TryGetValue(out PoppedAttempt value)
            {
                if (this.attempt is not null)
                {
                    value = new PoppedAttempt(this.tenant, this.attempt);
                    return true;
                }

                value = default;
                return false;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public bool TryGetValue(out NoAttempt value)
            {
                value = default;
                return this.attempt is null;
            }
        }
#endif

        [StructLayout(LayoutKind.Sequential)]
        private struct WorkerPoolShard
        {
            internal Lock Gate;
            internal FastWorker?[] Items;
            internal int Count;
            private readonly long pad0;
            private readonly long pad1;
            private readonly long pad2;
            private readonly long pad3;
            private readonly long pad4;
            private readonly long pad5;
        }

        internal sealed class FastWorker(FastPoolEngine engine) : IThreadPoolWorkItem
        {
            private const int SessionCacheSize = 16;
            private const int SessionCacheMask = SessionCacheSize - 1;

            private FastTenantQueue? currentTenant;
            private QueuedAttempt? nextAttempt;
            private ConcurrentPriorityQueue<int, DispatchRank>? activeQueue;
            private ConcurrentPriorityQueue<int, DispatchRank>.WorkerSession inlineSession;
            private int activeSlot = -1;
            private int evictToggle;
            private int observedRetirementEpoch = engine.TenantRetirementEpoch;
            private bool hasSessionTable;
            private ConcurrentPriorityQueue<int, DispatchRank>?[]? sessionQueues;
            private ConcurrentPriorityQueue<int, DispatchRank>.WorkerSession[]? sessions;

            internal void Prepare(FastTenantQueue? tenant, QueuedAttempt? attempt)
            {
                this.currentTenant = tenant;
                this.nextAttempt = attempt;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            internal bool TryDequeueFrom(ConcurrentPriorityQueue<int, DispatchRank> queue, out int slot, out DispatchRank rank)
            {
                if (ReferenceEquals(this.activeQueue, queue))
                {
                    if (this.activeSlot < 0)
                    {
                        return this.inlineSession.TryDequeue(out slot, out rank);
                    }

                    var cachedSlots = this.sessions
                        ?? throw new InvalidOperationException("FastWorker session cache was uninitialized for active slot.");
                    return cachedSlots[this.activeSlot].TryDequeue(out slot, out rank);
                }

                return this.TryDequeueAfterSwitch(queue, out slot, out rank);
            }

            [MethodImpl(MethodImplOptions.NoInlining)]
            private bool TryDequeueAfterSwitch(ConcurrentPriorityQueue<int, DispatchRank> queue, out int slot, out DispatchRank rank)
            {
                if (this.activeQueue is null && !this.hasSessionTable)
                {
                    this.activeQueue = queue;
                    this.inlineSession = queue.CreateSession();
                    this.activeSlot = -1;
                    return this.inlineSession.TryDequeue(out slot, out rank);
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

                this.hasSessionTable = true;
                int idx0 = (int)((uint)(RuntimeHelpers.GetHashCode(queue) * -1640531527) >> 28) & SessionCacheMask;
                if (ReferenceEquals(queues[idx0], queue))
                {
                    this.activeQueue = queue;
                    this.activeSlot = idx0;
                    return slots[idx0].TryDequeue(out slot, out rank);
                }

                int idx1 = (idx0 + 1) & SessionCacheMask;
                if (ReferenceEquals(queues[idx1], queue))
                {
                    this.activeQueue = queue;
                    this.activeSlot = idx1;
                    return slots[idx1].TryDequeue(out slot, out rank);
                }

                int target = queues[idx0] is null
                    ? idx0
                    : queues[idx1] is null
                        ? idx1
                        : (idx0 + (this.evictToggle ^= 1)) & SessionCacheMask;
                queues[target] = queue;
                slots[target] = queue.CreateSession();
                this.activeQueue = queue;
                this.activeSlot = target;
                return slots[target].TryDequeue(out slot, out rank);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            internal void OnReturnToPool(int currentEpoch)
            {
                if (this.observedRetirementEpoch != currentEpoch)
                {
                    this.observedRetirementEpoch = currentEpoch;
                    this.ClearSession();
                }
            }

            internal void PurgeForEpoch(int epoch)
            {
                this.observedRetirementEpoch = epoch;
                this.ClearSession();
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            internal void ClearSession()
            {
                this.activeQueue = null;
                this.inlineSession = default;
                this.activeSlot = -1;
                if (this.hasSessionTable)
                {
                    if (this.sessionQueues is { } queues)
                    {
                        Array.Clear(queues);
                    }

                    if (this.sessions is { } slots)
                    {
                        Array.Clear(slots);
                    }

                    this.hasSessionTable = false;
                }
            }

            public void Execute()
            {
                var abort = engine.pool.abortSignal.Token;
                var tenant = this.currentTenant;
                var attempt = this.nextAttempt;
                this.currentTenant = null;
                this.nextAttempt = null;
                int syncRuns = 0;

                while (true)
                {
                    if (attempt is null)
                    {
                        if (engine.TryShedExcessOrAbortedSlot())
                        {
                            engine.ReturnWorker(this);
                            return;
                        }

#if NET11_0_OR_GREATER
                        switch (engine.TryPopNextAttempt(this))
                        {
                            case PoppedAttempt(var poppedTenant, var poppedAttempt):
                                tenant = poppedTenant;
                                attempt = poppedAttempt;
                                break;
                            case NoAttempt:
                                if (engine.ReleaseOrReclaimWorkerSlot())
                                {
                                    continue;
                                }

                                engine.ReturnWorker(this);
                                return;
                        }
#else
                        if (!engine.TryPopNextAttempt(this, out tenant, out attempt))
                        {
                            if (engine.ReleaseOrReclaimWorkerSlot())
                            {
                                continue;
                            }

                            engine.ReturnWorker(this);
                            return;
                        }
#endif
                    }

                    ValueTask pendingRun;
                    try
                    {
                        var currentAttempt = attempt!;
                        attempt = null;
                        pendingRun = currentAttempt.RunAsync(abort);
                    }
                    catch (Exception)
                    {
                        if (tenant is not null)
                        {
                            engine.ReleaseTenantActive(tenant);
                        }

                        engine.ReleaseActiveWorkerSlot();
                        engine.ReturnWorker(this);
                        throw;
                    }

                    if (!pendingRun.IsCompletedSuccessfully)
                    {
                        _ = this.ContinueAsync(pendingRun, tenant);
                        return;
                    }

                    if (tenant is not null)
                    {
                        engine.ReleaseTenantActive(tenant);
                        tenant = null;
                    }

                    if (++syncRuns >= MaxSyncBurstPerTurn)
                    {
                        if (engine.TryShedExcessOrAbortedSlot())
                        {
                            engine.ReturnWorker(this);
                            return;
                        }

                        ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
                        return;
                    }
                }
            }

            private async Task ContinueAsync(ValueTask pendingRun, FastTenantQueue? tenant)
            {
                bool completed = false;
                try
                {
                    await pendingRun;
                    completed = true;
                }
                finally
                {
                    if (tenant is not null)
                    {
                        engine.ReleaseTenantActive(tenant);
                    }

                    if (!completed || engine.TryShedExcessOrAbortedSlot())
                    {
                        if (!completed)
                        {
                            engine.ReleaseActiveWorkerSlot();
                        }

                        engine.ReturnWorker(this);
                    }
                    else if (engine.ReadPublishedPending() > 0)
                    {
                        ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
                    }
                    else if (engine.ReleaseOrReclaimWorkerSlot())
                    {
                        ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
                    }
                    else
                    {
                        engine.ReturnWorker(this);
                    }
                }
            }
        }
    }
}
