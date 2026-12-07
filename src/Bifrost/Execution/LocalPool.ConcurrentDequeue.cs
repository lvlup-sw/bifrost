using Bifrost.Concurrency;

namespace Strategos.Execution;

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
            await this.RunAsync(tenant, key, initial, handoffs).ConfigureAwait(false);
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
                    if (!run.IsCompletedSuccessfully)
                    {
                        await run.ConfigureAwait(false);
                    }
                }
                while ((attempt = this.TryReuseSlot(worker!) ?? await this.RevalidateWorkerSlotAsync(worker!).ConfigureAwait(false)) is not null);

                completed = true;
                OrderedTurn? ordered;
                DequeueTurn? next;
                await this.WaitForGateAsync().ConfigureAwait(false);
                using (this.EnterPool())
                {
                    var activeTenant = worker!.ActiveTenant;
                    var activeKey = worker.ActiveKey;
                    var mode = handoffs < MaximumOrderedHandoffs ? Handoff.Any : Handoff.None;
                    next = this.ReleaseSlot(activeTenant, activeKey, lane.Dependency, mode, out ordered);
                    if (next is null)
                    {
                        this.workerReuse.Workers.Remove(worker);
                        worker = null;
                    }
                }

                if (ordered is { } orderedTurn)
                {
                    await this.RunAsync(orderedTurn.Tenant, orderedTurn.Key, orderedTurn.Attempt, handoffs + 1).ConfigureAwait(false);
                    return;
                }

                if (next is not { } turn) return;
                (tenant, key, lane, queue) = turn;
                ++handoffs;
            }
        }
        finally
        {
            if (worker is not null)
            {
                await this.WaitForGateAsync().ConfigureAwait(false);
                using (this.EnterPool())
                {
                    var activeTenant = worker.ActiveTenant;
                    var activeKey = worker.ActiveKey;
                    this.workerReuse.Workers.Remove(worker);
                    this.ReleaseSlot(activeTenant, activeKey, lane.Dependency, handoff: completed && handoffs < MaximumOrderedHandoffs);
                }
            }
        }
    }

    // A warm worker must not block a ThreadPool thread on a held gate. Workers that still hold
    // credits need those threads to finish the backlog, and on a small machine one blocked thread
    // per spent worker starves them until the pool injects more. Yield until the gate is free.
    private async ValueTask WaitForGateAsync()
    {
        while (!this.gate.TryEnter())
        {
            await Task.Yield();
        }

        this.gate.Exit();
    }

    private async ValueTask<QueuedAttempt?> RevalidateWorkerSlotAsync(WorkerGrant worker)
    {
        await this.WaitForGateAsync().ConfigureAwait(false);
        return this.RevalidateWorkerSlot(worker);
    }

    // A claim requires a current queue generation and a live slot.
    private QueuedAttempt? ClaimReservedTurn(TenantQueue tenant, KeyQueue key,
        DequeueLane lane, ConcurrentPriorityQueue<int, DispatchRank> queue, ref WorkerGrant? worker, bool registerGrant)
    {
        while (true)
        {
            bool found = queue.TryDequeue(out int slot, out var rank);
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
                            this.workerReuse!.Workers.Add(worker);
                        }
                        else
                        {
                            worker.WindowStartTenant = worker.ActiveTenant = tenant;
                            worker.WindowStartKey = worker.ActiveKey = key;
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
    private sealed class ConcurrentKeyQueue(int stripes)
    {
        private readonly List<DequeueLane> lanes = [];

        internal int Count { get; private set; }

        internal void CommitReusedClaims(int claims) => this.Count -= claims;

        internal DequeueLane? SoleLane => this.lanes.Count == 1 ? this.lanes[0] : null;

        internal int Available
        {
            get
            {
                int available = 0;
                foreach (var lane in this.lanes) available += lane.Available;
                return available;
            }
        }

        internal void Add(QueuedAttempt attempt)
        {
            var lane = this.Find(attempt.Dependency);
            if (lane is null)
            {
                lane = new(attempt.Dependency, stripes);
                this.lanes.Add(lane);
            }

            lane.Add(attempt);
            ++lane.Count;
            ++this.Count;
        }

        internal DequeueLane Reserve()
        {
            DequeueLane? best = null;
            DispatchRank bestRank = default;
            foreach (var lane in this.lanes)
            {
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
                this.lanes.Remove(lane);
            }
            else
            {
                lane.CompactAfterCancel();
            }

            return true;
        }

        internal QueuedAttempt Any() => this.lanes.First(lane => lane.Count > 0).Any();

        internal int CancelMatching(CallerRelay? relay, LocalPool pool)
        {
            int cancelled = 0;
            for (int i = this.lanes.Count - 1; i >= 0; i--)
            {
                var lane = this.lanes[i];
                int laneCancelled = lane.CancelMatching(relay, pool);
                if (laneCancelled == 0) continue;
                lane.Count -= laneCancelled;
                this.Count -= laneCancelled;
                cancelled += laneCancelled;
                if (lane.Count == 0 && lane.Reserved == 0)
                {
                    this.lanes.RemoveAt(i);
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
            if (lane.Reserved == 0 && lane.Count == 0) this.lanes.Remove(lane);
        }

        private DequeueLane? Find(LocalDependency? dependency)
        {
            foreach (var lane in this.lanes)
            {
                if (lane.Dependency == dependency) return lane;
            }

            return null;
        }
    }

    private sealed class DequeueLane(LocalDependency? dependency, int stripes)
    {
        private int cancellations;

        internal LocalDependency? Dependency { get; } = dependency;

        // Admission and resizing hold the pool gate. A grant closes before either can
        // run. Among concurrent workers only the winner may clear a particular slot.
        private QueuedAttempt?[] tickets = new QueuedAttempt?[4];
        private int nextSlot;
        private int abortSlot;

        // Reserve spare slots to keep the amortized cost of wrapping past sparse survivors constant.
        internal void Add(QueuedAttempt attempt)
        {
            if (this.Count >= this.tickets.Length / 2 && this.tickets.Length < Array.MaxLength)
            {
                Array.Resize(ref this.tickets, (int)Math.Min(Array.MaxLength, (long)this.tickets.Length * 2));
            }

            if (this.Count == this.tickets.Length) throw new InvalidOperationException("The lane reached the maximum array length.");
            while (this.tickets[this.nextSlot] is not null) this.AdvanceSlot();
            int slot = this.nextSlot;
            this.AdvanceSlot();
            attempt.LaneSlot = slot;
            this.tickets[slot] = attempt;
            this.Queue.Enqueue(slot, attempt.Rank);
        }

        private void AdvanceSlot()
        {
            if (++this.nextSlot == this.tickets.Length) this.nextSlot = 0;
        }

        // A late cancellation can refer to an old lane whose replacement has fewer slots.
        internal bool Cancel(QueuedAttempt attempt) => (uint)attempt.LaneSlot < (uint)this.tickets.Length &&
            this.Take(attempt.LaneSlot, attempt.Rank) is not null;

        // A cancelled entry can outlive its slot. The admission sequence identifies the occupant that
        // the heap entry may claim.
        internal QueuedAttempt? Take(int slot, DispatchRank rank)
        {
            var attempt = Volatile.Read(ref this.tickets[slot]);
            if (attempt is null || attempt.Rank.AdmissionSequence != rank.AdmissionSequence) return null;
            return Interlocked.CompareExchange(ref this.tickets[slot], null, attempt) == attempt ? attempt : null;
        }

        // Only pool abort enumerates tickets, after new admissions have stopped.
        internal QueuedAttempt Any()
        {
            while (this.tickets[this.abortSlot] is null) ++this.abortSlot;
            return this.tickets[this.abortSlot]!;
        }

        internal int CancelMatching(CallerRelay? relay, LocalPool pool)
        {
            if (this.Count == 0) return 0;
            int cancelled = 0;
            var items = this.tickets;
            for (int i = 0; i < items.Length; i++)
            {
                if (Volatile.Read(ref items[i]) is { } attempt && (relay is null || attempt.CallerRelay == relay) &&
                    this.Take(i, attempt.Rank) is not null)
                {
                    ++cancelled;
                    pool.FinalizeCancelledAttempt(attempt);
                }
            }

            return cancelled;
        }

        internal ConcurrentPriorityQueue<int, DispatchRank> Queue { get; private set; } = Create(stripes);

        internal int Count { get; set; }

        internal int Reserved { get; set; }

        internal int Available => this.Dependency?.IsAvailable == false ? 0 : Math.Max(0, this.Count - this.Reserved);

        internal DispatchRank NextAvailableRank()
        {
            if (this.Reserved == 0)
            {
                DispatchRank best = default;
                bool any = false;
                foreach (var item in this.tickets)
                {
                    if (item is null) continue;
                    if (!any || item.Rank < best)
                    {
                        best = item.Rank;
                        any = true;
                    }
                }

                return any ? best : throw new InvalidOperationException("An available lane needs a queued ticket.");
            }

            var ranks = new List<DispatchRank>(this.Count);
            foreach (var item in this.tickets)
            {
                if (item is not null) ranks.Add(item.Rank);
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
            var replacement = Create(stripes);
            if (this.Count > 0)
            {
                foreach (var item in this.tickets)
                {
                    if (item is not null) replacement.Enqueue(item.LaneSlot, item.Rank);
                }
            }

            this.Queue = replacement;
            this.cancellations = 0;
        }

        private static ConcurrentPriorityQueue<int, DispatchRank> Create(int stripes) =>
            new(subQueueCount: stripes, boundedCapacity: -1, comparer: null, deferStripes: true);
    }
}
