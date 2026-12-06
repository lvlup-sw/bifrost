using System.Collections.Concurrent;

using Bifrost.Concurrency;

namespace Strategos.Execution;

internal sealed partial class LocalPool
{
    private readonly record struct DequeueTurn(TenantQueue Tenant, KeyQueue Key, DequeueLane Lane, ConcurrentPriorityQueue<long, DispatchRank> Queue);

    private async Task DequeueAndRunAsync(TenantQueue tenant, KeyQueue key, DequeueLane lane, ConcurrentPriorityQueue<long, DispatchRank> queue)
    {
        var abort = this.abortSignal.Token;
        using var shutdown = this.workerReuse is null ? null : CancellationTokenSource.CreateLinkedTokenSource(abort);
        var workerShutdown = shutdown?.Token ?? abort;
        WorkerGrant? worker;
        QueuedAttempt? attempt;
        while (true)
        {
            (attempt, worker) = this.ClaimReservedTurn(tenant, key, lane, queue);
            if (attempt is null) return;
            if (worker is not null) break;
            if (this.workerReuse is null)
            {
                await this.RunAsync(tenant, key, attempt).ConfigureAwait(false);
                return;
            }

            // A competing key always gets a fresh fair turn. Its worker can run that
            // turn directly after release instead of queuing another ThreadPool item.
            DequeueTurn? next;
            bool completed = false;
            try
            {
                await attempt.RunAsync(abort, null, workerShutdown).ConfigureAwait(false);
                completed = true;
            }
            finally
            {
                using (this.EnterPool())
                {
                    next = this.ReleaseSlot(tenant, key, lane.Dependency, handoff: completed);
                }
            }

            if (next is not { } turn) return;
            (tenant, key, lane, queue) = turn;
        }

        try
        {
            do
            {
                await attempt.RunAsync(abort, null, workerShutdown).ConfigureAwait(false);
            }
            while ((attempt = this.TryReuseSlot(lane, worker) ?? this.RevalidateWorkerSlot(lane, worker)) is not null);
        }
        finally
        {
            using (this.EnterPool())
            {
                this.workerReuse!.Workers.Remove(worker);
                this.ReleaseSlot(tenant, key, lane.Dependency);
            }
        }
    }

    private (QueuedAttempt? Attempt, WorkerGrant? Worker) ClaimReservedTurn(TenantQueue tenant, KeyQueue key,
        DequeueLane lane, ConcurrentPriorityQueue<long, DispatchRank> queue)
    {
        while (true)
        {
            // CPQ holds only sequence numbers. A worker must win removal of the
            // live entry before the attempt can leave queued cancellation behind.
            bool found = queue.TryDequeue(out long id, out _);
            using (this.EnterPool())
            {
                if (found && queue == lane.Queue && lane.Live.TryRemove(id, out var attempt))
                {
                    key.Concurrent!.Claim(lane);
                    this.CommitStart(tenant, key, attempt);
                    this.Transition(attempt, LocalWorkState.Running);
                    WorkerGrant? worker = null;
                    if (this.workerReuse is { } reuse && this.tenants.Count == 1 && tenant.Keys.Count == 1)
                    {
                        worker = new();
                        reuse.Workers.Add(worker);
                    }

                    return (attempt, worker);
                }

                if (lane.Count > 0 && (found || queue != lane.Queue))
                {
                    queue = lane.Queue;
                    continue;
                }

                key.Concurrent!.ReturnReservation(lane);
                this.ReleaseSlot(tenant, key, lane.Dependency);
                return default;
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

            lane.Live[attempt.Rank.AdmissionSequence] = attempt;
            ++lane.Count;
            lane.Queue.Enqueue(attempt.Rank.AdmissionSequence, attempt.Rank);
            ++this.Count;
        }

        internal DequeueLane Reserve()
        {
            DequeueLane? best = null;
            foreach (var lane in this.lanes)
            {
                if (lane.Available == 0) continue;
                if (best is null || lane.BestRank < best.BestRank) best = lane;
            }

            var selected = best ?? throw new InvalidOperationException("A ready key needs an eligible lane.");
            selected.Reserved++;
            return selected;
        }

        internal bool Cancel(QueuedAttempt attempt)
        {
            var lane = this.Find(attempt.Dependency);
            if (lane is null || !lane.Live.TryRemove(attempt.Rank.AdmissionSequence, out _)) return false;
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

        internal QueuedAttempt Any() => this.lanes.First(lane => lane.Count > 0).Live.First().Value;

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

        internal ConcurrentDictionary<long, QueuedAttempt> Live { get; } = [];

        internal ConcurrentPriorityQueue<long, DispatchRank> Queue { get; private set; } = Create(stripes);

        internal int Count { get; set; }

        internal int Reserved { get; set; }

        internal int Available => this.Dependency?.IsAvailable == false ? 0 : Math.Max(0, this.Count - this.Reserved);

        internal DispatchRank BestRank => this.Live.Min(entry => entry.Value.Rank);

        // Bound cancelled IDs even while dispatch is paused. In-flight readers of the old
        // generation must retry against the replacement before committing a claim.
        internal void CompactAfterCancel()
        {
            if (++this.cancellations < Math.Max(32, this.Count)) return;
            var replacement = Create(stripes);
            foreach (var (id, item) in this.Live) replacement.Enqueue(id, item.Rank);
            this.Queue = replacement;
            this.cancellations = 0;
        }

        private static ConcurrentPriorityQueue<long, DispatchRank> Create(int stripes) =>
            ConcurrentPriorityQueue<long, DispatchRank>.Create(new() { SubQueueCount = stripes });
    }
}
