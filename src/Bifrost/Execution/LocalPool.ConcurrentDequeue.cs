using Bifrost.Concurrency;

namespace Strategos.Execution;

internal sealed partial class LocalPool
{
    private async Task DequeueAndRunAsync(TenantQueue tenant, KeyQueue key, DequeueLane lane, ConcurrentPriorityQueue<long, DispatchRank> queue)
    {
        QueuedAttempt? attempt;
        while (true)
        {
            // The CPQ contains sequence numbers only. Cancellation can settle a ticket while
            // a worker is here. Ownership is transferred only by removing the live entry below.
            bool found = queue.TryDequeue(out long id, out _);
            lock (this.gate)
            {
                if (found && queue == lane.Queue && lane.Live.Remove(id, out attempt))
                {
                    key.Concurrent!.Claim(lane);
                    this.CommitStart(tenant, key, attempt);
                    this.Transition(attempt, LocalWorkState.Running);
                    break;
                }

                if (lane.Live.Count > 0 && (found || queue != lane.Queue))
                {
                    queue = lane.Queue;
                    continue;
                }

                key.Concurrent!.ReturnReservation(lane);
                this.ReleaseSlot(tenant, key, lane.Dependency);
                return;
            }
        }

        await this.RunAsync(tenant, key, attempt).ConfigureAwait(false);
    }

    // All lane metadata belongs to the pool gate. Separate lanes let a reservation own
    // exactly one dependency permit even if a key mixes guarded and unguarded jobs.
    private sealed class ConcurrentKeyQueue(int stripes)
    {
        private readonly List<DequeueLane> lanes = [];

        internal int Count { get; private set; }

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

            lane.Live.Add(attempt.Rank.AdmissionSequence, attempt);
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
            if (lane is null || !lane.Live.Remove(attempt.Rank.AdmissionSequence)) return false;
            --this.Count;
            if (lane.Live.Count == 0 && lane.Reserved == 0)
            {
                this.lanes.Remove(lane);
            }
            else
            {
                lane.CompactAfterCancel();
            }

            return true;
        }

        internal QueuedAttempt Any() => this.lanes.First(lane => lane.Live.Count > 0).Live.Values.First();

        internal void Claim(DequeueLane lane)
        {
            --this.Count;
            this.ReturnReservation(lane);
        }

        internal void ReturnReservation(DequeueLane lane)
        {
            --lane.Reserved;
            if (lane.Reserved == 0 && lane.Live.Count == 0) this.lanes.Remove(lane);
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

        internal Dictionary<long, QueuedAttempt> Live { get; } = [];

        internal ConcurrentPriorityQueue<long, DispatchRank> Queue { get; private set; } = Create(stripes);

        internal int Reserved { get; set; }

        internal int Available => this.Dependency?.IsAvailable == false ? 0 : Math.Max(0, this.Live.Count - this.Reserved);

        internal DispatchRank BestRank => this.Live.Values.Min(item => item.Rank);

        // Bound cancelled IDs even while dispatch is paused. In-flight readers of the old
        // generation must retry against the replacement before committing a claim.
        internal void CompactAfterCancel()
        {
            if (++this.cancellations < Math.Max(32, this.Live.Count)) return;
            var replacement = Create(stripes);
            foreach (var item in this.Live.Values) replacement.Enqueue(item.Rank.AdmissionSequence, item.Rank);
            this.Queue = replacement;
            this.cancellations = 0;
        }

        private static ConcurrentPriorityQueue<long, DispatchRank> Create(int stripes) =>
            ConcurrentPriorityQueue<long, DispatchRank>.Create(new() { SubQueueCount = stripes });
    }
}
