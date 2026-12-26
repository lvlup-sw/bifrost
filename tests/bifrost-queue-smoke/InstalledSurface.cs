using Bifrost.Concurrency;

internal static class InstalledSurface
{
    internal static void Verify()
    {
        var comparer = Comparer<int>.Create((left, right) => right.CompareTo(left));
        var options = new ConcurrentPriorityQueueOptions<int>
        {
            Capacity = 1, StripeCount = 1, Stickiness = 2, BufferCapacity = 4, Comparer = comparer,
        };
        var queue = ConcurrentPriorityQueue<string, int>.Create(options);
        Check(queue.Capacity == options.Capacity && queue.StripeCount == options.StripeCount &&
            queue.MaxStripeCount == options.StripeCount &&
            queue.Stickiness == options.Stickiness && queue.BufferCapacity == options.BufferCapacity &&
            ReferenceEquals(queue.Comparer, options.Comparer), "configuration");
        var defaultQueue = new ConcurrentPriorityQueue<string, int>();
        Check(defaultQueue.IsEmpty && defaultQueue.StripeCount <= defaultQueue.MaxStripeCount, "default construction");
        var ordered = new ConcurrentPriorityQueue<string, int>(comparer);
        ordered.Enqueue("lower", 1);
        ordered.Enqueue("higher", 2);
        Check(ordered.TryPeekBestObserved(out var next, out var priority) && next == "higher" && priority == 2, "custom comparer");
        Check(ordered.TryDequeueBestObserved(out next, out priority) && next == "higher" && priority == 2, "observed removal");

        Check(queue.TryEnqueue("only", 4) && !queue.TryEnqueue("excess", 3) && queue.Count == 1, "bounded admission");
        Check(queue.ToArray() is [("only", 4)], "snapshot");
        var snapshot = queue.GetEnumerator();
        queue.Clear();
        Check(snapshot.MoveNext() && snapshot.Current == ("only", 4) && !snapshot.MoveNext(), "snapshot isolation");
        snapshot.Reset();
        Check(snapshot.MoveNext() && snapshot.Current == ("only", 4), "snapshot reset");
        snapshot.Dispose();
        var emptyEnumerator = new ConcurrentPriorityQueue<string, int>.Enumerator();
        emptyEnumerator.Dispose();
        Check(queue.IsEmpty && !queue.TryDequeue(out _, out _) && !queue.TryPeekBestObserved(out _, out _), "empty removal");
        queue.Enqueue("again", 5);
        Check(queue.TryDequeue(out next, out priority) && next == "again" && priority == 5, "capacity reuse");

        var sotaQueue = ConcurrentPriorityQueue<int, AotTrustedRank>.Create(new()
        {
            StripeCount = 16,
            BufferCapacity = 8,
            LocalityMode = PriorityQueueLocalityMode.Enabled,
        });
        Check(sotaQueue.LocalityMode == PriorityQueueLocalityMode.Enabled && sotaQueue.IsLocalityActive && sotaQueue.IsStickinessAdaptive, "locality and adaptive stickiness option");
        var pinnedOne = ConcurrentPriorityQueue<string, int>.Create(new() { StripeCount = 4, Stickiness = 1 });
        Check(!pinnedOne.IsStickinessAdaptive && !queue.IsStickinessAdaptive, "pinned stickiness option");
        ReadOnlySpan<(string Element, int Priority)> refBatch = [("alpha", 3), ("beta", 1), ("gamma", 2)];
        pinnedOne.EnqueueRange(refBatch);
        var refOut = new (string Element, int Priority)[3];
        int refPopped = 0;
        while (refPopped < 3)
        {
            int step = pinnedOne.TryDequeueRange(refOut.AsSpan(refPopped));
            Check(step > 0, "indirect batch dequeue step");
            refPopped += step;
        }

        Check(pinnedOne.IsEmpty && refPopped == 3, "indirect batch drain");
        var session = sotaQueue.CreateSession();
        ReadOnlySpan<(int Element, AotTrustedRank Priority)> batch =
        [
            (10, new AotTrustedRank(10, 1)),
            (2, new AotTrustedRank(2, 2)),
            (7, new AotTrustedRank(7, 3)),
        ];
        session.EnqueueRange(batch);
        Span<(int Element, AotTrustedRank Priority)> outBatch = stackalloc (int, AotTrustedRank)[3];
        int got = session.TryDequeueRange(outBatch);
        Check(got >= 1 && got <= 3, "session batch dequeue");
        while (session.TryDequeue(out _, out _))
        {
        }

        Check(sotaQueue.IsEmpty, "sota drain");

        var adaptiveQueue = ConcurrentPriorityQueue<int, long>.Create(new() { StripeCount = 4 });
        Check(adaptiveQueue.BufferCapacity == 8, "default buffer capacity");
        for (int i = 0; i < 320; i++)
        {
            adaptiveQueue.Enqueue(i, i);
        }

        int adaptiveDrained = 0;
        while (adaptiveQueue.TryDequeue(out _, out _))
        {
            adaptiveDrained++;
        }

        Check(adaptiveDrained == 320 && adaptiveQueue.IsEmpty, "adaptive ascending and deep drain");
        Console.WriteLine("All compiled queue declarations, including batch, indirect slab, adaptive stickiness, session, locality, and NonThrowingComparable surfaces, passed.");
    }

    [NonThrowingComparable]
    private readonly record struct AotTrustedRank(long VirtualTime, int Tie) : IComparable<AotTrustedRank>
    {
        public int CompareTo(AotTrustedRank other)
        {
            int c = VirtualTime.CompareTo(other.VirtualTime);
            return c != 0 ? c : Tie.CompareTo(other.Tie);
        }
    }

    private static void Check(bool accepted, string operation)
    {
        if (!accepted) throw new InvalidOperationException($"Installed queue failed {operation}.");
    }
}
