using Bifrost.Concurrency;

internal static class InstalledSurface
{
    internal static void Verify()
    {
        var comparer = Comparer<int>.Create((left, right) => right.CompareTo(left));
        var options = new ConcurrentPriorityQueueOptions<int>
        {
            Capacity = 1, SubQueueCount = 1, Stickiness = 2, BufferCapacity = 4, Comparer = comparer,
        };
        var queue = ConcurrentPriorityQueue<string, int>.Create(options);
        Check(queue.Capacity == options.Capacity && queue.SubQueueCount == options.SubQueueCount &&
            queue.Stickiness == options.Stickiness && queue.BufferCapacity == options.BufferCapacity &&
            ReferenceEquals(queue.Comparer, options.Comparer), "configuration");
        Check(new ConcurrentPriorityQueue<string, int>().IsEmpty, "default construction");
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
        Console.WriteLine("All 32 original compiled queue declarations, including the option and enumerator surfaces, passed.");
    }

    private static void Check(bool accepted, string operation)
    {
        if (!accepted) throw new InvalidOperationException($"Installed queue failed {operation}.");
    }
}
