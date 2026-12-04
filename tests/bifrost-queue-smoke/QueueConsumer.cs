using Bifrost.Concurrency;

internal static class QueueConsumer
{
    public static void VerifyBoundedContention()
    {
        const int capacity = 256;
        var queue = ConcurrentPriorityQueue<int, int>.Create(new()
        {
            Capacity = capacity,
            SubQueueCount = 8,
            BufferCapacity = 16,
            Comparer = Comparer<int>.Create((left, right) => right.CompareTo(left)),
        });

        var accepted = new bool[4 * capacity];
        Parallel.For(0, accepted.Length, id => accepted[id] = queue.TryEnqueue(id, id));
        int[] expected = Enumerable.Range(0, accepted.Length).Where(id => accepted[id]).OrderDescending().ToArray();
        if (expected.Length != capacity || queue.Count != capacity || queue.TryEnqueue(-1, -1))
        {
            throw new InvalidOperationException("The bounded queue did not reserve exactly one slot per successful writer.");
        }

        int[] snapshot = queue.ToArray().Select(pair => pair.Element).OrderDescending().ToArray();
        var enumerated = new HashSet<int>();
        foreach (var (item, priority) in queue)
        {
            if (item != priority || !enumerated.Add(item))
            {
                throw new InvalidOperationException("Enumeration lost the identity of a queued item.");
            }
        }

        if (!snapshot.SequenceEqual(expected) || !enumerated.SetEquals(expected))
        {
            throw new InvalidOperationException("The quiescent observations differ from accepted writes.");
        }

        foreach (int expectedBest in expected)
        {
            if (!queue.TryPeekBestObserved(out int peek, out int peekPriority) || peek != expectedBest || peekPriority != peek ||
                !queue.TryDequeueBestObserved(out int next, out int priority) || next != peek || priority != peek)
            {
                throw new InvalidOperationException("A best-observed operation ignored the custom comparer.");
            }
        }

        Parallel.For(0, capacity, id => queue.Enqueue(id, id));
        queue.Clear();
        if (!queue.IsEmpty || queue.Count != 0 || !queue.TryEnqueue(-1, -1))
        {
            throw new InvalidOperationException("Clear did not release the bounded reservations.");
        }
    }
}
