using System.Collections.Concurrent;
using System.Runtime.CompilerServices;

using Bifrost.Concurrency;
using Bifrost.Durable.Allocation;
using Bifrost.Execution;

namespace Bifrost.Durable.Tests;

public sealed class PostgresWorkDispatcherCpqTests
{
    /// <summary>Verifies that ResolveShardedQueueStripes scales above the old 16-stripe ceiling while respecting explicit topology sizing.</summary>
    [Test]
    public async Task ResolveShardedQueueStripesScalesPastSixteenAndHonorsExplicitSizing()
    {
        var autoSmall = new RelaxedDispatchTopology(sizingInput: 4, stripeCount: null);
        await Assert.That(PostgresWorkDispatcher.ResolveShardedQueueStripes(autoSmall, workerCount: 2, actualShards: 1)).IsGreaterThanOrEqualTo(4);
        await Assert.That(PostgresWorkDispatcher.ResolveShardedQueueStripes(autoSmall, workerCount: 24, actualShards: 4)).IsEqualTo(64);
        await Assert.That(PostgresWorkDispatcher.ResolveShardedQueueStripes(autoSmall, workerCount: 16, actualShards: 2)).IsEqualTo(32);

        var explicitSmall = new RelaxedDispatchTopology(sizingInput: 32, stripeCount: 8);
        await Assert.That(PostgresWorkDispatcher.ResolveShardedQueueStripes(explicitSmall, workerCount: 32, actualShards: 8)).IsEqualTo(8);

        var explicitLarge = new RelaxedDispatchTopology(sizingInput: 32, stripeCount: 128);
        await Assert.That(PostgresWorkDispatcher.ResolveShardedQueueStripes(explicitLarge, workerCount: 8, actualShards: 2)).IsEqualTo(128);
    }

    /// <summary>Verifies that ShardedWorkSlotTable grows cleanly past initial per-pump capacity and releases grant references immediately upon Take.</summary>
    [Test]
    public async Task ShardedWorkSlotTableGrowsPastInitialCapacityAndReleasesGrantsForGc()
    {
        const int pumpCount = 2;
        const int burst = 600;
        var table = new PostgresWorkDispatcher.ShardedWorkSlotTable(actualShards: pumpCount, targetWindow: 8, maxGrantBatchSize: 4);
        var items = new PostgresWorkDispatcher.ShardedWorkItem[burst];
        var encoded = new (int Element, long Priority)[burst];
        var now = DateTimeOffset.UtcNow;

        for (int i = 0; i < burst; i++)
        {
            var grant = new AllocatedWorkGrant($"t-{i & 3}", Guid.NewGuid(), Guid.NewGuid(), now, Rank: i);
            items[i] = new PostgresWorkDispatcher.ShardedWorkItem(grant, i & 1);
        }

        table.AllocateBatch(0, items, encoded);

        var uniqueSlots = new HashSet<int>();
        for (int i = 0; i < burst; i++)
        {
            await Assert.That(uniqueSlots.Add(encoded[i].Element)).IsTrue();
            var taken = table.Take(encoded[i].Element);
            await Assert.That(taken.Grant).IsSameReferenceAs(items[i].Grant);
            await Assert.That(taken.AssignedShard).IsEqualTo(items[i].AssignedShard);
        }

        WeakReference weakGrant = AllocateAndTakeGrant(table);
        for (int attempt = 0; attempt < 5 && weakGrant.IsAlive; attempt++)
        {
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
            GC.WaitForPendingFinalizers();
        }

        await Assert.That(weakGrant.IsAlive).IsFalse();
    }

    /// <summary>Verifies concurrent multi-pump AllocateBatch plus CPQ WorkerSession EnqueueRange and multi-worker Take conserves every grant exactly once.</summary>
    [Test]
    public async Task ShardedWorkSlotTableAndCpqSessionsConserveAllGrantsUnderConcurrentMultiPumpMultiWorkerStress()
    {
        const int pumpCount = 4;
        const int workerCount = 8;
        const int batchesPerPump = 250;
        const int batchSize = 16;
        const int totalItems = pumpCount * batchesPerPump * batchSize;

        var table = new PostgresWorkDispatcher.ShardedWorkSlotTable(actualShards: pumpCount, targetWindow: 64, maxGrantBatchSize: batchSize);
        var queue = ConcurrentPriorityQueue<int, long>.Create(new ConcurrentPriorityQueueOptions<long>
        {
            StripeCount = 32,
            BufferCapacity = 8,
            LocalityMode = PriorityQueueLocalityMode.Auto,
            StripeAllocation = PriorityQueueStripeAllocation.Eager,
        });

        var seenCounts = new int[totalItems];
        int completedPumps = 0;
        int poppedTotal = 0;
        var now = DateTimeOffset.UtcNow;

        var pumpTasks = Enumerable.Range(0, pumpCount).Select(pumpIdx => Task.Run(() => Pump(pumpIdx))).ToArray();
        var workerTasks = Enumerable.Range(0, workerCount).Select(_ => Task.Run(Consume)).ToArray();

        await Task.WhenAll(pumpTasks.Concat(workerTasks)).WaitAsync(TimeSpan.FromSeconds(30));

        await Assert.That(poppedTotal).IsEqualTo(totalItems);
        await Assert.That(seenCounts.All(c => c == 1)).IsTrue();
        await Assert.That(queue.IsEmpty).IsTrue();

        void Pump(int pumpIdx)
        {
            var session = queue.CreateSession();
            var batchItems = new PostgresWorkDispatcher.ShardedWorkItem[batchSize];
            var encoded = new (int Element, long Priority)[batchSize];
            int pumpBase = pumpIdx * batchesPerPump * batchSize;
            for (int b = 0; b < batchesPerPump; b++)
            {
                for (int i = 0; i < batchSize; i++)
                {
                    int id = pumpBase + b * batchSize + i;
                    var grant = new AllocatedWorkGrant($"t-{id & 7}", Guid.NewGuid(), Guid.NewGuid(), now, Rank: id);
                    batchItems[i] = new PostgresWorkDispatcher.ShardedWorkItem(grant, pumpIdx);
                }

                table.AllocateBatch(pumpIdx, batchItems, encoded);
                session.EnqueueRange(encoded);
            }

            Interlocked.Increment(ref completedPumps);
        }

        void Consume()
        {
            var session = queue.CreateSession();
            var miniBatch = new (int Element, long Priority)[4];
            var spinner = default(SpinWait);
            while (true)
            {
                int popped = session.TryDequeueRange(miniBatch);
                if (popped > 0)
                {
                    spinner.Reset();
                    RecordBatch(miniBatch, popped);
                    continue;
                }

                if (Volatile.Read(ref completedPumps) == pumpCount && queue.IsEmpty)
                {
                    if (!session.TryDequeue(out int lastSlot, out long _))
                    {
                        break;
                    }

                    var lastWork = table.Take(lastSlot);
                    Interlocked.Increment(ref seenCounts[(int)lastWork.Grant.Rank]);
                    Interlocked.Increment(ref poppedTotal);
                    continue;
                }

                spinner.SpinOnce();
            }
        }

        void RecordBatch((int Element, long Priority)[] miniBatch, int popped)
        {
            for (int i = 0; i < popped; i++)
            {
                var work = table.Take(miniBatch[i].Element);
                Interlocked.Increment(ref seenCounts[(int)work.Grant.Rank]);
                Interlocked.Increment(ref poppedTotal);
            }
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference AllocateAndTakeGrant(PostgresWorkDispatcher.ShardedWorkSlotTable table)
    {
        var grant = new AllocatedWorkGrant("gc-tenant", Guid.NewGuid(), Guid.NewGuid(), DateTimeOffset.UtcNow, Rank: 99);
        ReadOnlySpan<PostgresWorkDispatcher.ShardedWorkItem> batch = [new PostgresWorkDispatcher.ShardedWorkItem(grant, 0)];
        Span<(int Element, long Priority)> dest = stackalloc (int, long)[1];
        table.AllocateBatch(0, batch, dest);
        _ = table.Take(dest[0].Element);
        return new WeakReference(grant);
    }
}
