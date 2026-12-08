using System.Diagnostics;

using TickerQ.Utilities.Base;

namespace ExternalSchedulersBench;

public sealed class BenchJobs
{
    private static int target;
    private static int completed;
    private static long doneTick;

    public static void Reset(int expectedCount)
    {
        target = expectedCount;
        completed = 0;
        doneTick = 0;
    }

    public static void RecordHandler()
    {
        if (Interlocked.Increment(ref completed) == target)
        {
            Volatile.Write(ref doneTick, Stopwatch.GetTimestamp());
        }
    }

    /// <summary>Waits in-process until every expected handler ran, so the durable poll that follows covers only the tail.</summary>
    public static async Task WaitHandledAsync(TimeSpan timeout)
    {
        long start = Stopwatch.GetTimestamp();
        while (Volatile.Read(ref completed) < target)
        {
            if (Stopwatch.GetElapsedTime(start) > timeout)
            {
                throw new TimeoutException($"Timed out waiting for handlers: {Volatile.Read(ref completed)}/{target}.");
            }

            await Task.Delay(1);
        }
    }

    public static double ElapsedSecondsFrom(long startTick, double fallback)
    {
        long end = Volatile.Read(ref doneTick);
        return end > startTick ? Stopwatch.GetElapsedTime(startTick, end).TotalSeconds : fallback;
    }

    [TickerFunction("Noop")]
    public Task NoopAsync(TickerFunctionContext context, CancellationToken ct)
    {
        RecordHandler();
        return Task.CompletedTask;
    }
}

public static class HangfireBenchJobs
{
    public static void Noop() => BenchJobs.RecordHandler();
}
