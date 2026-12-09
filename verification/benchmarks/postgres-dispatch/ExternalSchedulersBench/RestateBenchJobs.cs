using System.Diagnostics;

using Restate.Sdk;

namespace ExternalSchedulersBench;

internal static class RestateGates
{
    private static int targetJobs;
    private static int completedJobs;
    private static int targetHolds;
    private static int enteredHolds;
    private static long firstTick;
    private static long doneTick;
    private static TaskCompletionSource holdsEnteredTcs = CreateTcs();
    private static TaskCompletionSource releaseHoldsTcs = CreateTcs();
    private static TaskCompletionSource jobsCompletedTcs = CreateTcs();

    public static void Reset(int expectedJobs, int expectedHolds)
    {
        targetJobs = expectedJobs;
        completedJobs = 0;
        targetHolds = expectedHolds;
        enteredHolds = 0;
        firstTick = 0;
        doneTick = 0;
        holdsEnteredTcs = CreateTcs();
        releaseHoldsTcs = CreateTcs();
        jobsCompletedTcs = CreateTcs();
        if (expectedHolds <= 0)
        {
            holdsEnteredTcs.TrySetResult();
        }

        if (expectedJobs <= 0)
        {
            jobsCompletedTcs.TrySetResult();
        }
    }

    public static void SignalHoldEntered()
    {
        if (Interlocked.Increment(ref enteredHolds) >= targetHolds)
        {
            holdsEnteredTcs.TrySetResult();
        }
    }

    public static Task WaitHoldsEnteredAsync(CancellationToken ct) => holdsEnteredTcs.Task.WaitAsync(ct);

    public static Task WaitReleaseAsync() => releaseHoldsTcs.Task;

    public static void ReleaseHolds() => releaseHoldsTcs.TrySetResult();

    public static void RecordCompletion()
    {
        long now = Stopwatch.GetTimestamp();
        Interlocked.CompareExchange(ref firstTick, now, 0);
        if (Interlocked.Increment(ref completedJobs) >= targetJobs)
        {
            Volatile.Write(ref doneTick, now);
            jobsCompletedTcs.TrySetResult();
        }
    }

    public static Task WaitJobsCompletedAsync(CancellationToken ct) => jobsCompletedTcs.Task.WaitAsync(ct);

    public static double HandlerSecondsFrom(long startTick, double fallback)
    {
        long end = Volatile.Read(ref doneTick);
        return end > startTick ? Stopwatch.GetElapsedTime(startTick, end).TotalSeconds : fallback;
    }

    public static double FirstToLastHandlerSeconds(double fallback)
    {
        long first = Volatile.Read(ref firstTick);
        long end = Volatile.Read(ref doneTick);
        return first > 0 && end > first ? Stopwatch.GetElapsedTime(first, end).TotalSeconds : fallback;
    }

    private static TaskCompletionSource CreateTcs() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);
}

[Service]
public sealed class DispatchBenchService
{
    [Handler]
    public Task Run(Context ctx, int jobId)
    {
        _ = ctx;
        _ = jobId;
        RestateGates.RecordCompletion();
        return Task.CompletedTask;
    }

    /// <summary>The workflow workload: three journaled <c>ctx.Run</c> steps, then one completion.</summary>
    [Handler]
    public async Task<int> Steps3(Context ctx, int jobId)
    {
        int total = 0;
        for (int i = 0; i < 3; i++)
        {
            int step = i;
            total += await ctx.Run(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"step{step}"), () => jobId + step);
        }

        RestateGates.RecordCompletion();
        return total;
    }

    [Handler]
    public Task Hold(Context ctx, int slot)
    {
        _ = ctx;
        _ = slot;
        RestateGates.SignalHoldEntered();
        return RestateGates.WaitReleaseAsync();
    }
}

[VirtualObject]
public sealed class DispatchBenchObject
{
    [Handler]
    public Task Run(ObjectContext ctx, int jobId)
    {
        _ = ctx;
        _ = jobId;
        RestateGates.RecordCompletion();
        return Task.CompletedTask;
    }

    [Handler]
    public Task Hold(ObjectContext ctx, int slot)
    {
        _ = ctx;
        _ = slot;
        RestateGates.SignalHoldEntered();
        return RestateGates.WaitReleaseAsync();
    }
}
