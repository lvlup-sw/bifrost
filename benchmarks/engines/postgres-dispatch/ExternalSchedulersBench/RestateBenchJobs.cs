using System.Diagnostics;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;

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
        if (Interlocked.Increment(ref completedJobs) < targetJobs)
        {
            return;
        }

        Volatile.Write(ref doneTick, now);
        jobsCompletedTcs.TrySetResult();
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

    /// <summary>
    /// Verifies the sequential step durability barrier by querying Restate's <c>sys_journal</c>
    /// for <c>step0</c>'s completed entry from inside <c>step1</c>.
    /// </summary>
    [Handler]
    public async Task<BarrierProbeResult> BarrierProbe(Context ctx, BarrierProbeRequest request)
    {
        string invId = ctx.InvocationId;
        long step0Done = 0;
        await ctx.Run("step0", () =>
        {
            step0Done = Stopwatch.GetTimestamp();
            return "step0-done";
        });
        return await ctx.Run("step1", async () =>
        {
            double gapMs = Stopwatch.GetElapsedTime(step0Done).TotalMilliseconds;
            var (cnt, detail) = await QueryStep0CompletedCountAsync(request.AdminQueryUrl, invId);
            return new BarrierProbeResult(cnt >= 1, cnt, gapMs, $"{detail}, step_gap_ms={gapMs:F2}");
        });
    }

    private static readonly HttpClient ProbeHttp = new() { Timeout = TimeSpan.FromSeconds(10) };

    private static async Task<(long Count, string Detail)> QueryStep0CompletedCountAsync(string adminQueryUrl, string invId)
    {
        string sql = $"SELECT count(1) AS cnt FROM sys_journal WHERE id = '{invId}' AND entry_type = 'Notification: Run'";
        using var req = new HttpRequestMessage(HttpMethod.Post, adminQueryUrl)
        {
            Content = new StringContent(JsonSerializer.Serialize(new { query = sql }), Encoding.UTF8, new MediaTypeHeaderValue("application/json")),
        };
        req.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
        using var resp = await ProbeHttp.SendAsync(req);
        string body = await resp.Content.ReadAsStringAsync();
        if (!resp.IsSuccessStatusCode)
        {
            return (0, $"admin query HTTP {(int)resp.StatusCode}: {body}");
        }

        using var doc = JsonDocument.Parse(body);
        if (!doc.RootElement.TryGetProperty("rows", out var rows) || rows.GetArrayLength() == 0)
        {
            return (0, "no rows returned from sys_journal");
        }

        long cnt = rows[0].GetProperty("cnt").GetInt64();
        return (cnt, $"sys_journal completed step0 count={cnt} for {invId}");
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

public sealed record BarrierProbeRequest(string AdminQueryUrl);

public sealed record BarrierProbeResult(bool Step0DurableBeforeStep1, long JournalCount, double StepGapMs, string? Detail);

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
