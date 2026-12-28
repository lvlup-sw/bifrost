using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;

namespace PostgresDispatchBench;

/// <summary>One handler entry: the wall-clock time in Unix nanoseconds and the number of handler bodies that ran at that moment, this one included.</summary>
internal readonly record struct HandlerEntry(int Run, string Step, int Attempt, long EnteredNs, int Executing);

/// <summary>One handler body that ended, and its duration on a monotonic clock.</summary>
internal readonly record struct HandlerBody(int Run, string Step, double Ms);

/// <summary>Handler entries that the worker process keeps in memory. An append is one lock-free enqueue.</summary>
internal sealed class HandlerLog
{
    private readonly ConcurrentQueue<HandlerEntry> _entries = new();
    private readonly ConcurrentQueue<HandlerBody> _bodies = new();
    private int _executing;

    /// <summary>All entries since the last <see cref="Reset"/>.</summary>
    public IReadOnlyCollection<HandlerEntry> Entries => _entries;

    /// <summary>All bodies that ended since the last <see cref="Reset"/>. A body that a kill or a hang cut off is not here.</summary>
    public IReadOnlyCollection<HandlerBody> Bodies => _bodies;

    /// <summary>The largest number of handler bodies that ran at the same time (column <c>peak_handlers</c>).</summary>
    public int Peak => _entries.IsEmpty ? 0 : _entries.Max(entry => entry.Executing);

    /// <summary>Records an entry. Dispose the result when the handler body ends, also after a fault.</summary>
    public Scope Enter(int run, string step, int attempt)
    {
        _entries.Enqueue(new HandlerEntry(run, step, attempt, BenchLatency.NowUnixNs(), Interlocked.Increment(ref _executing)));
        return new Scope(this, run, step, Stopwatch.GetTimestamp());
    }

    /// <summary>Drops the warm-up entries. A handler that still runs is an error, because the warm-up is then not finished.</summary>
    public void Reset()
    {
        if (Volatile.Read(ref _executing) is not 0 and int executing)
        {
            throw new InvalidOperationException($"{executing} handler bodies still run after the warm-up.");
        }

        _entries.Clear();
        _bodies.Clear();
    }

    /// <summary>The end of one handler body.</summary>
    internal readonly struct Scope(HandlerLog log, int run, string step, long start) : IDisposable
    {
        public void Dispose()
        {
            log._bodies.Enqueue(new HandlerBody(run, step, Stopwatch.GetElapsedTime(start).TotalMilliseconds));
            Interlocked.Decrement(ref log._executing);
        }
    }
}

/// <summary>The delay inside a handler body.</summary>
internal static class SuiteDelay
{
    /// <summary>
    /// Waits until a monotonic clock shows that <paramref name="delayMs"/> passed. The timers of .NET count in ticks of the kernel, so one
    /// <c>Task.Delay</c> can end some milliseconds too early, and then the body would do less than the profile asks for.
    /// </summary>
    public static async Task WaitAsync(double delayMs, CancellationToken cancellationToken)
    {
        long start = Stopwatch.GetTimestamp();
        while (delayMs - Stopwatch.GetElapsedTime(start).TotalMilliseconds is > 0 and double leftMs)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(Math.Ceiling(leftMs)), cancellationToken);
        }
    }
}

/// <summary>Census comparisons (CONTRACT.md section 5). A difference throws, so the cell gets no row.</summary>
internal static class SuiteCensus
{
    private const int ShownDifferences = 10;

    /// <summary>The tolerance of CONTRACT.md section 5 for the timer of a runtime.</summary>
    private const double TimerToleranceMs = 1;

    /// <summary>
    /// Compares two multisets and names the first differences in key order. Use one key for each fact, for example a run
    /// identity, <c>(run, status, result)</c>, or <c>(run, step)</c> for each handler entry.
    /// </summary>
    /// <returns>The number of observed items.</returns>
    public static int Same<T>(string what, IEnumerable<T> expected, IEnumerable<T> observed)
        where T : IComparable<T>
    {
        Dictionary<T, int> want = expected.CountBy(item => item).ToDictionary();
        Dictionary<T, int> have = observed.CountBy(item => item).ToDictionary();
        string[] differences = [.. want.Keys.Union(have.Keys)
            .Where(key => want.GetValueOrDefault(key) != have.GetValueOrDefault(key))
            .Order()
            .Select(key => $"{key}: expected {want.GetValueOrDefault(key)}, observed {have.GetValueOrDefault(key)}")];
        return differences.Length == 0
            ? have.Values.Sum()
            : throw new InvalidOperationException(
                $"Census of {what} failed with {differences.Length} differences. First: {string.Join("; ", differences.Take(ShownDifferences))}.");
    }

    /// <summary>
    /// The duration check of each body that must wait <paramref name="delayMs"/>: the delay of a handler, all chunks of an answer, or a
    /// hold. There must be exactly <paramref name="expected"/> such bodies, and none may end before its delay.
    /// </summary>
    public static void Delayed(int expected, double delayMs, IEnumerable<HandlerBody> bodies)
    {
        HandlerBody[] ended = [.. bodies];
        Equal($"bodies that wait {delayMs} ms", expected, ended.Length);
        HandlerBody[] early = [.. ended.Where(body => body.Ms < delayMs - TimerToleranceMs)];
        if (early.Length > 0)
        {
            throw new InvalidOperationException(string.Create(
                CultureInfo.InvariantCulture,
                $"{early.Length} of {expected} bodies ended before their delay of {delayMs} ms. First: {string.Join("; ", early.Take(ShownDifferences).Select(body => $"{body.Step} of run {body.Run} took {body.Ms:F1} ms"))}."));
        }
    }

    /// <summary>Compares one number, for example held slots or open work.</summary>
    public static void Equal(string what, long expected, long observed)
    {
        if (expected != observed)
        {
            throw new InvalidOperationException($"Census of {what} failed: expected {expected}, observed {observed}.");
        }
    }
}
