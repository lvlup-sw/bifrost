using System.Diagnostics.Metrics;

namespace Strategos.Execution;

internal static class ExecutionTelemetry
{
    private static readonly Meter Meter = new("Bifrost.Execution");
    private static readonly Counter<long> Enqueued = Meter.CreateCounter<long>("orchestrator.items.enqueued", "{item}");
    private static readonly Counter<long> Rejected = Meter.CreateCounter<long>("bifrost.orchestrator.rejected", "{item}");
    private static readonly Histogram<double> QueueWait = Meter.CreateHistogram<double>("bifrost.orchestrator.queue_wait", "ms");
    private static readonly Histogram<double> HandlerDuration = Meter.CreateHistogram<double>("orchestrator.processing.duration", "ms");

    private static long pending;
    private static long blocked;
    private static long active;
    private static long attempts;
    private static long succeeded;
    private static long failed;
    private static long cancelled;
    private static long abandoned;
    private static long captured;
    private static long captureErrors;
    private static long deadLetterDepth;
    private static long evictions;
    private static long droppedNotifications;

    static ExecutionTelemetry()
    {
        Meter.CreateObservableCounter("orchestrator.items.processed", () => Interlocked.Read(ref succeeded), "{item}");
        Meter.CreateObservableCounter("orchestrator.items.failed", () => Interlocked.Read(ref failed), "{item}");
        Meter.CreateObservableCounter("orchestrator.items.deadlettered", () => Interlocked.Read(ref captured), "{item}");
        Meter.CreateObservableCounter("bifrost.orchestrator.deadletter.capture_errors", () => Interlocked.Read(ref captureErrors), "{item}");
        Meter.CreateObservableGauge("orchestrator.dlq.depth", () => Interlocked.Read(ref deadLetterDepth), "{item}");
        Meter.CreateObservableGauge("orchestrator.queue.pending", () => Interlocked.Read(ref pending), "{item}");
        Meter.CreateObservableGauge("bifrost.orchestrator.queue.ready",
            () => Math.Max(0, Interlocked.Read(ref pending) - Interlocked.Read(ref blocked)), "{item}");
        Meter.CreateObservableGauge("bifrost.orchestrator.queue.blocked", () => Interlocked.Read(ref blocked), "{item}");
        Meter.CreateObservableGauge("orchestrator.workers.active", () => Interlocked.Read(ref active), "{worker}");
        Meter.CreateObservableCounter("bifrost.orchestrator.handler.attempts", () => Interlocked.Read(ref attempts), "{attempt}");
        Meter.CreateObservableCounter("bifrost.orchestrator.outcomes", ReadOutcomes, "{item}");
        Meter.CreateObservableCounter("bifrost.orchestrator.deadletter.captured", () => Interlocked.Read(ref captured), "{item}");
        Meter.CreateObservableCounter("bifrost.orchestrator.deadletter.evictions", () => Interlocked.Read(ref evictions), "{item}");
        Meter.CreateObservableCounter("bifrost.orchestrator.deadletter.notifications_dropped", () => Interlocked.Read(ref droppedNotifications), "{notification}");
    }

    internal static void CaptureDeadLetter() => Interlocked.Increment(ref captured);

    internal static void ChangeDeadLetterDepth(int delta) => Interlocked.Add(ref deadLetterDepth, delta);

    internal static void DeadLetterCaptureFailed() => Interlocked.Increment(ref captureErrors);

    internal static void EvictDeadLetter() => Interlocked.Increment(ref evictions);

    internal static void DropDeadLetterNotification() => Interlocked.Increment(ref droppedNotifications);

    internal enum Terminal
    {
        Succeeded,
        Failed,
        Canceled,
        Abandoned,
    }

    // Measurement callbacks cannot undo an accepted queue entry.
    internal static void ObserveAdmission(PoolWorkClass workClass, LocalAdmissionOutcome outcome)
    {
        try
        {
            if (outcome == LocalAdmissionOutcome.Accepted)
            {
                Enqueued.Add(1);
            }
            else
            {
                Rejected.Add(1, new KeyValuePair<string, object?>("work.class", workClass.ToString()),
                    new KeyValuePair<string, object?>("rejection.reason", outcome.ToString()));
            }
        }
        catch (Exception)
        {
        }
    }

    internal static void ChangePending(int delta) => Interlocked.Add(ref pending, delta);

    internal static void ChangeBlocked(int delta) => Interlocked.Add(ref blocked, delta);

    internal static void ChangeActive(int delta) => Interlocked.Add(ref active, delta);

    // Keep the selected handler attempt even if a listener fails.
    internal static void RetryHandler() => Interlocked.Increment(ref attempts);

    internal static void StartHandler(PoolWorkClass workClass, TimeSpan wait)
    {
        Interlocked.Increment(ref attempts);
        if (!QueueWait.Enabled) return;

        try
        {
            QueueWait.Record(Math.Max(0, wait.TotalMilliseconds), new KeyValuePair<string, object?>("work.class", workClass.ToString()));
        }
        catch (Exception)
        {
        }
    }

    // Return the original handler result even if a listener fails.
    internal static void Finish(Terminal outcome, TimeSpan? duration = null)
    {
        switch (outcome)
        {
            case Terminal.Succeeded:
                Interlocked.Increment(ref succeeded);
                break;
            case Terminal.Failed:
                Interlocked.Increment(ref failed);
                break;
            case Terminal.Abandoned:
                Interlocked.Increment(ref abandoned);
                break;
            case Terminal.Canceled:
                Interlocked.Increment(ref cancelled);
                break;
        }

        if (duration is { } elapsed && HandlerDuration.Enabled)
        {
            try
            {
                HandlerDuration.Record(Math.Max(0, elapsed.TotalMilliseconds),
                    new KeyValuePair<string, object?>("outcome", outcome.ToString()));
            }
            catch (Exception)
            {
            }
        }
    }

    private static Measurement<long>[] ReadOutcomes() =>
    [
        new(Interlocked.Read(ref succeeded), new KeyValuePair<string, object?>("outcome", nameof(Terminal.Succeeded))),
        new(Interlocked.Read(ref failed), new KeyValuePair<string, object?>("outcome", nameof(Terminal.Failed))),
        new(Interlocked.Read(ref abandoned), new KeyValuePair<string, object?>("outcome", nameof(Terminal.Abandoned))),
        new(Interlocked.Read(ref cancelled), new KeyValuePair<string, object?>("outcome", nameof(Terminal.Canceled))),
    ];
}
