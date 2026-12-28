using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Bifrost.Concurrency;

namespace Bifrost.Execution;

internal static class ExecutionTelemetry
{
    private const int StripeCount = 64;
    private const int StripeShift = 26;
    private static readonly Meter Meter = ProcessLifetime.Own(new Meter("Bifrost.Execution")).Value;
    private static readonly Counter<long> Enqueued = Meter.CreateCounter<long>("orchestrator.items.enqueued", "{item}");
    private static readonly Counter<long> Rejected = Meter.CreateCounter<long>("bifrost.orchestrator.rejected", "{item}");
    private static readonly Histogram<double> QueueWait = Meter.CreateHistogram<double>("bifrost.orchestrator.queue_wait", "ms");
    private static readonly Histogram<double> HandlerDuration = Meter.CreateHistogram<double>("orchestrator.processing.duration", "ms");
    private static readonly CounterStripe[] Stripes = new CounterStripe[StripeCount];

    private static long captured;
    private static long captureErrors;
    private static long deadLetterDepth;
    private static long evictions;
    private static long droppedNotifications;

    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct CounterStripe
    {
        [FieldOffset(0)]
        internal long Pending;

        [FieldOffset(8)]
        internal long Blocked;

        [FieldOffset(16)]
        internal long Active;

        [FieldOffset(24)]
        internal long Attempts;

        [FieldOffset(32)]
        internal long Succeeded;

        [FieldOffset(40)]
        internal long Failed;

        [FieldOffset(48)]
        internal long Cancelled;

        [FieldOffset(56)]
        internal long Abandoned;
    }

    static ExecutionTelemetry()
    {
        Meter.CreateObservableCounter("orchestrator.items.processed", SumSucceeded, "{item}");
        Meter.CreateObservableCounter("orchestrator.items.failed", SumFailed, "{item}");
        Meter.CreateObservableCounter("orchestrator.items.deadlettered", () => Interlocked.Read(ref captured), "{item}");
        Meter.CreateObservableCounter("bifrost.orchestrator.deadletter.capture_errors", () => Interlocked.Read(ref captureErrors), "{item}");
        Meter.CreateObservableGauge("orchestrator.dlq.depth", () => Interlocked.Read(ref deadLetterDepth), "{item}");
        Meter.CreateObservableGauge("orchestrator.queue.pending", SumPending, "{item}");
        Meter.CreateObservableGauge("bifrost.orchestrator.queue.ready",
            () => Math.Max(0, SumPending() - SumBlocked()), "{item}");
        Meter.CreateObservableGauge("bifrost.orchestrator.queue.blocked", SumBlocked, "{item}");
        Meter.CreateObservableGauge("orchestrator.workers.active", SumActive, "{worker}");
        Meter.CreateObservableCounter("bifrost.orchestrator.handler.attempts", SumAttempts, "{attempt}");
        Meter.CreateObservableCounter("bifrost.orchestrator.outcomes", ReadOutcomes, "{item}");
        Meter.CreateObservableCounter("bifrost.orchestrator.deadletter.captured", () => Interlocked.Read(ref captured), "{item}");
        Meter.CreateObservableCounter("bifrost.orchestrator.deadletter.evictions", () => Interlocked.Read(ref evictions), "{item}");
        Meter.CreateObservableCounter("bifrost.orchestrator.deadletter.notifications_dropped", () => Interlocked.Read(ref droppedNotifications), "{notification}");
    }

    internal static bool QueueWaitEnabled => QueueWait.Enabled;

    internal static bool HandlerDurationEnabled => HandlerDuration.Enabled;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ref CounterStripe CurrentStripe() =>
        ref Stripes[(int)((uint)(Environment.CurrentManagedThreadId * -1640531527) >> StripeShift)];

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
        if (outcome == LocalAdmissionOutcome.Accepted)
        {
            if (!Enqueued.Enabled) return;
            try
            {
                Enqueued.Add(1);
            }
            catch (Exception)
            {
            }

            return;
        }

        if (!Rejected.Enabled) return;
        try
        {
            Rejected.Add(1, new KeyValuePair<string, object?>("work.class", workClass.ToString()),
                new KeyValuePair<string, object?>("rejection.reason", outcome.ToString()));
        }
        catch (Exception)
        {
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void ChangePending(int delta) => Interlocked.Add(ref CurrentStripe().Pending, delta);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void ChangeBlocked(int delta) => Interlocked.Add(ref CurrentStripe().Blocked, delta);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void ChangeActive(int delta) => Interlocked.Add(ref CurrentStripe().Active, delta);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void ClaimPending(bool blocked)
    {
        ref var stripe = ref CurrentStripe();
        Interlocked.Decrement(ref stripe.Pending);
        if (blocked) Interlocked.Decrement(ref stripe.Blocked);
    }

    // Keep the selected handler attempt even if a listener fails.
    internal static void RetryHandler() => Interlocked.Increment(ref CurrentStripe().Attempts);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void StartAttemptFast() => Interlocked.Increment(ref CurrentStripe().Attempts);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void FinishSucceededFast() => Interlocked.Increment(ref CurrentStripe().Succeeded);

    internal static void StartHandler(PoolWorkClass workClass, TimeSpan wait)
    {
        Interlocked.Increment(ref CurrentStripe().Attempts);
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
        ref var stripe = ref CurrentStripe();
        switch (outcome)
        {
            case Terminal.Succeeded:
                Interlocked.Increment(ref stripe.Succeeded);
                break;
            case Terminal.Failed:
                Interlocked.Increment(ref stripe.Failed);
                break;
            case Terminal.Abandoned:
                Interlocked.Increment(ref stripe.Abandoned);
                break;
            case Terminal.Canceled:
                Interlocked.Increment(ref stripe.Cancelled);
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

    private static long SumPending()
    {
        long total = 0;
        for (int i = 0; i < Stripes.Length; i++) total += Volatile.Read(ref Stripes[i].Pending);
        return total;
    }

    private static long SumBlocked()
    {
        long total = 0;
        for (int i = 0; i < Stripes.Length; i++) total += Volatile.Read(ref Stripes[i].Blocked);
        return total;
    }

    private static long SumActive()
    {
        long total = 0;
        for (int i = 0; i < Stripes.Length; i++) total += Volatile.Read(ref Stripes[i].Active);
        return total;
    }

    private static long SumAttempts()
    {
        long total = 0;
        for (int i = 0; i < Stripes.Length; i++) total += Volatile.Read(ref Stripes[i].Attempts);
        return total;
    }

    private static long SumSucceeded()
    {
        long total = 0;
        for (int i = 0; i < Stripes.Length; i++) total += Volatile.Read(ref Stripes[i].Succeeded);
        return total;
    }

    private static long SumFailed()
    {
        long total = 0;
        for (int i = 0; i < Stripes.Length; i++) total += Volatile.Read(ref Stripes[i].Failed);
        return total;
    }

    private static long SumAbandoned()
    {
        long total = 0;
        for (int i = 0; i < Stripes.Length; i++) total += Volatile.Read(ref Stripes[i].Abandoned);
        return total;
    }

    private static long SumCancelled()
    {
        long total = 0;
        for (int i = 0; i < Stripes.Length; i++) total += Volatile.Read(ref Stripes[i].Cancelled);
        return total;
    }

    private static Measurement<long>[] ReadOutcomes() =>
    [
        new(SumSucceeded(), new KeyValuePair<string, object?>("outcome", nameof(Terminal.Succeeded))),
        new(SumFailed(), new KeyValuePair<string, object?>("outcome", nameof(Terminal.Failed))),
        new(SumAbandoned(), new KeyValuePair<string, object?>("outcome", nameof(Terminal.Abandoned))),
        new(SumCancelled(), new KeyValuePair<string, object?>("outcome", nameof(Terminal.Canceled))),
    ];
}
