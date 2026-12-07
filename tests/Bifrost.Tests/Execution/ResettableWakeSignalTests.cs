using System.Diagnostics;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Services.Scheduling;

namespace Bifrost.Tests.Execution;

public sealed class ResettableWakeSignalTests
{
    [Test]
    public async Task SignalBeforeWait_CompletesSynchronouslyWithoutBlocking()
    {
        var signal = new ResettableWakeSignal();
        signal.Pulse();

        ValueTask wait = signal.WaitAsync();
        await Assert.That(wait.IsCompletedSuccessfully).IsTrue();
        await wait;
    }

    [Test]
    public async Task PrepareWait_PulseBetweenPrepareAndWait_CompletesWithoutHanging()
    {
        var signal = new ResettableWakeSignal();
        long ticket = signal.PrepareWait();
        signal.Pulse();

        ValueTask wait = signal.WaitAsync(ticket);
        await Assert.That(wait.IsCompletedSuccessfully).IsTrue();
        await wait;
    }

    [Test]
    public async Task WaitBeforeSignal_CompletesAsynchronouslyOnPulse()
    {
        var signal = new ResettableWakeSignal();
        long ticket = signal.PrepareWait();
        var waitTask = signal.WaitAsync(ticket).AsTask();

        await Assert.That(waitTask.IsCompleted).IsFalse();
        signal.Pulse();
        await waitTask.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Test]
    public async Task Cancellation_AlreadyCanceledToken_ThrowsWithoutArming()
    {
        var signal = new ResettableWakeSignal();
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await Assert.ThrowsAsync<OperationCanceledException>(async () => await signal.WaitAsync(cts.Token));

        // Signal remains usable for subsequent waits.
        signal.Pulse();
        await signal.WaitAsync();
    }

    [Test]
    public async Task Cancellation_DuringWait_ThrowsAndAllowsCleanReuse()
    {
        var signal = new ResettableWakeSignal();
        using var cts = new CancellationTokenSource();

        var waitTask = signal.WaitAsync(cts.Token).AsTask();
        await Assert.That(waitTask.IsCompleted).IsFalse();

        await cts.CancelAsync();
        await Assert.ThrowsAsync<OperationCanceledException>(async () => await waitTask.WaitAsync(TimeSpan.FromSeconds(5)));

        // Subsequent wait/pulse cycle works after cancellation registration disposal.
        long ticket = signal.PrepareWait();
        var nextWait = signal.WaitAsync(ticket).AsTask();
        await Assert.That(nextWait.IsCompleted).IsFalse();
        signal.Pulse();
        await nextWait.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Test]
    public async Task RepeatedPulses_AcrossManyCycles_NeverDropOrDoubleComplete()
    {
        var signal = new ResettableWakeSignal();

        for (int i = 0; i < 500; i++)
        {
            long ticket = signal.PrepareWait();
            var waitTask = signal.WaitAsync(ticket).AsTask();

            // Double pulse in same cycle must not fault or double-complete.
            signal.Pulse();
            signal.Pulse();

            await waitTask.WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Test]
    public async Task ConcurrentSignalers_DoNotLoseWakeOrFaultWaiter()
    {
        var signal = new ResettableWakeSignal();
        int produced = 0;
        int consumed = 0;
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(10));

        var producers = Enumerable.Range(0, 6).Select(_ => Task.Run(() =>
        {
            for (int i = 0; i < 200; i++)
            {
                Interlocked.Increment(ref produced);
                signal.Pulse();
            }
        })).ToArray();

        while (Volatile.Read(ref consumed) < 1200)
        {
            long ticket = signal.PrepareWait();
            int snapshot = Volatile.Read(ref produced);
            if (snapshot > consumed)
            {
                consumed = snapshot;
                continue;
            }

            if (Task.WhenAll(producers).IsCompleted && Volatile.Read(ref produced) == consumed)
            {
                break;
            }

            await signal.WaitAsync(ticket, stop.Token);
            consumed = Volatile.Read(ref produced);
        }

        await Task.WhenAll(producers);
        await Assert.That(Volatile.Read(ref produced)).IsEqualTo(1200);
    }

    [Test]
    public async Task ConcurrentWaiters_ThrowsInvalidOperationException()
    {
        var signal = new ResettableWakeSignal();
        var firstWait = signal.WaitAsync().AsTask();

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await signal.WaitAsync());

        signal.Pulse();
        await firstWait.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Test]
    public async Task LocalScheduleEventLog_MultipleConcurrentObservers_ReceivePulsesAndDisposeCleanly()
    {
        using var log = new LocalScheduleEventLog(32);
        var scope = new ScheduleScope("svc", "tenant-a", "sched-1");
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

        var receivedA = new List<LocalScheduleNotice>();
        var receivedB = new List<LocalScheduleNotice>();

        Task ObserveInto(List<LocalScheduleNotice> target) => Task.Run(async () =>
        {
            await foreach (var page in log.Observe(scope, after: 0, cts.Token))
            {
                lock (target)
                {
                    target.AddRange(page.Items);
                }

                if (page.Through >= 5)
                {
                    break;
                }
            }
        });

        var obsA = ObserveInto(receivedA);
        var obsB = ObserveInto(receivedB);

        // Give observers a moment to park on the wake signal, then publish notices across pulses.
        await Task.Delay(30);
        for (int i = 1; i <= 5; i++)
        {
            log.Record(new LocalScheduleNotice(LocalScheduleChange.Triggered, DateTimeOffset.UtcNow, "svc", scope, Generation: i, Revision: i));
            await Task.Delay(5);
        }

        await Task.WhenAll(obsA, obsB).WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.That(receivedA.Count).IsEqualTo(5);
        await Assert.That(receivedB.Count).IsEqualTo(5);
    }
}
