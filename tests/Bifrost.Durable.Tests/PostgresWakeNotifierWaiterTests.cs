// =============================================================================
// <copyright file="PostgresWakeNotifierWaiterTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Diagnostics;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// The idle waits of <see cref="PostgresWakeNotifier"/> reuse their waiters, so a pulse, a timer callback or a cancellation
/// of an ended wait must not end the next wait of the same waiter (U-18).
/// </summary>
public sealed class PostgresWakeNotifierWaiterTests
{
    private const string BusyPool = "busy";
    private const string QuietPool = "quiet";
    private const int BusyWaits = 128;
    private const int QuietWaits = 64;

    private static readonly TimeSpan RaceTime = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan LongDelay = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan QuietDelay = TimeSpan.FromMilliseconds(40);

    /// <summary>The next wait must observe a peer release that arrives inside a recovery sweep.</summary>
    [Test]
    public async Task APulseDuringTheSweepBelongsToTheNextWait()
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=127.0.0.1;Port=1;Username=unused;Maximum Pool Size=2");
        await using var notifier = new PostgresWakeNotifier(source);
        long observed = notifier.ReadEpoch(BusyPool);
        notifier.PulseLocal(BusyPool);
        long first = notifier.ReadEpoch(BusyPool);
        var result = await EmbeddedWorkflowKernelService.WaitAndSweepAsync(
            notifier, BusyPool, observed, LongDelay, notifier, static (source, _, _) =>
            {
                source.PulseLocal(BusyPool);
                return Task.CompletedTask;
            }, CancellationToken.None);
        await Assert.That(result.Woken).IsTrue();
        await Assert.That(result.Epoch).IsEqualTo(first);
        var next = notifier.WaitForWakeAsync(BusyPool, result.Epoch, LongDelay);
        await Assert.That(next.IsCompletedSuccessfully).IsTrue();
        await Assert.That(await next).IsTrue();
        var tooLate = notifier.ReadEpoch(BusyPool);
        await Assert.That(await notifier.WaitForWakeAsync(BusyPool, tooLate, QuietDelay)).IsFalse();
    }

    /// <summary>
    /// Each round links many waits on one pool and ends them two ways at once. The pulse completes the newest wait first and
    /// the cancellations start with the oldest, so a canceled waiter is in use again before the pulse reaches it. The waits
    /// of a second pool, which nothing pulses, reuse those waiters: each of them returns false, and not before its delay.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task APulseOrTimerOfAnEndedWaitDoesNotEndTheNextWaitOfTheSameWaiter()
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=127.0.0.1;Port=1;Username=unused;Maximum Pool Size=2");
        await using var notifier = new PostgresWakeNotifier(source);
        var wrong = new ConcurrentQueue<string>();
        using var stop = new CancellationTokenSource(RaceTime);

        List<Task> work = [.. Enumerable.Range(0, QuietWaits).Select(_ => Task.Run(() => WaitOnQuietPoolAsync(notifier, wrong, stop.Token)))];
        work.Add(Task.Run(() => RaceBusyPoolAsync(notifier, stop.Token)));
        await Task.WhenAll(work).WaitAsync(TestTiming.Deadline(RaceTime + TimeSpan.FromSeconds(30)));

        await Assert.That(string.Join(Environment.NewLine, wrong.Take(5))).IsEqualTo(string.Empty);
    }

    private static async Task RaceBusyPoolAsync(PostgresWakeNotifier notifier, CancellationToken stop)
    {
        for (int round = 0; !stop.IsCancellationRequested; round++)
        {
            CancellationTokenSource[] cancels = [.. Enumerable.Range(0, BusyWaits).Select(static _ => new CancellationTokenSource())];
            TimeSpan delay = round % 2 == 0 ? LongDelay : TimeSpan.FromMilliseconds(1);
            Task[] waits = [.. cancels.Select(cancel => WaitOnBusyPoolAsync(notifier, delay, cancel.Token))];
            using var start = new Barrier(2);
            Task pulse = Task.Run(() =>
            {
                start.SignalAndWait(CancellationToken.None);
                notifier.PulseLocal(BusyPool);
            });
            Task cancel = Task.Run(() =>
            {
                ProcessStart(cancels, start);
            });

            await Task.WhenAll([pulse, cancel, .. waits]);
            foreach (CancellationTokenSource source in cancels)
            {
                source.Dispose();
            }
        }

        static void ProcessStart(CancellationTokenSource[] cancels, Barrier start)
        {
            start.SignalAndWait(CancellationToken.None);
            foreach (CancellationTokenSource source in cancels)
            {
                source.Cancel();
            }
        }
    }

    private static async Task WaitOnBusyPoolAsync(PostgresWakeNotifier notifier, TimeSpan delay, CancellationToken cancellationToken)
    {
        try
        {
            _ = await notifier.WaitForWakeAsync(BusyPool, notifier.ReadEpoch(BusyPool), delay, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
    }

    private static async Task WaitOnQuietPoolAsync(PostgresWakeNotifier notifier, ConcurrentQueue<string> wrong, CancellationToken stop)
    {
        while (!stop.IsCancellationRequested)
        {
            long started = Stopwatch.GetTimestamp();
            bool woken = await notifier.WaitForWakeAsync(QuietPool, notifier.ReadEpoch(QuietPool), QuietDelay, CancellationToken.None);
            TimeSpan elapsed = Stopwatch.GetElapsedTime(started);
            if (woken || elapsed < QuietDelay - TimeSpan.FromMilliseconds(16))
            {
                wrong.Enqueue($"a wait on the quiet pool returned {woken} after {elapsed.TotalMilliseconds:F1} ms");
            }
        }
    }
}
