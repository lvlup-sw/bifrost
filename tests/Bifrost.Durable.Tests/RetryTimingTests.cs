using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;
using Bifrost.Tests.Shared;
using Bifrost.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed class RetryTimingTests
{
    [Test]
    public async Task JitterPreservesIntegerBoundsAndFractionalTicks()
    {
        var expected = new Random(178);
        var actual = new Random(178);
        var maximum = TimeSpan.FromTicks(1_345_699);
        foreach (var (start, end) in new[] { (12, 26), (50, 151), (2500, 5001), (30_000, 31_000) })
        {
            var milliseconds = expected.Next(start, end);
            await Assert.That(RetryTiming.Milliseconds(start, end, actual)).IsEqualTo(TimeSpan.FromMilliseconds(milliseconds));
            var ticks = (long)(maximum.Ticks * (0.6 + (expected.NextDouble() * 0.3)));
            await Assert.That(RetryTiming.Fraction(maximum, 0.6, 0.3, actual)).IsEqualTo(TimeSpan.FromTicks(ticks));
        }
    }

    [Test]
    public async Task ReconnectWindowsKeepTheirLowerBoundAndSaturate()
    {
        var expected = new Random(703);
        var actual = new Random(703);
        foreach (var (attempt, cap) in new[] { (1, 100), (2, 200), (6, 3200), (7, 5000), (int.MaxValue, 5000) })
        {
            var delay = RetryTiming.Reconnect(attempt, actual);
            await Assert.That(delay).IsEqualTo(TimeSpan.FromMilliseconds(expected.Next(cap / 2, cap + 1)));
        }
    }

    [Test]
    public async Task CallerJitterAdvancesTheRetryPolicyAndUsesItsClock()
    {
        var clock = new FakeTimeProvider();
        var retry = PostgresTransientRetry.Start(3, clock);
        using var stop = new CancellationTokenSource();
        var pending = retry.DelayNextAsync(TimeSpan.FromMilliseconds(5), stop.Token).AsTask();
        await Assert.That(retry.Attempt).IsEqualTo(2);
        clock.Advance(TimeSpan.FromMilliseconds(4));
        await Assert.That(pending.IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromMilliseconds(1));
        await pending.WaitAsync(TimeSpan.FromSeconds(5));
        var cancelled = retry.DelayNextAsync(TimeSpan.FromMilliseconds(10), stop.Token).AsTask();
        await stop.CancelAsync();
        var error = await Assert.ThrowsAsync<OperationCanceledException>(() => cancelled.WaitAsync(TimeSpan.FromSeconds(5)));
        await Assert.That(error!.CancellationToken).IsEqualTo(stop.Token);
        await Assert.That(retry.Attempt).IsEqualTo(retry.MaxAttempts);
    }

    [Test]
    public async Task RetryClockAdvancesOncePerRetryAndStopsAtAttemptLimit()
    {
        var clock = new FakeTimeProvider();
        var retry = PostgresTransientRetry.Start(4, clock, TimeSpan.FromMilliseconds(20), TimeSpan.FromMilliseconds(60), new HalfWindowRandom());
        var fault = new PostgresException("deadlock", "ERROR", "ERROR", PostgresErrorCodes.DeadlockDetected);
        await Assert.That(retry.Attempt).IsEqualTo(1);
        foreach (var delay in new[] { 10, 20, 30 })
        {
            await Assert.That(retry.ShouldRetry(fault)).IsTrue();
            var pending = retry.DelayNextAsync().AsTask();
            clock.Advance(TimeSpan.FromMilliseconds(delay - 1));
            await Assert.That(pending.IsCompleted).IsFalse();
            clock.Advance(TimeSpan.FromMilliseconds(1));
            await Assert.That(pending.IsCompletedSuccessfully).IsTrue();
        }

        await Assert.That(retry.Attempt).IsEqualTo(4);
        await Assert.That(retry.ShouldRetry(fault)).IsFalse();
    }

    [Test]
    public async Task CancellationDuringRouteBackoffReleasesTheInitializer()
    {
        using var stop = new CancellationTokenSource();
        var clock = new FakeTimeProvider();
        var route = new RouteInitializer { RetryClock = clock };
        var pending = route.OpenAsync(static _ => Task.FromException<int>(new IOException()), static error => error is IOException, stop.Token);
        clock.Advance(TimeSpan.FromMilliseconds(49));
        await Assert.That(route.Failures).IsEqualTo(1);
        await Assert.That(pending.IsCompleted).IsFalse();

        await stop.CancelAsync();
        var error = await Assert.That(() => pending.WaitAsync(TimeSpan.FromSeconds(5))).Throws<OperationCanceledException>();
        await Assert.That(error!.CancellationToken).IsEqualTo(stop.Token);
        var value = await route.OpenAsync(static _ => Task.FromResult(123), static _ => false);
        await Assert.That(value).IsEqualTo(123);
        await Assert.That(route.Failures).IsEqualTo(0);
    }

    [Test]
    public async Task TheHostClockTimesThePollRetriesOfTheDurableTransport()
    {
        var clock = new TimerRecordingClock(TimeSpan.FromMilliseconds(250));
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(clock);
        services.AddBifrostWorkflowPostgresql(
            "Host=127.0.0.1;Port=1;Username=none;Database=none;Timeout=2",
            new DurableWorkflowSchemas { Documents = "doc", Messages = "msg", Queues = "queue" });
        await using var provider = services.BuildServiceProvider();
        var transport = provider.GetRequiredService<PostgresDurableMessageTransport>();
        await transport.StartAsync(CancellationToken.None);
        await clock.WaitForTimersAsync(1);
        clock.Advance(TimeSpan.FromMilliseconds(250));
        await clock.WaitForTimersAsync(2);
        await transport.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task ExponentialWindowsSaturateWithoutOverflow()
    {
        TimeSpan initial = TimeSpan.FromMilliseconds(20);
        TimeSpan maximum = TimeSpan.FromMilliseconds(90);
        foreach (var (attempt, milliseconds) in new[] { (1, 20), (2, 40), (3, 80), (4, 90), (int.MaxValue, 90) })
        {
            var window = RetryTiming.Window(attempt, initial, maximum);
            await Assert.That(window).IsEqualTo(TimeSpan.FromMilliseconds(milliseconds));
            var random = new Random(123);
            var delays = Enumerable.Range(0, 1000).Select(_ => RetryTiming.Delay(attempt, initial, maximum, random)).ToArray();
            await Assert.That(delays.Min() >= TimeSpan.Zero && delays.Max() < window).IsTrue();
            await Assert.That(delays.Max() > window * 0.99 && delays.Min() < window * 0.01).IsTrue();
        }
    }

    /// <summary>Counts the timers with one due time, so a test sees each retry wait that uses this clock.</summary>
    private sealed class TimerRecordingClock(TimeSpan observedDueTime) : FakeTimeProvider
    {
        private int timers;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = base.CreateTimer(callback, state, dueTime, period);
            if (dueTime == observedDueTime)
            {
                Interlocked.Increment(ref this.timers);
            }

            return timer;
        }

        internal Task WaitForTimersAsync(int expected) =>
            DeterministicLatch.PollUntilAsync(_ => Task.FromResult(Volatile.Read(ref this.timers) >= expected), TimeSpan.FromSeconds(15));
    }

    private sealed class HalfWindowRandom : Random
    {
        public override long NextInt64(long maxValue) => maxValue / 2;
    }
}
