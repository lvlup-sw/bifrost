using Bifrost.Transport;
using Microsoft.Extensions.Time.Testing;

namespace Bifrost.Durable.Tests;

/// <summary>The shared retry driver owns the attempt budget, the backoff window and the wait on the caller's clock (BFI026).</summary>
public sealed class BackoffRetryTests
{
    private static readonly IOException Fault = new("unavailable");

    [Test]
    public async Task EachWaitDoublesOnTheClockUntilTheMaximumAndTheBudgetEnds()
    {
        var clock = new FakeTimeProvider();
        var retry = BackoffRetry.Start(clock, TimeSpan.FromMilliseconds(50), TimeSpan.FromMilliseconds(150), maxAttempts: 5);

        foreach (int milliseconds in new[] { 50, 100, 150, 150 })
        {
            await Assert.That(retry.ShouldRetry(Fault)).IsTrue();
            var pending = retry.DelayNextAsync(CancellationToken.None).AsTask();
            clock.Advance(TimeSpan.FromMilliseconds(milliseconds - 1));
            await Assert.That(pending.IsCompleted).IsFalse();
            clock.Advance(TimeSpan.FromMilliseconds(1));
            await pending.WaitAsync(TimeSpan.FromSeconds(5));
        }

        await Assert.That(retry.Attempt).IsEqualTo(5);
        await Assert.That(retry.CanRetry).IsFalse();
        await Assert.That(retry.ShouldRetry(Fault)).IsFalse();
    }

    [Test]
    public async Task WithoutAMaximumEveryWaitIsTheInitialBackoff()
    {
        var clock = new FakeTimeProvider();
        var retry = BackoffRetry.Start(clock, TimeSpan.FromMilliseconds(250));

        for (int attempt = 1; attempt <= 70; attempt++)
        {
            var pending = retry.DelayNextAsync(CancellationToken.None).AsTask();
            await Assert.That(pending.IsCompleted).IsFalse();
            clock.Advance(TimeSpan.FromMilliseconds(250));
            await pending.WaitAsync(TimeSpan.FromSeconds(5));
        }

        await Assert.That(retry.Attempt).IsEqualTo(71);
        await Assert.That(retry.ShouldRetry(Fault)).IsTrue();
    }

    [Test]
    public async Task ACallerDelayReplacesTheWindowAndStillCountsTheAttempt()
    {
        var clock = new FakeTimeProvider();
        var retry = BackoffRetry.Start(clock, TimeSpan.FromSeconds(1), maxAttempts: 3);

        var pending = retry.DelayNextAsync(TimeSpan.FromMilliseconds(5), CancellationToken.None).AsTask();
        clock.Advance(TimeSpan.FromMilliseconds(5));
        await pending.WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.That(retry.DelayNextAsync(TimeSpan.Zero, CancellationToken.None).IsCompletedSuccessfully).IsTrue();

        await Assert.That(retry.Attempt).IsEqualTo(3);
        await Assert.That(retry.CanRetry).IsFalse();
    }

    [Test]
    public async Task AnEndedLifetimeCancelsTheWaitWithItsToken()
    {
        using var stop = new CancellationTokenSource();
        var retry = BackoffRetry.Start(new FakeTimeProvider(), TimeSpan.FromSeconds(1));
        var pending = retry.DelayNextAsync(stop.Token).AsTask();
        await stop.CancelAsync();
        var error = await Assert.That(() => pending.WaitAsync(TimeSpan.FromSeconds(5))).Throws<OperationCanceledException>();

        await Assert.That(error!.CancellationToken).IsEqualTo(stop.Token);
    }

    [Test]
    public async Task TheReportingWaitReturnsCancellationAsAResult()
    {
        using var stop = new CancellationTokenSource();
        var clock = new FakeTimeProvider();
        var retry = BackoffRetry.Start(clock, TimeSpan.FromSeconds(1));

        var elapsed = retry.TryDelayNextAsync(stop.Token).AsTask();
        clock.Advance(TimeSpan.FromSeconds(1));
        await Assert.That(await elapsed.WaitAsync(TimeSpan.FromSeconds(5))).IsTrue();

        var stopped = retry.TryDelayNextAsync(stop.Token).AsTask();
        await stop.CancelAsync();
        await Assert.That(await stopped.WaitAsync(TimeSpan.FromSeconds(5))).IsFalse();
        await Assert.That(retry.Attempt).IsEqualTo(3);
    }

    [Test]
    public async Task AWakeEndsTheWaitBeforeTheBackoff()
    {
        var clock = new FakeTimeProvider();
        var retry = BackoffRetry.Start(clock, TimeSpan.FromSeconds(1));
        var wake = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var woken = retry.TryDelayNextAsync(wake.Task, CancellationToken.None).AsTask();
        await Assert.That(woken.IsCompleted).IsFalse();
        wake.SetResult();
        await Assert.That(await woken.WaitAsync(TimeSpan.FromSeconds(5))).IsTrue();

        var quiet = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var elapsed = retry.TryDelayNextAsync(quiet.Task, CancellationToken.None).AsTask();
        clock.Advance(TimeSpan.FromMilliseconds(999));
        await Assert.That(elapsed.IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromMilliseconds(1));
        await Assert.That(await elapsed.WaitAsync(TimeSpan.FromSeconds(5))).IsTrue();
        await Assert.That(retry.Attempt).IsEqualTo(3);
    }

    [Test]
    public async Task AnImmediatePolicyRepeatsWithoutAClockUntilItsBudgetEnds()
    {
        var retry = BackoffRetry.Immediate(2);

        await Assert.That(retry.ShouldRetry(Fault)).IsTrue();
        await Assert.That(retry.DelayNextAsync(CancellationToken.None).IsCompletedSuccessfully).IsTrue();
        await Assert.That(retry.ShouldRetry(Fault)).IsFalse();
        await Assert.That(() => BackoffRetry.Immediate(2).DelayNextAsync(TimeSpan.FromSeconds(1), CancellationToken.None).AsTask())
            .Throws<InvalidOperationException>();
    }

    [Test]
    public async Task AnImmediatePolicyReportsItsLifetimeWithoutAClock()
    {
        using var stop = new CancellationTokenSource();
        var quiet = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var retry = BackoffRetry.Immediate(5);

        await Assert.That(await retry.TryDelayNextAsync(stop.Token)).IsTrue();
        await Assert.That(await retry.TryDelayNextAsync(quiet.Task, stop.Token)).IsTrue();
        await stop.CancelAsync();
        await Assert.That(await retry.TryDelayNextAsync(stop.Token)).IsFalse();
        await Assert.That(await retry.TryDelayNextAsync(quiet.Task, stop.Token)).IsFalse();
        await Assert.That(retry.Attempt).IsEqualTo(5);
        await Assert.That(retry.CanRetry).IsFalse();
    }

    [Test]
    public async Task InvalidLimitsAreRejected()
    {
        var clock = new FakeTimeProvider();

        await Assert.That(() => BackoffRetry.Start(clock, TimeSpan.FromTicks(-1))).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => BackoffRetry.Start(clock, TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(1))).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => BackoffRetry.Start(clock, TimeSpan.Zero, maxAttempts: 0)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => BackoffRetry.Immediate(0)).Throws<ArgumentOutOfRangeException>();
    }
}
