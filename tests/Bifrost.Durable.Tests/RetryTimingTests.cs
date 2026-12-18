using Bifrost.Transport;

namespace Bifrost.Durable.Tests;

public sealed class RetryTimingTests
{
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
}
