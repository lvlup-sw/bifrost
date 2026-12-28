using System.Net;
using System.Net.Http.Headers;
using Bifrost.Client;
using Microsoft.Extensions.Time.Testing;

namespace Bifrost.Transport.Tests;

/// <summary>Exercises a worker's outbound client with a controlled upstream and clock.</summary>
public sealed class RetryAfterTests
{
    /// <summary>Time spent receiving headers reduces the remaining budget for either header format.</summary>
    [Test]
    [Arguments(HttpStatusCode.TooManyRequests, false, 4)]
    [Arguments(HttpStatusCode.ServiceUnavailable, true, 4)]
    [Arguments(HttpStatusCode.TooManyRequests, true, 5)]
    public async Task ReturnsIntactResponseAtOrBeyondRemainingBudget(HttpStatusCode status, bool useDate, int seconds)
    {
        var clock = new FakeTimeProvider();
        using var upstream = new HttpResponseMessage(status) { Content = new StringContent("defer") };
        var inner = new Upstream(() =>
        {
            clock.Advance(TimeSpan.FromSeconds(6));
            upstream.Headers.RetryAfter = useDate
                ? new RetryConditionHeaderValue(clock.GetUtcNow().AddSeconds(seconds))
                : new RetryConditionHeaderValue(TimeSpan.FromSeconds(seconds));
            return upstream;
        });
        using var client = Client(clock, inner);
        using var result = await client.GetAsync(new Uri("https://example.invalid/poll"));
        await Assert.That(ReferenceEquals(result, upstream)).IsTrue();
        await Assert.That(await result.Content.ReadAsStringAsync()).IsEqualTo("defer");
        await Assert.That(result.Headers.RetryAfter).IsNotNull();
        await Assert.That(inner.Calls).IsEqualTo(1);
    }

    /// <summary>A shorter upstream delay is honored before retrying.</summary>
    [Test]
    public async Task RetriesAfterFittingDelay()
    {
        var clock = new FakeTimeProvider();
        var first = new HttpResponseMessage(HttpStatusCode.TooManyRequests);
        first.Headers.RetryAfter = new RetryConditionHeaderValue(TimeSpan.FromSeconds(3));
        var inner = new Upstream(() => first, () => new HttpResponseMessage(HttpStatusCode.OK));
        using var client = Client(clock, inner);
        var pending = client.GetAsync(new Uri("https://example.invalid/poll"));
        clock.Advance(TimeSpan.FromSeconds(2));
        await Assert.That(inner.Calls).IsEqualTo(1);
        clock.Advance(TimeSpan.FromSeconds(1));
        using var result = await pending;
        await Assert.That(result.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(inner.Calls).IsEqualTo(2);
    }

    /// <summary>A non-idempotent write is sent once even if its server asks for an immediate retry.</summary>
    [Test]
    public async Task WriteIsNeverReplayed()
    {
        var upstream = new HttpResponseMessage(HttpStatusCode.ServiceUnavailable);
        upstream.Headers.RetryAfter = new RetryConditionHeaderValue(TimeSpan.Zero);
        var inner = new Upstream(() => upstream);
        using var client = Client(new FakeTimeProvider(), inner);
        using var result = await client.PostAsync(new Uri("https://example.invalid/write"), null);
        await Assert.That(result.StatusCode).IsEqualTo(HttpStatusCode.ServiceUnavailable);
        await Assert.That(inner.Calls).IsEqualTo(1);
    }

    /// <summary>A cancellation that is not a timeout reaches the caller with the stack of the code that threw it.</summary>
    [Test]
    public async Task CallerCancellationKeepsItsOriginalStack()
    {
        using var caller = new CancellationTokenSource();
        var inner = new Upstream(() => CancelInTheTransport(caller));
        using var handler = new RetryAfterHandler(TimeSpan.FromSeconds(10), clock: new FakeTimeProvider()) { InnerHandler = inner };
        using var invoker = new HttpMessageInvoker(handler);
        using var request = new HttpRequestMessage(HttpMethod.Get, "https://example.invalid/poll");

        var canceled = await Assert.ThrowsAsync<OperationCanceledException>(() => invoker.SendAsync(request, caller.Token));

        await Assert.That(canceled?.StackTrace ?? string.Empty).Contains(nameof(CancelInTheTransport));
    }

    private static HttpResponseMessage CancelInTheTransport(CancellationTokenSource caller)
    {
        caller.Cancel();
        throw new OperationCanceledException(caller.Token);
    }

    private static HttpClient Client(TimeProvider clock, HttpMessageHandler transport) =>
        new(new RetryAfterHandler(TimeSpan.FromSeconds(10), clock: clock) { InnerHandler = transport })
        { Timeout = Timeout.InfiniteTimeSpan };

    private sealed class Upstream(params Func<HttpResponseMessage>[] responses) : HttpMessageHandler
    {
        public int Calls { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            => Task.FromResult(responses[this.Calls++]());
    }
}
