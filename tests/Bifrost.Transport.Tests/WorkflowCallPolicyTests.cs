using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Resilience;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;

namespace Bifrost.Transport.Tests;

public sealed class WorkflowCallPolicyTests
{
    [Test]
    public async Task RequestTimeoutRetriesOnlyWhileTheWorkflowDeadlineAllowsIt()
    {
        var clock = new FakeTimeProvider();
        var policy = new WorkflowCallPolicy(clock.GetUtcNow().AddSeconds(2)) { Clock = clock };
        using var transport = new Sequence(
            () => Defer(HttpStatusCode.RequestTimeout, clock, false, 1),
            () => Defer(HttpStatusCode.RequestTimeout, clock, false, 1));
        using var http = new HttpClient(transport) { BaseAddress = new Uri("https://example.invalid/") };
        var client = new BifrostClient(http);

        await Assert.ThrowsAsync<TimeoutException>(async () =>
        {
            var call = client.AttachWithDeadlineAsync("orders", 1, "a", policy);
            await Assert.That(transport.Sends).IsEqualTo(1);
            clock.Advance(TimeSpan.FromSeconds(1));
            await call;
        });
        await Assert.That(transport.Sends).IsEqualTo(2);
    }

    /// <summary>
    /// A transport timeout on the last attempt keeps its own exception while the workflow deadline is open. The control
    /// is the same failure after the workflow deadline, which is reported as a <see cref="TimeoutException"/>.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task TransportTimeoutIsNotReportedAsTheWorkflowDeadline()
    {
        var clock = new FakeTimeProvider();
        var policy = new WorkflowCallPolicy(clock.GetUtcNow().AddSeconds(30)) { Clock = clock, MaxAttempts = 1 };
        var expired = new TaskCanceledException("The request passed HttpClient.Timeout.", new TimeoutException());
        using var transport = new Sequence(
            () => throw expired,
            () =>
            {
                clock.Advance(TimeSpan.FromSeconds(30));
                throw expired;
            });
        using var http = new HttpClient(transport) { BaseAddress = new Uri("https://example.invalid/") };
        var client = new BifrostClient(http);

        var error = await Assert.ThrowsAsync<TaskCanceledException>(() => client.AttachWithDeadlineAsync("orders", 1, "a", policy));
        await Assert.That(error?.InnerException).IsTypeOf<TimeoutException>();
        await Assert.ThrowsAsync<TimeoutException>(() => client.AttachWithDeadlineAsync("orders", 1, "a", policy));
        await Assert.That(transport.Sends).IsEqualTo(2);
    }

    [Test]
    [Property("Consumer", "148")]
    public async Task DevelopmentRespectsRetryAfter()
    {
        foreach (bool hosted in new[] { false, true })
        {
            await ProcessCodeAsync(hosted);
        }

        static async ValueTask ProcessCodeAsync(bool hosted)
        {
            foreach (var code in new[] { HttpStatusCode.TooManyRequests, HttpStatusCode.ServiceUnavailable })
            {
                foreach (bool absolute in new[] { false, true })
                {
                    await CheckBudgetAsync(hosted, code, absolute, 3);
                    await CheckBudgetAsync(hosted, code, absolute, 5);
                }
            }
        }
    }

    [Test]
    [Property("Consumer", "297")]
    public async Task SubmissionAndAttachRespectPolicy()
    {
        var clock = new FakeTimeProvider();
        var policy = new WorkflowCallPolicy(clock.GetUtcNow().AddSeconds(5)) { Clock = clock };
        var state = new StateEnvelopeV1
        {
            SchemaId = "orders", SchemaVersion = 1, MaxInlineBytes = 100, Payload = "pending",
            Digest = "sha256:" + new string('0', 64),
        };
        var start = new ClientWorkflowStart("orders", 1, "a", state, "key");
        var snapshot = JsonSerializer.Serialize(new ClientWorkflowSnapshot
        {
            Tenant = "tenant", WorkflowName = "orders", WorkflowVersion = 1, Scope = "a", RunId = Guid.NewGuid(),
            DeploymentId = "v1", GraphDigest = "graph", Generation = 1, Revision = 1, State = state, Status = "waiting",
        });
        using var transport = new Sequence(
            () => Defer(HttpStatusCode.ServiceUnavailable, clock, false, 2),
            () => new HttpResponseMessage(HttpStatusCode.Created) { Content = new StringContent(snapshot) },
            () => Defer(HttpStatusCode.TooManyRequests, clock, true, 2),
            () => new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(snapshot) },
            () => Defer(HttpStatusCode.ServiceUnavailable, clock, false, 1),
            () => Defer(HttpStatusCode.ServiceUnavailable, clock, false, 0),
            () => new HttpResponseMessage(HttpStatusCode.BadRequest),
            () => Defer(HttpStatusCode.TooManyRequests, clock, false, 1));
        using var http = new HttpClient(transport) { BaseAddress = new Uri("https://example.invalid/") };
        var client = new BifrostClient(http);
        var submitted = client.StartWorkflowAsync(start, policy);
        clock.Advance(TimeSpan.FromSeconds(2));
        var run = await submitted.WaitAsync(TimeSpan.FromSeconds(5));
        var attached = client.AttachWithDeadlineAsync("orders", 1, "a", policy);
        clock.Advance(TimeSpan.FromSeconds(2));
        await Assert.That(((await attached.WaitAsync(TimeSpan.FromSeconds(5))) ?? throw new InvalidOperationException("Expected non-null value.")).RunId).IsEqualTo(run.RunId);
        await Assert.ThrowsAsync<HttpRequestException>(() => client.AttachWithDeadlineAsync("orders", 1, "a", policy));
        await Assert.That(transport.Sends).IsEqualTo(5);
        await Assert.ThrowsAsync<HttpRequestException>(() => client.StartWorkflowAsync(start with { OperationKey = null }, policy));
        await Assert.That(transport.Sends).IsEqualTo(6);
        await Assert.ThrowsAsync<HttpRequestException>(() => client.StartWorkflowAsync(start, policy));
        await Assert.That(transport.Sends).IsEqualTo(7);
        using var cancellation = new CancellationTokenSource();
        var pending = client.StartWorkflowAsync(start, policy with { DeadlineUtc = clock.GetUtcNow().AddSeconds(5) }, cancellation.Token);
        await cancellation.CancelAsync();
        try
        {
            await pending;
            throw new InvalidOperationException("Cancelled retry unexpectedly succeeded.");
        }
        catch (OperationCanceledException)
        {
            await Assert.That(cancellation.IsCancellationRequested).IsTrue();
        }

        clock.Advance(TimeSpan.FromSeconds(10));
        await Assert.That(transport.Sends).IsEqualTo(8);
    }

    private static async Task CheckBudgetAsync(bool hosted, HttpStatusCode code, bool absolute, int seconds)
    {
        var clock = new FakeTimeProvider();
        using var wire = new Sequence(() => Defer(code, clock, absolute, seconds), () => new HttpResponseMessage(HttpStatusCode.OK));
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddHttpClient("worker").ConfigurePrimaryHttpMessageHandler(() => wire)
            .AddResilienceHandler("host", pipeline =>
            {
                pipeline.TimeProvider = clock;
                BifrostHttpResilienceExtensions.ConfigurePipeline(pipeline, new BifrostHttpResiliencePolicy
                {
                    MaxRetries = 1,
                    TotalRequestTimeout = TimeSpan.FromSeconds(5),
                    AttemptTimeout = TimeSpan.FromSeconds(4),
                    EnableCircuitBreaker = false,
                });
            });
        await using var provider = services.BuildServiceProvider();
        using var http = hosted
            ? provider.GetRequiredService<IHttpClientFactory>().CreateClient("worker")
            : new HttpClient(new RetryAfterHandler(TimeSpan.FromSeconds(5), clock: clock) { InnerHandler = wire });
        var pending = http.GetAsync(new Uri("https://example.invalid/upstream"));
        clock.Advance(TimeSpan.FromMilliseconds(2999));
        await Assert.That(wire.Sends).IsEqualTo(1);
        clock.Advance(TimeSpan.FromMilliseconds(1));
        using var response = await pending.WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.That(response.StatusCode).IsEqualTo(seconds == 5 ? code : HttpStatusCode.OK);
        await Assert.That(wire.Sends).IsEqualTo(seconds == 5 ? 1 : 2);
    }

    private static HttpResponseMessage Defer(HttpStatusCode code, TimeProvider clock, bool absolute, int seconds)
    {
        var response = new HttpResponseMessage(code);
        response.Headers.RetryAfter = absolute
            ? new RetryConditionHeaderValue(clock.GetUtcNow().AddSeconds(seconds))
            : new RetryConditionHeaderValue(TimeSpan.FromSeconds(seconds));
        return response;
    }

    private sealed class Sequence(params Func<HttpResponseMessage>[] responses) : HttpMessageHandler
    {
        internal int Sends { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(responses[this.Sends++]());
        }
    }
}
