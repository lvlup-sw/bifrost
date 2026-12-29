// =============================================================================
// <copyright file="HandlerAttemptLifetimeTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts.Generated;
using Bifrost.Tests.Shared;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Bifrost.Server.Sdk.Tests;

public sealed class HandlerAttemptLifetimeTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);
    private static readonly Uri Server = new("https://server.example/");

    [Test]
    public async Task MemoResponseBodyHonorsTheHttpClientTimeout()
    {
        using var pending = new PendingMemoContent();
        using var client = new HttpClient(new MemoTransport(pending))
        {
            Timeout = TestTiming.Deadline(TimeSpan.FromMilliseconds(300)),
        };

        var error = await Assert.That(() => StoreMemoAsync(client).WaitAsync(Timeout)).Throws<OperationCanceledException>();

        await Assert.That(error!.InnerException).IsTypeOf<TimeoutException>();
        await Assert.That(pending.Started.Task.IsCompleted).IsTrue();
        await Assert.That(pending.Disposed).IsTrue();
    }

    [Test]
    public async Task CancellingAnUnboundedMemoReadPreservesCallerCancellation()
    {
        using var pending = new PendingMemoContent();
        using var client = new HttpClient(new MemoTransport(pending)) { Timeout = System.Threading.Timeout.InfiniteTimeSpan };
        using var cancellation = new CancellationTokenSource();
        var read = StoreMemoAsync(client, cancellation.Token);
        await pending.Started.Task.WaitAsync(Timeout);
        await cancellation.CancelAsync();

        var error = await Assert.That(() => read.WaitAsync(Timeout)).Throws<OperationCanceledException>();
        await Assert.That(error!.CancellationToken).IsEqualTo(cancellation.Token);
        await Assert.That(error.InnerException).IsNull();
        await Assert.That(pending.Disposed).IsTrue();
    }

    [Test]
    public async Task MemoBodyRespectsASmallerClientBufferLimit()
    {
        using var body = new StringContent("""{"value":42}""");
        using var client = new HttpClient(new MemoTransport(body)) { MaxResponseContentBufferSize = 8 };
        await Assert.That(() => StoreMemoAsync(client)).Throws<HttpRequestException>();
    }

    private static Task<JsonElement> StoreMemoAsync(HttpClient client, CancellationToken token = default)
    {
        var writer = new RemoteAttemptStepMemoizer("tenant", "scope", "lease", serverClient: client, serverBaseUri: Server);
        var key = new RemoteAttemptStepKey { Tenant = "tenant", EffectScope = "scope", StepKey = "step" };
        return writer.StoreIfAbsentAsync(key, JsonSerializer.SerializeToElement(42), cancellationToken: token).AsTask();
    }

    private sealed class MemoTransport(HttpContent body) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = body });
    }

    private sealed class PendingMemoContent : HttpContent
    {
        internal TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal bool Disposed { get; private set; }

        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context) =>
            throw new InvalidOperationException("Missing body cancellation token.");

        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context, CancellationToken cancellationToken)
        {
            this.Started.TrySetResult();
            return Task.Delay(TestTiming.Deadline(TimeSpan.FromSeconds(5)), TimeProvider.System, cancellationToken);
        }

        protected override bool TryComputeLength(out long length)
        {
            length = 0;
            return false;
        }

        protected override void Dispose(bool disposing)
        {
            this.Disposed |= disposing;
            base.Dispose(disposing);
        }
    }

    [Test]
    public async Task CancellingOneWaiterPreservesTheStepGateAndAllowsIndependentSteps()
    {
        using var transport = new BlockingTransport();
        using var client = new HttpClient(transport, disposeHandler: false);
        var request = new StepExecuteRequestV1
        {
            Tenant = "tenant",
            InvocationId = "invocation",
            WorkId = "work",
            EffectScope = "scope",
            LeaseToken = "lease",
            OperationPolicy = "metered",
        };
        var context = new HandlerAttemptContext(
            request, new RemoteAttemptStepMemoizer("tenant", "scope", "lease"), client, Server);
        var dependency = new HandlerOperationDependency("supplier");
        var type = (JsonTypeInfo<int>)JsonSerializerOptions.Default.GetTypeInfo(typeof(int));
        Task<int> RunAsync(string step, CancellationToken token = default) =>
            context.RunAsync(step, dependency, type, static _ => throw new InvalidOperationException("Expected replay."), "number", token).AsTask();

        var first = RunAsync("held");
        await transport.Started.Task.WaitAsync(Timeout);
        using var cancellation = new CancellationTokenSource();
        var waiting = RunAsync("held", cancellation.Token);
        await cancellation.CancelAsync();
        await Assert.That(async () => await waiting.WaitAsync(Timeout)).Throws<OperationCanceledException>();

        var next = RunAsync("held");
        await Assert.That(await RunAsync("independent").WaitAsync(Timeout)).IsEqualTo(42);
        await Assert.That(transport.Calls).IsEqualTo(2);
        await Assert.That(next.IsCompleted).IsFalse();

        transport.Release.SetResult();
        await Assert.That(await first.WaitAsync(Timeout)).IsEqualTo(42);
        await Assert.That(await next.WaitAsync(Timeout)).IsEqualTo(42);
        await Assert.That(await RunAsync("held").WaitAsync(Timeout)).IsEqualTo(42);
        await Assert.That(transport.Calls).IsEqualTo(4);
    }

    [Test]
    public async Task StopCancelsAndJoinsDeferredDeploymentRegistration()
    {
        using var started = new CancellationTokenSource();
        using var transport = new BlockingTransport();
        var services = new ServiceCollection();
        services.AddSingleton<IHostApplicationLifetime>(new Lifetime(started.Token));
        services.AddBifrostHandlerSdk(options =>
        {
            options.ServerBaseUri = Server;
            options.AdvertiseBaseUri = new Uri("https://worker.example/");
            options.ServerHttpMessageHandlerFactory = () => transport;
        });
        await using var provider = services.BuildServiceProvider();
        var service = provider.GetRequiredService<IHostedService>();
        await service.StartAsync(CancellationToken.None).WaitAsync(Timeout);
        await Assert.That(transport.Calls).IsZero();

        await started.CancelAsync();
        await transport.Started.Task.WaitAsync(Timeout);
        await service.StopAsync(CancellationToken.None).WaitAsync(Timeout);
        await Assert.That(transport.Cancelled).IsTrue();
        await Assert.That(transport.Calls).IsEqualTo(1);
    }

    private sealed class Lifetime(CancellationToken started) : IHostApplicationLifetime
    {
        public CancellationToken ApplicationStarted => started;
        public CancellationToken ApplicationStopping => CancellationToken.None;
        public CancellationToken ApplicationStopped => CancellationToken.None;
        public void StopApplication() => throw new NotSupportedException();
    }

    private sealed class BlockingTransport : HttpMessageHandler
    {
        private int calls;
        internal TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal int Calls => Volatile.Read(ref this.calls);
        internal bool Cancelled { get; private set; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (Interlocked.Increment(ref this.calls) == 1)
            {
                this.Started.SetResult();
                try
                {
                    await this.Release.Task.WaitAsync(Timeout, cancellationToken);
                }
                catch (OperationCanceledException)
                {
                    this.Cancelled = true;
                    throw;
                }
            }

            return new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent("""{"protocolVersion":"1.0","disposition":"replay","resultJson":"42"}"""),
            };
        }
    }
}
