// =============================================================================
// <copyright file="HttpRemoteContinuationBindingsLifetimeTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Text;
using System.Text.Json;
using Bifrost.Contracts.Generated;

namespace Bifrost.Server.Tests;

public sealed class HttpRemoteContinuationBindingsLifetimeTests
{
    private static readonly Uri Worker = new("https://worker.invalid");

    [Test]
    public async Task ConcurrentShutdownJoinsActiveCallsRejectsQueuedWorkAndPreservesABorrowedClient()
    {
        using var transport = new PausedTransport();
        using var client = new HttpClient(transport, disposeHandler: false);
        await using var bindings = new HttpRemoteContinuationBindings(client, new ServerHandlerEndpointRegistry(Worker), maxBatchSize: 1);
        var calls = new Task<BindingEvaluateResultV1>[9];
        for (int i = 0; i < calls.Length; i++)
        {
            calls[i] = EvaluateAsync(bindings).AsTask();
        }

        await transport.Full.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var first = bindings.DisposeAsync().AsTask();
        await transport.Canceled.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var second = bindings.DisposeAsync().AsTask();
        await Assert.That(first.IsCompleted).IsFalse();
        await Assert.That(second.IsCompleted).IsFalse();
        transport.Release.TrySetResult();
        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(10));

        foreach (var call in calls)
        {
            await Assert.That(() => call.WaitAsync(TimeSpan.FromSeconds(10))).Throws<ObjectDisposedException>();
        }

        await Assert.That(async () => await EvaluateAsync(bindings)).Throws<ObjectDisposedException>();
        var direct = new BindingEvaluateBatchRequestV1
        {
            ProtocolVersion = "1.0",
            DeploymentId = "deployment",
            GraphDigest = ServerWorkflowRuntime.EmptyGraphDigest,
            Items = [Item()],
        };
        await Assert.That(async () => await bindings.SendBatchAsync("tenant", direct)).Throws<ObjectDisposedException>();
        await Assert.That(transport.Disposals).IsEqualTo(0);
        await Assert.That(bindings.SentBatchCount).IsEqualTo(4L);
    }

    [Test]
    public async Task CallerCancellationAndFailedResponsesDoNotPoisonTheLane()
    {
        using var transport = new RecoveringTransport();
        using var client = new HttpClient(transport, disposeHandler: false);
        await using var bindings = new HttpRemoteContinuationBindings(client, new ServerHandlerEndpointRegistry(Worker), maxBatchSize: 1);
        var canceled = new CancellationToken(canceled: true);
        await Assert.That(async () => await EvaluateAsync(bindings, canceled)).Throws<OperationCanceledException>();
        await Assert.That(bindings.SentBatchCount).IsEqualTo(0L);

        using var caller = new CancellationTokenSource();
        var interrupted = EvaluateAsync(bindings, caller.Token).AsTask();
        await transport.Started.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await caller.CancelAsync();
        await Assert.That(() => interrupted.WaitAsync(TimeSpan.FromSeconds(10))).Throws<OperationCanceledException>();
        transport.Release.TrySetResult();

        await Assert.That(async () => await EvaluateAsync(bindings)).Throws<InvalidOperationException>();
        await Assert.That(async () => await EvaluateAsync(bindings)).Throws<JsonException>();
        var recovered = await EvaluateAsync(bindings);
        await Assert.That(recovered.ItemId).IsEqualTo("client-id");
        await Assert.That(recovered.FairnessKey).IsEqualTo("restored");
        await Assert.That(bindings.SentBatchCount).IsEqualTo(4L);
    }

    [Test]
    public async Task FaultingTransportDoesNotPreventDisposalOfTheOtherStripes()
    {
        var counts = new int[2];
        await Assert.That(async () => await DisposeStripesAsync(counts)).Throws<AggregateException>();
        await Assert.That(counts[0]).IsEqualTo(1);
        await Assert.That(counts[1]).IsEqualTo(1);
    }

    private static async Task DisposeStripesAsync(int[] counts)
    {
        await using var bindings = new HttpRemoteContinuationBindings(
            [new HttpClient(new DisposalProbe(counts, 0)), new HttpClient(new DisposalProbe(counts, 1))],
            ownsHttpClient: true, new ServerHandlerEndpointRegistry(Worker), 1, TimeSpan.FromSeconds(30));
    }

    private static ValueTask<BindingEvaluateResultV1> EvaluateAsync(HttpRemoteContinuationBindings bindings, CancellationToken token = default) =>
        bindings.EvaluateItemAsync("tenant", "deployment", ServerWorkflowRuntime.EmptyGraphDigest, Item(), token);

    private static BindingEvaluateItemV1 Item() => new()
    {
        ItemId = "client-id",
        EvaluateKind = BindingEvaluateKindV1.StandaloneSubmission,
        BindingId = "operation",
        Arguments = [JsonSerializer.SerializeToElement(7)],
        EvaluatedAtUtc = "2026-12-13T05:00:00Z",
    };

    private sealed class PausedTransport : HttpMessageHandler
    {
        private int active;
        internal int Disposals;
        internal TaskCompletionSource Full { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Canceled { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (Interlocked.Increment(ref this.active) == 4)
            {
                this.Full.TrySetResult();
            }

            try
            {
                await DeterministicLatch.WaitUntilCanceledAsync(cancellationToken);
                throw new InvalidOperationException("The HTTP operation should have been canceled.");
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                this.Canceled.TrySetResult();
                await this.Release.Task.WaitAsync(TimeSpan.FromSeconds(15));
                throw;
            }
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                Interlocked.Increment(ref this.Disposals);
            }

            base.Dispose(disposing);
        }
    }

    private sealed class RecoveringTransport : HttpMessageHandler
    {
        private int sent;
        internal TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            int number = Interlocked.Increment(ref this.sent);
            if (number == 1)
            {
                this.Started.TrySetResult();
                await this.Release.Task.WaitAsync(cancellationToken);
                throw new HttpRequestException("Late failure after caller cancellation.");
            }

            string payload = number switch
            {
                2 => """{"protocolVersion":"1.0","results":[]}""",
                3 => "{",
                _ => "\uFEFF" + """{"protocolVersion":"1.0","results":[{"itemId":"0","succeeded":true,"fairnessKey":"restored"}]}""",
            };
            return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(payload, Encoding.UTF8, "application/json") };
        }
    }

    private sealed class DisposalProbe(int[] counts, int index) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            throw new InvalidOperationException("Disposal must not contact a worker.");

        protected override void Dispose(bool disposing)
        {
            base.Dispose(disposing);
            if (disposing && Interlocked.Increment(ref counts[index]) == 1 && index == 0)
            {
                throw new InvalidOperationException("Injected transport disposal failure.");
            }
        }
    }
}
