// =============================================================================
// <copyright file="BifrostServerTests.HttpSessions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Text;
using System.Text.Json;

using Bifrost.Buffers;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Npgsql;

namespace Bifrost.Server.Tests;

public sealed partial class BifrostServerTests
{
    private const string SessionCompletion = "{\"kind\":\"completed\",\"outcome\":\"succeeded\",\"resultSchemaId\":\"bifrost.json\",\"result\":{\"ok\":true}}\n";
    private static readonly Uri SessionTarget = new("https://worker.invalid");

    [Test]
    [Arguments("complete")]
    [Arguments("caller")]
    [Arguments("operator")]
    public async Task DuplexSessionRoutesSplitHeartbeatsAndClearsTheStreamOnCompletionOrAbort(string ending)
    {
        const string Heartbeat = "\uFEFF\r\n{\"kind\":\"heartbeat\",\"observedAtUtc\":\"2026-12-13T05:00:00Z\"}\r\n";
        string padded = SessionCompletion.Replace("true", "\"" + new string('x', 9500) + "\"", StringComparison.Ordinal);
        var probe = new SessionProbe(Heartbeat + padded, pauseAt: Encoding.UTF8.GetByteCount(Heartbeat), fragment: 2);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=localhost;Database=unused");
        using var client = new HttpClient(new ScriptedTransport(probe));
        using var executor = SessionExecutor(client, source);
        using var caller = new CancellationTokenSource();
        var request = SessionRequest();
        var running = OpenSessionAsync(executor, request, caller.Token).AsTask();
        await probe.Paused.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(executor.TryGetLatestHeartbeat(request.WorkId, out var observed)).IsTrue();
        await Assert.That(observed).IsEqualTo(new DateTimeOffset(2026, 12, 13, 5, 0, 0, TimeSpan.Zero));
        await Assert.That(executor.CancelActiveStreams("tenant", "other-scope", 1)).IsEqualTo(0);

        if (ending == "caller")
        {
            await caller.CancelAsync();
            await Assert.That(() => running.WaitAsync(TimeSpan.FromSeconds(10))).Throws<OperationCanceledException>();
        }
        else if (ending == "operator")
        {
            await Assert.That(executor.CancelActiveStreams("tenant", "scope", 1)).IsEqualTo(1);
            await Assert.That((await running).Outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Superseded);
        }
        else
        {
            probe.Release.TrySetResult();
            var result = await running;
            await Assert.That(result.Outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
            await Assert.That(result.Outcome.Result?.Value.GetProperty("ok").GetString()?.Length).IsEqualTo(9500);
            await Assert.That(probe.Disposals).IsEqualTo(0);
        }

        await Assert.That(executor.TryGetLatestHeartbeat(request.WorkId, out _)).IsFalse();
        await Assert.That(executor.CancelActiveStreams("tenant", "scope", 1)).IsEqualTo(0);
        executor.Dispose();
        await Assert.That(probe.Disposals).IsEqualTo(1);
        await Assert.That(executor.AbortedSessionCount).IsEqualTo(1L);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task LostMemoLeaseStopsBeforeBufferedSuccessAndReleasesTheSession(bool duplex)
    {
        var value = JsonSerializer.SerializeToElement(17);
        var memo = new StepMemoFrameV1
        {
            StepKey = "cache-key",
            SchemaId = "bifrost.json",
            Digest = ServerStepStore.ComputePrefixedSha256(value),
            Value = value,
        };
        string first = JsonSerializer.Serialize<StepStreamFrameV1>(memo, WireOptions);
        var probe = new SessionProbe(first + "\n" + SessionCompletion);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=localhost;Database=unused");
        using var client = new HttpClient(new ScriptedTransport(probe));
        using var executor = SessionExecutor(client, source);
        var request = SessionRequest() with { ExecutionDeadline = DateTimeOffset.UtcNow.AddMinutes(-1) };
        var outcome = duplex
            ? (await OpenSessionAsync(executor, request, hold: true)).Outcome
            : await executor.ExecuteAsync(request);

        await Assert.That(outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Failed);
        await Assert.That(outcome.Outcome.Reason).IsEqualTo("LeaseLostDuringMemo");
        await Assert.That(outcome.Result).IsNull();
        await Assert.That(probe.Disposals).IsEqualTo(1);
        await Assert.That(executor.CancelActiveStreams("tenant", "scope", 1)).IsEqualTo(0);
    }

    [Test]
    public async Task ResolvingTheNextEndpointOwnsAndClosesTheHeldSessionOnFailure()
    {
        var probe = new SessionProbe(SessionCompletion);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=localhost;Database=unused");
        using var client = new HttpClient(new ScriptedTransport(probe));
        using var executor = SessionExecutor(client, source, new VanishingEndpoint());
        var first = await OpenSessionAsync(executor, SessionRequest(), hold: true);
        var held = first.Session ?? throw new InvalidOperationException("The session must still be checked out.");
        await Assert.That(probe.Disposals).IsEqualTo(0);

        await Assert.That(async () => await OpenSessionAsync(executor, SessionRequest(), held: held))
            .Throws<InvalidOperationException>();
        await Assert.That(probe.Disposals).IsEqualTo(1);
        await Assert.That(executor.CancelActiveStreams("tenant", "scope", 1)).IsEqualTo(0);
        executor.Dispose();
        await Assert.That(probe.Disposals).IsEqualTo(1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task SessionDrainClosesFaultingOrUnresponsivePeerWithoutLosingCompletion(bool fault)
    {
        var probe = new SessionProbe(SessionCompletion, pauseAt: SessionCompletion.Length, fault: fault);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=localhost;Database=unused");
        using var client = new HttpClient(new ScriptedTransport(probe));
        using var executor = SessionExecutor(client, source);
        var first = await OpenSessionAsync(executor, SessionRequest(), hold: true);
        var held = first.Session ?? throw new InvalidOperationException("The session must still be checked out.");
        var drain = held.DisposeAsync().AsTask();

        await probe.Paused.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await drain.WaitAsync(TimeSpan.FromSeconds(10));
        await held.DisposeAsync();
        await Assert.That(first.Outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
        await Assert.That(probe.Disposals).IsEqualTo(1);
        await Assert.That(executor.CancelActiveStreams("tenant", "scope", 1)).IsEqualTo(0);
    }

    [Test]
    public async Task PeerCancellationDuringDrainPreservesTheCompletedStep()
    {
        const string Reply = SessionCompletion + "\n";
        var probe = new SessionProbe(Reply, pauseAt: Reply.Length);
        probe.Release.TrySetCanceled();
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=localhost;Database=unused");
        using var client = new HttpClient(new ScriptedTransport(probe));
        using var executor = SessionExecutor(client, source);
        var attempt = new HttpStepExecutor.AttemptArtifacts();

        var result = await OpenSessionAsync(executor, SessionRequest(), hold: true, attempt: attempt);

        await Assert.That(probe.Paused.Task.IsCompletedSuccessfully).IsTrue();
        await Assert.That(result.Outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
        await Assert.That(result.Outcome.Result).IsNotNull();
        await Assert.That(result.Session).IsNull();
        await Assert.That(attempt.ResultLost).IsFalse();
        await Assert.That(attempt.Retryable).IsFalse();
        await Assert.That(probe.Disposals).IsEqualTo(1);
    }

    [Test]
    public async Task RejectedOversizedUploadDoesNotWaitForThePeerToConsumeTheRequest()
    {
        await using var database = await PrivateDatabase.CreateAsync(ConnectionOrSkip());
        await using var host = await StartServerHostAsync(database.ConnectionString, SessionTarget);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var probe = new SessionProbe(string.Empty, status: HttpStatusCode.ServiceUnavailable);
        using var client = new HttpClient(new ScriptedTransport(probe));
        using var executor = SessionExecutor(client, source);
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var oversized = SessionRequest() with { InputUtf8 = JsonSerializer.SerializeToUtf8Bytes(new string('x', 131072)) };
        var attempt = new HttpStepExecutor.AttemptArtifacts();
        var result = await OpenSessionAsync(executor, oversized, limit.Token, attempt: attempt);

        await Assert.That(result.Outcome.Outcome.Reason).IsEqualTo("HandlerHttpStatus503");
        await Assert.That(attempt.Retryable).IsTrue();
        await Assert.That(result.Session).IsNull();
        await Assert.That(probe.Disposals).IsEqualTo(1);
        await Assert.That(executor.OpenedSessionCount).IsEqualTo(0L);
        await Assert.That(executor.CancelActiveStreams("tenant", "scope", 1)).IsEqualTo(0);
    }

    [Test]
    public async Task UnsolicitedBufferedFramePreventsContinuingOnTheSameDuplexStream()
    {
        var request = SessionRequest();
        var state = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { step = 1 }));
        var context = new StepContinuationContextV1
        {
            WorkflowName = "flow",
            WorkflowVersion = 1,
            Scope = "scope",
            DeploymentId = request.ActivationId,
            GraphDigest = request.GraphDigest,
            CurrentNode = "first",
            ExpectedRunRevision = 1,
            CurrentState = state,
            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
        };
        var completed = new StepCompletedFrameV1
        {
            Outcome = StepAttemptOutcomeKindV1.Succeeded,
            ResultSchemaId = "bifrost.json",
            Result = new { ok = true },
            SpeculativeContinuation = new SpeculativeContinuationV1
            {
                ExpectedRunRevision = 1,
                NextState = state,
                NextNode = "second",
                LoopIterations = context.LoopIterations,
                NextDispatch = new StagedDispatchIntentV1
                {
                    JobName = "session",
                    JobVersion = 1,
                    Request = new { step = 2 },
                    RequestSchemaId = "bifrost.json",
                    OperationKey = "second",
                    DeadlineUtc = request.ExecutionDeadline.UtcDateTime.ToString("O"),
                },
            },
        };
        string first = JsonSerializer.Serialize<StepStreamFrameV1>(completed, WireOptions);
        var probe = new SessionProbe(first + "\n" + SessionCompletion);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=localhost;Database=unused");
        using var client = new HttpClient(new ScriptedTransport(probe));
        using var executor = SessionExecutor(client, source);
        var attempt = new HttpStepExecutor.AttemptArtifacts();
        var result = await OpenSessionAsync(executor, request, context: context, hold: true, attempt: attempt);

        await Assert.That(result.Outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
        await Assert.That(attempt.Continuation?.NextNode).IsEqualTo("second");
        await Assert.That(result.Session).IsNull();
        await Assert.That(probe.Disposals).IsEqualTo(1);
    }

    [Test]
    public async Task UnterminatedResponsesStopAtTheFirstExcessByteInBindingsAndBothStepTransports()
    {
        using var transport = new OversizedTransport();
        using var client = new HttpClient(transport, disposeHandler: false);
        await using var bindings = new HttpRemoteContinuationBindings(client, new ServerHandlerEndpointRegistry(SessionTarget));
        var item = new BindingEvaluateItemV1
        {
            ItemId = "input",
            EvaluateKind = BindingEvaluateKindV1.StandaloneSubmission,
            BindingId = "operation",
            Arguments = [JsonSerializer.SerializeToElement(7)],
            EvaluatedAtUtc = "2026-12-13T05:00:00Z",
        };
        await Assert.That(async () => await bindings.EvaluateItemAsync("tenant", "deployment", ServerWorkflowRuntime.EmptyGraphDigest, item))
            .Throws<InvalidDataException>();
        await Assert.That(transport.BytesRead).IsEqualTo(BoundedStreamReader.DefaultMaxBytes + 1);
        await Assert.That(transport.Closed).IsTrue();

        await using var database = await PrivateDatabase.CreateAsync(ConnectionOrSkip());
        await using var host = await StartServerHostAsync(database.ConnectionString, SessionTarget);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        await VerifyStepLimitAsync(source, duplex: false);
        await VerifyStepLimitAsync(source, duplex: true);
    }

    private static async Task VerifyStepLimitAsync(NpgsqlDataSource source, bool duplex)
    {
        using var transport = new OversizedTransport();
        using var client = new HttpClient(transport, disposeHandler: false);
        using var executor = SessionExecutor(client, source);
        var request = SessionRequest();
        var result = duplex
            ? (await OpenSessionAsync(executor, request)).Outcome
            : await executor.ExecuteAsync(request);
        await Assert.That(result.Outcome.Reason).IsEqualTo(nameof(InvalidDataException));
        await Assert.That(transport.BytesRead).IsEqualTo(BoundedStreamReader.DefaultMaxBytes + 1);
        await Assert.That(transport.Closed).IsTrue();
    }

    private static ValueTask<(StepExecutionOutcome Outcome, HttpStepExecutor.StepSession? Session)> OpenSessionAsync(
        HttpStepExecutor executor,
        StepExecutionRequest request,
        CancellationToken token = default,
        HttpStepExecutor.StepSession? held = null,
        bool hold = false,
        StepContinuationContextV1? context = null,
        HttpStepExecutor.AttemptArtifacts? attempt = null) =>
        executor.ExecuteOrOpenSessionAsync(request, 1, request.ActivationId, context, null,
            checkSuccessInBatch: true, attempt, token, reusableSession: true, heldSession: held, holdForRun: hold);

    private static HttpStepExecutor SessionExecutor(HttpClient client, NpgsqlDataSource source, IServerHandlerEndpointResolver? resolver = null)
    {
        var codec = new ServerLeaseTokenCodec(new byte[32]);
        return new HttpStepExecutor(client, resolver ?? new ServerHandlerEndpointRegistry(SessionTarget),
            new ServerStepStore(source, codec), codec);
    }

    private static StepExecutionRequest SessionRequest() => new()
    {
        Address = new DispatchAddress("tenant", "scope", 1, Guid.CreateVersion7()),
        WorkId = Guid.CreateVersion7(),
        LeaseId = Guid.CreateVersion7(),
        AttemptId = Guid.CreateVersion7(),
        EffectId = Guid.CreateVersion7(),
        ActivationId = "deployment",
        GraphDigest = ServerWorkflowRuntime.EmptyGraphDigest,
        Executable = new ActivatedJobExecutable(
            new VersionedKey("session", 1), "session",
            ServerWorkflowRuntime.EmptyGraphDigest, ServerWorkflowRuntime.EmptyGraphDigest,
            ServerWorkflowRuntime.EmptyGraphDigest, ServerWorkflowRuntime.EmptyGraphDigest),
        OperationKey = "first",
        InputSchema = "bifrost.json",
        InputUtf8 = "{}"u8.ToArray(),
        ResultSchema = "bifrost.json",
        ExecutionDeadline = DateTimeOffset.UtcNow.AddMinutes(5),
    };

    /// <summary>A non-seekable response has no Content-Length. Only the consumer limits its reads.</summary>
    private sealed class OversizedTransport : HttpMessageHandler
    {
        internal int BytesRead { get; private set; }

        internal bool Closed { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = new StreamContent(new Body(this)) });

        private sealed class Body(OversizedTransport owner) : MemoryStream
        {
            public override bool CanSeek => false;

            public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
            {
                cancellationToken.ThrowIfCancellationRequested();
                int count = Math.Min(8192, buffer.Length);
                owner.BytesRead += count;
                if (owner.BytesRead > BoundedStreamReader.DefaultMaxBytes + 1)
                {
                    throw new InvalidOperationException("The consumer kept reading an oversized response.");
                }

                buffer.Span[..count].Fill((byte)'x');
                return ValueTask.FromResult(count);
            }

            protected override void Dispose(bool disposing)
            {
                owner.Closed = true;
                base.Dispose(disposing);
            }
        }
    }

    private sealed class VanishingEndpoint : IServerHandlerEndpointResolver
    {
        private int calls;

        public Uri ResolveEndpoint(string tenant, string? deploymentId, string? jobKey) =>
            ++this.calls == 1 ? SessionTarget : throw new InvalidOperationException("Deployment removed.");
    }

    private sealed class SessionProbe(
        string text, int pauseAt = -1, int fragment = int.MaxValue, bool fault = false, HttpStatusCode status = HttpStatusCode.OK)
    {
        internal readonly byte[] Bytes = Encoding.UTF8.GetBytes(text);
        internal readonly int PauseAt = pauseAt;
        internal readonly int Fragment = fragment;
        internal readonly bool Fault = fault;
        internal readonly HttpStatusCode Status = status;
        internal readonly TaskCompletionSource Paused = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal int Disposals;
    }

    /// <summary>Respond without consuming the upload to exercise HTTP/2 rejection under backpressure.</summary>
    private sealed class ScriptedTransport(SessionProbe probe) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult<HttpResponseMessage>(new ScriptedReply(probe)
            {
                Content = new StreamContent(new ScriptedBody(probe)),
            });
    }

    private sealed class ScriptedReply(SessionProbe probe) : HttpResponseMessage(probe.Status)
    {
        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                Interlocked.Increment(ref probe.Disposals);
            }

            base.Dispose(disposing);
        }
    }

    /// <summary>Model a fragmented transport whose pending read only wakes when its stream is closed.</summary>
    private sealed class ScriptedBody(SessionProbe probe) : MemoryStream(probe.Bytes)
    {
        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (this.Position == probe.PauseAt)
            {
                await this.WaitForReleaseAsync();
            }

            int limit = Math.Min(buffer.Length, probe.Fragment);
            if (this.Position < probe.PauseAt)
            {
                limit = Math.Min(limit, probe.PauseAt - (int)this.Position);
            }

            return await base.ReadAsync(buffer[..limit], cancellationToken);
        }

        protected override void Dispose(bool disposing)
        {
            base.Dispose(disposing);
            probe.Release.TrySetResult();
        }

        private async Task WaitForReleaseAsync()
        {
            probe.Paused.TrySetResult();
            if (probe.Fault)
            {
                throw new IOException("Peer reset during drain.");
            }

            await probe.Release.Task.WaitAsync(TimeSpan.FromSeconds(15));
        }
    }
}
