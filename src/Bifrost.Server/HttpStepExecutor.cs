// =============================================================================
// <copyright file="HttpStepExecutor.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Buffers.Text;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.IO.Pipelines;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Bifrost.Server;

/// <summary>
/// Push HTTP/2 <see cref="IStepExecutor"/> executing leased workflow steps and standalone jobs over the
/// <c>bifrost.handler.v1</c> NDJSON response-streaming protocol (<c>POST /bifrost/v1/steps:execute</c>).
/// </summary>
public sealed class HttpStepExecutor : IStepExecutor, IDisposable
{
    internal static readonly IReadOnlyDictionary<string, int> SharedEmptyLoops =
        new Dictionary<string, int>(0, StringComparer.Ordinal).AsReadOnly();

    private static readonly MediaTypeHeaderValue JsonContentTypeHeader = new("application/json");

    private static readonly Action<ILogger, string, string, string, Exception?> DiscardedContinuationLog = LoggerMessage.Define<string, string, string>(
        LogLevel.Warning,
        new EventId(5402, "WorkerContinuationDiscarded"),
        "Deployment '{DeploymentId}' of tenant '{Tenant}' returned a continuation for job '{JobName}' that the server did not ask for. The server discarded it and kept the result.");

    [ThreadStatic]
    private static Utf8JsonWriter? reusableJsonWriter;

    [ThreadStatic]
    private static PooledUtf8BufferWriter? reusableStringBufferWriter;

    private static JsonSerializerOptions WireOptions => ServerWireJson.Options;

    private static ReadOnlySpan<byte> Utf8Bom => [0xEF, 0xBB, 0xBF];

    private const int MaxPooledSessionsPerEndpoint = 128;

    private readonly HttpClient[] httpClients;
    private readonly bool ownsHttpClient;
    private readonly bool allowDuplexSessions;
    private readonly IServerHandlerEndpointResolver endpointResolver;
    private readonly ServerStepStore stepStore;
    private readonly ServerLeaseTokenCodec tokenCodec;
    private readonly ConcurrentDictionary<Uri, Uri> executeUris = new();
    private readonly ConcurrentDictionary<Uri, Uri> sessionUris = new();
    private readonly ConcurrentDictionary<Uri, EndpointSessionPool> sessionPools = new();
    private readonly ConcurrentDictionary<(string Name, int Version), string> jobKeys = new();
    private readonly Lock heartbeatGate = new();
    private readonly Dictionary<Guid, Dictionary<ActiveStreamHandle, DateTimeOffset>> latestHeartbeats = new();
    private readonly ConcurrentDictionary<ActiveStreamHandle, byte> activeStreams = new(concurrencyLevel: 64, capacity: 256);
    private readonly ConcurrentQueue<ActiveStreamHandle> streamHandlePool = new();
    private readonly ConcurrentQueue<Pipe> requestPipePool = new();
    private int streamHandlePoolCount;
    private int requestPipePoolCount;
    private int clientStripeCursor;
    private int executorDisposed;
    private long abortedSessionCount;
    private long openedSessionCount;
    private long continuedSessionStepCount;
    private long reusedSessionExecutionCount;
    private long discardedContinuationCount;
    private TimeProvider sessionClock = TimeProvider.System;
    private TimeSpan stepSessionMaxAge = BifrostServerOptions.DefaultStepSessionMaxAge;
    private long stepSessionMaxAgeClockTicks = ComputeExactClockTicks(TimeProvider.System, BifrostServerOptions.DefaultStepSessionMaxAge);

    /// <summary>Initializes a new instance of the <see cref="HttpStepExecutor"/> class.</summary>
    /// <param name="httpClient">The HTTP/2 client used to invoke Handler SDK endpoints.</param>
    /// <param name="endpointResolver">Resolver mapping deployments or job keys to worker URIs.</param>
    /// <param name="stepStore">The fenced PostgreSQL memo and external-effect store.</param>
    /// <param name="tokenCodec">The scoped lease token signer.</param>
    public HttpStepExecutor(
        HttpClient httpClient,
        IServerHandlerEndpointResolver endpointResolver,
        ServerStepStore stepStore,
        ServerLeaseTokenCodec tokenCodec)
        : this(httpClient, ownsHttpClient: false, endpointResolver, stepStore, tokenCodec)
    {
    }

    internal HttpStepExecutor(
        HttpClient httpClient,
        bool ownsHttpClient,
        IServerHandlerEndpointResolver endpointResolver,
        ServerStepStore stepStore,
        ServerLeaseTokenCodec tokenCodec,
        bool allowDuplexSessions = true)
        : this([httpClient ?? throw new ArgumentNullException(nameof(httpClient))], ownsHttpClient, endpointResolver, stepStore, tokenCodec, allowDuplexSessions)
    {
    }

    internal HttpStepExecutor(
        HttpClient[] httpClients,
        bool ownsHttpClient,
        IServerHandlerEndpointResolver endpointResolver,
        ServerStepStore stepStore,
        ServerLeaseTokenCodec tokenCodec,
        bool allowDuplexSessions = true)
    {
        ArgumentNullException.ThrowIfNull(httpClients);
        ArgumentOutOfRangeException.ThrowIfZero(httpClients.Length);
        for (int i = 0; i < httpClients.Length; i++)
        {
            ArgumentNullException.ThrowIfNull(httpClients[i]);
        }

        ArgumentNullException.ThrowIfNull(endpointResolver);
        ArgumentNullException.ThrowIfNull(stepStore);
        ArgumentNullException.ThrowIfNull(tokenCodec);
        this.httpClients = httpClients;
        this.ownsHttpClient = ownsHttpClient;
        this.allowDuplexSessions = allowDuplexSessions;
        this.endpointResolver = endpointResolver;
        this.stepStore = stepStore;
        this.tokenCodec = tokenCodec;
    }

    internal long AbortedSessionCount => Interlocked.Read(ref this.abortedSessionCount);

    internal long OpenedSessionCount => Interlocked.Read(ref this.openedSessionCount);

    internal long ContinuedSessionStepCount => Interlocked.Read(ref this.continuedSessionStepCount);

    internal long ReusedSessionExecutionCount => Interlocked.Read(ref this.reusedSessionExecutionCount);

    /// <summary>Gets the number of worker continuations that the server did not ask for and discarded.</summary>
    internal long DiscardedContinuationCount => Interlocked.Read(ref this.discardedContinuationCount);

    internal FetchHandlerBinding? FetchHandler { get; init; }

    internal TimeSpan FetchTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or sets the logger that names each deployment whose worker returns a continuation that it was not asked for.</summary>
    internal ILogger Logger { get; set; } = NullLogger.Instance;

    /// <summary>
    /// Gets or sets the host clock for session age (monotonic) and private Fetch deadlines (absolute and elapsed).
    /// </summary>
    internal TimeProvider SessionClock
    {
        get => this.sessionClock;
        set
        {
            this.sessionClock = value;
            this.stepSessionMaxAgeClockTicks = ComputeExactClockTicks(value, this.stepSessionMaxAge);
        }
    }

    /// <summary>
    /// Gets or sets the maximum age of a step session. A session whose age is equal to or greater than this value is not
    /// used for another step: the server closes it at its next command boundary and opens a new one. Registration sets
    /// <see cref="BifrostServerOptions.StepSessionMaxAge"/>.
    /// </summary>
    internal TimeSpan StepSessionMaxAge
    {
        get => this.stepSessionMaxAge;
        set
        {
            this.stepSessionMaxAge = value;
            this.stepSessionMaxAgeClockTicks = ComputeExactClockTicks(this.sessionClock, value);
        }
    }

    private static long ComputeExactClockTicks(TimeProvider clock, TimeSpan duration)
    {
        if (duration <= TimeSpan.Zero)
        {
            return 0;
        }

        long freq = clock.TimestampFrequency;
        if (freq > 0 && freq % TimeSpan.TicksPerSecond == 0)
        {
            long scale = freq / TimeSpan.TicksPerSecond;
            if (duration.Ticks <= long.MaxValue / scale)
            {
                return duration.Ticks * scale;
            }
        }

        return -1;
    }

    internal bool IsSessionPastMaxAge(long openedAt)
    {
        long threshold = Volatile.Read(ref this.stepSessionMaxAgeClockTicks);
        if (threshold >= 0)
        {
            return this.sessionClock.GetTimestamp() - openedAt >= threshold;
        }

        return this.sessionClock.GetElapsedTime(openedAt) >= this.stepSessionMaxAge;
    }

    internal bool CanUseReusableStepSession(
        string tenant,
        string? deploymentId) =>
        this.InProcessHandler is null &&
        this.allowDuplexSessions &&
        Volatile.Read(ref this.executorDisposed) == 0 &&
        this.endpointResolver is ServerHandlerEndpointRegistry registry &&
        registry.SupportsReusableStepSession(tenant, deploymentId);

    internal bool CanUseFusedStepSession(
        string tenant,
        string? deploymentId,
        StepContinuationContextV1? continuationContext) =>
        this.InProcessHandler is null &&
        this.allowDuplexSessions &&
        Volatile.Read(ref this.executorDisposed) == 0 &&
        continuationContext is not null &&
        this.endpointResolver is ServerHandlerEndpointRegistry registry &&
        registry.SupportsFusedStepSession(tenant, deploymentId);

    /// <summary>
    /// Keeps a worker continuation only when the server sent the worker a continuation context for it (DR-12, task 5.2).
    /// A worker that is given no context, as for each step of a published program, holds no state, so a continuation
    /// from it is never used. The server discards it, keeps the result, counts the event, logs the deployment (event
    /// 5402) and adds an event to the activity of the step, so a wrongly built worker is visible.
    /// </summary>
    /// <param name="continuation">The continuation that the worker returned, or null.</param>
    /// <param name="requested">True when the server sent a continuation context with the step.</param>
    /// <param name="request">The step.</param>
    /// <param name="deploymentId">The deployment that ran the step.</param>
    /// <returns>The continuation when the server asked for it, otherwise null.</returns>
    private SpeculativeContinuationV1? KeepRequestedContinuation(
        SpeculativeContinuationV1? continuation,
        bool requested,
        StepExecutionRequest request,
        string? deploymentId)
    {
        if (continuation is null || requested)
        {
            return continuation;
        }

        string deployment = deploymentId ?? request.ActivationId;
        Interlocked.Increment(ref this.discardedContinuationCount);
        Activity.Current?.AddEvent(new ActivityEvent(
            "bifrost.worker_continuation.discarded",
            tags: new ActivityTagsCollection { ["bifrost.deployment"] = deployment, ["bifrost.job"] = request.Executable.Job.Name }));
        DiscardedContinuationLog(this.Logger, deployment, request.Address.Tenant, request.Executable.Job.Name, null);
        return null;
    }

    private HttpClient SelectHttpClient() =>
        this.httpClients.Length == 1
            ? this.httpClients[0]
            : this.httpClients[(uint)Interlocked.Increment(ref this.clientStripeCursor) % (uint)this.httpClients.Length];

    internal ServerStepStore StepStore => this.stepStore;

    /// <summary>
    /// Gets or sets a measurement seam (#533 T-00): when set, a step runs through this delegate in process, with no
    /// HTTP call, lease token or NDJSON frame. It returns the step result and the speculative continuation.
    /// </summary>
    internal Func<StepExecutionRequest, StepContinuationContextV1?, JsonElement?, (JsonElement Result, SpeculativeContinuationV1? Continuation)>? InProcessHandler { get; set; }

    /// <summary>
    /// A recovered lease may reuse the work ID while the previous HTTP response is still in flight.
    /// Keep the runtime's continuation and retry decision with the attempt that received them.
    /// </summary>
    internal sealed class AttemptArtifacts
    {
        private static readonly ConcurrentStack<AttemptArtifacts> Pool = new();
        private static int pooledCount;

        internal SpeculativeContinuationV1? Continuation { get; set; }

        internal WorkflowInferenceEvidenceV1? Evidence { get; set; }

        internal bool Retryable { get; set; }

        /// <summary>
        /// Gets or sets a value indicating whether the attempt ended with no result from its handler, so the handler can
        /// still run and ask for an effect permit.
        /// </summary>
        internal bool ResultLost { get; set; }

        internal static AttemptArtifacts Rent()
        {
            if (Pool.TryPop(out var item))
            {
                Interlocked.Decrement(ref pooledCount);
                return item;
            }

            return new AttemptArtifacts();
        }

        internal static void Return(AttemptArtifacts item)
        {
            item.Reset();
            if (Interlocked.Increment(ref pooledCount) <= 256)
            {
                Pool.Push(item);
            }
            else
            {
                Interlocked.Decrement(ref pooledCount);
            }
        }

        internal void Reset()
        {
            this.Continuation = null;
            this.Evidence = null;
            this.Retryable = false;
            this.ResultLost = false;
        }
    }

    /// <summary>Reads the most recent heartbeat timestamp observed on an active stream for <paramref name="workId"/>.</summary>
    /// <param name="workId">The active allocator work identifier.</param>
    /// <param name="observedAtUtc">The latest worker heartbeat timestamp.</param>
    /// <returns><see langword="true"/> if at least one heartbeat frame has arrived on the stream.</returns>
    public bool TryGetLatestHeartbeat(Guid workId, out DateTimeOffset observedAtUtc)
    {
        lock (this.heartbeatGate)
        {
            if (this.latestHeartbeats.TryGetValue(workId, out var streams))
            {
                observedAtUtc = streams.Values.Max();
                return true;
            }
        }

        observedAtUtc = default;
        return false;
    }

    /// <summary>
    /// Resets (<c>RST_STREAM CANCEL</c>) all in-flight HTTP/2 <c>steps:execute</c> streams for <c>(tenant, scope)</c>
    /// whose generation is less than or equal to <paramref name="maxSupersededGeneration"/>.
    /// </summary>
    /// <param name="tenant">The owning tenant.</param>
    /// <param name="scope">The workflow or job scope.</param>
    /// <param name="maxSupersededGeneration">The highest generation superseded by an operator mutation.</param>
    /// <returns>The number of active HTTP/2 streams cancelled.</returns>
    public int CancelActiveStreams(string tenant, string scope, long maxSupersededGeneration)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);

        int cancelled = 0;
        foreach (var pair in this.activeStreams)
        {
            var handle = pair.Key;
            if (handle.TryCancel(tenant, scope, maxSupersededGeneration))
            {
                cancelled++;
            }
        }

        return cancelled;
    }

    /// <inheritdoc/>
    public ValueTask<StepExecutionOutcome> ExecuteAsync(
        StepExecutionRequest request,
        CancellationToken cancellationToken = default) =>
        this.ExecuteCoreAsync(
            request,
            attemptNumber: 1,
            deploymentId: null,
            continuationContext: null,
            hydratePriorMemos: false,
            cancellationToken);

    /// <summary>
    /// Executes <paramref name="request"/> with explicit attempt ordinal, deployment pinning, and optional
    /// <c>B1</c> <see cref="StepContinuationContextV1"/>.
    /// </summary>
    /// <param name="request">The leased step execution request.</param>
    /// <param name="attemptNumber">The 1-based attempt ordinal; attempts greater than 1 hydrate <c>MemoSnapshot</c> inline.</param>
    /// <param name="deploymentId">Optional pinned deployment identifier.</param>
    /// <param name="continuationContext">Optional workflow cursor context for <c>B1</c> speculative continuation evaluation.</param>
    /// <param name="hydratePriorMemos">When <see langword="true"/>, loads committed sub-step memos even on the first attempt of a resumed or restarted generation.</param>
    /// <param name="cancellationToken">Lease-bounded cancellation token; cancellation aborts the HTTP/2 stream.</param>
    /// <returns>The terminal, yielded, or quarantined step execution outcome.</returns>
    public ValueTask<StepExecutionOutcome> ExecuteCoreAsync(
        StepExecutionRequest request,
        int attemptNumber,
        string? deploymentId,
        StepContinuationContextV1? continuationContext,
        bool hydratePriorMemos = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return this.ExecuteCoreInternalAsync(
            request,
            attemptNumber,
            deploymentId,
            continuationContext,
            preParsedInput: null,
            checkSuccessInBatch: false,
            attempt: null,
            cancellationToken,
            hydratePriorMemos);
    }

    /// <summary>
    /// Only the workflow runtime may defer a successful completion's permit check. It checks inside
    /// the fenced kernel lane transition, inside the batched dispatcher completion, or before applying
    /// a fallback. Every other outcome is checked here.
    /// </summary>
    /// <remarks>
    /// One Fetch invocation includes response headers, every frame and the EOF after the terminal frame.
    /// A heartbeat or lease renewal does not extend either deadline. Release callback authority before
    /// consulting the effect ledger so an interrupted write cannot become an ordinary retry.
    /// </remarks>
    internal async ValueTask<StepExecutionOutcome> ExecuteCoreInternalAsync(
        StepExecutionRequest request,
        int attemptNumber,
        string? deploymentId,
        StepContinuationContextV1? continuationContext,
        JsonElement? preParsedInput,
        bool checkSuccessInBatch,
        AttemptArtifacts? attempt,
        CancellationToken cancellationToken = default,
        bool hydratePriorMemos = false,
        string? preFormattedEffectScope = null, string? operationPolicy = null)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentOutOfRangeException.ThrowIfLessThan(attemptNumber, 1);

        if (operationPolicy is null && this.InProcessHandler is { } inProcess)
        {
            var (inProcessResult, inProcessContinuation) = inProcess(request, continuationContext, preParsedInput);
            var kept = this.KeepRequestedContinuation(inProcessContinuation, continuationContext is not null, request, deploymentId);
            if (attempt is not null)
            {
                attempt.Continuation = kept;
            }

            return new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(AllocationOutcomeKind.Succeeded),
                Result = new DurableTypedResult(request.ResultSchema, inProcessResult),
            };
        }

        string jobKey = this.jobKeys.GetOrAdd(
            (request.Executable.Job.Name, request.Executable.Job.Version),
            static k => string.Create(CultureInfo.InvariantCulture, $"{k.Name}@{k.Version}"));
        Uri baseUri = this.endpointResolver is IAsyncServerHandlerEndpointResolver asyncResolver
            ? await asyncResolver.ResolveEndpointAsync(request.Address.Tenant, deploymentId, jobKey, cancellationToken)
            : this.endpointResolver.ResolveEndpoint(request.Address.Tenant, deploymentId, jobKey);
        var fetch = this.FetchHandler is { } binding && binding.Matches(baseUri) ? binding : null;
        fetch?.CheckAttempt(request, jobKey, operationPolicy);
        Uri executeUri = operationPolicy is null
            ? this.executeUris.GetOrAdd(baseUri, static b => new Uri(b, "/bifrost/v1/steps:execute"))
            : new Uri(baseUri, "/bifrost/v1/steps:executeMetered");

        if (fetch is null) return await InvokeAsync(cancellationToken);

        cancellationToken.ThrowIfCancellationRequested();
        long startedAt = this.SessionClock.GetTimestamp();
        var remaining = request.ExecutionBudget ?? (request.ExecutionDeadline - this.SessionClock.GetUtcNow());
        if (remaining > TimeSpan.Zero)
        {
            var limit = remaining < this.FetchTimeout ? remaining : this.FetchTimeout;
            using var deadline = new CancellationTokenSource(limit, this.SessionClock);
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token, cancellationToken);
            try
            {
                var outcome = await InvokeAsync(linked.Token);
                cancellationToken.ThrowIfCancellationRequested();
                if (!deadline.IsCancellationRequested && this.SessionClock.GetElapsedTime(startedAt) < limit)
                    return outcome;
            }
            catch (OperationCanceledException) when (deadline.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                return await this.QuarantineOrFailAsync(request, "FetchDeadlineExceeded", cancellationToken, attempt);
            }
        }

        return await this.QuarantineOrFailAsync(request, "FetchDeadlineExceeded", cancellationToken, attempt);

        ValueTask<StepExecutionOutcome> InvokeAsync(CancellationToken token) =>
            this.ExecuteAtEndpointAsync(request, attemptNumber, deploymentId, continuationContext, preParsedInput,
                checkSuccessInBatch, attempt, token, hydratePriorMemos, preFormattedEffectScope, operationPolicy,
                executeUri, fetch, jobKey);
    }

    // Reissuing the same execution request must never reopen its old callback token.
    private async ValueTask<StepExecutionOutcome> ExecuteAtEndpointAsync(
        StepExecutionRequest request,
        int attemptNumber,
        string? deploymentId,
        StepContinuationContextV1? continuationContext,
        JsonElement? preParsedInput,
        bool checkSuccessInBatch,
        AttemptArtifacts? attempt,
        CancellationToken cancellationToken,
        bool hydratePriorMemos,
        string? preFormattedEffectScope,
        string? operationPolicy,
        Uri executeUri,
        FetchHandlerBinding? fetch,
        string jobKey)
    {
        string effectScope = preFormattedEffectScope ?? request.EffectId.ToString("N");
        IReadOnlyList<HandlerMemoEntryV1>? memoSnapshot = null;
        if (fetch is not { Callbacks: false } && (attemptNumber > 1 || hydratePriorMemos))
        {
            var loaded = await this.stepStore.LoadMemoSnapshotAsync(request.Address.Tenant, effectScope, cancellationToken);
            if (loaded.Count > 0)
            {
                memoSnapshot = loaded;
            }
        }

        string leaseToken = this.tokenCodec.Mint(
            request.Address.Tenant,
            request.Address.Scope,
            effectScope,
            request.Address.InvocationId,
            request.WorkId,
            request.LeaseId,
            request.Address.Generation,
            request.ExecutionDeadline, operationPolicy is null ? null : request.AttemptId,
            fetch is null ? null : string.Concat(fetch.Digest, ".", Guid.NewGuid().ToString("N")));

        using var activity = BifrostServerTelemetry.StartOutboundActivity("bifrost.server.step.execute");
        activity?.SetTag("bifrost.invocation.id", request.Address.InvocationId);
        activity?.SetTag("bifrost.work.id", request.WorkId);
        activity?.SetTag("bifrost.job", jobKey);
        activity?.SetTag("bifrost.attempt", attemptNumber);

        using var httpRequest = Http2RelayClient.CreateRequest(HttpMethod.Post, executeUri);
        _ = httpRequest.Headers.TryAddWithoutValidation("Accept", "application/x-ndjson");
        BifrostServerTelemetry.InjectTraceContext(httpRequest, activity, out string? traceparent, out string? tracestate);

        using var pooledBody = PooledUtf8BufferWriter.Rent(4096, returnToPoolOnDispose: false);
        if (operationPolicy is not null || !TryWriteFastStepExecuteRequest(
            pooledBody,
            request,
            effectScope,
            leaseToken,
            attemptNumber,
            traceparent,
            tracestate,
            preParsedInput,
            memoSnapshot,
            continuationContext))
        {
            JsonElement inputJson;
            if (preParsedInput is { } existingInput)
            {
                inputJson = existingInput;
            }
            else
            {
                using var doc = JsonDocument.Parse(request.InputUtf8);
                inputJson = doc.RootElement.Clone();
            }

            var payload = new StepExecuteRequestV1
            {
                ProtocolVersion = "1.0",
                OperationPolicy = operationPolicy,
                OperationActivationId = operationPolicy is null ? null : request.ActivationId,
                Tenant = request.Address.Tenant,
                InvocationId = request.Address.InvocationId.ToString("N"),
                WorkId = request.WorkId.ToString("D"),
                EffectScope = effectScope,
                LeaseToken = leaseToken,
                Generation = (int)Math.Clamp(request.Address.Generation, 1, int.MaxValue),
                Attempt = attemptNumber,
                JobName = request.Executable.Job.Name,
                JobVersion = request.Executable.Job.Version,
                OperationKey = request.OperationKey,
                DeadlineUtc = request.ExecutionDeadline.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
                Traceparent = traceparent,
                Tracestate = tracestate,
                Input = inputJson,
                MemoSnapshot = memoSnapshot,
                ContinuationContext = continuationContext,
            };
            SerializeToBuffer(pooledBody, payload, ServerWireJson.StepExecuteRequestV1);
        }

        fetch?.Bind(httpRequest, request.LeaseId);
        await using var callbackScope = fetch is { Callbacks: true } ? this.stepStore.TrackFetch(leaseToken, fetch) : null;
        if (fetch is not null && pooledBody.WrittenMemory.Length > FetchHandlerBinding.MaxBytes)
            throw new InvalidOperationException("Fetch handler request exceeds the byte limit.");
        httpRequest.Content = new ReadOnlyMemoryContent(pooledBody.WrittenMemory);
        httpRequest.Content.Headers.ContentType = JsonContentTypeHeader;

        var streamHandle = this.RentStreamHandle(
            request.Address.Tenant,
            request.Address.Scope,
            request.Address.Generation);
        using var outerCancelReg = cancellationToken.CanBeCanceled
            ? cancellationToken.UnsafeRegister(static s => ((ActiveStreamHandle)s!).CancelFromCaller(), streamHandle)
            : default;
        var streamToken = streamHandle.Cts.Token;
        bool hasHeartbeat = false;
        this.activeStreams[streamHandle] = 0;

        try
        {
            using var response = await this.SelectHttpClient().SendAsync(
                httpRequest,
                HttpCompletionOption.ResponseHeadersRead,
                streamToken);
            if (!response.IsSuccessStatusCode)
            {
                int statusCode = (int)response.StatusCode;
                bool retryableStatus = statusCode is 408 or 429 or >= 500;
                return await this.QuarantineOrFailAsync(
                    request,
                    $"HandlerHttpStatus{statusCode}",
                    streamToken,
                    attempt,
                    retryableStatus,
                    callbackScope);
            }

            if (fetch is not null && (response.StatusCode != HttpStatusCode.OK ||
                response.Content.Headers.ContentType?.MediaType != "application/x-ndjson"))
                throw new InvalidDataException("Expected one signed Fetch attempt stream.");

            pooledBody.MarkConfirmedConsumed();

            await using var stream = await response.Content.ReadAsStreamAsync(streamToken);
            using var cancellationRegistration = streamToken.Register(static s => ((Stream)s!).Close(), stream);
            byte[] readBuffer = ArrayPool<byte>.Shared.Rent(4096);
            long received = 0;
            int bufStart = 0;
            int bufLen = 0;
            bool bomChecked = false;
            bool eof = false;

            try
            {
                while (true)
                {
                    if (!bomChecked && bufLen > 0)
                    {
                        if (bufLen >= 3)
                        {
                            bomChecked = true;
                            if (readBuffer.AsSpan(bufStart, 3).SequenceEqual(Utf8Bom))
                            {
                                bufStart += 3;
                                bufLen -= 3;
                                if (bufLen == 0)
                                {
                                    bufStart = 0;
                                }
                            }
                        }
                        else if (eof || !Utf8Bom[..bufLen].SequenceEqual(readBuffer.AsSpan(bufStart, bufLen)))
                        {
                            bomChecked = true;
                        }
                    }

                    StepStreamFrameV1? frame = null;
                    bool haveLine = false;
                    if (bomChecked && bufLen > 0)
                    {
                        int nlRel = readBuffer.AsSpan(bufStart, bufLen).IndexOf((byte)'\n');
                        if (nlRel >= 0)
                        {
                            ReadOnlySpan<byte> lineSpan = readBuffer.AsSpan(bufStart, nlRel);
                            bufStart += nlRel + 1;
                            bufLen -= nlRel + 1;
                            if (bufLen == 0)
                            {
                                bufStart = 0;
                            }

                            if (!lineSpan.IsEmpty && lineSpan[^1] == (byte)'\r')
                            {
                                lineSpan = lineSpan[..^1];
                            }

                            if (!IsAsciiWhitespace(lineSpan))
                            {
                                frame = DeserializeStepStreamFrame(lineSpan);
                                haveLine = true;
                            }
                            else
                            {
                                continue;
                            }
                        }
                        else if (eof)
                        {
                            if (fetch is not null)
                                throw new InvalidDataException("The last Fetch frame is incomplete.");
                            ReadOnlySpan<byte> tailSpan = readBuffer.AsSpan(bufStart, bufLen);
                            bufStart = 0;
                            bufLen = 0;
                            if (!tailSpan.IsEmpty && tailSpan[^1] == (byte)'\r')
                            {
                                tailSpan = tailSpan[..^1];
                            }

                            if (!IsAsciiWhitespace(tailSpan))
                            {
                                frame = DeserializeStepStreamFrame(tailSpan);
                                haveLine = true;
                            }
                            else
                            {
                                break;
                            }
                        }
                    }

                    if (!haveLine)
                    {
                        if (eof)
                        {
                            break;
                        }

                        if (bufStart > 0)
                        {
                            if (bufLen == 0)
                            {
                                bufStart = 0;
                            }
                            else if (readBuffer.Length - (bufStart + bufLen) < 1024)
                            {
                                readBuffer.AsSpan(bufStart, bufLen).CopyTo(readBuffer);
                                bufStart = 0;
                            }
                        }

                        if (bufLen == readBuffer.Length)
                        {
                            byte[] grown = ArrayPool<byte>.Shared.Rent(readBuffer.Length * 2);
                            readBuffer.AsSpan(0, bufLen).CopyTo(grown);
                            ArrayPool<byte>.Shared.Return(readBuffer);
                            readBuffer = grown;
                        }

                        int bytesRead = await stream.ReadAsync(
                            readBuffer.AsMemory(bufStart + bufLen, readBuffer.Length - (bufStart + bufLen)),
                            streamToken);
                        if (bytesRead == 0)
                        {
                            eof = true;
                        }
                        else
                        {
                            if (fetch is not null && (received += bytesRead) > FetchHandlerBinding.MaxBytes)
                                throw new InvalidDataException("Fetch handler response exceeds the byte limit.");
                            bufLen += bytesRead;
                        }

                        continue;
                    }

                    if (fetch is not null && frame is StepCompletedFrameV1 or StepYieldFrameV1)
                    {
                        if (bufLen != 0 || await stream.ReadAsync(readBuffer.AsMemory(0, 1), streamToken) != 0)
                            throw new InvalidDataException("More data followed the terminal Fetch frame.");
                        if (callbackScope is not null) await callbackScope.CloseAsync();
                        if (frame is StepCompletedFrameV1 { Outcome: StepAttemptOutcomeKindV1.Succeeded } result &&
                            result.ResultSchemaId != request.ResultSchema)
                            throw new InvalidDataException("The Fetch result does not match the pinned schema.");
                    }

                    switch (frame)
                    {
                        case StepHeartbeatFrameV1 heartbeat:
                            if (DateTimeOffset.TryParse(heartbeat.ObservedAtUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var hbTime))
                            {
                                lock (this.heartbeatGate)
                                {
                                    if (!this.latestHeartbeats.TryGetValue(request.WorkId, out var streams))
                                    {
                                        streams = new();
                                        this.latestHeartbeats.Add(request.WorkId, streams);
                                    }

                                    streams[streamHandle] = hbTime;
                                    hasHeartbeat = true;
                                }
                            }

                            break;

                        case StepMemoFrameV1 memo:
                            JsonElement memoElement = ToJsonElement(memo.Value);
                            var (fenceStatus, _, _) = await this.stepStore.WriteFencedMemoAsync(
                                new ServerMemoWriteRequest
                                {
                                    LeaseToken = leaseToken,
                                    Tenant = request.Address.Tenant,
                                    EffectScope = effectScope,
                                    StepKey = memo.StepKey,
                                    SchemaId = memo.SchemaId,
                                    Value = memoElement,
                                },
                                cancellationToken);
                            if (fenceStatus != LeaseFenceStatus.Applied)
                            {
                                if (fetch is not null)
                                {
                                    return await this.QuarantineOrFailAsync(request, "LeaseLostDuringMemo", cancellationToken,
                                        attempt, retryableTransportLoss: false, callbacks: callbackScope);
                                }

                                return new StepExecutionOutcome
                                {
                                    Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "LeaseLostDuringMemo"),
                                };
                            }

                            break;

                        case StepYieldFrameV1 yielded:
                            if (await this.stepStore.HasUnconfirmedExternalEffectsAsync(
                                request.Address.Tenant,
                                request.Address.InvocationId,
                                request.WorkId,
                                cancellationToken))
                            {
                                return new StepExecutionOutcome
                                {
                                    Outcome = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "UnconfirmedExternalEffectPermit"),
                                };
                            }

                            var recheckAt = DateTimeOffset.Parse(yielded.RecheckAtUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
                            return new StepExecutionOutcome
                            {
                                Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: yielded.Reason ?? "HandlerYielded"),
                                YieldRecheckAt = recheckAt,
                                YieldReason = yielded.Reason,
                            };

                        case StepCompletedFrameV1 completed:
                            if ((!checkSuccessInBatch || completed.Outcome != StepAttemptOutcomeKindV1.Succeeded) &&
                                await this.stepStore.HasUnconfirmedExternalEffectsAsync(
                                    request.Address.Tenant,
                                    request.Address.InvocationId,
                                    request.WorkId,
                                    cancellationToken))
                            {
                                return new StepExecutionOutcome
                                {
                                    Outcome = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "UnconfirmedExternalEffectPermit"),
                                };
                            }

                            var keptContinuation = this.KeepRequestedContinuation(
                                completed.SpeculativeContinuation, continuationContext is not null, request, deploymentId);
                            if (attempt is not null)
                            {
                                attempt.Continuation = keptContinuation;
                                attempt.Evidence = completed.InferenceEvidence;
                                attempt.Retryable = completed.Outcome != StepAttemptOutcomeKindV1.Succeeded && completed.Retryable == true;
                            }

                            if (completed.Outcome == StepAttemptOutcomeKindV1.Succeeded)
                            {
                                JsonElement resultJson = completed.Result is JsonElement existingResult
                                    ? existingResult
                                    : ToJsonElement(completed.Result);
                                return new StepExecutionOutcome
                                {
                                    Outcome = new AllocationOutcome(AllocationOutcomeKind.Succeeded),
                                    Result = new DurableTypedResult(completed.ResultSchemaId ?? request.ResultSchema, resultJson),
                                };
                            }

                            return new StepExecutionOutcome
                            {
                                Outcome = new AllocationOutcome(
                                    AllocationOutcomeKind.Failed,
                                    Reason: completed.FailureCode ?? completed.FailureMessage ?? "RemoteHandlerFailed"),
                            };
                    }
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(readBuffer);
            }

            if (streamToken.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                return new StepExecutionOutcome
                {
                    Outcome = new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "SupersededByOperatorGeneration"),
                };
            }

            return await this.QuarantineOrFailAsync(request, "TruncatedHandlerStream", cancellationToken, attempt, callbacks: callbackScope);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (OperationCanceledException) when (streamToken.IsCancellationRequested)
        {
            return new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "SupersededByOperatorGeneration"),
            };
        }
        catch (Exception error)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                throw new OperationCanceledException(error.Message, error, cancellationToken);
            }

            if (streamToken.IsCancellationRequested)
            {
                return new StepExecutionOutcome
                {
                    Outcome = new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "SupersededByOperatorGeneration"),
                };
            }

            activity?.SetStatus(ActivityStatusCode.Error, error.Message);
            return await this.QuarantineOrFailAsync(request, error.GetType().Name, CancellationToken.None, attempt, callbacks: callbackScope);
        }
        finally
        {
            this.activeStreams.TryRemove(streamHandle, out _);
            if (hasHeartbeat)
            {
                lock (this.heartbeatGate)
                {
                    var streams = this.latestHeartbeats[request.WorkId];
                    streams.Remove(streamHandle);
                    if (streams.Count == 0)
                    {
                        this.latestHeartbeats.Remove(request.WorkId);
                    }
                }
            }

            await outerCancelReg.DisposeAsync();
            this.ReturnStreamHandle(streamHandle);
        }
    }

    /// <summary>
    /// Runs one step on a step session: on the session that the run holds, on an idle session of the endpoint, or on a
    /// new one. When <paramref name="holdForRun"/> is true and the step ends at a clean command boundary of a session
    /// that is younger than <see cref="StepSessionMaxAge"/>, the session is given back to the run, so that the next
    /// step of the run uses the same stream (DR-15). Otherwise the session goes back to the pool of its endpoint, or is
    /// closed when it is too old or not clean.
    /// </summary>
    /// <param name="request">The step.</param>
    /// <param name="attemptNumber">The attempt number.</param>
    /// <param name="deploymentId">The deployment that runs the step.</param>
    /// <param name="continuationContext">The continuation context of a legacy step, or null.</param>
    /// <param name="preParsedInput">The input of the step.</param>
    /// <param name="checkSuccessInBatch">True when the caller checks the success of the step in its batch.</param>
    /// <param name="attempt">The artifacts of the attempt.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <param name="hydratePriorMemos">True to send the stored memos with the step.</param>
    /// <param name="preFormattedEffectScope">The formatted effect scope, or null.</param>
    /// <param name="reusableSession">True when the deployment serves reusable sessions.</param>
    /// <param name="heldSession">The session that the run holds from its previous step, or null. It is used only when
    /// it belongs to the endpoint of <paramref name="deploymentId"/> and can take a command. Otherwise it goes back to
    /// its pool or is closed.</param>
    /// <param name="holdForRun">True to give a clean session back to the run after the step.</param>
    /// <returns>The outcome of the step and the session that the caller now holds, or null.</returns>
    internal async ValueTask<(StepExecutionOutcome Outcome, StepSession? Session)> ExecuteOrOpenSessionAsync(
        StepExecutionRequest request,
        int attemptNumber,
        string? deploymentId,
        StepContinuationContextV1? continuationContext,
        JsonElement? preParsedInput,
        bool checkSuccessInBatch,
        AttemptArtifacts? attempt,
        CancellationToken cancellationToken = default,
        bool hydratePriorMemos = false,
        string? preFormattedEffectScope = null,
        bool reusableSession = false,
        StepSession? heldSession = null,
        bool holdForRun = false)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (!reusableSession)
        {
            ArgumentNullException.ThrowIfNull(continuationContext);
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(attemptNumber, 1);

        string jobKey = this.jobKeys.GetOrAdd(
            (request.Executable.Job.Name, request.Executable.Job.Version),
            static k => string.Create(CultureInfo.InvariantCulture, $"{k.Name}@{k.Version}"));
        Uri baseUri = this.endpointResolver is IAsyncServerHandlerEndpointResolver asyncResolver
            ? await asyncResolver.ResolveEndpointAsync(request.Address.Tenant, deploymentId, jobKey, cancellationToken)
            : this.endpointResolver.ResolveEndpoint(request.Address.Tenant, deploymentId, jobKey);

        string effectScope = preFormattedEffectScope ?? request.EffectId.ToString("N");
        IReadOnlyList<HandlerMemoEntryV1>? memoSnapshot = null;
        if (attemptNumber > 1 || hydratePriorMemos)
        {
            var loaded = await this.stepStore.LoadMemoSnapshotAsync(request.Address.Tenant, effectScope, cancellationToken);
            if (loaded.Count > 0)
            {
                memoSnapshot = loaded;
            }
        }

        string leaseToken = this.tokenCodec.Mint(
            request.Address.Tenant,
            request.Address.Scope,
            effectScope,
            request.Address.InvocationId,
            request.WorkId,
            request.LeaseId,
            request.Address.Generation,
            request.ExecutionDeadline);

        using var activity = BifrostServerTelemetry.StartOutboundActivity("bifrost.server.step.session");
        activity?.SetTag("bifrost.invocation.id", request.Address.InvocationId);
        activity?.SetTag("bifrost.work.id", request.WorkId);
        activity?.SetTag("bifrost.job", jobKey);
        activity?.SetTag("bifrost.attempt", attemptNumber);

        EndpointSessionPool? pool = reusableSession
            ? this.sessionPools.GetOrAdd(baseUri, static _ => new EndpointSessionPool())
            : null;
        StepSession? pooledSession = null;
        if (heldSession is not null)
        {
            if (pool is not null && heldSession.BelongsTo(pool) && heldSession.IsHealthyForCheckout)
            {
                pooledSession = heldSession;
            }
            else
            {
                await heldSession.ReleaseToPoolOrDisposeAsync();
            }
        }

        if (pooledSession is not null || (pool is not null && pool.TryRent(out pooledSession)))
        {
            BifrostServerTelemetry.ExtractOutboundTraceContext(activity, out string? pooledTraceparent, out string? pooledTracestate);
            (bool StaleIdleStream, StepExecutionOutcome Outcome, bool KeepOpen) reused;
            try
            {
                reused = await pooledSession!.ExecuteReusedInvocationAsync(
                    request,
                    attemptNumber,
                    deploymentId,
                    effectScope,
                    leaseToken,
                    pooledTraceparent,
                    pooledTracestate,
                    continuationContext,
                    preParsedInput,
                    memoSnapshot,
                    checkSuccessInBatch,
                    attempt,
                    cancellationToken);
            }
            catch
            {
                await pooledSession!.DisposeAsync();
                throw;
            }

            if (!reused.StaleIdleStream)
            {
                Interlocked.Increment(ref this.reusedSessionExecutionCount);
                if (reused.KeepOpen || (holdForRun && pooledSession.IsHealthyForCheckout))
                {
                    return (reused.Outcome, pooledSession);
                }

                await pooledSession.ReleaseToPoolOrDisposeAsync();
                return (reused.Outcome, null);
            }

            await pooledSession.DisposeAsync();
        }

        long sessionOpenedAt = this.SessionClock.GetTimestamp();
        Uri sessionUri = this.sessionUris.GetOrAdd(baseUri, static b => new Uri(b, "/bifrost/v1/steps:session"));
        var requestPipe = this.RentRequestPipe();
        var duplexContent = new DuplexPipeHttpContent(requestPipe.Reader);
        duplexContent.Headers.ContentType = JsonContentTypeHeader;

        var httpRequest = Http2RelayClient.CreateRequest(HttpMethod.Post, sessionUri, duplexContent);
        _ = httpRequest.Headers.TryAddWithoutValidation("Accept", "application/x-ndjson");
        BifrostServerTelemetry.InjectTraceContext(httpRequest, activity, out string? traceparent, out string? tracestate);

        WriteStepExecuteLineToWriter(
            requestPipe.Writer,
            request,
            effectScope,
            leaseToken,
            attemptNumber,
            traceparent,
            tracestate,
            preParsedInput,
            memoSnapshot,
            continuationContext);

        var streamHandle = this.RentStreamHandle(
            request.Address.Tenant,
            request.Address.Scope,
            request.Address.Generation);
        var streamToken = streamHandle.Cts.Token;
        this.activeStreams[streamHandle] = 0;

        HttpResponseMessage? response = null;
        Stream? responseStream = null;
        StepSession? session = null;
        try
        {
            using (cancellationToken.CanBeCanceled
                ? cancellationToken.UnsafeRegister(static s => ((ActiveStreamHandle)s!).CancelFromCaller(), streamHandle)
                : default)
            {
                var send = this.SelectHttpClient().SendAsync(
                    httpRequest,
                    HttpCompletionOption.ResponseHeadersRead,
                    streamToken);
                var flush = requestPipe.Writer.FlushAsync(streamToken);
                try
                {
                    response = await send;
                }
                catch
                {
                    requestPipe.Writer.CancelPendingFlush();
                    _ = await flush;
                    throw;
                }

                _ = await flush;
                if (!response.IsSuccessStatusCode)
                {
                    int statusCode = (int)response.StatusCode;
                    bool retryableStatus = statusCode is 408 or 429 or >= 500;
                    var failedOutcome = await this.QuarantineOrFailAsync(
                        request,
                        $"HandlerHttpStatus{statusCode}",
                        streamToken,
                        attempt,
                        retryableStatus);
                    await this.CleanupFailedSessionStartAsync(requestPipe, responseStream, response, httpRequest, streamHandle);
                    return (failedOutcome, null);
                }

                responseStream = await response.Content.ReadAsStreamAsync(streamToken);
            }

            Interlocked.Increment(ref this.openedSessionCount);
            session = new StepSession(
                this,
                pool,
                deploymentId,
                httpRequest,
                duplexContent,
                response,
                responseStream,
                requestPipe,
                streamHandle,
                request.WorkId,
                sessionOpenedAt);

            var (_, outcome, keepOpen) = await session.ReadCurrentStepFramesAsync(
                request,
                effectScope,
                leaseToken,
                checkSuccessInBatch,
                allowContinuation: continuationContext is not null,
                attempt,
                cancellationToken);
            if (keepOpen || (holdForRun && session.IsHealthyForCheckout))
            {
                return (outcome, session);
            }

            await session.ReleaseToPoolOrDisposeAsync();
            return (outcome, null);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            if (session is not null)
            {
                await session.DisposeAsync();
            }
            else
            {
                await this.CleanupFailedSessionStartAsync(requestPipe, responseStream, response, httpRequest, streamHandle);
            }

            throw;
        }
        catch (OperationCanceledException) when (streamToken.IsCancellationRequested)
        {
            if (session is not null)
            {
                await session.DisposeAsync();
            }
            else
            {
                await this.CleanupFailedSessionStartAsync(requestPipe, responseStream, response, httpRequest, streamHandle);
            }

            return (
                new StepExecutionOutcome
                {
                    Outcome = new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "SupersededByOperatorGeneration"),
                },
                null);
        }
        catch (Exception error)
        {
            if (session is not null)
            {
                await session.DisposeAsync();
            }
            else
            {
                await this.CleanupFailedSessionStartAsync(requestPipe, responseStream, response, httpRequest, streamHandle);
            }

            if (cancellationToken.IsCancellationRequested)
            {
                throw new OperationCanceledException(error.Message, error, cancellationToken);
            }

            if (streamToken.IsCancellationRequested)
            {
                return (
                    new StepExecutionOutcome
                    {
                        Outcome = new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "SupersededByOperatorGeneration"),
                    },
                    null);
            }

            activity?.SetStatus(ActivityStatusCode.Error, error.Message);
            var failed = await this.QuarantineOrFailAsync(request, error.GetType().Name, CancellationToken.None, attempt);
            return (failed, null);
        }
    }

    private async ValueTask CleanupFailedSessionStartAsync(
        Pipe requestPipe,
        Stream? responseStream,
        HttpResponseMessage? response,
        HttpRequestMessage httpRequest,
        ActiveStreamHandle streamHandle)
    {
        this.activeStreams.TryRemove(streamHandle, out _);
        requestPipe.Writer.CancelPendingFlush();
        await requestPipe.Writer.CompleteAsync();
        requestPipe.Reader.CancelPendingRead();
        if (responseStream is not null)
        {
            await responseStream.DisposeAsync();
        }

        response?.Dispose();
        httpRequest.Dispose();
        this.ReturnStreamHandle(streamHandle);
    }

    private static void WriteStepExecuteLineToWriter(
        IBufferWriter<byte> bufferWriter,
        StepExecutionRequest request,
        string effectScope,
        string leaseToken,
        int attemptNumber,
        string? traceparent,
        string? tracestate,
        JsonElement? preParsedInput,
        IReadOnlyList<HandlerMemoEntryV1>? memoSnapshot,
        StepContinuationContextV1? continuationContext)
    {
        if (!TryWriteFastStepExecuteRequest(
            bufferWriter,
            request,
            effectScope,
            leaseToken,
            attemptNumber,
            traceparent,
            tracestate,
            preParsedInput,
            memoSnapshot,
            continuationContext))
        {
            JsonElement inputJson;
            if (preParsedInput is { ValueKind: not JsonValueKind.Undefined } existingInput)
            {
                inputJson = existingInput;
            }
            else if (!request.InputUtf8.IsEmpty)
            {
                using var doc = JsonDocument.Parse(request.InputUtf8);
                inputJson = doc.RootElement.Clone();
            }
            else
            {
                inputJson = default;
            }

            var payload = new StepExecuteRequestV1
            {
                ProtocolVersion = "1.0",
                Tenant = request.Address.Tenant,
                InvocationId = request.Address.InvocationId.ToString("N"),
                WorkId = request.WorkId.ToString("D"),
                EffectScope = effectScope,
                LeaseToken = leaseToken,
                Generation = (int)Math.Clamp(request.Address.Generation, 1, int.MaxValue),
                Attempt = attemptNumber,
                JobName = request.Executable.Job.Name,
                JobVersion = request.Executable.Job.Version,
                OperationKey = request.OperationKey,
                DeadlineUtc = request.ExecutionDeadline.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
                Traceparent = traceparent,
                Tracestate = tracestate,
                Input = inputJson.ValueKind == JsonValueKind.Undefined ? null : inputJson,
                MemoSnapshot = memoSnapshot,
                ContinuationContext = continuationContext,
            };
            SerializeToBuffer(bufferWriter, payload, ServerWireJson.StepExecuteRequestV1);
        }

        Span<byte> nl = bufferWriter.GetSpan(1);
        nl[0] = (byte)'\n';
        bufferWriter.Advance(1);
    }

    private static void WriteSessionContinueLineToWriter(
        IBufferWriter<byte> bufferWriter,
        StepExecutionRequest request,
        string effectScope,
        string leaseToken,
        int attemptNumber,
        StepContinuationContextV1 continuationContext,
        JsonElement? preParsedInput,
        IReadOnlyList<HandlerMemoEntryV1>? memoSnapshot,
        bool omitSpeculativeEcho)
    {
        if (memoSnapshot is null &&
            TryWriteFastSessionContinue(
                bufferWriter,
                request,
                effectScope,
                leaseToken,
                attemptNumber,
                continuationContext,
                preParsedInput,
                omitSpeculativeEcho))
        {
            Span<byte> fastNl = bufferWriter.GetSpan(1);
            fastNl[0] = (byte)'\n';
            bufferWriter.Advance(1);
            return;
        }

        object? wireInput = null;
        if (!omitSpeculativeEcho)
        {
            if (preParsedInput is { } existingInput)
            {
                wireInput = existingInput;
            }
            else
            {
                using var doc = JsonDocument.Parse(request.InputUtf8);
                wireInput = doc.RootElement.Clone();
            }
        }

        var command = new StepSessionContinueV1
        {
            ProtocolVersion = "1.0",
            Kind = "continue",
            InvocationId = request.Address.InvocationId.ToString("N"),
            WorkId = request.WorkId.ToString("D"),
            EffectScope = effectScope,
            LeaseToken = leaseToken,
            Generation = (int)Math.Clamp(request.Address.Generation, 1, int.MaxValue),
            Attempt = attemptNumber,
            JobName = request.Executable.Job.Name,
            JobVersion = request.Executable.Job.Version,
            OperationKey = request.OperationKey,
            DeadlineUtc = request.ExecutionDeadline.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
            CurrentNode = continuationContext.CurrentNode,
            ExpectedRunRevision = continuationContext.ExpectedRunRevision,
            Input = wireInput,
            CurrentState = omitSpeculativeEcho ? null : continuationContext.CurrentState,
            LoopIterations = omitSpeculativeEcho ? null : continuationContext.LoopIterations,
            MemoSnapshot = memoSnapshot,
        };
        SerializeToBuffer(bufferWriter, command, ServerWireJson.StepSessionContinueV1);
        Span<byte> nl = bufferWriter.GetSpan(1);
        nl[0] = (byte)'\n';
        bufferWriter.Advance(1);
    }

    private static bool TryWriteFastSessionContinue(
        IBufferWriter<byte> bufferWriter,
        StepExecutionRequest request,
        string effectScope,
        string leaseToken,
        int attemptNumber,
        StepContinuationContextV1 continuationContext,
        JsonElement? preParsedInput,
        bool omitSpeculativeEcho)
    {
        if (string.IsNullOrWhiteSpace(effectScope) ||
            string.IsNullOrWhiteSpace(leaseToken) ||
            string.IsNullOrWhiteSpace(request.Executable.Job.Name) ||
            string.IsNullOrWhiteSpace(request.OperationKey) ||
            string.IsNullOrWhiteSpace(continuationContext.CurrentNode))
        {
            return false;
        }

        JsonElement contStatePayload = default;
        if (!omitSpeculativeEcho)
        {
            if (continuationContext.LoopIterations is null ||
                continuationContext.CurrentState is not { Encoding: "inline", Digest.Length: >= 71, Payload: JsonElement stateEl } ||
                string.IsNullOrWhiteSpace(continuationContext.CurrentState.SchemaId))
            {
                return false;
            }

            contStatePayload = stateEl;
        }

        Utf8JsonWriter? writer = reusableJsonWriter;
        reusableJsonWriter = null;
        if (writer is null)
        {
            writer = new Utf8JsonWriter(bufferWriter);
        }
        else
        {
            writer.Reset(bufferWriter);
        }

        try
        {
            Span<byte> invBytes = stackalloc byte[32];
            _ = Utf8Formatter.TryFormat(request.Address.InvocationId, invBytes, out _, 'N');
            Span<byte> workBytes = stackalloc byte[36];
            _ = Utf8Formatter.TryFormat(request.WorkId, workBytes, out _, 'D');

            writer.WriteStartObject();
            writer.WriteString("protocolVersion"u8, "1.0"u8);
            writer.WriteString("kind"u8, "continue"u8);
            writer.WriteString("invocationId"u8, invBytes);
            writer.WriteString("workId"u8, workBytes);
            writer.WriteString("effectScope"u8, effectScope);
            writer.WriteString("leaseToken"u8, leaseToken);
            writer.WriteNumber("generation"u8, (int)Math.Clamp(request.Address.Generation, 1, int.MaxValue));
            writer.WriteNumber("attempt"u8, attemptNumber);
            writer.WriteString("jobName"u8, request.Executable.Job.Name);
            writer.WriteNumber("jobVersion"u8, request.Executable.Job.Version);
            writer.WriteString("operationKey"u8, request.OperationKey);
            writer.WriteString("deadlineUtc"u8, request.ExecutionDeadline.UtcDateTime);
            writer.WriteString("currentNode"u8, continuationContext.CurrentNode);
            writer.WriteNumber("expectedRunRevision"u8, continuationContext.ExpectedRunRevision);

            if (!omitSpeculativeEcho)
            {
                writer.WritePropertyName("input"u8);
                if (preParsedInput is { ValueKind: not JsonValueKind.Undefined } existingInput)
                {
                    existingInput.WriteTo(writer);
                }
                else if (!request.InputUtf8.IsEmpty)
                {
                    writer.WriteRawValue(request.InputUtf8.Span, skipInputValidation: true);
                }
                else
                {
                    writer.WriteNullValue();
                }

                var st = continuationContext.CurrentState!;
                writer.WritePropertyName("currentState"u8);
                writer.WriteStartObject();
                writer.WriteString("schemaId"u8, st.SchemaId);
                writer.WriteNumber("schemaVersion"u8, st.SchemaVersion);
                writer.WriteString("digest"u8, st.Digest);
                writer.WriteString("encoding"u8, "inline"u8);
                writer.WriteNumber("maxInlineBytes"u8, st.MaxInlineBytes);
                writer.WritePropertyName("payload"u8);
                contStatePayload.WriteTo(writer);
                writer.WriteEndObject();

                writer.WritePropertyName("loopIterations"u8);
                writer.WriteStartObject();
                if (continuationContext.LoopIterations!.Count > 0)
                {
                    if (continuationContext.LoopIterations is Dictionary<string, int> concreteLoops)
                    {
                        foreach (var kv in concreteLoops)
                        {
                            writer.WriteNumber(kv.Key, kv.Value);
                        }
                    }
                    else
                    {
                        foreach (var kv in continuationContext.LoopIterations)
                        {
                            writer.WriteNumber(kv.Key, kv.Value);
                        }
                    }
                }

                writer.WriteEndObject();
            }

            writer.WriteEndObject();
            writer.Flush();
            return true;
        }
        finally
        {
            writer.Reset();
            reusableJsonWriter = writer;
        }
    }

    internal sealed class EndpointSessionPool
    {
        private readonly ConcurrentStack<StepSession> idle = new();
        private int count;

        public bool TryRent(out StepSession? session)
        {
            while (this.idle.TryPop(out var candidate))
            {
                Interlocked.Decrement(ref this.count);
                if (candidate.IsHealthyForCheckout)
                {
                    session = candidate;
                    return true;
                }

                _ = candidate.DisposeAsync().AsTask();
            }

            session = null;
            return false;
        }

        public bool TryReturn(StepSession session, int maxCapacity)
        {
            int next = Interlocked.Increment(ref this.count);
            if (next > maxCapacity)
            {
                Interlocked.Decrement(ref this.count);
                return false;
            }

            this.idle.Push(session);
            return true;
        }

        public void DrainAndDisposeAll()
        {
            while (this.idle.TryPop(out var candidate))
            {
                Interlocked.Decrement(ref this.count);
                candidate.AbortFromStreamCancel();
                _ = candidate.DisposeAsync().AsTask();
            }
        }
    }

    internal sealed class StepSession : IAsyncDisposable
    {
        private readonly HttpStepExecutor owner;
        private readonly EndpointSessionPool? pool;
        private readonly HttpRequestMessage httpRequest;
        private readonly DuplexPipeHttpContent duplexContent;
        private readonly HttpResponseMessage response;
        private readonly Stream responseStream;
        private readonly Pipe requestPipe;
        private readonly ActiveStreamHandle streamHandle;
        private readonly CancellationTokenRegistration streamAbortReg;
        private readonly long openedAt;
        private string? deploymentId;
        private byte[]? readBuffer;
        private int bufStart;
        private int bufLen;
        private bool bomChecked;
        private bool eof;
        private bool atCleanCommandBoundary;
        private int aborted;
        private Guid currentWorkId;
        private bool hasHeartbeat;
        private int disposed;

        public StepSession(
            HttpStepExecutor owner,
            EndpointSessionPool? pool,
            string? deploymentId,
            HttpRequestMessage httpRequest,
            DuplexPipeHttpContent duplexContent,
            HttpResponseMessage response,
            Stream responseStream,
            Pipe requestPipe,
            ActiveStreamHandle streamHandle,
            Guid initialWorkId,
            long openedAt)
        {
            this.owner = owner;
            this.pool = pool;
            this.deploymentId = deploymentId;
            this.httpRequest = httpRequest;
            this.duplexContent = duplexContent;
            this.response = response;
            this.responseStream = responseStream;
            this.requestPipe = requestPipe;
            this.streamHandle = streamHandle;
            this.currentWorkId = initialWorkId;
            this.openedAt = openedAt;
            this.readBuffer = ArrayPool<byte>.Shared.Rent(4096);
            this.streamAbortReg = streamHandle.Cts.Token.Register(
                static s => ((StepSession)s!).AbortFromStreamCancel(),
                this);
        }

        public string? DeploymentId => this.deploymentId;

        /// <summary>
        /// Gets a value indicating whether the session has reached its maximum age. The age is read once from the
        /// monotonic clock of the executor, and an age equal to the maximum is too old, so a session is never used at
        /// or after its limit.
        /// </summary>
        public bool IsPastMaxAge => this.owner.IsSessionPastMaxAge(this.openedAt);

        public bool IsHealthyForCheckout =>
            Volatile.Read(ref this.disposed) == 0 &&
            Volatile.Read(ref this.aborted) == 0 &&
            !this.eof &&
            this.atCleanCommandBoundary &&
            this.bufLen == 0 &&
            !this.streamHandle.Cts.IsCancellationRequested &&
            !this.IsPastMaxAge;

        /// <summary>Gives a value indicating whether the session was opened for the endpoint of <paramref name="endpointPool"/>.</summary>
        /// <param name="endpointPool">The pool of an endpoint.</param>
        /// <returns>True when the session goes back to that pool.</returns>
        public bool BelongsTo(EndpointSessionPool endpointPool) => ReferenceEquals(this.pool, endpointPool);

        public async ValueTask<(bool StaleIdleStream, StepExecutionOutcome Outcome, bool KeepOpen)> ExecuteReusedInvocationAsync(
            StepExecutionRequest request,
            int attemptNumber,
            string? targetDeploymentId,
            string effectScope,
            string leaseToken,
            string? traceparent,
            string? tracestate,
            StepContinuationContextV1? continuationContext,
            JsonElement? preParsedInput,
            IReadOnlyList<HandlerMemoEntryV1>? memoSnapshot,
            bool checkSuccessInBatch,
            AttemptArtifacts? attempt,
            CancellationToken cancellationToken)
        {
            this.ClearCurrentHeartbeat();
            this.deploymentId = targetDeploymentId;
            this.currentWorkId = request.WorkId;
            this.atCleanCommandBoundary = false;

            this.streamHandle.Activate(
                request.Address.Tenant,
                request.Address.Scope,
                request.Address.Generation);
            var streamToken = this.streamHandle.Cts.Token;
            if (streamToken.IsCancellationRequested || Volatile.Read(ref this.aborted) != 0)
            {
                return (true, default!, false);
            }

            try
            {
                using var outerCancelReg = cancellationToken.CanBeCanceled
                    ? cancellationToken.UnsafeRegister(static s => ((ActiveStreamHandle)s!).CancelFromCaller(), this.streamHandle)
                    : default;

                WriteStepExecuteLineToWriter(
                    this.requestPipe.Writer,
                    request,
                    effectScope,
                    leaseToken,
                    attemptNumber,
                    traceparent,
                    tracestate,
                    preParsedInput,
                    memoSnapshot,
                    continuationContext);
                FlushResult flush = await this.requestPipe.Writer.FlushAsync(streamToken);
                if (flush.IsCanceled || flush.IsCompleted)
                {
                    if (cancellationToken.IsCancellationRequested)
                    {
                        throw new OperationCanceledException(cancellationToken);
                    }

                    if (streamToken.IsCancellationRequested)
                    {
                        return (
                            false,
                            new StepExecutionOutcome
                            {
                                Outcome = new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "SupersededByOperatorGeneration"),
                            },
                            false);
                    }

                    var closed = await this.owner.QuarantineOrFailAsync(request, "TruncatedHandlerStream", cancellationToken, attempt);
                    return (false, closed, false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (OperationCanceledException) when (streamToken.IsCancellationRequested)
            {
                return (
                    false,
                    new StepExecutionOutcome
                    {
                        Outcome = new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "SupersededByOperatorGeneration"),
                    },
                    false);
            }
            catch (Exception error)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    throw new OperationCanceledException(error.Message, error, cancellationToken);
                }

                if (streamToken.IsCancellationRequested)
                {
                    return (
                        false,
                        new StepExecutionOutcome
                        {
                            Outcome = new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "SupersededByOperatorGeneration"),
                        },
                        false);
                }

                var failed = await this.owner.QuarantineOrFailAsync(request, error.GetType().Name, CancellationToken.None, attempt);
                return (false, failed, false);
            }

            return await this.ReadCurrentStepFramesAsync(
                request,
                effectScope,
                leaseToken,
                checkSuccessInBatch,
                allowContinuation: continuationContext is not null,
                attempt,
                cancellationToken);
        }

        public async ValueTask<(StepExecutionOutcome Outcome, bool KeepOpen)> ContinueAsync(
            StepExecutionRequest request,
            int attemptNumber,
            StepContinuationContextV1 continuationContext,
            JsonElement? preParsedInput,
            bool checkSuccessInBatch,
            AttemptArtifacts? attempt,
            CancellationToken cancellationToken,
            bool hydratePriorMemos,
            string? preFormattedEffectScope,
            bool omitSpeculativeEcho)
        {
            this.ClearCurrentHeartbeat();
            this.currentWorkId = request.WorkId;
            this.atCleanCommandBoundary = false;
            this.streamHandle.Activate(
                request.Address.Tenant,
                request.Address.Scope,
                request.Address.Generation);

            var streamToken = this.streamHandle.Cts.Token;
            if (streamToken.IsCancellationRequested)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    throw new OperationCanceledException(cancellationToken);
                }

                return (
                    new StepExecutionOutcome
                    {
                        Outcome = new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "SupersededByOperatorGeneration"),
                    },
                    false);
            }

            string effectScope = preFormattedEffectScope ?? request.EffectId.ToString("N");
            IReadOnlyList<HandlerMemoEntryV1>? memoSnapshot = null;
            if (attemptNumber > 1 || hydratePriorMemos)
            {
                var loaded = await this.owner.stepStore.LoadMemoSnapshotAsync(request.Address.Tenant, effectScope, cancellationToken);
                if (loaded.Count > 0)
                {
                    memoSnapshot = loaded;
                }
            }

            string leaseToken = this.owner.tokenCodec.Mint(
                request.Address.Tenant,
                request.Address.Scope,
                effectScope,
                request.Address.InvocationId,
                request.WorkId,
                request.LeaseId,
                request.Address.Generation,
                request.ExecutionDeadline);

            try
            {
                using var outerCancelReg = cancellationToken.CanBeCanceled
                    ? cancellationToken.UnsafeRegister(static s => ((ActiveStreamHandle)s!).CancelFromCaller(), this.streamHandle)
                    : default;

                WriteSessionContinueLineToWriter(
                    this.requestPipe.Writer,
                    request,
                    effectScope,
                    leaseToken,
                    attemptNumber,
                    continuationContext,
                    preParsedInput,
                    memoSnapshot,
                    omitSpeculativeEcho);
                FlushResult flush = await this.requestPipe.Writer.FlushAsync(streamToken);
                if (flush.IsCanceled || flush.IsCompleted)
                {
                    if (streamToken.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
                    {
                        return (
                            new StepExecutionOutcome
                            {
                                Outcome = new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "SupersededByOperatorGeneration"),
                            },
                            false);
                    }

                    var closedFail = await this.owner.QuarantineOrFailAsync(request, "TruncatedHandlerStream", cancellationToken, attempt);
                    return (closedFail, false);
                }

                Interlocked.Increment(ref this.owner.continuedSessionStepCount);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (OperationCanceledException) when (streamToken.IsCancellationRequested)
            {
                return (
                    new StepExecutionOutcome
                    {
                        Outcome = new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "SupersededByOperatorGeneration"),
                    },
                    false);
            }
            catch (Exception error)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    throw new OperationCanceledException(error.Message, error, cancellationToken);
                }

                if (streamToken.IsCancellationRequested)
                {
                    return (
                        new StepExecutionOutcome
                        {
                            Outcome = new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "SupersededByOperatorGeneration"),
                        },
                        false);
                }

                var writeFail = await this.owner.QuarantineOrFailAsync(request, error.GetType().Name, CancellationToken.None, attempt);
                return (writeFail, false);
            }

            var (_, outcome, keepOpen) = await this.ReadCurrentStepFramesAsync(
                request,
                effectScope,
                leaseToken,
                checkSuccessInBatch,
                allowContinuation: true,
                attempt,
                cancellationToken);
            return (outcome, keepOpen);
        }

        public async ValueTask<(bool StaleIdleStream, StepExecutionOutcome Outcome, bool KeepOpen)> ReadCurrentStepFramesAsync(
            StepExecutionRequest request,
            string effectScope,
            string leaseToken,
            bool checkSuccessInBatch,
            bool allowContinuation,
            AttemptArtifacts? attempt,
            CancellationToken cancellationToken)
        {
            this.atCleanCommandBoundary = false;
            var streamToken = this.streamHandle.Cts.Token;
            using var outerCancelReg = cancellationToken.CanBeCanceled
                ? cancellationToken.UnsafeRegister(static s => ((ActiveStreamHandle)s!).CancelFromCaller(), this.streamHandle)
                : default;

            try
            {
                byte[] buffer = this.readBuffer!;
                while (true)
                {
                    if (!this.bomChecked && this.bufLen > 0)
                    {
                        if (this.bufLen >= 3)
                        {
                            this.bomChecked = true;
                            if (buffer.AsSpan(this.bufStart, 3).SequenceEqual(Utf8Bom))
                            {
                                this.bufStart += 3;
                                this.bufLen -= 3;
                                if (this.bufLen == 0)
                                {
                                    this.bufStart = 0;
                                }
                            }
                        }
                        else if (this.eof || !Utf8Bom[..this.bufLen].SequenceEqual(buffer.AsSpan(this.bufStart, this.bufLen)))
                        {
                            this.bomChecked = true;
                        }
                    }

                    StepStreamFrameV1? frame = null;
                    bool haveLine = false;
                    if (this.bomChecked && this.bufLen > 0)
                    {
                        int nlRel = buffer.AsSpan(this.bufStart, this.bufLen).IndexOf((byte)'\n');
                        if (nlRel >= 0)
                        {
                            ReadOnlySpan<byte> lineSpan = buffer.AsSpan(this.bufStart, nlRel);
                            this.bufStart += nlRel + 1;
                            this.bufLen -= nlRel + 1;
                            if (this.bufLen == 0)
                            {
                                this.bufStart = 0;
                            }

                            if (!lineSpan.IsEmpty && lineSpan[^1] == (byte)'\r')
                            {
                                lineSpan = lineSpan[..^1];
                            }

                            if (!IsAsciiWhitespace(lineSpan))
                            {
                                frame = DeserializeStepStreamFrame(lineSpan);
                                haveLine = true;
                            }
                            else
                            {
                                continue;
                            }
                        }
                        else if (this.eof)
                        {
                            ReadOnlySpan<byte> tailSpan = buffer.AsSpan(this.bufStart, this.bufLen);
                            this.bufStart = 0;
                            this.bufLen = 0;
                            if (!tailSpan.IsEmpty && tailSpan[^1] == (byte)'\r')
                            {
                                tailSpan = tailSpan[..^1];
                            }

                            if (!IsAsciiWhitespace(tailSpan))
                            {
                                frame = DeserializeStepStreamFrame(tailSpan);
                                haveLine = true;
                            }
                            else
                            {
                                break;
                            }
                        }
                    }

                    if (!haveLine)
                    {
                        if (this.eof)
                        {
                            break;
                        }

                        if (this.bufStart > 0)
                        {
                            if (this.bufLen == 0)
                            {
                                this.bufStart = 0;
                            }
                            else if (buffer.Length - (this.bufStart + this.bufLen) < 1024)
                            {
                                buffer.AsSpan(this.bufStart, this.bufLen).CopyTo(buffer);
                                this.bufStart = 0;
                            }
                        }

                        if (this.bufLen == buffer.Length)
                        {
                            byte[] grown = ArrayPool<byte>.Shared.Rent(buffer.Length * 2);
                            buffer.AsSpan(0, this.bufLen).CopyTo(grown);
                            ArrayPool<byte>.Shared.Return(buffer);
                            buffer = grown;
                            this.readBuffer = grown;
                        }

                        int bytesRead = await this.responseStream.ReadAsync(
                            buffer.AsMemory(this.bufStart + this.bufLen, buffer.Length - (this.bufStart + this.bufLen)),
                            streamToken);
                        if (bytesRead == 0)
                        {
                            this.eof = true;
                        }
                        else
                        {
                            this.bufLen += bytesRead;
                        }

                        continue;
                    }

                    switch (frame)
                    {
                        case StepHeartbeatFrameV1 heartbeat:
                            if (DateTimeOffset.TryParse(heartbeat.ObservedAtUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var hbTime))
                            {
                                lock (this.owner.heartbeatGate)
                                {
                                    if (!this.owner.latestHeartbeats.TryGetValue(this.currentWorkId, out var streams))
                                    {
                                        streams = new();
                                        this.owner.latestHeartbeats.Add(this.currentWorkId, streams);
                                    }

                                    streams[this.streamHandle] = hbTime;
                                    this.hasHeartbeat = true;
                                }
                            }

                            break;

                        case StepMemoFrameV1 memo:
                            JsonElement memoElement = ToJsonElement(memo.Value);
                            var (fenceStatus, _, _) = await this.owner.stepStore.WriteFencedMemoAsync(
                                new ServerMemoWriteRequest
                                {
                                    LeaseToken = leaseToken,
                                    Tenant = request.Address.Tenant,
                                    EffectScope = effectScope,
                                    StepKey = memo.StepKey,
                                    SchemaId = memo.SchemaId,
                                    Value = memoElement,
                                },
                                cancellationToken);
                            if (fenceStatus != LeaseFenceStatus.Applied)
                            {
                                return (
                                    false,
                                    new StepExecutionOutcome
                                    {
                                        Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "LeaseLostDuringMemo"),
                                    },
                                    false);
                            }

                            break;

                        case StepYieldFrameV1 yielded:
                            if (await this.owner.stepStore.HasUnconfirmedExternalEffectsAsync(
                                request.Address.Tenant,
                                request.Address.InvocationId,
                                request.WorkId,
                                cancellationToken))
                            {
                                return (
                                    false,
                                    new StepExecutionOutcome
                                    {
                                        Outcome = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "UnconfirmedExternalEffectPermit"),
                                    },
                                    false);
                            }

                            var recheckAt = DateTimeOffset.Parse(yielded.RecheckAtUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
                            return (
                                false,
                                new StepExecutionOutcome
                                {
                                    Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: yielded.Reason ?? "HandlerYielded"),
                                    YieldRecheckAt = recheckAt,
                                    YieldReason = yielded.Reason,
                                },
                                false);

                        case StepCompletedFrameV1 completed:
                            if ((!checkSuccessInBatch || completed.Outcome != StepAttemptOutcomeKindV1.Succeeded) &&
                                await this.owner.stepStore.HasUnconfirmedExternalEffectsAsync(
                                    request.Address.Tenant,
                                    request.Address.InvocationId,
                                    request.WorkId,
                                    cancellationToken))
                            {
                                return (
                                    false,
                                    new StepExecutionOutcome
                                    {
                                        Outcome = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "UnconfirmedExternalEffectPermit"),
                                    },
                                    false);
                            }

                            var keptContinuation = this.owner.KeepRequestedContinuation(
                                completed.SpeculativeContinuation, allowContinuation, request, this.deploymentId);
                            if (attempt is not null)
                            {
                                attempt.Continuation = keptContinuation;
                                attempt.Evidence = completed.InferenceEvidence;
                                attempt.Retryable = completed.Outcome != StepAttemptOutcomeKindV1.Succeeded && completed.Retryable == true;
                            }

                            if (completed.Outcome == StepAttemptOutcomeKindV1.Succeeded)
                            {
                                JsonElement resultJson = completed.Result is JsonElement existingResult
                                    ? existingResult
                                    : ToJsonElement(completed.Result);
                                this.atCleanCommandBoundary = !this.eof && this.bufLen == 0;
                                bool keepOpen = allowContinuation &&
                                    !this.eof &&
                                    completed.SpeculativeContinuation is { NextNode: { Length: > 0 }, NextDispatch: not null };
                                return (
                                    false,
                                    new StepExecutionOutcome
                                    {
                                        Outcome = new AllocationOutcome(AllocationOutcomeKind.Succeeded),
                                        Result = new DurableTypedResult(completed.ResultSchemaId ?? request.ResultSchema, resultJson),
                                    },
                                    keepOpen);
                            }

                            return (
                                false,
                                new StepExecutionOutcome
                                {
                                    Outcome = new AllocationOutcome(
                                        AllocationOutcomeKind.Failed,
                                        Reason: completed.FailureCode ?? completed.FailureMessage ?? "RemoteHandlerFailed"),
                                },
                                false);
                    }
                }

                if (streamToken.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
                {
                    return (
                        false,
                        new StepExecutionOutcome
                        {
                            Outcome = new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "SupersededByOperatorGeneration"),
                        },
                        false);
                }

                var truncated = await this.owner.QuarantineOrFailAsync(request, "TruncatedHandlerStream", cancellationToken, attempt);
                return (false, truncated, false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (OperationCanceledException) when (streamToken.IsCancellationRequested)
            {
                return (
                    false,
                    new StepExecutionOutcome
                    {
                        Outcome = new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "SupersededByOperatorGeneration"),
                    },
                    false);
            }
            catch (Exception error)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    throw new OperationCanceledException(error.Message, error, cancellationToken);
                }

                if (streamToken.IsCancellationRequested)
                {
                    return (
                        false,
                        new StepExecutionOutcome
                        {
                            Outcome = new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "SupersededByOperatorGeneration"),
                        },
                        false);
                }

                var failed = await this.owner.QuarantineOrFailAsync(request, error.GetType().Name, CancellationToken.None, attempt);
                return (false, failed, false);
            }
        }

        public ValueTask ReleaseToPoolOrDisposeAsync()
        {
            if (this.pool is null ||
                Volatile.Read(ref this.owner.executorDisposed) != 0 ||
                !this.IsHealthyForCheckout)
            {
                return this.DisposeAsync();
            }

            this.ClearCurrentHeartbeat();
            this.streamHandle.Deactivate();
            if (this.streamHandle.Cts.IsCancellationRequested || Volatile.Read(ref this.aborted) != 0)
            {
                return this.DisposeAsync();
            }

            if (!this.pool.TryReturn(this, MaxPooledSessionsPerEndpoint))
            {
                return this.DisposeAsync();
            }

            if (Volatile.Read(ref this.owner.executorDisposed) != 0)
            {
                this.pool.DrainAndDisposeAll();
            }

            return ValueTask.CompletedTask;
        }

        private static readonly byte[] DrainScratchBuffer = new byte[128];

        public void AbortFromStreamCancel()
        {
            Volatile.Write(ref this.aborted, 1);
            this.requestPipe.Writer.CancelPendingFlush();
            this.requestPipe.Reader.CancelPendingRead();
            this.responseStream.Close();
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref this.disposed, 1) != 0)
            {
                return;
            }

            this.owner.activeStreams.TryRemove(this.streamHandle, out _);
            this.ClearCurrentHeartbeat();
            await this.streamAbortReg.DisposeAsync();

            if (this.readBuffer is { } rented)
            {
                this.readBuffer = null;
                ArrayPool<byte>.Shared.Return(rented);
            }

            bool wasAborted = Volatile.Read(ref this.aborted) != 0 || this.streamHandle.Cts.IsCancellationRequested;
            this.owner.ReturnStreamHandle(this.streamHandle);

            if (wasAborted)
            {
                Interlocked.Increment(ref this.owner.abortedSessionCount);
                this.requestPipe.Writer.CancelPendingFlush();
                await this.requestPipe.Writer.CompleteAsync();
                await this.responseStream.DisposeAsync();
                this.response.Dispose();
                this.httpRequest.Dispose();
                return;
            }

            await this.requestPipe.Writer.CompleteAsync();
            _ = CompleteGracefulSessionCloseAsync(
                this.owner,
                this.requestPipe,
                this.duplexContent,
                this.responseStream,
                this.response,
                this.httpRequest,
                this.eof);
        }

        private static async Task CompleteGracefulSessionCloseAsync(
            HttpStepExecutor owner,
            Pipe requestPipe,
            DuplexPipeHttpContent duplexContent,
            Stream responseStream,
            HttpResponseMessage response,
            HttpRequestMessage httpRequest,
            bool alreadyAtEof)
        {
            try
            {
                if (!alreadyAtEof)
                {
                    while (await responseStream.ReadAsync(DrainScratchBuffer, CancellationToken.None) > 0)
                    {
                    }
                }
            }
            catch (IOException)
            {
            }
            catch (ObjectDisposedException)
            {
            }
            catch (HttpRequestException)
            {
            }
            finally
            {
                await responseStream.DisposeAsync();
                response.Dispose();
                httpRequest.Dispose();
                if (duplexContent.IsReaderCompleted)
                {
                    owner.ReturnRequestPipe(requestPipe);
                }
            }
        }

        private void ClearCurrentHeartbeat()
        {
            if (!this.hasHeartbeat)
            {
                return;
            }

            lock (this.owner.heartbeatGate)
            {
                if (this.owner.latestHeartbeats.TryGetValue(this.currentWorkId, out var streams))
                {
                    streams.Remove(this.streamHandle);
                    if (streams.Count == 0)
                    {
                        this.owner.latestHeartbeats.Remove(this.currentWorkId);
                    }
                }
            }

            this.hasHeartbeat = false;
        }
    }

    private Pipe RentRequestPipe()
    {
        if (this.requestPipePool.TryDequeue(out var pooled))
        {
            Interlocked.Decrement(ref this.requestPipePoolCount);
            return pooled;
        }

        return new Pipe(new PipeOptions(
            pauseWriterThreshold: 65536,
            resumeWriterThreshold: 32768,
            useSynchronizationContext: false));
    }

    private void ReturnRequestPipe(Pipe pipe)
    {
        if (Volatile.Read(ref this.requestPipePoolCount) >= 256)
        {
            return;
        }

        pipe.Reset();
        Interlocked.Increment(ref this.requestPipePoolCount);
        this.requestPipePool.Enqueue(pipe);
    }

    internal sealed class DuplexPipeHttpContent(PipeReader reader) : HttpContent
    {
        private int readerCompleted;

        public bool IsReaderCompleted => Volatile.Read(ref this.readerCompleted) != 0;

        protected override bool TryComputeLength(out long length)
        {
            length = -1;
            return false;
        }

        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context) =>
            this.SerializeToStreamAsync(stream, context, CancellationToken.None);

        protected override async Task SerializeToStreamAsync(
            Stream stream,
            TransportContext? context,
            CancellationToken cancellationToken)
        {
            try
            {
                while (true)
                {
                    ReadResult read = await reader.ReadAsync(cancellationToken);
                    ReadOnlySequence<byte> buffer = read.Buffer;
                    if (!buffer.IsEmpty)
                    {
                        if (buffer.IsSingleSegment)
                        {
                            await stream.WriteAsync(buffer.First, cancellationToken);
                        }
                        else
                        {
                            foreach (ReadOnlyMemory<byte> segment in buffer)
                            {
                                await stream.WriteAsync(segment, cancellationToken);
                            }
                        }

                        await stream.FlushAsync(cancellationToken);
                    }

                    reader.AdvanceTo(buffer.End);
                    if (read.IsCompleted)
                    {
                        break;
                    }
                }
            }
            finally
            {
                await reader.CompleteAsync();
                Volatile.Write(ref this.readerCompleted, 1);
            }
        }
    }

    private ActiveStreamHandle RentStreamHandle(string tenant, string scope, long generation)
    {
        if (this.streamHandlePool.TryDequeue(out var handle))
        {
            Interlocked.Decrement(ref this.streamHandlePoolCount);
            handle.Activate(tenant, scope, generation);
            return handle;
        }

        var created = new ActiveStreamHandle();
        created.Activate(tenant, scope, generation);
        return created;
    }

    private void ReturnStreamHandle(ActiveStreamHandle handle)
    {
        handle.Deactivate();
        if (handle.Cts.TryReset() && Volatile.Read(ref this.streamHandlePoolCount) < 256)
        {
            Interlocked.Increment(ref this.streamHandlePoolCount);
            this.streamHandlePool.Enqueue(handle);
            return;
        }

        handle.Cts.Dispose();
    }

    /// <summary>
    /// A work ID can have overlapping leases during recovery. The pooled handle and its resettable
    /// cancellation source identify the active HTTP stream without per-step CTS allocations.
    /// </summary>
    internal sealed class ActiveStreamHandle
    {
        private readonly Lock gate = new();
        private string tenant = string.Empty;
        private string scope = string.Empty;
        private long generation;
        private bool active;

        public CancellationTokenSource Cts { get; } = new();

        public void Activate(string targetTenant, string targetScope, long targetGeneration)
        {
            lock (this.gate)
            {
                this.tenant = targetTenant;
                this.scope = targetScope;
                this.generation = targetGeneration;
                this.active = true;
            }
        }

        public void Deactivate()
        {
            lock (this.gate)
            {
                this.active = false;
                this.tenant = string.Empty;
                this.scope = string.Empty;
                this.generation = 0;
            }
        }

        public bool TryCancel(string targetTenant, string targetScope, long maxSupersededGeneration)
        {
            lock (this.gate)
            {
                if (!this.active || this.generation > maxSupersededGeneration ||
                    !string.Equals(this.tenant, targetTenant, StringComparison.Ordinal) ||
                    !string.Equals(this.scope, targetScope, StringComparison.Ordinal))
                {
                    return false;
                }

                this.Cts.Cancel();
                return true;
            }
        }

        public void CancelFromCaller()
        {
            lock (this.gate)
            {
                if (this.active)
                {
                    this.Cts.Cancel();
                }
            }
        }
    }

    /// <summary>Gets a value indicating whether the executor is disposed, so that its transport errors are not step outcomes.</summary>
    internal bool IsDisposed => Volatile.Read(ref this.executorDisposed) != 0;

    /// <inheritdoc/>
    public void Dispose()
    {
        Volatile.Write(ref this.executorDisposed, 1);
        foreach (var pair in this.sessionPools)
        {
            pair.Value.DrainAndDisposeAll();
        }

        while (this.streamHandlePool.TryDequeue(out var pooled))
        {
            Interlocked.Decrement(ref this.streamHandlePoolCount);
            pooled.Cts.Dispose();
        }

        if (this.ownsHttpClient)
        {
            for (int i = 0; i < this.httpClients.Length; i++)
            {
                this.httpClients[i].Dispose();
            }
        }
    }

    internal static void SerializeToBuffer<T>(IBufferWriter<byte> bufferWriter, T value)
    {
        Utf8JsonWriter? writer = reusableJsonWriter;
        reusableJsonWriter = null;
        if (writer is null)
        {
            writer = new Utf8JsonWriter(bufferWriter);
        }
        else
        {
            writer.Reset(bufferWriter);
        }

        try
        {
            JsonSerializer.Serialize(writer, value, WireOptions);
            writer.Flush();
        }
        finally
        {
            writer.Reset();
            reusableJsonWriter = writer;
        }
    }

    internal static void SerializeToBuffer<T>(IBufferWriter<byte> bufferWriter, T value, JsonTypeInfo<T> typeInfo)
    {
        Utf8JsonWriter? writer = reusableJsonWriter;
        reusableJsonWriter = null;
        if (writer is null)
        {
            writer = new Utf8JsonWriter(bufferWriter);
        }
        else
        {
            writer.Reset(bufferWriter);
        }

        try
        {
            JsonSerializer.Serialize(writer, value, typeInfo);
            writer.Flush();
        }
        finally
        {
            writer.Reset();
            reusableJsonWriter = writer;
        }
    }

    internal static string SerializeToString<T>(T value, JsonTypeInfo<T> typeInfo)
    {
        PooledUtf8BufferWriter? pooled = reusableStringBufferWriter;
        reusableStringBufferWriter = null;
        if (pooled is null)
        {
            pooled = new PooledUtf8BufferWriter(512, returnToPoolOnDispose: true);
        }
        else
        {
            pooled.PrepareForReuse(512, returnToPoolOnDispose: true);
        }

        try
        {
            SerializeToBuffer(pooled, value, typeInfo);
            return Encoding.UTF8.GetString(pooled.WrittenSpan);
        }
        finally
        {
            if (pooled.TryParkReusableBuffer(maxRetainedBytes: 16384))
            {
                reusableStringBufferWriter = pooled;
            }
            else
            {
                pooled.Dispose();
            }
        }
    }

    internal static void WriteLeaseTokenClaimsToBuffer(
        IBufferWriter<byte> bufferWriter,
        string tenant,
        string scope,
        string effectScope,
        Guid invocationId,
        Guid workId,
        Guid leaseId,
        long generation,
        DateTimeOffset expiresAtUtc, Guid? meteredLaunch = null, string? fetchAttempt = null)
    {
        Utf8JsonWriter? writer = reusableJsonWriter;
        reusableJsonWriter = null;
        if (writer is null)
        {
            writer = new Utf8JsonWriter(bufferWriter);
        }
        else
        {
            writer.Reset(bufferWriter);
        }

        try
        {
            writer.WriteStartObject();
            writer.WriteString("t"u8, tenant);
            writer.WriteString("s"u8, scope);
            writer.WriteString("es"u8, effectScope);
            writer.WriteString("i"u8, invocationId);
            writer.WriteString("w"u8, workId);
            writer.WriteString("l"u8, leaseId);
            writer.WriteNumber("g"u8, generation);
            writer.WriteString("e"u8, expiresAtUtc);
            if (meteredLaunch is { } launch) writer.WriteString("op"u8, launch);
            if (fetchAttempt is not null) writer.WriteString("fetch"u8, fetchAttempt);
            writer.WriteEndObject();
            writer.Flush();
        }
        finally
        {
            writer.Reset();
            reusableJsonWriter = writer;
        }
    }

    internal static void WriteWorkflowSnapshotToBuffer(IBufferWriter<byte> bufferWriter, ServerWorkflowSnapshot snapshot)
    {
        if (snapshot.State is not { Encoding: "inline", Digest.Length: >= 71, Payload: JsonElement statePayload } ||
            string.IsNullOrWhiteSpace(snapshot.State.SchemaId))
        {
            SerializeToBuffer(bufferWriter, snapshot, ServerWireJson.ServerWorkflowSnapshot);
            return;
        }

        ReadOnlySpan<byte> statusUtf8 = snapshot.Status switch
        {
            ServerWorkflowRunStatus.Running => "Running"u8,
            ServerWorkflowRunStatus.Waiting => "Waiting"u8,
            ServerWorkflowRunStatus.Paused => "Paused"u8,
            ServerWorkflowRunStatus.Succeeded => "Succeeded"u8,
            ServerWorkflowRunStatus.Failed => "Failed"u8,
            ServerWorkflowRunStatus.ReviewRequired => "ReviewRequired"u8,
            ServerWorkflowRunStatus.Cancelled => "Cancelled"u8,
            _ => default,
        };
        if (statusUtf8.IsEmpty)
        {
            SerializeToBuffer(bufferWriter, snapshot, ServerWireJson.ServerWorkflowSnapshot);
            return;
        }

        Utf8JsonWriter? writer = reusableJsonWriter;
        reusableJsonWriter = null;
        if (writer is null)
        {
            writer = new Utf8JsonWriter(bufferWriter);
        }
        else
        {
            writer.Reset(bufferWriter);
        }

        try
        {
            var st = snapshot.State;
            writer.WriteStartObject();
            writer.WriteString("runId"u8, snapshot.RunId);
            writer.WriteString("tenant"u8, snapshot.Tenant);
            writer.WriteString("workflowName"u8, snapshot.WorkflowName);
            writer.WriteNumber("workflowVersion"u8, snapshot.WorkflowVersion);
            writer.WriteString("scope"u8, snapshot.Scope);
            writer.WriteString("deploymentId"u8, snapshot.DeploymentId);
            writer.WriteString("graphDigest"u8, snapshot.GraphDigest);
            writer.WriteNumber("generation"u8, snapshot.Generation);
            writer.WriteNumber("revision"u8, snapshot.Revision);
            writer.WriteString("status"u8, statusUtf8);
            if (snapshot.CurrentNode is not null)
            {
                writer.WriteString("currentNode"u8, snapshot.CurrentNode);
            }

            writer.WritePropertyName("state"u8);
            writer.WriteStartObject();
            writer.WriteString("schemaId"u8, st.SchemaId);
            writer.WriteNumber("schemaVersion"u8, st.SchemaVersion);
            writer.WriteString("digest"u8, st.Digest);
            writer.WriteString("encoding"u8, "inline"u8);
            writer.WriteNumber("maxInlineBytes"u8, st.MaxInlineBytes);
            writer.WritePropertyName("payload"u8);
            statePayload.WriteTo(writer);
            writer.WriteEndObject();

            writer.WriteString("startedAtUtc"u8, snapshot.StartedAtUtc);
            writer.WriteString("updatedAtUtc"u8, snapshot.UpdatedAtUtc);
            writer.WriteEndObject();
            writer.Flush();
        }
        finally
        {
            writer.Reset();
            reusableJsonWriter = writer;
        }
    }

    internal static bool TryReadFastWorkflowStartRequest(ReadOnlySpan<byte> utf8, out ServerWorkflowStartRequest? parsed)
    {
        parsed = null;
        try
        {
            var reader = new Utf8JsonReader(utf8, isFinalBlock: true, state: default);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                return false;
            }

            string? workflowName = null;
            int workflowVersion = 1;
            string? scope = null;
            StateEnvelopeV1? initialState = null;
            string? operationKey = null;
            string? deploymentId = null;

            while (reader.Read())
            {
                if (reader.TokenType == JsonTokenType.EndObject)
                {
                    if (reader.Read() || workflowName is null || scope is null || initialState is null)
                    {
                        return false;
                    }

                    parsed = new ServerWorkflowStartRequest
                    {
                        WorkflowName = workflowName,
                        WorkflowVersion = workflowVersion,
                        Scope = scope,
                        InitialState = initialState,
                        OperationKey = operationKey,
                        DeploymentId = deploymentId,
                    };
                    return true;
                }

                if (reader.TokenType != JsonTokenType.PropertyName)
                {
                    return false;
                }

                if (reader.ValueTextEquals("workflowName"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    workflowName = reader.GetString();
                }
                else if (reader.ValueTextEquals("workflowVersion"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out workflowVersion))
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("scope"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    scope = reader.GetString();
                }
                else if (reader.ValueTextEquals("initialState"u8))
                {
                    if (!reader.Read() || !TryReadFastStateEnvelope(ref reader, out initialState))
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("operationKey"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        operationKey = null;
                    }
                    else if (reader.TokenType == JsonTokenType.String)
                    {
                        operationKey = reader.GetString();
                    }
                    else
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("deploymentId"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        deploymentId = null;
                    }
                    else if (reader.TokenType == JsonTokenType.String)
                    {
                        deploymentId = reader.GetString();
                    }
                    else
                    {
                        return false;
                    }
                }
                else
                {
                    return false;
                }
            }

            return false;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    internal static bool TryWriteFastBindingBatchRequest(IBufferWriter<byte> bufferWriter, BindingEvaluateBatchRequestV1 request)
    {
        if (request.ProtocolVersion != "1.0" ||
            string.IsNullOrWhiteSpace(request.DeploymentId) ||
            request.GraphDigest is not { Length: >= 64 } ||
            request.Items is not { Count: > 0 } items)
        {
            return false;
        }

        for (int i = 0; i < items.Count; i++)
        {
            var item = items[i];
            if (item is null ||
                item.EvaluateKind != BindingEvaluateKindV1.WorkflowStart ||
                string.IsNullOrWhiteSpace(item.ItemId) ||
                string.IsNullOrWhiteSpace(item.WorkflowName) ||
                item.WorkflowVersion is null ||
                item.JobName is not null ||
                item.JobVersion is not null ||
                item.BindingId is not null ||
                item.CurrentNode is not null ||
                item.TargetSchemaVersion is not null ||
                item.Arguments is not { Count: 0 } ||
                string.IsNullOrWhiteSpace(item.EvaluatedAtUtc) ||
                item.CurrentState is not { Encoding: "inline", Digest.Length: >= 71, Payload: JsonElement } ||
                string.IsNullOrWhiteSpace(item.CurrentState.SchemaId))
            {
                return false;
            }
        }

        Utf8JsonWriter? writer = reusableJsonWriter;
        reusableJsonWriter = null;
        if (writer is null)
        {
            writer = new Utf8JsonWriter(bufferWriter);
        }
        else
        {
            writer.Reset(bufferWriter);
        }

        try
        {
            writer.WriteStartObject();
            writer.WriteString("protocolVersion"u8, "1.0"u8);
            writer.WriteString("deploymentId"u8, request.DeploymentId);
            writer.WriteString("graphDigest"u8, request.GraphDigest);
            writer.WritePropertyName("items"u8);
            writer.WriteStartArray();
            for (int i = 0; i < items.Count; i++)
            {
                var item = items[i];
                var st = item.CurrentState!;
                var stEl = (JsonElement)st.Payload!;
                writer.WriteStartObject();
                writer.WriteString("itemId"u8, item.ItemId);
                writer.WriteString("evaluateKind"u8, "workflow_start"u8);
                writer.WriteString("workflowName"u8, item.WorkflowName);
                writer.WriteNumber("workflowVersion"u8, item.WorkflowVersion!.Value);
                if (item.ExpectedRunRevision is { } expRev)
                {
                    writer.WriteNumber("expectedRunRevision"u8, expRev);
                }

                writer.WritePropertyName("currentState"u8);
                writer.WriteStartObject();
                writer.WriteString("schemaId"u8, st.SchemaId);
                writer.WriteNumber("schemaVersion"u8, st.SchemaVersion);
                writer.WriteString("digest"u8, st.Digest);
                writer.WriteString("encoding"u8, "inline"u8);
                writer.WriteNumber("maxInlineBytes"u8, st.MaxInlineBytes);
                writer.WritePropertyName("payload"u8);
                stEl.WriteTo(writer);
                writer.WriteEndObject();

                writer.WritePropertyName("arguments"u8);
                writer.WriteStartArray();
                writer.WriteEndArray();

                if (item.LoopIterations is { } loops)
                {
                    writer.WritePropertyName("loopIterations"u8);
                    writer.WriteStartObject();
                    if (loops.Count > 0)
                    {
                        if (loops is Dictionary<string, int> concreteLoops)
                        {
                            foreach (var kv in concreteLoops)
                            {
                                writer.WriteNumber(kv.Key, kv.Value);
                            }
                        }
                        else
                        {
                            foreach (var kv in loops)
                            {
                                writer.WriteNumber(kv.Key, kv.Value);
                            }
                        }
                    }

                    writer.WriteEndObject();
                }

                writer.WriteString("evaluatedAtUtc"u8, item.EvaluatedAtUtc);
                writer.WriteEndObject();
            }

            writer.WriteEndArray();
            writer.WriteEndObject();
            writer.Flush();
            return true;
        }
        finally
        {
            writer.Reset();
            reusableJsonWriter = writer;
        }
    }

    internal static bool TryReadFastBindingBatchResponse(ReadOnlySpan<byte> utf8, out BindingEvaluateBatchResponseV1? response)
    {
        response = null;
        try
        {
            var reader = new Utf8JsonReader(utf8, isFinalBlock: true, state: default);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                return false;
            }

            string? protocolVersion = null;
            List<BindingEvaluateResultV1>? results = null;

            while (reader.Read())
            {
                if (reader.TokenType == JsonTokenType.EndObject)
                {
                    if (reader.Read() || protocolVersion != "1.0" || results is null)
                    {
                        return false;
                    }

                    var parsed = new BindingEvaluateBatchResponseV1
                    {
                        ProtocolVersion = protocolVersion,
                        Results = results,
                    };
                    ((IJsonOnDeserialized)parsed).OnDeserialized();
                    response = parsed;
                    return true;
                }

                if (reader.TokenType != JsonTokenType.PropertyName)
                {
                    return false;
                }

                if (reader.ValueTextEquals("protocolVersion"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    protocolVersion = reader.GetString();
                }
                else if (reader.ValueTextEquals("results"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.StartArray)
                    {
                        return false;
                    }

                    results = new List<BindingEvaluateResultV1>(8);
                    while (reader.Read())
                    {
                        if (reader.TokenType == JsonTokenType.EndArray)
                        {
                            break;
                        }

                        if (!TryReadFastBindingResultItem(ref reader, out var item))
                        {
                            return false;
                        }

                        results.Add(item!);
                    }
                }
                else
                {
                    return false;
                }
            }

            return false;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static StepStreamFrameV1 DeserializeStepStreamFrame(ReadOnlySpan<byte> utf8)
    {
        if (TryReadFastCompletedFrame(utf8, out var fast))
        {
            return fast!;
        }

        return JsonSerializer.Deserialize(utf8, ServerWireJson.StepStreamFrameV1)
            ?? throw new InvalidOperationException("Handler returned a null NDJSON frame.");
    }

    private static bool TryReadFastCompletedFrame(ReadOnlySpan<byte> utf8, out StepCompletedFrameV1? completed)
    {
        completed = null;
        try
        {
            var reader = new Utf8JsonReader(utf8, isFinalBlock: true, state: default);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                return false;
            }

            bool hasKind = false;
            bool hasOutcome = false;
            StepAttemptOutcomeKindV1 outcome = default;
            object? result = null;
            string? resultSchemaId = null;
            string? failureCode = null;
            string? failureMessage = null;
            bool? retryable = null;
            SpeculativeContinuationV1? speculativeContinuation = null;

            while (reader.Read())
            {
                if (reader.TokenType == JsonTokenType.EndObject)
                {
                    if (reader.Read() || !hasKind || !hasOutcome)
                    {
                        return false;
                    }

                    var frame = new StepCompletedFrameV1
                    {
                        Outcome = outcome,
                        Result = result,
                        ResultSchemaId = resultSchemaId,
                        FailureCode = failureCode,
                        FailureMessage = failureMessage,
                        Retryable = retryable,
                        SpeculativeContinuation = speculativeContinuation,
                    };
                    ((IJsonOnDeserialized)frame).OnDeserialized();
                    completed = frame;
                    return true;
                }

                if (reader.TokenType != JsonTokenType.PropertyName)
                {
                    return false;
                }

                if (reader.ValueTextEquals("kind"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String || !reader.ValueTextEquals("completed"u8))
                    {
                        return false;
                    }

                    hasKind = true;
                }
                else if (reader.ValueTextEquals("outcome"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                    {
                        return false;
                    }

                    if (reader.ValueTextEquals("succeeded"u8))
                    {
                        outcome = StepAttemptOutcomeKindV1.Succeeded;
                    }
                    else if (reader.ValueTextEquals("failed"u8))
                    {
                        outcome = StepAttemptOutcomeKindV1.Failed;
                    }
                    else
                    {
                        return false;
                    }

                    hasOutcome = true;
                }
                else if (reader.ValueTextEquals("result"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    result = reader.TokenType == JsonTokenType.Null ? null : JsonElement.ParseValue(ref reader);
                }
                else if (reader.ValueTextEquals("resultSchemaId"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        resultSchemaId = null;
                    }
                    else if (reader.TokenType == JsonTokenType.String)
                    {
                        resultSchemaId = reader.GetString();
                    }
                    else
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("failureCode"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        failureCode = null;
                    }
                    else if (reader.TokenType == JsonTokenType.String)
                    {
                        failureCode = reader.GetString();
                    }
                    else
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("failureMessage"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        failureMessage = null;
                    }
                    else if (reader.TokenType == JsonTokenType.String)
                    {
                        failureMessage = reader.GetString();
                    }
                    else
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("retryable"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    retryable = reader.TokenType switch
                    {
                        JsonTokenType.True => true,
                        JsonTokenType.False => false,
                        JsonTokenType.Null => null,
                        _ => null,
                    };
                    if (reader.TokenType is not (JsonTokenType.True or JsonTokenType.False or JsonTokenType.Null))
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("speculativeContinuation"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        speculativeContinuation = null;
                    }
                    else if (!TryReadFastSpeculativeContinuation(ref reader, out speculativeContinuation))
                    {
                        return false;
                    }
                }
                else
                {
                    return false;
                }
            }

            return false;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static bool TryReadFastBindingResultItem(ref Utf8JsonReader reader, out BindingEvaluateResultV1? result)
    {
        result = null;
        if (reader.TokenType != JsonTokenType.StartObject)
        {
            return false;
        }

        string? itemId = null;
        bool hasSucceeded = false;
        bool succeeded = false;
        SpeculativeContinuationV1? continuation = null;
        string? errorCode = null;
        string? errorMessage = null;

        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
            {
                if (itemId is null || !hasSucceeded)
                {
                    return false;
                }

                var parsed = new BindingEvaluateResultV1
                {
                    ItemId = itemId,
                    Succeeded = succeeded,
                    Continuation = continuation,
                    ErrorCode = errorCode,
                    ErrorMessage = errorMessage,
                };
                ((IJsonOnDeserialized)parsed).OnDeserialized();
                result = parsed;
                return true;
            }

            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                return false;
            }

            if (reader.ValueTextEquals("itemId"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                itemId = reader.GetString();
            }
            else if (reader.ValueTextEquals("succeeded"u8))
            {
                if (!reader.Read() || reader.TokenType is not (JsonTokenType.True or JsonTokenType.False))
                {
                    return false;
                }

                succeeded = reader.TokenType == JsonTokenType.True;
                hasSucceeded = true;
            }
            else if (reader.ValueTextEquals("continuation"u8))
            {
                if (!reader.Read())
                {
                    return false;
                }

                if (reader.TokenType == JsonTokenType.Null)
                {
                    continuation = null;
                }
                else if (!TryReadFastSpeculativeContinuation(ref reader, out continuation))
                {
                    return false;
                }
            }
            else if (reader.ValueTextEquals("errorCode"u8))
            {
                if (!reader.Read())
                {
                    return false;
                }

                if (reader.TokenType == JsonTokenType.Null)
                {
                    errorCode = null;
                }
                else if (reader.TokenType == JsonTokenType.String)
                {
                    errorCode = reader.GetString();
                }
                else
                {
                    return false;
                }
            }
            else if (reader.ValueTextEquals("errorMessage"u8))
            {
                if (!reader.Read())
                {
                    return false;
                }

                if (reader.TokenType == JsonTokenType.Null)
                {
                    errorMessage = null;
                }
                else if (reader.TokenType == JsonTokenType.String)
                {
                    errorMessage = reader.GetString();
                }
                else
                {
                    return false;
                }
            }
            else
            {
                return false;
            }
        }

        return false;
    }

    private static bool TryReadFastSpeculativeContinuation(ref Utf8JsonReader reader, out SpeculativeContinuationV1? continuation)
    {
        continuation = null;
        if (reader.TokenType != JsonTokenType.StartObject)
        {
            return false;
        }

        bool hasExpectedRev = false;
        int expectedRunRevision = 0;
        StateEnvelopeV1? nextState = null;
        string? nextNode = null;
        IReadOnlyDictionary<string, int>? loopIterations = null;
        StagedDispatchIntentV1? nextDispatch = null;

        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
            {
                if (!hasExpectedRev || nextState is null || loopIterations is null)
                {
                    return false;
                }

                var spec = new SpeculativeContinuationV1
                {
                    ExpectedRunRevision = expectedRunRevision,
                    NextState = nextState,
                    NextNode = nextNode,
                    LoopIterations = loopIterations,
                    NextDispatch = nextDispatch,
                };
                ((IJsonOnDeserialized)spec).OnDeserialized();
                continuation = spec;
                return true;
            }

            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                return false;
            }

            if (reader.ValueTextEquals("expectedRunRevision"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out expectedRunRevision))
                {
                    return false;
                }

                hasExpectedRev = true;
            }
            else if (reader.ValueTextEquals("nextState"u8))
            {
                if (!reader.Read() || !TryReadFastStateEnvelope(ref reader, out nextState))
                {
                    return false;
                }
            }
            else if (reader.ValueTextEquals("nextNode"u8))
            {
                if (!reader.Read())
                {
                    return false;
                }

                if (reader.TokenType == JsonTokenType.Null)
                {
                    nextNode = null;
                }
                else if (reader.TokenType == JsonTokenType.String)
                {
                    nextNode = reader.GetString();
                }
                else
                {
                    return false;
                }
            }
            else if (reader.ValueTextEquals("loopIterations"u8))
            {
                if (!reader.Read() || !TryReadFastLoops(ref reader, out loopIterations))
                {
                    return false;
                }
            }
            else if (reader.ValueTextEquals("nextDispatch"u8))
            {
                if (!reader.Read())
                {
                    return false;
                }

                if (reader.TokenType == JsonTokenType.Null)
                {
                    nextDispatch = null;
                }
                else if (!TryReadFastStagedDispatch(ref reader, out nextDispatch))
                {
                    return false;
                }
            }
            else
            {
                return false;
            }
        }

        return false;
    }

    private static bool TryReadFastStateEnvelope(ref Utf8JsonReader reader, out StateEnvelopeV1? envelope)
    {
        envelope = null;
        if (reader.TokenType != JsonTokenType.StartObject)
        {
            return false;
        }

        string? schemaId = null;
        bool hasSchemaVersion = false;
        int schemaVersion = 0;
        string? digest = null;
        string? encoding = null;
        bool hasMaxInlineBytes = false;
        int maxInlineBytes = 0;
        bool hasPayload = false;
        object? payload = null;

        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
            {
                if (schemaId is null || !hasSchemaVersion || digest is null || encoding is null || !hasMaxInlineBytes || !hasPayload)
                {
                    return false;
                }

                var parsed = new StateEnvelopeV1
                {
                    SchemaId = schemaId,
                    SchemaVersion = schemaVersion,
                    Digest = digest,
                    Encoding = encoding,
                    MaxInlineBytes = maxInlineBytes,
                    Payload = payload,
                };
                ((IJsonOnDeserialized)parsed).OnDeserialized();
                envelope = parsed;
                return true;
            }

            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                return false;
            }

            if (reader.ValueTextEquals("schemaId"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                schemaId = reader.GetString();
            }
            else if (reader.ValueTextEquals("schemaVersion"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out schemaVersion))
                {
                    return false;
                }

                hasSchemaVersion = true;
            }
            else if (reader.ValueTextEquals("digest"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                digest = reader.GetString();
            }
            else if (reader.ValueTextEquals("encoding"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                encoding = reader.ValueTextEquals("inline"u8) ? "inline" : reader.GetString();
            }
            else if (reader.ValueTextEquals("maxInlineBytes"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out maxInlineBytes))
                {
                    return false;
                }

                hasMaxInlineBytes = true;
            }
            else if (reader.ValueTextEquals("payload"u8))
            {
                if (!reader.Read())
                {
                    return false;
                }

                payload = reader.TokenType == JsonTokenType.Null ? null : JsonElement.ParseValue(ref reader);
                hasPayload = true;
            }
            else
            {
                return false;
            }
        }

        return false;
    }

    private static bool TryReadFastStagedDispatch(ref Utf8JsonReader reader, out StagedDispatchIntentV1? staged)
    {
        staged = null;
        if (reader.TokenType != JsonTokenType.StartObject)
        {
            return false;
        }

        string? jobName = null;
        bool hasJobVersion = false;
        int jobVersion = 0;
        bool hasRequest = false;
        object? request = null;
        string? requestSchemaId = null;
        string? operationKey = null;
        string? deadlineUtc = null;
        string? fairnessKey = null;
        string? pool = null;

        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
            {
                if (jobName is null || !hasJobVersion || !hasRequest || requestSchemaId is null || operationKey is null || deadlineUtc is null)
                {
                    return false;
                }

                var parsed = new StagedDispatchIntentV1
                {
                    JobName = jobName,
                    JobVersion = jobVersion,
                    Request = request,
                    RequestSchemaId = requestSchemaId,
                    OperationKey = operationKey,
                    DeadlineUtc = deadlineUtc,
                    FairnessKey = fairnessKey,
                    Pool = pool,
                };
                ((IJsonOnDeserialized)parsed).OnDeserialized();
                staged = parsed;
                return true;
            }

            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                return false;
            }

            if (reader.ValueTextEquals("jobName"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                jobName = reader.GetString();
            }
            else if (reader.ValueTextEquals("jobVersion"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out jobVersion))
                {
                    return false;
                }

                hasJobVersion = true;
            }
            else if (reader.ValueTextEquals("request"u8))
            {
                if (!reader.Read())
                {
                    return false;
                }

                request = reader.TokenType == JsonTokenType.Null ? null : JsonElement.ParseValue(ref reader);
                hasRequest = true;
            }
            else if (reader.ValueTextEquals("requestSchemaId"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                requestSchemaId = reader.GetString();
            }
            else if (reader.ValueTextEquals("operationKey"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                operationKey = reader.GetString();
            }
            else if (reader.ValueTextEquals("deadlineUtc"u8))
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.String)
                {
                    return false;
                }

                deadlineUtc = reader.GetString();
            }
            else if (reader.ValueTextEquals("fairnessKey"u8))
            {
                if (!reader.Read())
                {
                    return false;
                }

                if (reader.TokenType == JsonTokenType.Null)
                {
                    fairnessKey = null;
                }
                else if (reader.TokenType == JsonTokenType.String)
                {
                    fairnessKey = reader.GetString();
                }
                else
                {
                    return false;
                }
            }
            else if (reader.ValueTextEquals("pool"u8))
            {
                if (!reader.Read())
                {
                    return false;
                }

                if (reader.TokenType == JsonTokenType.Null)
                {
                    pool = null;
                }
                else if (reader.TokenType == JsonTokenType.String)
                {
                    pool = reader.GetString();
                }
                else
                {
                    return false;
                }
            }
            else
            {
                return false;
            }
        }

        return false;
    }

    private static bool TryReadFastLoops(ref Utf8JsonReader reader, out IReadOnlyDictionary<string, int>? loops)
    {
        loops = null;
        if (reader.TokenType != JsonTokenType.StartObject)
        {
            return false;
        }

        Dictionary<string, int>? dict = null;
        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
            {
                loops = dict is null ? SharedEmptyLoops : dict;
                return true;
            }

            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                return false;
            }

            string key = reader.GetString()!;
            if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out int val))
            {
                return false;
            }

            dict ??= new Dictionary<string, int>(StringComparer.Ordinal);
            dict[key] = val;
        }

        return false;
    }

    private static bool TryWriteFastStepExecuteRequest(
        IBufferWriter<byte> bufferWriter,
        StepExecutionRequest request,
        string effectScope,
        string leaseToken,
        int attemptNumber,
        string? traceparent,
        string? tracestate,
        JsonElement? preParsedInput,
        IReadOnlyList<HandlerMemoEntryV1>? memoSnapshot,
        StepContinuationContextV1? continuationContext)
    {
        if (memoSnapshot is not null ||
            (traceparent is { Length: 0 }) ||
            string.IsNullOrWhiteSpace(request.Address.Tenant) ||
            string.IsNullOrWhiteSpace(effectScope) ||
            string.IsNullOrWhiteSpace(leaseToken) ||
            string.IsNullOrWhiteSpace(request.Executable.Job.Name) ||
            string.IsNullOrWhiteSpace(request.OperationKey))
        {
            return false;
        }

        JsonElement contStatePayload = default;
        if (continuationContext is not null)
        {
            if (continuationContext.ActivationInputs is not null ||
                string.IsNullOrWhiteSpace(continuationContext.WorkflowName) ||
                string.IsNullOrWhiteSpace(continuationContext.Scope) ||
                string.IsNullOrWhiteSpace(continuationContext.DeploymentId) ||
                continuationContext.GraphDigest is not { Length: >= 64 } ||
                string.IsNullOrWhiteSpace(continuationContext.CurrentNode) ||
                continuationContext.LoopIterations is null ||
                continuationContext.CurrentState is not { Encoding: "inline", Digest.Length: >= 71, Payload: JsonElement stateEl } ||
                string.IsNullOrWhiteSpace(continuationContext.CurrentState.SchemaId))
            {
                return false;
            }

            contStatePayload = stateEl;
        }

        Utf8JsonWriter? writer = reusableJsonWriter;
        reusableJsonWriter = null;
        if (writer is null)
        {
            writer = new Utf8JsonWriter(bufferWriter);
        }
        else
        {
            writer.Reset(bufferWriter);
        }

        try
        {
            Span<byte> scratch = stackalloc byte[36];
            writer.WriteStartObject();
            writer.WriteString("protocolVersion"u8, "1.0"u8);
            writer.WriteString("tenant"u8, request.Address.Tenant);
            _ = Utf8Formatter.TryFormat(request.Address.InvocationId, scratch, out _, 'N');
            writer.WriteString("invocationId"u8, scratch[..32]);
            _ = Utf8Formatter.TryFormat(request.WorkId, scratch, out _, 'D');
            writer.WriteString("workId"u8, scratch[..36]);
            writer.WriteString("effectScope"u8, effectScope);
            writer.WriteString("leaseToken"u8, leaseToken);
            writer.WriteNumber("generation"u8, (int)Math.Clamp(request.Address.Generation, 1, int.MaxValue));
            writer.WriteNumber("attempt"u8, attemptNumber);
            writer.WriteString("jobName"u8, request.Executable.Job.Name);
            writer.WriteNumber("jobVersion"u8, request.Executable.Job.Version);
            writer.WriteString("operationKey"u8, request.OperationKey);
            _ = Utf8Formatter.TryFormat(request.ExecutionDeadline.UtcDateTime, scratch, out int dtBytes, 'O');
            writer.WriteString("deadlineUtc"u8, scratch[..dtBytes]);

            if (traceparent is not null)
            {
                writer.WriteString("traceparent"u8, traceparent);
            }

            if (tracestate is not null)
            {
                writer.WriteString("tracestate"u8, tracestate);
            }

            writer.WritePropertyName("input"u8);
            if (preParsedInput is { ValueKind: not JsonValueKind.Undefined } existingInput)
            {
                existingInput.WriteTo(writer);
            }
            else if (!request.InputUtf8.IsEmpty)
            {
                writer.WriteRawValue(request.InputUtf8.Span, skipInputValidation: true);
            }
            else
            {
                writer.WriteNullValue();
            }

            if (continuationContext is not null)
            {
                var st = continuationContext.CurrentState;
                writer.WritePropertyName("continuationContext"u8);
                writer.WriteStartObject();
                writer.WriteString("workflowName"u8, continuationContext.WorkflowName);
                writer.WriteNumber("workflowVersion"u8, continuationContext.WorkflowVersion);
                writer.WriteString("scope"u8, continuationContext.Scope);
                writer.WriteString("deploymentId"u8, continuationContext.DeploymentId);
                writer.WriteString("graphDigest"u8, continuationContext.GraphDigest);
                writer.WriteString("currentNode"u8, continuationContext.CurrentNode);
                writer.WriteNumber("expectedRunRevision"u8, continuationContext.ExpectedRunRevision);

                writer.WritePropertyName("currentState"u8);
                writer.WriteStartObject();
                writer.WriteString("schemaId"u8, st.SchemaId);
                writer.WriteNumber("schemaVersion"u8, st.SchemaVersion);
                writer.WriteString("digest"u8, st.Digest);
                writer.WriteString("encoding"u8, "inline"u8);
                writer.WriteNumber("maxInlineBytes"u8, st.MaxInlineBytes);
                writer.WritePropertyName("payload"u8);
                contStatePayload.WriteTo(writer);
                writer.WriteEndObject();

                writer.WritePropertyName("loopIterations"u8);
                writer.WriteStartObject();
                if (continuationContext.LoopIterations.Count > 0)
                {
                    if (continuationContext.LoopIterations is Dictionary<string, int> concreteLoops)
                    {
                        foreach (var kv in concreteLoops)
                        {
                            writer.WriteNumber(kv.Key, kv.Value);
                        }
                    }
                    else
                    {
                        foreach (var kv in continuationContext.LoopIterations)
                        {
                            writer.WriteNumber(kv.Key, kv.Value);
                        }
                    }
                }

                writer.WriteEndObject();
                writer.WriteEndObject();
            }

            writer.WriteEndObject();
            writer.Flush();
            return true;
        }
        finally
        {
            writer.Reset();
            reusableJsonWriter = writer;
        }
    }

    private static bool IsAsciiWhitespace(ReadOnlySpan<byte> span)
    {
        for (int i = 0; i < span.Length; i++)
        {
            byte b = span[i];
            if (b is not ((byte)' ' or (byte)'\t' or (byte)'\n' or (byte)'\r'))
            {
                return false;
            }
        }

        return true;
    }

    private static JsonElement ToJsonElement(object? raw)
    {
        if (raw is JsonElement element)
        {
            return element.Clone();
        }

        return JsonSerializer.SerializeToElement(raw, WireOptions);
    }

    /// <summary>
    /// Gives the outcome of an attempt whose result is not known: a review when an effect permit is open, because the effect
    /// can have happened, and in every other case a failure that the retry policy can repeat.
    /// </summary>
    internal async ValueTask<StepExecutionOutcome> QuarantineOrFailAsync(
        StepExecutionRequest request,
        string fallbackReason,
        CancellationToken cancellationToken,
        AttemptArtifacts? attempt,
        bool retryableTransportLoss = true,
        ServerStepStore.ActiveFetchAttempt? callbacks = null)
    {
        if (callbacks is not null) await callbacks.CloseAsync();
        bool unconfirmed = await this.stepStore.HasUnconfirmedExternalEffectsAsync(
            request.Address.Tenant,
            request.Address.InvocationId,
            request.WorkId,
            cancellationToken);
        if (unconfirmed)
        {
            return new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "UnconfirmedExternalEffectPermit"),
            };
        }

        if (attempt is not null)
        {
            attempt.Retryable = retryableTransportLoss;
            attempt.ResultLost = true;
        }

        return new StepExecutionOutcome
        {
            Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: fallbackReason),
        };
    }

    internal sealed class PooledUtf8BufferWriter : IBufferWriter<byte>, IDisposable
    {
        [ThreadStatic]
        private static PooledUtf8BufferWriter? threadCachedInstance;

        private byte[]? buffer;
        private int written;
        private bool returnToPoolOnDispose;
        private bool cacheOnDispose;

        public PooledUtf8BufferWriter(int initialCapacity, bool returnToPoolOnDispose = true)
        {
            this.buffer = ArrayPool<byte>.Shared.Rent(initialCapacity);
            this.returnToPoolOnDispose = returnToPoolOnDispose;
        }

        public static PooledUtf8BufferWriter Rent(int initialCapacity, bool returnToPoolOnDispose = true)
        {
            PooledUtf8BufferWriter? cached = threadCachedInstance;
            if (cached is not null)
            {
                threadCachedInstance = null;
                cached.PrepareForReuse(initialCapacity, returnToPoolOnDispose);
                cached.cacheOnDispose = true;
                return cached;
            }

            return new PooledUtf8BufferWriter(initialCapacity, returnToPoolOnDispose)
            {
                cacheOnDispose = true,
            };
        }

        public ReadOnlyMemory<byte> WrittenMemory => this.buffer.AsMemory(0, this.written);

        public ReadOnlySpan<byte> WrittenSpan => this.buffer.AsSpan(0, this.written);

        public void MarkConfirmedConsumed() => this.returnToPoolOnDispose = true;

        public void PrepareForReuse(int initialCapacity, bool returnToPoolOnDispose)
        {
            this.written = 0;
            this.returnToPoolOnDispose = returnToPoolOnDispose;
            if (this.buffer is null)
            {
                this.buffer = ArrayPool<byte>.Shared.Rent(initialCapacity);
            }
            else if (this.buffer.Length < initialCapacity)
            {
                ArrayPool<byte>.Shared.Return(this.buffer);
                this.buffer = ArrayPool<byte>.Shared.Rent(initialCapacity);
            }
        }

        public bool TryParkReusableBuffer(int maxRetainedBytes)
        {
            if (this.buffer is { } current && current.Length <= maxRetainedBytes)
            {
                this.written = 0;
                return true;
            }

            return false;
        }

        public void Advance(int count) => this.written += count;

        public Memory<byte> GetMemory(int sizeHint = 0)
        {
            this.EnsureCapacity(sizeHint);
            return this.buffer.AsMemory(this.written);
        }

        public Span<byte> GetSpan(int sizeHint = 0)
        {
            this.EnsureCapacity(sizeHint);
            return this.buffer.AsSpan(this.written);
        }

        public void Dispose()
        {
            this.written = 0;
            if (this.buffer is { } rented)
            {
                if (this.returnToPoolOnDispose)
                {
                    if (this.cacheOnDispose && rented.Length <= 16384 && threadCachedInstance is null)
                    {
                        this.cacheOnDispose = false;
                        threadCachedInstance = this;
                        return;
                    }

                    this.buffer = null;
                    ArrayPool<byte>.Shared.Return(rented);
                }
                else
                {
                    this.buffer = null;
                }
            }

            if (this.cacheOnDispose && threadCachedInstance is null)
            {
                this.cacheOnDispose = false;
                threadCachedInstance = this;
            }
        }

        private void EnsureCapacity(int sizeHint)
        {
            int needed = Math.Max(sizeHint, 256);
            byte[] current = this.buffer!;
            if (current.Length - this.written >= needed)
            {
                return;
            }

            int nextSize = Math.Max(current.Length * 2, this.written + needed);
            byte[] grown = ArrayPool<byte>.Shared.Rent(nextSize);
            current.AsSpan(0, this.written).CopyTo(grown);
            this.buffer = grown;
            ArrayPool<byte>.Shared.Return(current);
        }
    }
}

internal static class ServerWireJson
{
    internal static readonly JsonSerializerOptions Options = CreateOptions();

    internal static readonly JsonTypeInfo<ServerJobStartRequest> ServerJobStartRequest =
        (JsonTypeInfo<ServerJobStartRequest>)Options.GetTypeInfo(typeof(ServerJobStartRequest));

    internal static JsonTypeInfo<ServerJobStatusReceipt> ServerJobStatusReceipt =>
        ServerFastStorageJsonContext.Default.ServerJobStatusReceipt;

    internal static readonly JsonTypeInfo<ServerWorkflowStartRequest> ServerWorkflowStartRequest =
        (JsonTypeInfo<ServerWorkflowStartRequest>)Options.GetTypeInfo(typeof(ServerWorkflowStartRequest));

    internal static readonly JsonTypeInfo<ServerWorkflowStartRequest[]> ServerWorkflowStartRequestArray =
        (JsonTypeInfo<ServerWorkflowStartRequest[]>)Options.GetTypeInfo(typeof(ServerWorkflowStartRequest[]));

    internal static readonly JsonTypeInfo<ServerJobStartRequest[]> ServerJobStartRequestArray =
        (JsonTypeInfo<ServerJobStartRequest[]>)Options.GetTypeInfo(typeof(ServerJobStartRequest[]));

    internal static readonly JsonTypeInfo<ServerWorkflowSnapshot> ServerWorkflowSnapshot =
        (JsonTypeInfo<ServerWorkflowSnapshot>)Options.GetTypeInfo(typeof(ServerWorkflowSnapshot));

    internal static readonly JsonTypeInfo<StepExecuteRequestV1> StepExecuteRequestV1 =
        (JsonTypeInfo<StepExecuteRequestV1>)Options.GetTypeInfo(typeof(StepExecuteRequestV1));

    internal static readonly JsonTypeInfo<StepSessionContinueV1> StepSessionContinueV1 =
        (JsonTypeInfo<StepSessionContinueV1>)Options.GetTypeInfo(typeof(StepSessionContinueV1));

    internal static readonly JsonTypeInfo<StepStreamFrameV1> StepStreamFrameV1 =
        (JsonTypeInfo<StepStreamFrameV1>)Options.GetTypeInfo(typeof(StepStreamFrameV1));

    internal static readonly JsonTypeInfo<BindingEvaluateBatchRequestV1> BindingEvaluateBatchRequestV1 =
        (JsonTypeInfo<BindingEvaluateBatchRequestV1>)Options.GetTypeInfo(typeof(BindingEvaluateBatchRequestV1));

    internal static readonly JsonTypeInfo<BindingEvaluateBatchResponseV1> BindingEvaluateBatchResponseV1 =
        (JsonTypeInfo<BindingEvaluateBatchResponseV1>)Options.GetTypeInfo(typeof(BindingEvaluateBatchResponseV1));

    internal static JsonTypeInfo<CompactStoredStateEnvelope> CompactStoredStateEnvelope =>
        ServerFastStorageJsonContext.Default.CompactStoredStateEnvelope;

    internal static JsonTypeInfo<CompactStoredStagedDispatch> CompactStoredStagedDispatch =>
        ServerFastStorageJsonContext.Default.CompactStoredStagedDispatch;

    internal static readonly JsonTypeInfo<StateEnvelopeV1> StateEnvelopeV1 =
        (JsonTypeInfo<StateEnvelopeV1>)Options.GetTypeInfo(typeof(StateEnvelopeV1));

    internal static readonly JsonTypeInfo<StagedDispatchIntentV1> StagedDispatchIntentV1 =
        (JsonTypeInfo<StagedDispatchIntentV1>)Options.GetTypeInfo(typeof(StagedDispatchIntentV1));

    internal static JsonTypeInfo<Dictionary<string, int>> DictionaryStringInt32 =>
        ServerFastStorageJsonContext.Default.DictionaryStringInt32;

    internal static JsonTypeInfo<string[]> StringArray =>
        ServerFastStorageJsonContext.Default.StringArray;

    private static JsonSerializerOptions CreateOptions()
    {
        var options = new JsonSerializerOptions(ContractsJson.Options)
        {
            WriteIndented = false,
            TypeInfoResolver = JsonTypeInfoResolver.Combine(
                ServerExecuteJsonContext.Default,
                ContractsJson.Options.TypeInfoResolver ?? new DefaultJsonTypeInfoResolver()),
        };
        return options;
    }
}

[JsonSourceGenerationOptions(
    GenerationMode = JsonSourceGenerationMode.Default,
    WriteIndented = false,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    RespectNullableAnnotations = true)]
[JsonSerializable(typeof(ServerJobStatusReceipt))]
[JsonSerializable(typeof(ScopedLeaseTokenClaims))]
[JsonSerializable(typeof(CompactStoredStateEnvelope))]
[JsonSerializable(typeof(CompactStoredStagedDispatch))]
[JsonSerializable(typeof(Dictionary<string, int>))]
[JsonSerializable(typeof(string[]))]
[JsonSerializable(typeof(JsonElement))]
internal sealed partial class ServerFastStorageJsonContext : JsonSerializerContext;

[JsonSourceGenerationOptions(
    GenerationMode = JsonSourceGenerationMode.Metadata,
    WriteIndented = false,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    RespectNullableAnnotations = true)]
[JsonSerializable(typeof(ServerWorkflowStartRequest))]
[JsonSerializable(typeof(ServerWorkflowStartRequest[]))]
[JsonSerializable(typeof(ServerWorkflowSnapshot))]
[JsonSerializable(typeof(IReadOnlyList<ServerWorkflowSnapshot>))]
[JsonSerializable(typeof(ServerWorkflowSignalRequest))]
[JsonSerializable(typeof(ServerWorkflowSignalWithStartRequest))]
[JsonSerializable(typeof(ServerWorkflowPauseRequest))]
[JsonSerializable(typeof(ServerWorkflowResumeRequest))]
[JsonSerializable(typeof(ServerWorkflowRestartRequest))]
[JsonSerializable(typeof(ServerJobStartRequest))]
[JsonSerializable(typeof(ServerJobStartRequest[]))]
[JsonSerializable(typeof(ServerJobStatusReceipt))]
[JsonSerializable(typeof(ServerRegisterDeploymentRequest))]
[JsonSerializable(typeof(ServerDeploymentStatus))]
[JsonSerializable(typeof(IReadOnlyList<ServerDeploymentStatus>))]
[JsonSerializable(typeof(List<ServerDeploymentStatus>))]
[JsonSerializable(typeof(ServerMemoWriteRequest))]
[JsonSerializable(typeof(ServerAwakeableCreateRequest))]
[JsonSerializable(typeof(ServerAwakeableResolveRequest))]
[JsonSerializable(typeof(ServerAwakeableRejectRequest))]
[JsonSerializable(typeof(ScopedLeaseTokenClaims))]
[JsonSerializable(typeof(BindingEvaluateBatchRequestV1))]
[JsonSerializable(typeof(BindingEvaluateBatchResponseV1))]
[JsonSerializable(typeof(BindingEvaluateItemV1))]
[JsonSerializable(typeof(BindingEvaluateItemV1[]))]
[JsonSerializable(typeof(BindingEvaluateResultV1))]
[JsonSerializable(typeof(StepExecuteRequestV1))]
[JsonSerializable(typeof(StepSessionContinueV1))]
[JsonSerializable(typeof(StepStreamFrameV1))]
[JsonSerializable(typeof(StepCompletedFrameV1))]
[JsonSerializable(typeof(StepHeartbeatFrameV1))]
[JsonSerializable(typeof(StepMemoFrameV1))]
[JsonSerializable(typeof(StepYieldFrameV1))]
[JsonSerializable(typeof(SpeculativeContinuationV1))]
[JsonSerializable(typeof(StagedDispatchIntentV1))]
[JsonSerializable(typeof(StateEnvelopeV1))]
[JsonSerializable(typeof(StepContinuationContextV1))]
[JsonSerializable(typeof(HandlerMemoEntryV1))]
[JsonSerializable(typeof(WorkflowInferenceEvidenceV1))]
[JsonSerializable(typeof(OperationCallbackRequestV1))]
[JsonSerializable(typeof(OperationCallbackResponseV1))]
[JsonSerializable(typeof(EffectAuthorizeRequestV1))]
[JsonSerializable(typeof(EffectAuthorizeResponseV1))]
[JsonSerializable(typeof(EffectObserveRequestV1))]
[JsonSerializable(typeof(EffectObserveResponseV1))]
[JsonSerializable(typeof(HandlerDiscoveryManifestV1))]
[JsonSerializable(typeof(HandlerWorkflowStartDescriptorV1))]
[JsonSerializable(typeof(ServerWorkflowRuntime.DispatchedGrantPayload))]
[JsonSerializable(typeof(CompactStoredStateEnvelope))]
[JsonSerializable(typeof(CompactStoredStagedDispatch))]
[JsonSerializable(typeof(Dictionary<string, int>))]
[JsonSerializable(typeof(string[]))]
[JsonSerializable(typeof(JsonElement))]
internal sealed partial class ServerExecuteJsonContext : JsonSerializerContext;
