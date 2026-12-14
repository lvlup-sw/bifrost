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

namespace Bifrost.Server;

/// <summary>
/// Push HTTP/2 <see cref="IStepExecutor"/> executing leased workflow steps and standalone jobs over the
/// <c>bifrost.handler.v1</c> NDJSON response-streaming protocol (<c>POST /bifrost/v1/steps:execute</c>).
/// </summary>
public sealed class HttpStepExecutor : IStepExecutor, IDisposable
{
    private static readonly MediaTypeWithQualityHeaderValue NdjsonAcceptHeader = new("application/x-ndjson");
    private static readonly MediaTypeHeaderValue JsonContentTypeHeader = new("application/json");

    [ThreadStatic]
    private static Utf8JsonWriter? reusableJsonWriter;

    private static JsonSerializerOptions WireOptions => ServerWireJson.Options;

    private static ReadOnlySpan<byte> Utf8Bom => [0xEF, 0xBB, 0xBF];

    private readonly HttpClient httpClient;
    private readonly bool ownsHttpClient;
    private readonly IServerHandlerEndpointResolver endpointResolver;
    private readonly ServerStepStore stepStore;
    private readonly ServerLeaseTokenCodec tokenCodec;
    private readonly ConcurrentDictionary<Uri, Uri> executeUris = new();
    private readonly ConcurrentDictionary<(string Name, int Version), string> jobKeys = new();
    private readonly ConcurrentDictionary<Guid, SpeculativeContinuationV1> speculativeContinuations = new();
    private readonly ConcurrentDictionary<Guid, WorkflowInferenceEvidenceV1> inferenceEvidence = new();
    private readonly Lock heartbeatGate = new();
    private readonly Dictionary<Guid, Dictionary<CancellationTokenSource, DateTimeOffset>> latestHeartbeats = new();
    private readonly ConcurrentDictionary<CancellationTokenSource, ActiveStreamEntry> activeStreams = new(concurrencyLevel: 64, capacity: 256);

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
        ServerLeaseTokenCodec tokenCodec)
    {
        ArgumentNullException.ThrowIfNull(httpClient);
        ArgumentNullException.ThrowIfNull(endpointResolver);
        ArgumentNullException.ThrowIfNull(stepStore);
        ArgumentNullException.ThrowIfNull(tokenCodec);
        this.httpClient = httpClient;
        this.ownsHttpClient = ownsHttpClient;
        this.endpointResolver = endpointResolver;
        this.stepStore = stepStore;
        this.tokenCodec = tokenCodec;
    }

    /// <summary>Attempts to consume a speculative <c>B1</c> continuation returned by the worker for <paramref name="workId"/>.</summary>
    /// <param name="workId">The completed allocator work identifier.</param>
    /// <param name="continuation">The speculative continuation when available.</param>
    /// <returns><see langword="true"/> if a speculative continuation was captured for <paramref name="workId"/>.</returns>
    public bool TryTakeSpeculativeContinuation(Guid workId, out SpeculativeContinuationV1? continuation) =>
        this.speculativeContinuations.TryRemove(workId, out continuation);

    /// <summary>Attempts to consume <see cref="WorkflowInferenceEvidenceV1"/> returned by the worker for <paramref name="workId"/>.</summary>
    /// <param name="workId">The completed allocator work identifier.</param>
    /// <param name="evidence">The inference evidence when available.</param>
    /// <returns><see langword="true"/> if inference evidence was captured for <paramref name="workId"/>.</returns>
    public bool TryTakeInferenceEvidence(Guid workId, out WorkflowInferenceEvidenceV1? evidence) =>
        this.inferenceEvidence.TryRemove(workId, out evidence);

    internal ServerStepStore StepStore => this.stepStore;

    /// <summary>
    /// Gets or sets a measurement seam (#533 T-00): when set, a step runs through this delegate in process, with no
    /// HTTP call, lease token or NDJSON frame. It returns the step result and the speculative continuation.
    /// </summary>
    internal Func<StepExecutionRequest, StepContinuationContextV1?, JsonElement?, (JsonElement Result, SpeculativeContinuationV1? Continuation)>? InProcessHandler { get; set; }

    /// <summary>
    /// A recovered lease may reuse the work ID while the previous HTTP response is still in flight.
    /// Keep the runtime's continuation and retry decision with the attempt that received them.
    /// Only public executor calls publish results through the work-ID lookup API.
    /// </summary>
    internal sealed class AttemptArtifacts
    {
        internal SpeculativeContinuationV1? Continuation { get; set; }

        internal bool Retryable { get; set; }

        internal void Reset()
        {
            this.Continuation = null;
            this.Retryable = false;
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
            var entry = pair.Value;
            if (string.Equals(entry.Tenant, tenant, StringComparison.Ordinal) &&
                string.Equals(entry.Scope, scope, StringComparison.Ordinal) &&
                entry.Generation <= maxSupersededGeneration)
            {
                try
                {
                    pair.Key.Cancel();
                    cancelled++;
                }
                catch (ObjectDisposedException)
                {
                }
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
            cancellationToken,
            hydratePriorMemos: false);

    /// <summary>
    /// Executes <paramref name="request"/> with explicit attempt ordinal, deployment pinning, and optional
    /// <c>B1</c> <see cref="StepContinuationContextV1"/>.
    /// </summary>
    /// <param name="request">The leased step execution request.</param>
    /// <param name="attemptNumber">The 1-based attempt ordinal; attempts greater than 1 hydrate <c>MemoSnapshot</c> inline.</param>
    /// <param name="deploymentId">Optional pinned deployment identifier.</param>
    /// <param name="continuationContext">Optional workflow cursor context for <c>B1</c> speculative continuation evaluation.</param>
    /// <param name="cancellationToken">Lease-bounded cancellation token; cancellation aborts the HTTP/2 stream.</param>
    /// <param name="hydratePriorMemos">When <see langword="true"/>, loads committed sub-step memos even on the first attempt of a resumed or restarted generation.</param>
    /// <returns>The terminal, yielded, or quarantined step execution outcome.</returns>
    public ValueTask<StepExecutionOutcome> ExecuteCoreAsync(
        StepExecutionRequest request,
        int attemptNumber,
        string? deploymentId,
        StepContinuationContextV1? continuationContext,
        CancellationToken cancellationToken = default,
        bool hydratePriorMemos = false)
    {
        ArgumentNullException.ThrowIfNull(request);
        return this.ExecuteCoreInternalAsync(
            request,
            attemptNumber,
            deploymentId,
            continuationContext,
            preParsedInput: null,
            checkSuccessInWorkflowLane: false,
            attempt: null,
            cancellationToken,
            hydratePriorMemos);
    }

    /// <summary>
    /// Only the workflow runtime may defer a successful completion's permit check. It checks inside
    /// the fenced lane transition or before applying a fallback. Every other outcome is checked here.
    /// </summary>
    internal async ValueTask<StepExecutionOutcome> ExecuteCoreInternalAsync(
        StepExecutionRequest request,
        int attemptNumber,
        string? deploymentId,
        StepContinuationContextV1? continuationContext,
        JsonElement? preParsedInput,
        bool checkSuccessInWorkflowLane,
        AttemptArtifacts? attempt,
        CancellationToken cancellationToken = default,
        bool hydratePriorMemos = false,
        string? preFormattedEffectScope = null)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentOutOfRangeException.ThrowIfLessThan(attemptNumber, 1);

        if (this.InProcessHandler is { } inProcess)
        {
            var (inProcessResult, inProcessContinuation) = inProcess(request, continuationContext, preParsedInput);
            if (attempt is not null)
            {
                attempt.Continuation = inProcessContinuation;
            }
            else if (inProcessContinuation is not null)
            {
                this.speculativeContinuations[request.WorkId] = inProcessContinuation;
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
        Uri baseUri = this.endpointResolver.ResolveEndpoint(request.Address.Tenant, deploymentId, jobKey);
        Uri executeUri = this.executeUris.GetOrAdd(baseUri, static b => new Uri(b, "/bifrost/v1/steps:execute"));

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

        string leaseToken = this.tokenCodec.Mint(new ScopedLeaseTokenClaims
        {
            Tenant = request.Address.Tenant,
            Scope = request.Address.Scope,
            EffectScope = effectScope,
            InvocationId = request.Address.InvocationId,
            WorkId = request.WorkId,
            LeaseId = request.LeaseId,
            Generation = request.Address.Generation,
            ExpiresAtUtc = request.ExecutionDeadline,
        });

        using var activity = BifrostServerTelemetry.StartOutboundActivity("bifrost.server.step.execute");
        activity?.SetTag("bifrost.invocation.id", request.Address.InvocationId);
        activity?.SetTag("bifrost.work.id", request.WorkId);
        activity?.SetTag("bifrost.job", jobKey);
        activity?.SetTag("bifrost.attempt", attemptNumber);

        using var httpRequest = new HttpRequestMessage(HttpMethod.Post, executeUri)
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        httpRequest.Headers.Accept.Add(NdjsonAcceptHeader);
        BifrostServerTelemetry.InjectTraceContext(httpRequest, activity, out string? traceparent, out string? tracestate);

        using var pooledBody = new PooledUtf8BufferWriter(4096, returnToPoolOnDispose: false);
        if (!TryWriteFastStepExecuteRequest(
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

        httpRequest.Content = new ReadOnlyMemoryContent(pooledBody.WrittenMemory);
        httpRequest.Content.Headers.ContentType = JsonContentTypeHeader;

        using var streamCts = cancellationToken.CanBeCanceled
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken)
            : new CancellationTokenSource();
        var streamToken = streamCts.Token;
        bool hasHeartbeat = false;
        this.activeStreams[streamCts] = new ActiveStreamEntry(
            request.Address.Tenant,
            request.Address.Scope,
            request.Address.Generation);

        try
        {
            using var response = await this.httpClient.SendAsync(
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
                    retryableStatus);
            }

            pooledBody.MarkConfirmedConsumed();

            await using var stream = await response.Content.ReadAsStreamAsync(streamToken);
            using var cancellationRegistration = streamToken.Register(static s => ((Stream)s!).Close(), stream);
            byte[] readBuffer = ArrayPool<byte>.Shared.Rent(4096);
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
                                frame = JsonSerializer.Deserialize(lineSpan, ServerWireJson.StepStreamFrameV1)
                                    ?? throw new InvalidOperationException("Handler returned a null NDJSON frame.");
                                haveLine = true;
                            }
                            else
                            {
                                continue;
                            }
                        }
                        else if (eof)
                        {
                            ReadOnlySpan<byte> tailSpan = readBuffer.AsSpan(bufStart, bufLen);
                            bufStart = 0;
                            bufLen = 0;
                            if (!tailSpan.IsEmpty && tailSpan[^1] == (byte)'\r')
                            {
                                tailSpan = tailSpan[..^1];
                            }

                            if (!IsAsciiWhitespace(tailSpan))
                            {
                                frame = JsonSerializer.Deserialize(tailSpan, ServerWireJson.StepStreamFrameV1)
                                    ?? throw new InvalidOperationException("Handler returned a null NDJSON frame.");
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
                            bufLen += bytesRead;
                        }

                        continue;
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

                                    streams[streamCts] = hbTime;
                                    hasHeartbeat = true;
                                }
                            }

                            break;

                        case StepMemoFrameV1 memo:
                            JsonElement memoElement = ToJsonElement(memo.Value);
                            var (fenceStatus, _, _) = await this.stepStore.WriteFencedMemoAsync(
                                leaseToken,
                                request.Address.Tenant,
                                effectScope,
                                memo.StepKey,
                                memo.SchemaId,
                                memoElement,
                                cancellationToken);
                            if (fenceStatus != LeaseFenceStatus.Applied)
                            {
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
                            if ((!checkSuccessInWorkflowLane || completed.Outcome != StepAttemptOutcomeKindV1.Succeeded) &&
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

                            if (attempt is not null)
                            {
                                attempt.Continuation = completed.SpeculativeContinuation;
                                attempt.Retryable = completed.Outcome != StepAttemptOutcomeKindV1.Succeeded && completed.Retryable == true;
                            }
                            else
                            {
                                if (completed.InferenceEvidence is not null)
                                {
                                    this.inferenceEvidence[request.WorkId] = completed.InferenceEvidence;
                                }

                                if (completed.SpeculativeContinuation is not null)
                                {
                                    this.speculativeContinuations[request.WorkId] = completed.SpeculativeContinuation;
                                }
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

            return await this.QuarantineOrFailAsync(request, "TruncatedHandlerStream", cancellationToken, attempt);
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
            return await this.QuarantineOrFailAsync(request, error.GetType().Name, CancellationToken.None, attempt);
        }
        finally
        {
            this.activeStreams.TryRemove(streamCts, out _);
            if (hasHeartbeat)
            {
                lock (this.heartbeatGate)
                {
                    var streams = this.latestHeartbeats[request.WorkId];
                    streams.Remove(streamCts);
                    if (streams.Count == 0)
                    {
                        this.latestHeartbeats.Remove(request.WorkId);
                    }
                }
            }
        }
    }

    /// <summary>
    /// A work ID can have overlapping leases during recovery. The linked cancellation source
    /// identifies the actual HTTP stream, even when the caller reuses the request.
    /// </summary>
    private readonly record struct ActiveStreamEntry(string Tenant, string Scope, long Generation);

    /// <inheritdoc/>
    public void Dispose()
    {
        if (this.ownsHttpClient)
        {
            this.httpClient.Dispose();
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
        using var pooled = new PooledUtf8BufferWriter(512, returnToPoolOnDispose: true);
        SerializeToBuffer(pooled, value, typeInfo);
        return Encoding.UTF8.GetString(pooled.WrittenSpan);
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
            if (preParsedInput is { } existingInput)
            {
                existingInput.WriteTo(writer);
            }
            else
            {
                using var doc = JsonDocument.Parse(request.InputUtf8);
                doc.RootElement.WriteTo(writer);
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
                foreach (var kv in continuationContext.LoopIterations)
                {
                    writer.WriteNumber(kv.Key, kv.Value);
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

    private async ValueTask<StepExecutionOutcome> QuarantineOrFailAsync(
        StepExecutionRequest request,
        string fallbackReason,
        CancellationToken cancellationToken,
        AttemptArtifacts? attempt,
        bool retryableTransportLoss = true)
    {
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
        }

        return new StepExecutionOutcome
        {
            Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: fallbackReason),
        };
    }

    internal sealed class PooledUtf8BufferWriter : IBufferWriter<byte>, IDisposable
    {
        private byte[]? buffer;
        private int written;
        private bool returnToPoolOnDispose;

        public PooledUtf8BufferWriter(int initialCapacity, bool returnToPoolOnDispose = true)
        {
            this.buffer = ArrayPool<byte>.Shared.Rent(initialCapacity);
            this.returnToPoolOnDispose = returnToPoolOnDispose;
        }

        public ReadOnlyMemory<byte> WrittenMemory => this.buffer.AsMemory(0, this.written);

        public ReadOnlySpan<byte> WrittenSpan => this.buffer.AsSpan(0, this.written);

        public void MarkConfirmedConsumed() => this.returnToPoolOnDispose = true;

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
            if (this.buffer is { } rented)
            {
                this.buffer = null;
                if (this.returnToPoolOnDispose)
                {
                    ArrayPool<byte>.Shared.Return(rented);
                }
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

    internal static readonly JsonTypeInfo<ServerWorkflowSnapshot> ServerWorkflowSnapshot =
        (JsonTypeInfo<ServerWorkflowSnapshot>)Options.GetTypeInfo(typeof(ServerWorkflowSnapshot));

    internal static readonly JsonTypeInfo<StepExecuteRequestV1> StepExecuteRequestV1 =
        (JsonTypeInfo<StepExecuteRequestV1>)Options.GetTypeInfo(typeof(StepExecuteRequestV1));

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

    internal static readonly JsonTypeInfo<CompactStoredCheckpointEntry> CompactStoredCheckpointEntry =
        (JsonTypeInfo<CompactStoredCheckpointEntry>)Options.GetTypeInfo(typeof(CompactStoredCheckpointEntry));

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
[JsonSerializable(typeof(ServerWorkflowSnapshot))]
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
[JsonSerializable(typeof(EffectAuthorizeRequestV1))]
[JsonSerializable(typeof(EffectAuthorizeResponseV1))]
[JsonSerializable(typeof(EffectObserveRequestV1))]
[JsonSerializable(typeof(EffectObserveResponseV1))]
[JsonSerializable(typeof(HandlerDiscoveryManifestV1))]
[JsonSerializable(typeof(ServerWorkflowRuntime.DispatchedGrantPayload))]
[JsonSerializable(typeof(CompactStoredStateEnvelope))]
[JsonSerializable(typeof(CompactStoredStagedDispatch))]
[JsonSerializable(typeof(CompactStoredCheckpointEntry))]
[JsonSerializable(typeof(Dictionary<string, int>))]
[JsonSerializable(typeof(string[]))]
[JsonSerializable(typeof(JsonElement))]
internal sealed partial class ServerExecuteJsonContext : JsonSerializerContext;
