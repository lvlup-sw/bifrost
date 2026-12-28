// =============================================================================
// <copyright file="HandlerAttemptContext.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.IO.Pipelines;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Buffers;
using Bifrost.Client;
using Bifrost.Concurrency;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Conventions;

namespace Bifrost.Server.Sdk;

/// <summary>
/// Execution context passed to remote Handler SDK job and workflow step handlers over <c>bifrost.handler.v1</c>,
/// providing zero-read retry memo replay, lease-fenced sub-step memoization, pre-authorized external effect permits,
/// heartbeats, lease yields, and <c>B1</c> speculative continuation piggybacking.
/// </summary>
public sealed partial class HandlerAttemptContext
{
    private static JsonSerializerOptions WireOptions => SdkWireJson.Options;

    private readonly HttpClient? serverClient;
    private readonly Uri? serverBaseUri;
    private readonly string serverApiPrefix;
    private readonly Func<StepStreamFrameV1, CancellationToken, ValueTask>? streamWriter;
    private readonly AttemptFrames? responseWriter;
    private readonly IReadOnlyList<HandlerMemoEntryV1>? initialMemoSnapshot;
    private readonly bool allowUnacknowledgedStreamMemos;
    private readonly string? rawDeadlineUtc;
    private readonly long fallbackCreatedUtcTicks;
    private object? boxedDeadlineUtc;
    private IRemoteAttemptStepMemoizer? memoizer;
    private WorkflowInferenceEvidenceV1? inferenceEvidence;
    private SpeculativeContinuationV1? speculativeContinuation;

    /// <summary>Initializes a new instance of the <see cref="HandlerAttemptContext"/> class.</summary>
    /// <param name="request">The inbound <c>steps:execute</c> wire request.</param>
    /// <param name="memoizer">The attempt-scoped remote step memoizer.</param>
    /// <param name="serverClient">Optional HTTP/2 client targeting <c>Bifrost.Server</c>.</param>
    /// <param name="serverBaseUri">Optional base URI of <c>Bifrost.Server</c> for unary callbacks.</param>
    /// <param name="streamWriter">Optional callback writing frames onto the active NDJSON response stream.</param>
    /// <param name="serverApiPrefix">Relative API prefix where <c>Bifrost.Server</c> is mounted (defaults to <c>bifrost/v1</c>).</param>
    public HandlerAttemptContext(
        StepExecuteRequestV1 request,
        IRemoteAttemptStepMemoizer memoizer,
        HttpClient? serverClient = null,
        Uri? serverBaseUri = null,
        Func<StepStreamFrameV1, CancellationToken, ValueTask>? streamWriter = null,
        string serverApiPrefix = "bifrost/v1")
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(memoizer);
        ArgumentException.ThrowIfNullOrWhiteSpace(serverApiPrefix);

        this.operations = request.OperationPolicy is null ? null : new MeteredOperations(request.MemoSnapshot);
        this.Tenant = request.Tenant;
        this.InvocationId = request.InvocationId;
        this.WorkId = request.WorkId;
        this.EffectScope = request.EffectScope;
        this.LeaseToken = request.LeaseToken;
        this.Generation = request.Generation;
        this.Attempt = request.Attempt;
        this.JobName = request.JobName;
        this.JobVersion = request.JobVersion;
        this.OperationKey = request.OperationKey;
        this.rawDeadlineUtc = request.DeadlineUtc;
        this.fallbackCreatedUtcTicks = string.IsNullOrEmpty(request.DeadlineUtc) ? DateTimeOffset.UtcNow.UtcTicks : 0;
        this.ContinuationContext = request.ContinuationContext;
        this.memoizer = memoizer;
        this.serverClient = serverClient;
        this.serverBaseUri = serverBaseUri;
        this.serverApiPrefix = serverApiPrefix;
        this.streamWriter = streamWriter;
    }

    internal HandlerAttemptContext(
        StepExecuteRequestV1 request,
        BifrostHandlerSdkOptions options,
        HttpClient? serverClient,
        Uri? serverBaseUri,
        AttemptFrames responseWriter, CancellationToken streamCancellation = default)
    {
        this.operations = request.OperationPolicy is null ? null : new MeteredOperations(request.MemoSnapshot);
        this.Tenant = request.Tenant;
        this.InvocationId = request.InvocationId;
        this.WorkId = request.WorkId;
        this.EffectScope = request.EffectScope;
        this.LeaseToken = request.LeaseToken;
        this.Generation = request.Generation;
        this.Attempt = request.Attempt;
        this.JobName = request.JobName;
        this.JobVersion = request.JobVersion;
        this.OperationKey = request.OperationKey;
        this.rawDeadlineUtc = request.DeadlineUtc;
        this.fallbackCreatedUtcTicks = string.IsNullOrEmpty(request.DeadlineUtc) ? DateTimeOffset.UtcNow.UtcTicks : 0;
        this.ContinuationContext = request.ContinuationContext;
        this.initialMemoSnapshot = request.MemoSnapshot;
        this.allowUnacknowledgedStreamMemos = options.AllowUnacknowledgedStreamMemos;
        this.serverClient = serverClient;
        this.serverBaseUri = serverBaseUri;
        this.serverApiPrefix = options.ServerApiPrefix;
        this.streamCancellation = streamCancellation;
        this.responseWriter = responseWriter;
    }

    /// <summary>Gets the authoritative tenant identifier.</summary>
    public string Tenant { get; }

    /// <summary>Gets the invocation identifier.</summary>
    public string InvocationId { get; }

    /// <summary>Gets the allocator work identifier.</summary>
    public string WorkId { get; }

    /// <summary>Gets the invariant visit effect scope preserved across retries.</summary>
    public string EffectScope { get; }

    /// <summary>Gets the scoped lease token fencing all memo and effect callbacks.</summary>
    public string LeaseToken { get; }

    /// <summary>Gets the fenced workflow or job generation.</summary>
    public int Generation { get; }

    /// <summary>Gets the 1-based attempt ordinal.</summary>
    public int Attempt { get; }

    /// <summary>Gets the catalog job name.</summary>
    public string JobName { get; }

    /// <summary>Gets the catalog job version.</summary>
    public int JobVersion { get; }

    /// <summary>Gets the idempotent operation key.</summary>
    public string OperationKey { get; }

    /// <summary>Gets the UTC lease execution deadline.</summary>
    public DateTimeOffset DeadlineUtc =>
        (DateTimeOffset)LazyInitializer.EnsureInitialized(
            ref this.boxedDeadlineUtc,
            () => (object)ParseDeadlineUtc(this.rawDeadlineUtc, this.fallbackCreatedUtcTicks))!;

    /// <summary>Gets the optional workflow cursor context for <c>B1</c> speculative continuation evaluation.</summary>
    public StepContinuationContextV1? ContinuationContext { get; }

    /// <summary>Gets the attempt-scoped remote step memoizer.</summary>
    public IRemoteAttemptStepMemoizer StepMemoizer =>
        this.memoizer ?? LazyInitializer.EnsureInitialized(ref this.memoizer, this.CreateMemoizer)!;

    /// <summary>Gets the inference evidence attached to this attempt, if reported.</summary>
    public WorkflowInferenceEvidenceV1? InferenceEvidence => this.inferenceEvidence;

    /// <summary>Gets the speculative <c>B1</c> continuation attached to this attempt, if computed.</summary>
    public SpeculativeContinuationV1? SpeculativeContinuation => this.speculativeContinuation;

    /// <summary>
    /// Executes or replays a deterministic sub-step keyed by <c>(Tenant, EffectScope, stepKey)</c> using reflection JSON serialization.
    /// </summary>
    /// <typeparam name="T">The sub-step return type.</typeparam>
    /// <param name="stepKey">The unique sub-step key within this handler.</param>
    /// <param name="action">The sub-step action invoked only on cache miss.</param>
    /// <param name="schemaId">Optional portable schema identifier.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The replayed or newly computed sub-step value.</returns>
    public async ValueTask<T> RunAsync<T>(
        string stepKey,
        Func<CancellationToken, ValueTask<T>> action,
        string? schemaId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stepKey);
        ArgumentNullException.ThrowIfNull(action);

        this.operations?.Bind(stepKey, metered: false);
        var key = new RemoteAttemptStepKey
        {
            Tenant = this.Tenant,
            EffectScope = this.EffectScope,
            StepKey = stepKey,
        };

        var existing = await this.StepMemoizer.TryReadAsync(key, schemaId, cancellationToken);
        if (existing is { } cached)
        {
            return DeserializeValue<T>(cached);
        }

        T computed = await action(cancellationToken);
        JsonElement serialized = JsonSerializer.SerializeToElement(computed, WireOptions);
        JsonElement committed = await this.StepMemoizer.StoreIfAbsentAsync(key, serialized, schemaId, cancellationToken);
        return DeserializeValue<T>(committed);
    }

    /// <summary>
    /// Executes or replays a deterministic sub-step keyed by <c>(Tenant, EffectScope, stepKey)</c> using source-generated <paramref name="typeInfo"/>.
    /// </summary>
    /// <typeparam name="T">The sub-step return type.</typeparam>
    /// <param name="stepKey">The unique sub-step key within this handler.</param>
    /// <param name="typeInfo">The source-generated JSON type metadata.</param>
    /// <param name="action">The sub-step action invoked only on cache miss.</param>
    /// <param name="schemaId">Optional portable schema identifier.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The replayed or newly computed sub-step value.</returns>
    public async ValueTask<T> RunAsync<T>(
        string stepKey,
        JsonTypeInfo<T> typeInfo,
        Func<CancellationToken, ValueTask<T>> action,
        string? schemaId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stepKey);
        ArgumentNullException.ThrowIfNull(typeInfo);
        ArgumentNullException.ThrowIfNull(action);

        this.operations?.Bind(stepKey, metered: false);
        var key = new RemoteAttemptStepKey
        {
            Tenant = this.Tenant,
            EffectScope = this.EffectScope,
            StepKey = stepKey,
        };

        var existing = await this.StepMemoizer.TryReadAsync(key, schemaId, cancellationToken);
        if (existing is { } cached)
        {
            return cached.ValueKind == JsonValueKind.Null
                ? default!
                : cached.Deserialize(typeInfo)
                    ?? throw new InvalidOperationException($"Memoized step '{stepKey}' deserialized to null.");
        }

        T computed = await action(cancellationToken);
        JsonElement serialized = JsonSerializer.SerializeToElement(computed, typeInfo);
        JsonElement committed = await this.StepMemoizer.StoreIfAbsentAsync(key, serialized, schemaId, cancellationToken);
        return committed.ValueKind == JsonValueKind.Null
            ? default!
            : committed.Deserialize(typeInfo)
                ?? throw new InvalidOperationException($"Memoized step '{stepKey}' deserialized to null.");
    }

    /// <summary>
    /// Executes a non-idempotent external side effect bracketed by unary <c>effects:authorize</c> and <c>effects:observe</c>
    /// callbacks fenced by <see cref="LeaseToken"/>. Any crash or disconnect between authorization and observation quarantines
    /// the visit in <c>ReviewRequired</c> instead of re-executing blindly.
    /// </summary>
    /// <typeparam name="T">The external observation result type.</typeparam>
    /// <param name="effectKey">The deterministic effect key within <see cref="EffectScope"/>.</param>
    /// <param name="resource">The logical external system or destination resource.</param>
    /// <param name="requestPayload">The outbound payload used to compute the canonical <c>sha256:</c> digest.</param>
    /// <param name="externalAction">The external I/O callback invoked only when a permit is granted.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The recorded or newly observed external effect result.</returns>
    public async ValueTask<T> ExecuteExternalEffectAsync<T>(
        string effectKey,
        string resource,
        object? requestPayload,
        Func<CancellationToken, ValueTask<T>> externalAction,
        CancellationToken cancellationToken = default)
    {
        if (this.operations is not null)
            throw new InvalidOperationException("Use a metered RunAsync callback for external effects on this job.");
        ArgumentException.ThrowIfNullOrWhiteSpace(effectKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(resource);
        ArgumentNullException.ThrowIfNull(externalAction);

        if (this.serverClient is null || this.serverBaseUri is null)
        {
            throw new InvalidOperationException(
                "BifrostHandlerSdkOptions.ServerBaseUri must be configured to execute pre-authorized external effects.");
        }

        JsonElement payloadElement = WorkflowStateUpcasterChain.ToJsonElement(requestPayload);
        string digest = WorkflowStateUpcasterChain.ComputePrefixedSha256(payloadElement);

        EffectAuthorizeResponseV1 permit;
        using (var authActivity = BifrostHandlerSdkTelemetry.Source.StartActivity("bifrost.sdk.effect.authorize"))
        {
            authActivity?.SetTag("bifrost.effect.key", effectKey);
            authActivity?.SetTag("bifrost.effect.resource", resource);

            Uri authUri = BifrostHandlerSdkRegistration.BuildServerCallbackUri(
                this.serverBaseUri,
                this.serverApiPrefix,
                "effects:authorize");
            using var authHttp = new HttpRequestMessage(HttpMethod.Post, authUri)
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            };
            BifrostHandlerSdkTelemetry.InjectTraceContext(authHttp, authActivity);
            byte[] authBytes = JsonSerializer.SerializeToUtf8Bytes(
                new EffectAuthorizeRequestV1
                {
                    ProtocolVersion = "1.0",
                    Tenant = this.Tenant,
                    InvocationId = this.InvocationId,
                    WorkId = this.WorkId,
                    EffectScope = this.EffectScope,
                    LeaseToken = this.LeaseToken,
                    EffectKey = effectKey,
                    Resource = resource,
                    PayloadDigest = digest,
                },
                WireOptions);
            authHttp.Content = new ByteArrayContent(authBytes);
            authHttp.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");

            using var authResponse = await BoundedStreamReader.SendBufferedAsync(this.serverClient, authHttp, cancellationToken);
            if (authResponse.StatusCode is HttpStatusCode.Conflict or HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden)
            {
                throw new BifrostLeaseLostException(
                    authResponse.StatusCode,
                    $"External effect authorization for '{effectKey}' was rejected with HTTP {(int)authResponse.StatusCode}.");
            }

            authResponse.EnsureSuccessStatusCode();
            await using var authStream = await BoundedStreamReader.OpenContentAsync(authResponse.Content, cancellationToken);
            permit = await JsonSerializer.DeserializeAsync<EffectAuthorizeResponseV1>(authStream, WireOptions, cancellationToken)
                ?? throw new InvalidOperationException("Server returned an empty effects:authorize response.");
        }

        if (permit.Disposition == EffectPermitDispositionV1.AlreadyObserved)
        {
            JsonElement recorded = WorkflowStateUpcasterChain.ToJsonElement(permit.RecordedObservation);
            return DeserializeValue<T>(recorded);
        }

        if (permit.Disposition == EffectPermitDispositionV1.QuarantinedReviewRequired)
        {
            throw new BifrostEffectQuarantinedException(
                $"External effect '{effectKey}' (permit '{permit.PermitId}') is quarantined in ReviewRequired.");
        }

        T result;
        try
        {
            result = await externalAction(cancellationToken);
        }
        catch (Exception error) when (error is not BifrostLeaseLostException)
        {
            await this.TrySendUncertainObservationAsync(permit.PermitId, effectKey, error.Message);
            throw;
        }

        using var obsActivity = BifrostHandlerSdkTelemetry.Source.StartActivity("bifrost.sdk.effect.observe");
        obsActivity?.SetTag("bifrost.effect.key", effectKey);
        obsActivity?.SetTag("bifrost.effect.permit.id", permit.PermitId);

        Uri obsUri = BifrostHandlerSdkRegistration.BuildServerCallbackUri(
            this.serverBaseUri,
            this.serverApiPrefix,
            "effects:observe");
        using var obsHttp = new HttpRequestMessage(HttpMethod.Post, obsUri)
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        BifrostHandlerSdkTelemetry.InjectTraceContext(obsHttp, obsActivity);
        JsonElement resultElement = JsonSerializer.SerializeToElement(result, WireOptions);
        byte[] obsBytes = JsonSerializer.SerializeToUtf8Bytes(
            new EffectObserveRequestV1
            {
                ProtocolVersion = "1.0",
                Tenant = this.Tenant,
                InvocationId = this.InvocationId,
                WorkId = this.WorkId,
                EffectScope = this.EffectScope,
                LeaseToken = this.LeaseToken,
                PermitId = permit.PermitId,
                EffectKey = effectKey,
                Outcome = EffectObservationDispositionV1.Applied,
                Observation = resultElement,
            },
            WireOptions);
        obsHttp.Content = new ByteArrayContent(obsBytes);
        obsHttp.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");

        using var obsResponse = await this.serverClient.SendAsync(obsHttp, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        if (obsResponse.StatusCode is HttpStatusCode.Conflict or HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden)
        {
            throw new BifrostLeaseLostException(
                obsResponse.StatusCode,
                $"External effect observation for '{effectKey}' was rejected with HTTP {(int)obsResponse.StatusCode}.");
        }

        obsResponse.EnsureSuccessStatusCode();
        return result;
    }

    /// <summary>Emits a <see cref="StepHeartbeatFrameV1"/> onto the active HTTP/2 NDJSON response stream.</summary>
    /// <param name="progressDetail">Optional diagnostic progress detail.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes when the frame is flushed.</returns>
    public ValueTask HeartbeatAsync(string? progressDetail = null, CancellationToken cancellationToken = default)
    {
        if (this.streamWriter is not null)
        {
            return this.streamWriter(
                new StepHeartbeatFrameV1
                {
                    ObservedAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                    ProgressDetail = progressDetail,
                },
                cancellationToken);
        }

        if (this.responseWriter is not null)
        {
            return this.WriteStreamFrameAsync(
                new StepHeartbeatFrameV1
                {
                    ObservedAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                    ProgressDetail = progressDetail,
                },
                cancellationToken);
        }

        return ValueTask.CompletedTask;
    }

    /// <summary>Releases the active step lease with a recheck timestamp without consuming retry budget.</summary>
    /// <param name="recheckAtUtc">The UTC timestamp after which the step may be re-granted.</param>
    /// <param name="reason">Optional diagnostic yield reason.</param>
    public void YieldUntil(DateTimeOffset recheckAtUtc, string? reason = null) =>
        throw new HandlerYieldException(recheckAtUtc, reason);

    /// <summary>Attaches inference token, latency, and cost evidence to the terminal <see cref="StepCompletedFrameV1"/>.</summary>
    /// <param name="evidence">The inference telemetry payload.</param>
    public void ReportInferenceEvidence(WorkflowInferenceEvidenceV1 evidence)
    {
        ArgumentNullException.ThrowIfNull(evidence);
        this.inferenceEvidence = evidence;
    }

    /// <summary>Attaches a <c>B1</c> speculative workflow continuation to the terminal <see cref="StepCompletedFrameV1"/>.</summary>
    /// <param name="continuation">The speculative continuation computed against <see cref="ContinuationContext"/>.</param>
    public void SetSpeculativeContinuation(SpeculativeContinuationV1 continuation)
    {
        ArgumentNullException.ThrowIfNull(continuation);
        this.speculativeContinuation = continuation;
    }

    /// <summary>
    /// Mints a deterministic HMAC-authenticated <see cref="Awakeable{TPayload}"/> token fenced by <see cref="LeaseToken"/>
    /// (<c>POST /{prefix}/awakeables:create</c>) so an external system can resolve or reject the named workflow signal.
    /// </summary>
    /// <typeparam name="TPayload">The typed payload expected when resolving the awakeable.</typeparam>
    /// <param name="signalName">The named workflow signal declared on the downstream signal wait node.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The signed <see cref="Awakeable{TPayload}"/> handle.</returns>
    public async ValueTask<Awakeable<TPayload>> CreateAwakeableAsync<TPayload>(
        string signalName,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(signalName);
        if (this.ContinuationContext is null)
        {
            throw new InvalidOperationException("Awakeables can only be minted inside a workflow step with a ContinuationContext.");
        }

        if (this.serverClient is null || this.serverBaseUri is null)
        {
            throw new InvalidOperationException("BifrostHandlerSdkOptions.ServerBaseUri must be configured to mint signed awakeables.");
        }

        Uri targetUri = BifrostHandlerSdkRegistration.BuildServerCallbackUri(
            this.serverBaseUri,
            this.serverApiPrefix,
            "awakeables:create");
        using var httpRequest = new HttpRequestMessage(HttpMethod.Post, targetUri)
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(
            new
            {
                tenant = this.Tenant,
                workflowName = this.ContinuationContext.WorkflowName,
                workflowVersion = this.ContinuationContext.WorkflowVersion,
                scope = this.ContinuationContext.Scope,
                effectScope = this.EffectScope,
                leaseToken = this.LeaseToken,
                signalName,
            },
            WireOptions);
        httpRequest.Content = new ByteArrayContent(bytes);
        httpRequest.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");

        using var response = await BoundedStreamReader.SendBufferedAsync(this.serverClient, httpRequest, cancellationToken);
        if (response.StatusCode is HttpStatusCode.Conflict or HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden)
        {
            throw new BifrostLeaseLostException(
                response.StatusCode,
                $"Awakeable creation for signal '{signalName}' was rejected with HTTP {(int)response.StatusCode}.");
        }

        response.EnsureSuccessStatusCode();
        await using var stream = await BoundedStreamReader.OpenContentAsync(response.Content, cancellationToken);
        return await JsonSerializer.DeserializeAsync<Awakeable<TPayload>>(stream, WireOptions, cancellationToken)
            ?? throw new InvalidOperationException("Server returned an empty awakeables:create response.");
    }

    /// <summary>
    /// Writes a frame of this attempt onto its stream. A step session carries the attempts of many steps, one after the
    /// other, and a frame carries no attempt identity. So a frame that a handler writes after its attempt ended, for
    /// example from a context that it kept, is refused and nothing is written: it could otherwise reach the server as a
    /// frame of the next step on the same stream (DR-15, U-18).
    /// </summary>
    /// <param name="frame">The frame.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that completes when the frame is flushed.</returns>
    /// <exception cref="InvalidOperationException">The attempt has ended.</exception>
    internal ValueTask WriteStreamFrameAsync(StepStreamFrameV1 frame, CancellationToken cancellationToken) =>
        this.responseWriter!.WriteAsync(frame, terminal: false, cancellationToken);

    /// <summary>
    /// Ends the attempt and writes its terminal frame. The end is marked before the frame is written, so no frame of this
    /// attempt can follow its terminal frame on the stream.
    /// </summary>
    /// <param name="terminalFrame">The terminal frame.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that completes when the frame is flushed.</returns>
    internal ValueTask WriteTerminalFrameAsync(StepStreamFrameV1 terminalFrame, CancellationToken cancellationToken) =>
        this.responseWriter!.WriteAsync(terminalFrame, terminal: true, cancellationToken);

    /// <summary>
    /// Owns the write gate for one attempt, borrowing the session pipe. A terminal-only attempt
    /// avoids allocating the gate. Teardown lets queued writers observe the end before releasing it.
    /// </summary>
    [ResourcePrimitive]
    internal sealed class AttemptFrames(PipeWriter writer, string jobName) : IDisposable
    {
        private readonly Lock sync = new();
        private AsyncMutex? gate;
        private int pending;
        private volatile bool ended;

        internal ValueTask WriteAsync(StepStreamFrameV1 frame, bool terminal, CancellationToken cancellationToken)
        {
            AsyncMutex? mutex;
            lock (this.sync)
            {
                if (this.ended) return ValueTask.FromException(this.AttemptEnded());
                this.ended = terminal;
                if (!terminal) this.gate ??= new AsyncMutex();
                mutex = this.gate;
                if (mutex is not null) ++this.pending;
            }

            return mutex is null
                ? this.FlushFrameAsync(frame, cancellationToken)
                : this.WriteGatedAsync(mutex, frame, terminal, cancellationToken);
        }

        public void Dispose()
        {
            lock (this.sync)
            {
                this.ended = true;
                if (this.pending == 0) this.gate?.Dispose();
            }
        }

        private InvalidOperationException AttemptEnded() =>
            new($"The attempt of job '{jobName}' has ended. Its context sends no more frames, because its stream may now carry another step.");

        private async ValueTask WriteGatedAsync(AsyncMutex mutex, StepStreamFrameV1 frame, bool terminal, CancellationToken cancellationToken)
        {
            using var pendingWrite = new PendingWrite(this);
            using var lease = await mutex.AcquireAsync(cancellationToken);
            if (!terminal && this.ended) throw this.AttemptEnded();
            await this.FlushFrameAsync(frame, cancellationToken);
        }

        private async ValueTask FlushFrameAsync(StepStreamFrameV1 frame, CancellationToken cancellationToken)
        {
            BifrostHandlerSdkRegistration.WriteNdjsonFrameToPipe(writer, frame);
            _ = await writer.FlushAsync(cancellationToken);
        }

        [ResourcePrimitive]
        private readonly struct PendingWrite(AttemptFrames owner) : IDisposable
        {
            public void Dispose()
            {
                lock (owner.sync)
                {
                    if (--owner.pending == 0 && owner.ended) owner.gate!.Dispose();
                }
            }
        }
    }

    private IRemoteAttemptStepMemoizer CreateMemoizer()
    {
        Func<StepMemoFrameV1, CancellationToken, ValueTask>? streamMemoSink = this.allowUnacknowledgedStreamMemos
            ? (memoFrame, ct) => this.WriteStreamFrameAsync(memoFrame, ct)
            : null;
        return new RemoteAttemptStepMemoizer(
            this.Tenant,
            this.EffectScope,
            this.LeaseToken,
            this.initialMemoSnapshot,
            this.serverClient,
            this.serverBaseUri,
            streamMemoSink,
            this.serverApiPrefix);
    }

    private static DateTimeOffset ParseDeadlineUtc(string? rawDeadlineUtc, long fallbackCreatedUtcTicks) =>
        DateTimeOffset.TryParse(rawDeadlineUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var dl)
            ? dl
            : (fallbackCreatedUtcTicks != 0
                ? new DateTimeOffset(fallbackCreatedUtcTicks, TimeSpan.Zero)
                : DateTimeOffset.UtcNow).AddMinutes(5);

    private static T DeserializeValue<T>(JsonElement element)
    {
        if (typeof(T) == typeof(JsonElement))
        {
            return (T)(object)element.Clone();
        }

        if (element.ValueKind == JsonValueKind.Null)
        {
            return default!;
        }

        return element.Deserialize<T>(WireOptions)
            ?? throw new InvalidOperationException($"Could not deserialize memoized JSON payload as '{typeof(T).Name}'.");
    }

    private async Task TrySendUncertainObservationAsync(string permitId, string effectKey, string reason)
    {
        if (this.serverClient is null || this.serverBaseUri is null)
        {
            return;
        }

        try
        {
            Uri obsUri = BifrostHandlerSdkRegistration.BuildServerCallbackUri(
                this.serverBaseUri,
                this.serverApiPrefix,
                "effects:observe");
            using var obsHttp = new HttpRequestMessage(HttpMethod.Post, obsUri)
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            };
            byte[] obsBytes = JsonSerializer.SerializeToUtf8Bytes(
                new EffectObserveRequestV1
                {
                    ProtocolVersion = "1.0",
                    Tenant = this.Tenant,
                    InvocationId = this.InvocationId,
                    WorkId = this.WorkId,
                    EffectScope = this.EffectScope,
                    LeaseToken = this.LeaseToken,
                    PermitId = permitId,
                    EffectKey = effectKey,
                    Outcome = EffectObservationDispositionV1.Uncertain,
                    Reason = reason,
                },
                WireOptions);
            obsHttp.Content = new ByteArrayContent(obsBytes);
            obsHttp.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
            await SendObservationAsync(this.serverClient, obsHttp);
        }
        catch (HttpRequestException)
        {
        }
        catch (Exception error) when (error is OperationCanceledException or TimeoutException)
        {
        }
    }

    private static async Task SendObservationAsync(HttpClient client, HttpRequestMessage request)
    {
        using var deadline = DeadlineScope.Start(CancellationToken.None, TimeSpan.FromSeconds(5));
        try
        {
            using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, deadline.Token);
        }
        catch (OperationCanceledException error) when (deadline.IsTimeout(error))
        {
            throw deadline.Translate(error, "Timed out sending an uncertain effect observation.");
        }
    }
}
