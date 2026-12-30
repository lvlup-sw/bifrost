// =============================================================================
// <copyright file="HttpRemoteContinuationBindings.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.IO.Pipelines;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Threading.Channels;

using Bifrost.Buffers;
using Bifrost.Concurrency;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Conventions;
using Bifrost.Durable.Workflow;

namespace Bifrost.Server;

/// <summary>
/// Batched HTTP/2 client for <c>POST /bifrost/v1/bindings:evaluate</c> (<c>B2</c>), coalescing concurrent pure
/// binding and state-upcast evaluations across runs outside PostgreSQL transactions while short-circuiting
/// <c>B3-lite</c> RFC 6901 JSON Pointers in-process.
/// </summary>
public sealed class HttpRemoteContinuationBindings : IAsyncDisposable
{
    private static readonly MediaTypeHeaderValue JsonContentTypeHeader = new("application/json");
    private static JsonSerializerOptions WireOptions => ServerWireJson.Options;

    private readonly HttpClient[] httpClients;
    private readonly bool ownsHttpClient;
    private readonly IServerHandlerEndpointResolver endpointResolver;
    private readonly int maxBatchSize;
    private readonly TimeSpan unaryTimeout;
    private readonly ConcurrentDictionary<Uri, Uri> bindingUris = new();
    private readonly ConcurrentDictionary<(string Tenant, string DeploymentId, string GraphDigest), Channel<PendingItem>> lanes = new();
    private readonly ConcurrentDictionary<(string Tenant, string DeploymentId, string BindingId), string> pointerHints = new();
    private readonly ConcurrentDictionary<(string Tenant, string DeploymentId, string WorkflowName, int WorkflowVersion), CachedWorkflowStartDescriptor> workflowStartDescriptors = new();
    private readonly TrackedLoopOwner pumps = new();
    private readonly object admissionGate = new();
    private TaskCompletionSource? shutdown;
    private int clientStripeCursor;
    private long sentBatchCount;

    /// <summary>Initializes a new instance of the <see cref="HttpRemoteContinuationBindings"/> class.</summary>
    /// <param name="httpClient">The HTTP/2 client targeting Handler SDK endpoints.</param>
    /// <param name="endpointResolver">Resolver mapping tenant-scoped deployments to worker base URIs.</param>
    /// <param name="maxBatchSize">Maximum items coalesced per HTTP/2 request (`1..128`).</param>
    /// <param name="unaryTimeout">Optional per-request timeout applied to unary HTTP/2 batch calls (defaults to 30 seconds).</param>
    public HttpRemoteContinuationBindings(
        HttpClient httpClient,
        IServerHandlerEndpointResolver endpointResolver,
        int maxBatchSize = 128,
        TimeSpan? unaryTimeout = null)
        : this(httpClient, ownsHttpClient: false, endpointResolver, maxBatchSize, unaryTimeout ?? TimeSpan.FromSeconds(30))
    {
    }

    internal HttpRemoteContinuationBindings(
        HttpClient httpClient,
        bool ownsHttpClient,
        IServerHandlerEndpointResolver endpointResolver,
        int maxBatchSize,
        TimeSpan unaryTimeout)
        : this([httpClient ?? throw new ArgumentNullException(nameof(httpClient))], ownsHttpClient, endpointResolver, maxBatchSize, unaryTimeout)
    {
    }

    internal HttpRemoteContinuationBindings(
        HttpClient[] httpClients,
        bool ownsHttpClient,
        IServerHandlerEndpointResolver endpointResolver,
        int maxBatchSize,
        TimeSpan unaryTimeout)
    {
        ArgumentNullException.ThrowIfNull(httpClients);
        ArgumentOutOfRangeException.ThrowIfZero(httpClients.Length);
        for (int i = 0; i < httpClients.Length; i++)
        {
            ArgumentNullException.ThrowIfNull(httpClients[i]);
        }

        ArgumentNullException.ThrowIfNull(endpointResolver);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxBatchSize, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxBatchSize, 128);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(unaryTimeout, TimeSpan.Zero);
        this.httpClients = httpClients;
        this.ownsHttpClient = ownsHttpClient;
        this.endpointResolver = endpointResolver;
        this.maxBatchSize = maxBatchSize;
        this.unaryTimeout = unaryTimeout;
    }

    private uint NextClientStripe() => this.httpClients.Length == 1
        ? 0
        : (uint)Interlocked.Increment(ref this.clientStripeCursor) % (uint)this.httpClients.Length;

    internal long SentBatchCount => Interlocked.Read(ref this.sentBatchCount);

    /// <summary>Registers a compiler-emitted <c>B3-lite</c> RFC 6901 JSON Pointer hint discovered for a tenant deployment binding.</summary>
    /// <param name="tenant">The owning tenant identifier.</param>
    /// <param name="deploymentId">The immutable deployment identifier.</param>
    /// <param name="bindingId">The binding identifier.</param>
    /// <param name="jsonPointer">The RFC 6901 JSON Pointer.</param>
    public void RegisterJsonPointerHint(string tenant, string deploymentId, string bindingId, string jsonPointer)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(deploymentId);
        ArgumentException.ThrowIfNullOrWhiteSpace(bindingId);
        ArgumentNullException.ThrowIfNull(jsonPointer);
        Rfc6901JsonPointer.ValidateSyntax(jsonPointer);
        this.pointerHints[(tenant, deploymentId, bindingId)] = jsonPointer;
    }

    internal void RegisterWorkflowStartDescriptor(
        string tenant,
        string deploymentId,
        HandlerWorkflowStartDescriptorV1 descriptor)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(deploymentId);
        ArgumentNullException.ThrowIfNull(descriptor);

        if (descriptor.InputJsonPointer is not null)
        {
            Rfc6901JsonPointer.ValidateSyntax(descriptor.InputJsonPointer);
        }

        if (descriptor.FairnessKeyJsonPointer is not null)
        {
            Rfc6901JsonPointer.ValidateSyntax(descriptor.FairnessKeyJsonPointer);
        }

        JsonElement? preSerializedConstantInput = descriptor.ConstantInput switch
        {
            null => null,
            JsonElement el => el.Clone(),
            _ => JsonSerializer.SerializeToElement(descriptor.ConstantInput, WireOptions),
        };
        this.workflowStartDescriptors[(tenant, deploymentId, descriptor.WorkflowName, descriptor.WorkflowVersion)] =
            new CachedWorkflowStartDescriptor(descriptor, preSerializedConstantInput);
    }

    internal bool TrySynthesizeWorkflowStart(
        string tenant,
        string deploymentId,
        string workflowName,
        int workflowVersion,
        StateEnvelopeV1 initialState,
        JsonElement validatedStatePayload,
        out SpeculativeContinuationV1 continuation)
    {
        continuation = null!;
        if (!this.workflowStartDescriptors.TryGetValue(
                (tenant, deploymentId, workflowName, workflowVersion),
                out var cached))
        {
            return false;
        }

        var descriptor = cached.Descriptor;
        if (!string.Equals(initialState.SchemaId, descriptor.StateSchemaId, StringComparison.Ordinal) ||
            initialState.SchemaVersion != descriptor.StateSchemaVersion)
        {
            return false;
        }

        object? requestPayload;
        if (descriptor.InputJsonPointer is { } inputPtr)
        {
            if (!Rfc6901JsonPointer.TryEvaluate(validatedStatePayload, inputPtr, out JsonElement extractedInput))
            {
                return false;
            }

            requestPayload = extractedInput;
        }
        else
        {
            requestPayload = cached.PreSerializedConstantInput;
        }

        string? fairnessKey = null;
        if (descriptor.FairnessKeyJsonPointer is { } fkPtr &&
            (!Rfc6901JsonPointer.TryExtractScalarKey(validatedStatePayload, fkPtr, out fairnessKey) ||
             string.IsNullOrWhiteSpace(fairnessKey)))
        {
            return false;
        }

        int deadlineSeconds = descriptor.DefaultDeadlineSeconds is > 0 ? descriptor.DefaultDeadlineSeconds.Value : 3600;
        string deadlineUtc = DateTimeOffset.UtcNow.AddSeconds(deadlineSeconds).UtcDateTime.ToString("O", CultureInfo.InvariantCulture);

        continuation = new SpeculativeContinuationV1
        {
            ExpectedRunRevision = 0,
            NextState = initialState,
            NextNode = descriptor.EntryNode,
            LoopIterations = HttpStepExecutor.SharedEmptyLoops,
            NextDispatch = new StagedDispatchIntentV1
            {
                JobName = descriptor.JobName,
                JobVersion = descriptor.JobVersion,
                Request = requestPayload,
                RequestSchemaId = descriptor.RequestSchemaId,
                OperationKey = descriptor.OperationKey,
                DeadlineUtc = deadlineUtc,
                FairnessKey = fairnessKey,
                Pool = descriptor.Pool,
            },
        };
        return true;
    }

    /// <summary>
    /// Extracts a key via <c>B3-lite</c> RFC 6901 JSON Pointer when registered and present on <paramref name="payload"/>,
    /// falling back to batched <c>B2</c> <c>bindings:evaluate</c> otherwise.
    /// </summary>
    /// <param name="tenant">The owning tenant identifier.</param>
    /// <param name="deploymentId">The target deployment identifier.</param>
    /// <param name="graphDigest">The 64-hex service graph digest.</param>
    /// <param name="bindingId">The key-selector binding identifier.</param>
    /// <param name="payload">The JSON payload.</param>
    /// <param name="evaluatedAtUtc">The deterministic UTC timestamp.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The extracted scalar key.</returns>
    public async ValueTask<(string? Key, bool UsedPointerFastPath)> EvaluateKeyOrPointerAsync(
        string tenant,
        string deploymentId,
        string graphDigest,
        string bindingId,
        JsonElement payload,
        DateTimeOffset evaluatedAtUtc,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(deploymentId);
        ArgumentException.ThrowIfNullOrWhiteSpace(graphDigest);
        ArgumentException.ThrowIfNullOrWhiteSpace(bindingId);

        if (this.pointerHints.TryGetValue((tenant, deploymentId, bindingId), out string? pointer) &&
            Rfc6901JsonPointer.TryExtractScalarKey(payload, pointer, out string? localKey))
        {
            return (localKey, true);
        }

        var item = new BindingEvaluateItemV1
        {
            ItemId = Guid.CreateVersion7().ToString("N"),
            EvaluateKind = BindingEvaluateKindV1.StandaloneSubmission,
            BindingId = bindingId,
            Arguments = [payload.Clone()],
            EvaluatedAtUtc = evaluatedAtUtc.UtcDateTime.ToString("O"),
        };
        var result = await this.EvaluateItemAsync(tenant, deploymentId, graphDigest, item, cancellationToken);
        if (!result.Succeeded)
        {
            throw new InvalidOperationException(
                $"Remote key binding '{bindingId}' failed on deployment '{deploymentId}' ({result.ErrorCode ?? "HandlerEvaluationFailed"}): {result.ErrorMessage ?? "Binding evaluation returned Succeeded = false."}");
        }

        string? remoteKey = result.FairnessKey ?? result.OperationKey;
        if (remoteKey is null && result.Output is JsonElement element && element.ValueKind == JsonValueKind.String)
        {
            remoteKey = element.GetString();
        }

        return (remoteKey, false);
    }

    /// <summary>
    /// Evaluates a single <see cref="BindingEvaluateItemV1"/>, automatically coalescing concurrent callers targeting the
    /// same <c>(tenant, deploymentId, graphDigest)</c> into one batched <c>POST /bifrost/v1/bindings:evaluate</c> HTTP/2 request.
    /// </summary>
    /// <param name="tenant">The owning tenant identifier.</param>
    /// <param name="deploymentId">The target deployment identifier.</param>
    /// <param name="graphDigest">The 64-hex service graph digest.</param>
    /// <param name="item">The evaluation item.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The matched <see cref="BindingEvaluateResultV1"/>.</returns>
    public async ValueTask<BindingEvaluateResultV1> EvaluateItemAsync(
        string tenant,
        string deploymentId,
        string graphDigest,
        BindingEvaluateItemV1 item,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(deploymentId);
        ArgumentException.ThrowIfNullOrWhiteSpace(graphDigest);
        ArgumentNullException.ThrowIfNull(item);
        cancellationToken.ThrowIfCancellationRequested();

        var tcs = new TaskCompletionSource<BindingEvaluateResultV1>(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = new PendingItem(item, Activity.Current?.Context ?? default, tcs);
        var laneKey = (tenant, deploymentId, graphDigest);

        if (Volatile.Read(ref this.shutdown) is not null
            || !this.lanes.TryGetValue(laneKey, out var existingChannel)
            || !existingChannel.Writer.TryWrite(pending))
        {
            this.Admit(laneKey, pending);
        }

        try
        {
            return await tcs.Task.WaitAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            tcs.TrySetCanceled(cancellationToken);
            throw;
        }
    }

    /// <summary>Sends an explicit batch directly to <c>POST /bifrost/v1/bindings:evaluate</c> over HTTP/2.</summary>
    /// <param name="tenant">The owning tenant identifier.</param>
    /// <param name="request">The batched request payload.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The batched response payload.</returns>
    public async ValueTask<BindingEvaluateBatchResponseV1> SendBatchAsync(
        string tenant,
        BindingEvaluateBatchRequestV1 request,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(request);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref this.shutdown) is not null, this);
        cancellationToken.ThrowIfCancellationRequested();

        Uri baseUri = this.endpointResolver is IAsyncServerHandlerEndpointResolver asyncResolver
            ? await asyncResolver.ResolveEndpointAsync(tenant, request.DeploymentId, jobKey: null, cancellationToken)
            : this.endpointResolver.ResolveEndpoint(tenant, request.DeploymentId);
        Uri targetUri = this.bindingUris.GetOrAdd(baseUri, static b => new Uri(b, "/bifrost/v1/bindings:evaluate"));

        using var activity = BifrostServerTelemetry.StartOutboundActivity("bifrost.server.bindings.evaluate");
        activity?.SetTag("bifrost.tenant", tenant);
        activity?.SetTag("bifrost.deployment.id", request.DeploymentId);
        activity?.SetTag("bifrost.batch.size", request.Items.Count);

        using var httpRequest = Http2RelayClient.CreateRequest(HttpMethod.Post, targetUri);
        BifrostServerTelemetry.InjectTraceContext(httpRequest, activity, out _, out _);
        using var pooledBody = new PooledByteBufferWriter(4096);
        if (!HttpStepExecutor.TryWriteFastBindingBatchRequest(pooledBody, request))
        {
            HttpStepExecutor.SerializeToBuffer(pooledBody, request, ServerWireJson.BindingEvaluateBatchRequestV1);
        }

        httpRequest.Content = new ReadOnlyMemoryContent(pooledBody.WrittenMemory);
        httpRequest.Content.Headers.ContentType = JsonContentTypeHeader;
        using var deadline = DeadlineScope.Start(cancellationToken, this.unaryTimeout);
        try
        {
            Interlocked.Increment(ref this.sentBatchCount);
            pooledBody.MarkSendStarted();
            using var response = await this.httpClients[this.NextClientStripe()].SendAsync(httpRequest, HttpCompletionOption.ResponseHeadersRead, deadline.Token);
            response.EnsureSuccessStatusCode();
            pooledBody.MarkConfirmedConsumed();
            using var body = await BoundedStreamReader.ReadToPooledWriterAsync(response.Content, BoundedStreamReader.DefaultMaxBytes, deadline.Token);
            return ReadBatchResponse(BoundedStreamReader.StripUtf8Bom(body.WrittenSpan));
        }
        catch (OperationCanceledException ex) when (deadline.IsTimeout(ex))
        {
            throw deadline.Translate(ex, $"Handler unary bindings:evaluate request for deployment '{request.DeploymentId}' exceeded timeout ({this.unaryTimeout}).");
        }
    }

    private static BindingEvaluateBatchResponseV1 ReadBatchResponse(ReadOnlySpan<byte> payload)
    {
        const string EmptyResponse = "Handler returned an empty bindings:evaluate response.";
        if (payload.IsEmpty)
        {
            throw new InvalidOperationException(EmptyResponse);
        }

        if (HttpStepExecutor.TryReadFastBindingBatchResponse(payload, out var fastResponse))
        {
            return fastResponse!;
        }

        return JsonSerializer.Deserialize(payload, ServerWireJson.BindingEvaluateBatchResponseV1)
            ?? throw new InvalidOperationException(EmptyResponse);
    }

    /// <inheritdoc/>
    public ValueTask DisposeAsync() =>
        new(TrackedLoopOwner.StopOnceAsync(ref this.shutdown, this, static owner => owner.StopAsync()));

    private async Task StopAsync()
    {
        lock (this.admissionGate)
        {
            foreach (var channel in this.lanes.Values)
            {
                channel.Writer.TryComplete();
            }
        }

        using var owned = new Http2RelayClient.OwnedResources(this.ownsHttpClient ? this.httpClients : null);
        await this.pumps.DisposeAsync();
    }

    private const int MaxConcurrentInFlightBatchesPerLane = 4;

    private void Admit((string Tenant, string DeploymentId, string GraphDigest) laneKey, PendingItem pending)
    {
        lock (this.admissionGate)
        {
            ObjectDisposedException.ThrowIf(this.shutdown is not null, this);
            var channel = this.lanes.GetOrAdd(laneKey, static (key, owner) => owner.CreateLane(key), this);
            ObjectDisposedException.ThrowIf(!channel.Writer.TryWrite(pending), this);
        }
    }

    private Channel<PendingItem> CreateLane((string Tenant, string DeploymentId, string GraphDigest) key)
    {
        var channel = Channel.CreateUnbounded<PendingItem>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = false,
        });
        _ = this.pumps.StartLoop(
            (Owner: this, Key: key, channel.Reader),
            static (lane, token) => lane.Owner.RunBatchPumpAsync(lane.Key, lane.Reader, token));
        return channel;
    }

    private async Task RunBatchPumpAsync(
        (string Tenant, string DeploymentId, string GraphDigest) key,
        ChannelReader<PendingItem> reader,
        CancellationToken token)
    {
        var batch = new List<PendingItem>(this.maxBatchSize);
        await using var inFlight = new TrackedLoopOwner();
        using var pending = new PendingLane(reader);
        while (await reader.WaitToReadAsync(CancellationToken.None))
        {
            await inFlight.WaitForCapacityAsync(MaxConcurrentInFlightBatchesPerLane);
            await this.FillBatchAsync(reader, batch, token);
            inFlight.TrackPending(this.DispatchBindingBatchAsync(key, batch.ToArray(), token));
        }
    }

    /// <summary>Complete any unclaimed requests before the pump waits on active HTTP calls.</summary>
    [ResourcePrimitive]
    private readonly struct PendingLane(ChannelReader<PendingItem> reader) : IDisposable
    {
        /// <inheritdoc/>
        public void Dispose() => RejectRemaining(reader);
    }

    private async ValueTask FillBatchAsync(ChannelReader<PendingItem> reader, List<PendingItem> batch, CancellationToken token)
    {
        batch.Clear();
        ChannelCoalesceReader.DrainImmediatelyAvailable(reader, batch, this.maxBatchSize);
        if (batch.Count >= 8 || batch.Count >= this.maxBatchSize || token.IsCancellationRequested)
        {
            return;
        }

        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        ChannelCoalesceReader.DrainImmediatelyAvailable(reader, batch, this.maxBatchSize);
    }

    private static void RejectRemaining(ChannelReader<PendingItem> reader)
    {
        var error = new ObjectDisposedException(nameof(HttpRemoteContinuationBindings));
        while (reader.TryRead(out var leftover))
        {
            leftover.Completion.TrySetException(error);
        }
    }

    private async Task DispatchBindingBatchAsync(
        (string Tenant, string DeploymentId, string GraphDigest) key,
        PendingItem[] snapshot,
        CancellationToken token)
    {
        try
        {
            token.ThrowIfCancellationRequested();
            var wireItems = CreateWireItems(snapshot);
            var request = new BindingEvaluateBatchRequestV1
            {
                ProtocolVersion = "1.0",
                DeploymentId = key.DeploymentId,
                GraphDigest = key.GraphDigest,
                Items = wireItems,
            };
            var response = await this.SendBatchAsync(key.Tenant, request, token);
            CompleteBatch(snapshot, wireItems, response.Results);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            FailBatch(snapshot, new ObjectDisposedException(nameof(HttpRemoteContinuationBindings)));
        }
        catch (Exception error)
        {
            FailBatch(snapshot, error);
        }
    }

    private static BindingEvaluateItemV1[] CreateWireItems(PendingItem[] snapshot)
    {
        var items = new BindingEvaluateItemV1[snapshot.Length];
        for (int i = 0; i < snapshot.Length; i++)
        {
            string wireId = WireItemId(i);
            var src = snapshot[i].Item;
            items[i] = string.Equals(src.ItemId, wireId, StringComparison.Ordinal)
                ? src
                : src with { ItemId = wireId };
        }

        return items;
    }

    private static bool InRequestOrder(BindingEvaluateItemV1[] items, IReadOnlyList<BindingEvaluateResultV1> results)
    {
        if (results.Count != items.Length)
        {
            return false;
        }

        for (int i = 0; i < items.Length; i++)
        {
            if (!string.Equals(results[i].ItemId, items[i].ItemId, StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }

    private static void CompleteBatch(
        PendingItem[] snapshot,
        BindingEvaluateItemV1[] items,
        IReadOnlyList<BindingEvaluateResultV1> results)
    {
        if (InRequestOrder(items, results))
        {
            for (int i = 0; i < snapshot.Length; i++)
            {
                CompleteItem(snapshot[i], results[i]);
            }

            return;
        }

        var byId = new Dictionary<string, BindingEvaluateResultV1>(results.Count, StringComparer.Ordinal);
        foreach (var result in results)
        {
            byId.TryAdd(result.ItemId, result);
        }

        for (int index = 0; index < snapshot.Length; index++)
        {
            CompleteItem(snapshot[index], byId.GetValueOrDefault(items[index].ItemId));
        }
    }

    private static void CompleteItem(PendingItem entry, BindingEvaluateResultV1? result)
    {
        if (result is null)
        {
            entry.Completion.TrySetException(
                new InvalidOperationException($"Handler omitted bindings:evaluate result for item '{entry.Item.ItemId}'."));
            return;
        }

        entry.Completion.TrySetResult(
            string.Equals(result.ItemId, entry.Item.ItemId, StringComparison.Ordinal)
                ? result
                : result with { ItemId = entry.Item.ItemId });
    }

    private static void FailBatch(PendingItem[] snapshot, Exception error)
    {
        foreach (var entry in snapshot)
        {
            entry.Completion.TrySetException(error);
        }
    }

    /// <summary>
    /// Returns the item ID sent on the wire for a batch position. Callers can reuse an item ID across
    /// concurrent submissions, so the batch correlates results by position and restores each caller's ID.
    /// </summary>
    private static string WireItemId(int index) =>
        (uint)index < (uint)CachedWireIds.Length
            ? CachedWireIds[index]
            : index.ToString(CultureInfo.InvariantCulture);

    private static readonly string[] CachedWireIds = CreateCachedWireIds();

    private static string[] CreateCachedWireIds()
    {
        var ids = new string[128];
        for (int i = 0; i < ids.Length; i++)
        {
            ids[i] = i.ToString(CultureInfo.InvariantCulture);
        }

        return ids;
    }

    private sealed record CachedWorkflowStartDescriptor(
        HandlerWorkflowStartDescriptorV1 Descriptor,
        JsonElement? PreSerializedConstantInput);

    private sealed record PendingItem(
        BindingEvaluateItemV1 Item,
        ActivityContext TraceParent,
        TaskCompletionSource<BindingEvaluateResultV1> Completion);
}
