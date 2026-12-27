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

using Bifrost.Contracts;
using Bifrost.Contracts.Generated;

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
    private readonly CancellationTokenSource shutdownCts = new();
    private readonly ConcurrentBag<Task> pumpTasks = [];
    private readonly object admissionGate = new();
    private int disposed;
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

    private HttpClient SelectHttpClient() =>
        this.httpClients.Length == 1
            ? this.httpClients[0]
            : this.httpClients[(uint)Interlocked.Increment(ref this.clientStripeCursor) % (uint)this.httpClients.Length];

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
        _ = Rfc6901JsonPointer.TryEvaluate(default, jsonPointer, out _);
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
            _ = Rfc6901JsonPointer.TryEvaluate(default, descriptor.InputJsonPointer, out _);
        }

        if (descriptor.FairnessKeyJsonPointer is not null)
        {
            _ = Rfc6901JsonPointer.TryEvaluate(default, descriptor.FairnessKeyJsonPointer, out _);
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
        if (descriptor.FairnessKeyJsonPointer is { } fkPtr)
        {
            if (!Rfc6901JsonPointer.TryExtractScalarKey(validatedStatePayload, fkPtr, out fairnessKey) ||
                string.IsNullOrWhiteSpace(fairnessKey))
            {
                return false;
            }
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

        var tcs = new TaskCompletionSource<BindingEvaluateResultV1>(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = new PendingItem(item, Activity.Current?.Context ?? default, tcs);
        var laneKey = (tenant, deploymentId, graphDigest);

        if (Volatile.Read(ref this.disposed) == 0
            && this.lanes.TryGetValue(laneKey, out var existingChannel)
            && existingChannel.Writer.TryWrite(pending))
        {
            return await tcs.Task.WaitAsync(cancellationToken);
        }

        lock (this.admissionGate)
        {
            ObjectDisposedException.ThrowIf(this.disposed != 0, this);
            var channel = this.lanes.GetOrAdd(
                laneKey,
                key =>
                {
                    var created = Channel.CreateUnbounded<PendingItem>(new UnboundedChannelOptions
                    {
                        SingleReader = true,
                        SingleWriter = false,
                    });
                    this.pumpTasks.Add(this.RunBatchPumpAsync(key.Tenant, key.DeploymentId, key.GraphDigest, created.Reader));
                    return created;
                });

            ObjectDisposedException.ThrowIf(!channel.Writer.TryWrite(pending), this);
        }

        return await tcs.Task.WaitAsync(cancellationToken);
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
        using var pooledBody = new HttpStepExecutor.PooledUtf8BufferWriter(4096, returnToPoolOnDispose: false);
        bool sendStarted = false;
        using var timeoutCts = cancellationToken.CanBeCanceled
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken)
            : new CancellationTokenSource();
        try
        {
            if (!HttpStepExecutor.TryWriteFastBindingBatchRequest(pooledBody, request))
            {
                HttpStepExecutor.SerializeToBuffer(pooledBody, request, ServerWireJson.BindingEvaluateBatchRequestV1);
            }

            httpRequest.Content = new ReadOnlyMemoryContent(pooledBody.WrittenMemory);
            httpRequest.Content.Headers.ContentType = JsonContentTypeHeader;

            timeoutCts.CancelAfter(this.unaryTimeout);
            var effectiveToken = timeoutCts.Token;

            Interlocked.Increment(ref this.sentBatchCount);
            sendStarted = true;
            using var response = await this.SelectHttpClient().SendAsync(httpRequest, HttpCompletionOption.ResponseHeadersRead, effectiveToken);
            pooledBody.MarkConfirmedConsumed();
            response.EnsureSuccessStatusCode();
            await using var responseStream = await response.Content.ReadAsStreamAsync(effectiveToken);
            byte[] rented = ArrayPool<byte>.Shared.Rent(4096);
            try
            {
                int total = 0;
                while (true)
                {
                    if (total == rented.Length)
                    {
                        byte[] grown = ArrayPool<byte>.Shared.Rent(rented.Length * 2);
                        rented.AsSpan(0, total).CopyTo(grown);
                        ArrayPool<byte>.Shared.Return(rented);
                        rented = grown;
                    }

                    int n = await responseStream.ReadAsync(rented.AsMemory(total, rented.Length - total), effectiveToken);
                    if (n == 0)
                    {
                        break;
                    }

                    total += n;
                }

                if (total == 0)
                {
                    throw new InvalidOperationException("Handler returned an empty bindings:evaluate response.");
                }

                ReadOnlySpan<byte> payload = rented.AsSpan(0, total);
                if (payload.Length >= 3 && payload[0] == 0xEF && payload[1] == 0xBB && payload[2] == 0xBF)
                {
                    payload = payload[3..];
                }

                if (HttpStepExecutor.TryReadFastBindingBatchResponse(payload, out var fastResponse))
                {
                    return fastResponse!;
                }

                return JsonSerializer.Deserialize(payload, ServerWireJson.BindingEvaluateBatchResponseV1)
                    ?? throw new InvalidOperationException("Handler returned an empty bindings:evaluate response.");
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
        catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested && timeoutCts.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"Handler unary bindings:evaluate request for deployment '{request.DeploymentId}' exceeded timeout ({this.unaryTimeout}).",
                ex);
        }
        finally
        {
            if (!sendStarted)
            {
                pooledBody.MarkConfirmedConsumed();
            }
        }
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        lock (this.admissionGate)
        {
            if (this.disposed != 0)
            {
                return;
            }

            this.disposed = 1;
            foreach (var channel in this.lanes.Values)
            {
                channel.Writer.TryComplete();
            }
        }

        await this.shutdownCts.CancelAsync();

        try
        {
            await Task.WhenAll(this.pumpTasks);
        }
        catch (OperationCanceledException)
        {
        }

        this.shutdownCts.Dispose();
        if (this.ownsHttpClient)
        {
            for (int i = 0; i < this.httpClients.Length; i++)
            {
                this.httpClients[i].Dispose();
            }
        }
    }

    private const int MaxConcurrentInFlightBatchesPerLane = 4;

    private async Task RunBatchPumpAsync(string tenant, string deploymentId, string graphDigest, ChannelReader<PendingItem> reader)
    {
        var batch = new List<PendingItem>(this.maxBatchSize);
        var inFlightGate = new SemaphoreSlim(MaxConcurrentInFlightBatchesPerLane, MaxConcurrentInFlightBatchesPerLane);
        var token = this.shutdownCts.Token;
        try
        {
            while (await reader.WaitToReadAsync(CancellationToken.None))
            {
                await inFlightGate.WaitAsync(CancellationToken.None);
                batch.Clear();
                while (batch.Count < this.maxBatchSize && reader.TryRead(out var next))
                {
                    batch.Add(next);
                }

                if (batch.Count == 0)
                {
                    inFlightGate.Release();
                    continue;
                }

                if (batch.Count < 8 && !token.IsCancellationRequested)
                {
                    await Task.Yield();
                    while (batch.Count < this.maxBatchSize && reader.TryRead(out var more))
                    {
                        batch.Add(more);
                    }
                }

                if (token.IsCancellationRequested)
                {
                    inFlightGate.Release();
                    var disposedError = new ObjectDisposedException(nameof(HttpRemoteContinuationBindings));
                    foreach (var entry in batch)
                    {
                        entry.Completion.TrySetException(disposedError);
                    }

                    continue;
                }

                var snapshot = batch.ToArray();
                _ = this.DispatchBindingBatchAsync(tenant, deploymentId, graphDigest, snapshot, inFlightGate, token);
            }
        }
        finally
        {
            for (int i = 0; i < MaxConcurrentInFlightBatchesPerLane; i++)
            {
                await inFlightGate.WaitAsync(CancellationToken.None);
            }

            inFlightGate.Dispose();
            var disposedError = new ObjectDisposedException(nameof(HttpRemoteContinuationBindings));
            while (reader.TryRead(out var leftover))
            {
                leftover.Completion.TrySetException(disposedError);
            }
        }
    }

    private async Task DispatchBindingBatchAsync(
        string tenant,
        string deploymentId,
        string graphDigest,
        PendingItem[] snapshot,
        SemaphoreSlim inFlightGate,
        CancellationToken token)
    {
        try
        {
            int itemCount = snapshot.Length;
            var wireItems = new BindingEvaluateItemV1[itemCount];
            for (int i = 0; i < itemCount; i++)
            {
                string wireId = WireItemId(i);
                var src = snapshot[i].Item;
                wireItems[i] = string.Equals(src.ItemId, wireId, StringComparison.Ordinal)
                    ? src
                    : src with { ItemId = wireId };
            }

            var request = new BindingEvaluateBatchRequestV1
            {
                ProtocolVersion = "1.0",
                DeploymentId = deploymentId,
                GraphDigest = graphDigest,
                Items = wireItems,
            };
            var response = await this.SendBatchAsync(tenant, request, token);
            var results = response.Results;
            bool positionalMatch = results.Count == itemCount;
            if (positionalMatch)
            {
                for (int i = 0; i < itemCount; i++)
                {
                    if (!string.Equals(results[i].ItemId, wireItems[i].ItemId, StringComparison.Ordinal))
                    {
                        positionalMatch = false;
                        break;
                    }
                }
            }

            if (positionalMatch)
            {
                for (int index = 0; index < itemCount; index++)
                {
                    var entry = snapshot[index];
                    var res = results[index];
                    entry.Completion.TrySetResult(
                        string.Equals(res.ItemId, entry.Item.ItemId, StringComparison.Ordinal)
                            ? res
                            : res with { ItemId = entry.Item.ItemId });
                }
            }
            else
            {
                var byId = new Dictionary<string, BindingEvaluateResultV1>(results.Count, StringComparer.Ordinal);
                foreach (var result in results)
                {
                    byId.TryAdd(result.ItemId, result);
                }

                for (int index = 0; index < itemCount; index++)
                {
                    var entry = snapshot[index];
                    if (byId.TryGetValue(wireItems[index].ItemId, out var matched))
                    {
                        entry.Completion.TrySetResult(
                            string.Equals(matched.ItemId, entry.Item.ItemId, StringComparison.Ordinal)
                                ? matched
                                : matched with { ItemId = entry.Item.ItemId });
                    }
                    else
                    {
                        entry.Completion.TrySetException(
                            new InvalidOperationException($"Handler omitted bindings:evaluate result for item '{entry.Item.ItemId}'."));
                    }
                }
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            var disposedError = new ObjectDisposedException(nameof(HttpRemoteContinuationBindings));
            foreach (var entry in snapshot)
            {
                entry.Completion.TrySetException(disposedError);
            }
        }
        catch (Exception error)
        {
            foreach (var entry in snapshot)
            {
                entry.Completion.TrySetException(error);
            }
        }
        finally
        {
            inFlightGate.Release();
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
