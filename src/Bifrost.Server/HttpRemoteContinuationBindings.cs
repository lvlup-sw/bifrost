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

    private readonly HttpClient httpClient;
    private readonly bool ownsHttpClient;
    private readonly IServerHandlerEndpointResolver endpointResolver;
    private readonly int maxBatchSize;
    private readonly TimeSpan unaryTimeout;
    private readonly ConcurrentDictionary<Uri, Uri> bindingUris = new();
    private readonly ConcurrentDictionary<(string Tenant, string DeploymentId, string GraphDigest), Channel<PendingItem>> lanes = new();
    private readonly ConcurrentDictionary<(string Tenant, string DeploymentId, string BindingId), string> pointerHints = new();
    private readonly CancellationTokenSource shutdownCts = new();
    private readonly ConcurrentBag<Task> pumpTasks = [];
    private readonly object admissionGate = new();
    private int disposed;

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
    {
        ArgumentNullException.ThrowIfNull(httpClient);
        ArgumentNullException.ThrowIfNull(endpointResolver);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxBatchSize, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxBatchSize, 128);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(unaryTimeout, TimeSpan.Zero);
        this.httpClient = httpClient;
        this.ownsHttpClient = ownsHttpClient;
        this.endpointResolver = endpointResolver;
        this.maxBatchSize = maxBatchSize;
        this.unaryTimeout = unaryTimeout;
    }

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

        lock (this.admissionGate)
        {
            ObjectDisposedException.ThrowIf(this.disposed != 0, this);
            var channel = this.lanes.GetOrAdd(
                (tenant, deploymentId, graphDigest),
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
        Uri baseUri = this.endpointResolver.ResolveEndpoint(tenant, request.DeploymentId);
        Uri targetUri = this.bindingUris.GetOrAdd(baseUri, static b => new Uri(b, "/bifrost/v1/bindings:evaluate"));

        using var activity = BifrostServerTelemetry.StartOutboundActivity("bifrost.server.bindings.evaluate");
        activity?.SetTag("bifrost.tenant", tenant);
        activity?.SetTag("bifrost.deployment.id", request.DeploymentId);
        activity?.SetTag("bifrost.batch.size", request.Items.Count);

        using var httpRequest = new HttpRequestMessage(HttpMethod.Post, targetUri)
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        BifrostServerTelemetry.InjectTraceContext(httpRequest, activity, out _, out _);
        using var pooledBody = new HttpStepExecutor.PooledUtf8BufferWriter(4096, returnToPoolOnDispose: false);
        HttpStepExecutor.SerializeToBuffer(pooledBody, request, ServerWireJson.BindingEvaluateBatchRequestV1);
        httpRequest.Content = new ReadOnlyMemoryContent(pooledBody.WrittenMemory);
        httpRequest.Content.Headers.ContentType = JsonContentTypeHeader;

        using var timeoutCts = cancellationToken.CanBeCanceled
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken)
            : new CancellationTokenSource();
        timeoutCts.CancelAfter(this.unaryTimeout);
        var effectiveToken = timeoutCts.Token;

        try
        {
            using var response = await this.httpClient.SendAsync(httpRequest, HttpCompletionOption.ResponseHeadersRead, effectiveToken);
            response.EnsureSuccessStatusCode();
            pooledBody.MarkConfirmedConsumed();
            await using var responseStream = await response.Content.ReadAsStreamAsync(effectiveToken);
            PipeReader pipeReader = PipeReader.Create(responseStream, new StreamPipeReaderOptions(bufferSize: 4096, leaveOpen: true));
            try
            {
                while (true)
                {
                    ReadResult read = await pipeReader.ReadAsync(effectiveToken);
                    ReadOnlySequence<byte> buffer = read.Buffer;
                    if (read.IsCompleted)
                    {
                        if (buffer.IsEmpty)
                        {
                            pipeReader.AdvanceTo(buffer.End);
                            throw new InvalidOperationException("Handler returned an empty bindings:evaluate response.");
                        }

                        if (buffer.IsSingleSegment)
                        {
                            var fastParsed = JsonSerializer.Deserialize(buffer.FirstSpan, ServerWireJson.BindingEvaluateBatchResponseV1)
                                ?? throw new InvalidOperationException("Handler returned an empty bindings:evaluate response.");
                            pipeReader.AdvanceTo(buffer.End);
                            return fastParsed;
                        }

                        pipeReader.AdvanceTo(buffer.Start);
                        var streamParsed = await JsonSerializer.DeserializeAsync(pipeReader.AsStream(), ServerWireJson.BindingEvaluateBatchResponseV1, effectiveToken)
                            ?? throw new InvalidOperationException("Handler returned an empty bindings:evaluate response.");
                        return streamParsed;
                    }

                    if (!buffer.IsSingleSegment)
                    {
                        pipeReader.AdvanceTo(buffer.Start);
                        var streamParsed = await JsonSerializer.DeserializeAsync(pipeReader.AsStream(), ServerWireJson.BindingEvaluateBatchResponseV1, effectiveToken)
                            ?? throw new InvalidOperationException("Handler returned an empty bindings:evaluate response.");
                        return streamParsed;
                    }

                    pipeReader.AdvanceTo(buffer.Start, buffer.End);
                }
            }
            finally
            {
                await pipeReader.CompleteAsync();
            }
        }
        catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested && timeoutCts.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"Handler unary bindings:evaluate request for deployment '{request.DeploymentId}' exceeded timeout ({this.unaryTimeout}).",
                ex);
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
            this.httpClient.Dispose();
        }
    }

    private async Task RunBatchPumpAsync(string tenant, string deploymentId, string graphDigest, ChannelReader<PendingItem> reader)
    {
        var batch = new List<PendingItem>(this.maxBatchSize);
        var token = this.shutdownCts.Token;
        try
        {
            while (await reader.WaitToReadAsync(CancellationToken.None))
            {
                batch.Clear();
                while (batch.Count < this.maxBatchSize && reader.TryRead(out var next))
                {
                    batch.Add(next);
                }

                if (batch.Count == 0)
                {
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
                    var disposedError = new ObjectDisposedException(nameof(HttpRemoteContinuationBindings));
                    foreach (var entry in batch)
                    {
                        entry.Completion.TrySetException(disposedError);
                    }

                    continue;
                }

                try
                {
                    int itemCount = batch.Count;
                    var wireItems = new BindingEvaluateItemV1[itemCount];
                    for (int i = 0; i < itemCount; i++)
                    {
                        wireItems[i] = batch[i].Item with { ItemId = WireItemId(i) };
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
                            var entry = batch[index];
                            entry.Completion.TrySetResult(results[index] with { ItemId = entry.Item.ItemId });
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
                            var entry = batch[index];
                            if (byId.TryGetValue(wireItems[index].ItemId, out var matched))
                            {
                                entry.Completion.TrySetResult(matched with { ItemId = entry.Item.ItemId });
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
                    foreach (var entry in batch)
                    {
                        entry.Completion.TrySetException(disposedError);
                    }
                }
                catch (Exception error)
                {
                    foreach (var entry in batch)
                    {
                        entry.Completion.TrySetException(error);
                    }
                }
            }
        }
        finally
        {
            var disposedError = new ObjectDisposedException(nameof(HttpRemoteContinuationBindings));
            while (reader.TryRead(out var leftover))
            {
                leftover.Completion.TrySetException(disposedError);
            }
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

    private sealed record PendingItem(
        BindingEvaluateItemV1 Item,
        ActivityContext TraceParent,
        TaskCompletionSource<BindingEvaluateResultV1> Completion);
}
