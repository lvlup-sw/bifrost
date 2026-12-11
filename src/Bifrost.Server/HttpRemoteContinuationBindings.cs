// =============================================================================
// <copyright file="HttpRemoteContinuationBindings.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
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
    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
    };

    private readonly HttpClient httpClient;
    private readonly bool ownsHttpClient;
    private readonly IServerHandlerEndpointResolver endpointResolver;
    private readonly int maxBatchSize;
    private readonly ConcurrentDictionary<(string DeploymentId, string GraphDigest), Channel<PendingItem>> lanes = new();
    private readonly ConcurrentDictionary<(string DeploymentId, string BindingId), string> pointerHints = new();
    private readonly CancellationTokenSource shutdownCts = new();
    private readonly ConcurrentBag<Task> pumpTasks = [];

    /// <summary>Initializes a new instance of the <see cref="HttpRemoteContinuationBindings"/> class.</summary>
    /// <param name="httpClient">The HTTP/2 client targeting Handler SDK endpoints.</param>
    /// <param name="endpointResolver">Resolver mapping deployments to worker base URIs.</param>
    /// <param name="maxBatchSize">Maximum items coalesced per HTTP/2 request (`1..128`).</param>
    public HttpRemoteContinuationBindings(
        HttpClient httpClient,
        IServerHandlerEndpointResolver endpointResolver,
        int maxBatchSize = 128)
        : this(httpClient, ownsHttpClient: false, endpointResolver, maxBatchSize)
    {
    }

    internal HttpRemoteContinuationBindings(
        HttpClient httpClient,
        bool ownsHttpClient,
        IServerHandlerEndpointResolver endpointResolver,
        int maxBatchSize)
    {
        ArgumentNullException.ThrowIfNull(httpClient);
        ArgumentNullException.ThrowIfNull(endpointResolver);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxBatchSize, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxBatchSize, 128);
        this.httpClient = httpClient;
        this.ownsHttpClient = ownsHttpClient;
        this.endpointResolver = endpointResolver;
        this.maxBatchSize = maxBatchSize;
    }

    /// <summary>Registers a compiler-emitted <c>B3-lite</c> RFC 6901 JSON Pointer hint discovered for a deployment binding.</summary>
    /// <param name="deploymentId">The immutable deployment identifier.</param>
    /// <param name="bindingId">The binding identifier.</param>
    /// <param name="jsonPointer">The RFC 6901 JSON Pointer.</param>
    public void RegisterJsonPointerHint(string deploymentId, string bindingId, string jsonPointer)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deploymentId);
        ArgumentException.ThrowIfNullOrWhiteSpace(bindingId);
        ArgumentNullException.ThrowIfNull(jsonPointer);
        _ = Rfc6901JsonPointer.TryEvaluate(default, jsonPointer, out _);
        this.pointerHints[(deploymentId, bindingId)] = jsonPointer;
    }

    /// <summary>
    /// Extracts a key via <c>B3-lite</c> RFC 6901 JSON Pointer when registered and present on <paramref name="payload"/>,
    /// falling back to batched <c>B2</c> <c>bindings:evaluate</c> otherwise.
    /// </summary>
    /// <param name="deploymentId">The target deployment identifier.</param>
    /// <param name="graphDigest">The 64-hex service graph digest.</param>
    /// <param name="bindingId">The key-selector binding identifier.</param>
    /// <param name="payload">The JSON payload.</param>
    /// <param name="evaluatedAtUtc">The deterministic UTC timestamp.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The extracted scalar key.</returns>
    public async ValueTask<(string? Key, bool UsedPointerFastPath)> EvaluateKeyOrPointerAsync(
        string deploymentId,
        string graphDigest,
        string bindingId,
        JsonElement payload,
        DateTimeOffset evaluatedAtUtc,
        CancellationToken cancellationToken = default)
    {
        if (this.pointerHints.TryGetValue((deploymentId, bindingId), out string? pointer) &&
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
        var result = await this.EvaluateItemAsync(deploymentId, graphDigest, item, cancellationToken);
        string? remoteKey = result.FairnessKey ?? result.OperationKey;
        if (remoteKey is null && result.Output is JsonElement element && element.ValueKind == JsonValueKind.String)
        {
            remoteKey = element.GetString();
        }

        return (remoteKey, false);
    }

    /// <summary>
    /// Evaluates a single <see cref="BindingEvaluateItemV1"/>, automatically coalescing concurrent callers targeting the
    /// same <c>(deploymentId, graphDigest)</c> into one batched <c>POST /bifrost/v1/bindings:evaluate</c> HTTP/2 request.
    /// </summary>
    /// <param name="deploymentId">The target deployment identifier.</param>
    /// <param name="graphDigest">The 64-hex service graph digest.</param>
    /// <param name="item">The evaluation item.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The matched <see cref="BindingEvaluateResultV1"/>.</returns>
    public async ValueTask<BindingEvaluateResultV1> EvaluateItemAsync(
        string deploymentId,
        string graphDigest,
        BindingEvaluateItemV1 item,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deploymentId);
        ArgumentException.ThrowIfNullOrWhiteSpace(graphDigest);
        ArgumentNullException.ThrowIfNull(item);

        var tcs = new TaskCompletionSource<BindingEvaluateResultV1>(TaskCreationOptions.RunContinuationsAsynchronously);
        var channel = this.lanes.GetOrAdd(
            (deploymentId, graphDigest),
            key =>
            {
                var created = Channel.CreateUnbounded<PendingItem>(new UnboundedChannelOptions
                {
                    SingleReader = true,
                    SingleWriter = false,
                });
                this.pumpTasks.Add(this.RunBatchPumpAsync(key.DeploymentId, key.GraphDigest, created.Reader));
                return created;
            });

        var pending = new PendingItem(item, Activity.Current?.Context ?? default, tcs);
        ObjectDisposedException.ThrowIf(!channel.Writer.TryWrite(pending), this);

        return await tcs.Task.WaitAsync(cancellationToken);
    }

    /// <summary>Sends an explicit batch directly to <c>POST /bifrost/v1/bindings:evaluate</c> over HTTP/2.</summary>
    /// <param name="request">The batched request payload.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The batched response payload.</returns>
    public async ValueTask<BindingEvaluateBatchResponseV1> SendBatchAsync(
        BindingEvaluateBatchRequestV1 request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        Uri baseUri = this.endpointResolver.ResolveEndpoint(request.DeploymentId);
        Uri targetUri = new(baseUri, "/bifrost/v1/bindings:evaluate");

        using var activity = BifrostServerTelemetry.StartOutboundActivity("bifrost.server.bindings.evaluate");
        activity?.SetTag("bifrost.deployment.id", request.DeploymentId);
        activity?.SetTag("bifrost.batch.size", request.Items.Count);

        using var httpRequest = new HttpRequestMessage(HttpMethod.Post, targetUri)
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        BifrostServerTelemetry.InjectTraceContext(httpRequest, activity, out _, out _);
        byte[] body = JsonSerializer.SerializeToUtf8Bytes(request, WireOptions);
        httpRequest.Content = new ByteArrayContent(body);
        httpRequest.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");

        using var response = await this.httpClient.SendAsync(httpRequest, cancellationToken);
        response.EnsureSuccessStatusCode();
        await using var responseStream = await response.Content.ReadAsStreamAsync(cancellationToken);
        var parsed = await JsonSerializer.DeserializeAsync<BindingEvaluateBatchResponseV1>(responseStream, WireOptions, cancellationToken)
            ?? throw new InvalidOperationException("Handler returned an empty bindings:evaluate response.");
        return parsed;
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        await this.shutdownCts.CancelAsync();
        foreach (var channel in this.lanes.Values)
        {
            channel.Writer.TryComplete();
        }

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

    private async Task RunBatchPumpAsync(string deploymentId, string graphDigest, ChannelReader<PendingItem> reader)
    {
        var batch = new List<PendingItem>(this.maxBatchSize);
        var token = this.shutdownCts.Token;
        while (await reader.WaitToReadAsync(token))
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

            try
            {
                var request = new BindingEvaluateBatchRequestV1
                {
                    ProtocolVersion = "1.0",
                    DeploymentId = deploymentId,
                    GraphDigest = graphDigest,
                    Items = batch.Select((entry, index) => entry.Item with { ItemId = WireItemId(index) }).ToArray(),
                };
                var response = await this.SendBatchAsync(request, token);
                var byId = new Dictionary<string, BindingEvaluateResultV1>(StringComparer.Ordinal);
                foreach (var result in response.Results)
                {
                    byId.TryAdd(result.ItemId, result);
                }

                for (int index = 0; index < batch.Count; index++)
                {
                    var entry = batch[index];
                    if (byId.TryGetValue(WireItemId(index), out var matched))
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
            catch (Exception error)
            {
                foreach (var entry in batch)
                {
                    entry.Completion.TrySetException(error);
                }
            }
        }
    }

    /// <summary>
    /// Returns the item ID sent on the wire for a batch position. Callers can reuse an item ID across
    /// concurrent submissions, so the batch correlates results by position and restores each caller's ID.
    /// </summary>
    private static string WireItemId(int index) => index.ToString(CultureInfo.InvariantCulture);

    private sealed record PendingItem(
        BindingEvaluateItemV1 Item,
        ActivityContext TraceParent,
        TaskCompletionSource<BindingEvaluateResultV1> Completion);
}
