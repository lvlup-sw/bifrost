// =============================================================================
// <copyright file="RemoteAttemptStepMemoizer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Buffers;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;

namespace Bifrost.Server.Sdk;

/// <summary>
/// Identifies a remote memoized sub-step scoped to an authorized tenant and stable visit effect scope.
/// </summary>
public sealed record RemoteAttemptStepKey
{
    /// <summary>Gets the authoritative tenant partition.</summary>
    public required string Tenant { get; init; }

    /// <summary>Gets the stable effect scope preserved across retries of the same visit.</summary>
    public required string EffectScope { get; init; }

    /// <summary>Gets the deterministic caller-supplied sub-step key within the visit.</summary>
    public required string StepKey { get; init; }
}

/// <summary>
/// Replays inline sub-step memos across retries without read RPCs and fences new sub-step memo writes
/// against <c>Bifrost.Server</c> using the active attempt's scoped lease token.
/// </summary>
public interface IRemoteAttemptStepMemoizer
{
    /// <summary>Gets the number of sub-step reads satisfied from the inline retry snapshot.</summary>
    int ReplayedMemoCount { get; }

    /// <summary>Gets the number of fenced remote memo write RPCs issued during this attempt.</summary>
    int RemoteWriteCount { get; }

    /// <summary>
    /// Reads a previously committed JSON step outcome for <paramref name="key"/> from the inline snapshot
    /// with zero network reads, or returns <see langword="null"/> when absent.
    /// </summary>
    /// <param name="key">The composite attempt step key.</param>
    /// <param name="expectedSchemaId">Optional portable schema check.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The cached JSON value when present in the inline snapshot.</returns>
    ValueTask<JsonElement?> TryReadAsync(
        RemoteAttemptStepKey key,
        string? expectedSchemaId = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Writes a JSON step outcome for <paramref name="key"/> fenced by the attempt's scoped lease token,
    /// throwing <see cref="BifrostLeaseLostException"/> if the lease expired or was superseded.
    /// </summary>
    /// <param name="key">The composite attempt step key.</param>
    /// <param name="value">The serialized JSON outcome.</param>
    /// <param name="schemaId">Optional portable schema identifier.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The stored JSON value.</returns>
    ValueTask<JsonElement> StoreIfAbsentAsync(
        RemoteAttemptStepKey key,
        JsonElement value,
        string? schemaId = null,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// HTTP/2 implementation of <see cref="IRemoteAttemptStepMemoizer"/> hydrated from
/// <see cref="StepExecuteRequestV1.MemoSnapshot"/> and fenced via <c>POST /{prefix}/memos:write</c>.
/// </summary>
public sealed class RemoteAttemptStepMemoizer : IRemoteAttemptStepMemoizer
{
    private static readonly JsonSerializerOptions WireOptions = Bifrost.Buffers.BifrostJsonOptions.WithRelaxedEscaping(
        ContractsJson.Options,
        static options => options.WriteIndented = false);

    private readonly string tenant;
    private readonly string effectScope;
    private readonly string leaseToken;
    private readonly HttpClient? serverClient;
    private readonly Uri? serverBaseUri;
    private readonly string serverApiPrefix;
    private readonly Func<StepMemoFrameV1, CancellationToken, ValueTask>? streamMemoSink;
    private readonly ConcurrentDictionary<string, CachedEntry> entries = new(StringComparer.Ordinal);
    private int replayedCount;
    private int remoteWriteCount;

    /// <summary>Initializes a new instance of the <see cref="RemoteAttemptStepMemoizer"/> class.</summary>
    /// <param name="tenant">The owning tenant partition.</param>
    /// <param name="effectScope">The stable visit effect scope.</param>
    /// <param name="leaseToken">The active attempt's signed lease token.</param>
    /// <param name="memoSnapshot">Optional inline memo entries delivered with the retry request.</param>
    /// <param name="serverClient">Optional HTTP/2 client targeting <c>Bifrost.Server</c>.</param>
    /// <param name="serverBaseUri">Optional base URI of <c>Bifrost.Server</c> for unary fenced writes.</param>
    /// <param name="streamMemoSink">Optional callback emitting <see cref="StepMemoFrameV1"/> on the active NDJSON stream when explicitly enabled.</param>
    /// <param name="serverApiPrefix">Relative API prefix where <c>Bifrost.Server</c> is mounted (defaults to <c>bifrost/v1</c>).</param>
    public RemoteAttemptStepMemoizer(
        string tenant,
        string effectScope,
        string leaseToken,
        IReadOnlyList<HandlerMemoEntryV1>? memoSnapshot = null,
        HttpClient? serverClient = null,
        Uri? serverBaseUri = null,
        Func<StepMemoFrameV1, CancellationToken, ValueTask>? streamMemoSink = null,
        string serverApiPrefix = "bifrost/v1")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(effectScope);
        ArgumentException.ThrowIfNullOrWhiteSpace(leaseToken);
        ArgumentException.ThrowIfNullOrWhiteSpace(serverApiPrefix);

        this.tenant = tenant;
        this.effectScope = effectScope;
        this.leaseToken = leaseToken;
        this.serverClient = serverClient;
        this.serverBaseUri = serverBaseUri;
        this.serverApiPrefix = serverApiPrefix;
        this.streamMemoSink = streamMemoSink;

        if (memoSnapshot is null)
        {
            return;
        }

        foreach (var entry in memoSnapshot)
        {
            JsonElement element = WorkflowStateUpcasterChain.ToJsonElement(entry.Value);
            this.entries[entry.StepKey] = new CachedEntry(element, entry.SchemaId, FromSnapshot: true, Metered: entry.Metered == true);
        }
    }

    /// <inheritdoc/>
    public int ReplayedMemoCount => Volatile.Read(ref this.replayedCount);

    /// <inheritdoc/>
    public int RemoteWriteCount => Volatile.Read(ref this.remoteWriteCount);

    /// <inheritdoc/>
    public ValueTask<JsonElement?> TryReadAsync(
        RemoteAttemptStepKey key,
        string? expectedSchemaId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        this.ValidateKey(key);
        cancellationToken.ThrowIfCancellationRequested();

        if (!this.entries.TryGetValue(key.StepKey, out var entry))
        {
            return ValueTask.FromResult<JsonElement?>(null);
        }

        ValidateSchema(key, entry.SchemaId, expectedSchemaId, entry.Metered);
        if (entry.FromSnapshot)
        {
            Interlocked.Increment(ref this.replayedCount);
        }

        return ValueTask.FromResult<JsonElement?>(entry.Value);
    }

    /// <inheritdoc/>
    public async ValueTask<JsonElement> StoreIfAbsentAsync(
        RemoteAttemptStepKey key,
        JsonElement value,
        string? schemaId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        this.ValidateKey(key);
        if (value.ValueKind == JsonValueKind.Undefined)
        {
            throw new ArgumentException("A memoized step outcome must be a defined JSON value.", nameof(value));
        }

        cancellationToken.ThrowIfCancellationRequested();
        if (this.entries.TryGetValue(key.StepKey, out var existing))
        {
            ValidateSchema(key, existing.SchemaId, schemaId, existing.Metered);
            return existing.Value;
        }

        JsonElement cloned = value.Clone();
        string? effectiveSchemaId = schemaId;
        if (this.serverClient is not null && this.serverBaseUri is not null)
        {
            using var activity = BifrostHandlerSdkTelemetry.Source.StartActivity("bifrost.sdk.memo.write");
            activity?.SetTag("bifrost.step.key", key.StepKey);

            Uri targetUri = BifrostHandlerSdkRegistration.BuildServerCallbackUri(
                this.serverBaseUri,
                this.serverApiPrefix,
                "memos:write");
            using var httpRequest = new HttpRequestMessage(HttpMethod.Post, targetUri)
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            };
            BifrostHandlerSdkTelemetry.InjectTraceContext(httpRequest, activity);

            var payload = new FencedMemoWritePayload
            {
                Tenant = key.Tenant,
                EffectScope = key.EffectScope,
                LeaseToken = this.leaseToken,
                StepKey = key.StepKey,
                SchemaId = schemaId,
                Value = cloned,
            };
            byte[] utf8 = JsonSerializer.SerializeToUtf8Bytes(payload, WireOptions);
            httpRequest.Content = new ByteArrayContent(utf8);
            httpRequest.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");

            Interlocked.Increment(ref this.remoteWriteCount);
            using var response = await BoundedStreamReader.SendBufferedAsync(this.serverClient, httpRequest, cancellationToken);
            if (response.StatusCode is HttpStatusCode.Conflict or HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden)
            {
                throw new BifrostLeaseLostException(
                    response.StatusCode,
                    $"Fenced memo write for step '{key.StepKey}' was rejected with HTTP {(int)response.StatusCode}.");
            }

            response.EnsureSuccessStatusCode();
            await using var stream = await BoundedStreamReader.OpenContentAsync(response.Content, cancellationToken);
            var parsed = await JsonSerializer.DeserializeAsync<FencedMemoWriteReply>(stream, WireOptions, cancellationToken);
            if (parsed?.Value is { ValueKind: not JsonValueKind.Undefined } serverStored)
            {
                cloned = serverStored.Clone();
            }

            if (!string.IsNullOrWhiteSpace(parsed?.SchemaId))
            {
                effectiveSchemaId = parsed.SchemaId;
            }

            ValidateSchema(key, effectiveSchemaId, schemaId);
        }
        else if (this.streamMemoSink is not null)
        {
            await this.streamMemoSink(
                new StepMemoFrameV1
                {
                    StepKey = key.StepKey,
                    SchemaId = schemaId,
                    Digest = WorkflowStateUpcasterChain.ComputePrefixedSha256(cloned),
                    Value = cloned,
                },
                cancellationToken);
        }
        else
        {
            throw new InvalidOperationException(
                "BifrostHandlerSdkOptions.ServerBaseUri must be configured for fenced sub-step memo writes unless BifrostHandlerSdkOptions.AllowUnacknowledgedStreamMemos is explicitly enabled.");
        }

        var winner = this.entries.GetOrAdd(key.StepKey, new CachedEntry(cloned, effectiveSchemaId, FromSnapshot: false));
        ValidateSchema(key, winner.SchemaId, schemaId, winner.Metered);
        return winner.Value;
    }

    private static void ValidateSchema(RemoteAttemptStepKey key, string? storedSchemaId, string? expectedSchemaId, bool metered = false)
    {
        if (metered)
            throw new InvalidOperationException("This step belongs to a metered operation.");
        if (storedSchemaId is not null &&
            expectedSchemaId is not null &&
            !string.Equals(storedSchemaId, expectedSchemaId, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"Memoized step '{key.StepKey}' under effect '{key.EffectScope}' was recorded with schema '{storedSchemaId}', not '{expectedSchemaId}'.");
        }
    }

    private void ValidateKey(RemoteAttemptStepKey key)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key.Tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(key.EffectScope);
        ArgumentException.ThrowIfNullOrWhiteSpace(key.StepKey);
        if (!string.Equals(key.Tenant, this.tenant, StringComparison.Ordinal) ||
            !string.Equals(key.EffectScope, this.effectScope, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"RemoteAttemptStepMemoizer is scoped to ({this.tenant}, {this.effectScope}) and cannot access ({key.Tenant}, {key.EffectScope}).");
        }
    }

    private readonly record struct CachedEntry(JsonElement Value, string? SchemaId, bool FromSnapshot, bool Metered = false);

    private sealed record FencedMemoWritePayload
    {
        [JsonPropertyName("tenant")]
        public required string Tenant { get; init; }

        [JsonPropertyName("effectScope")]
        public required string EffectScope { get; init; }

        [JsonPropertyName("leaseToken")]
        public required string LeaseToken { get; init; }

        [JsonPropertyName("stepKey")]
        public required string StepKey { get; init; }

        [JsonPropertyName("schemaId")]
        public string? SchemaId { get; init; }

        [JsonPropertyName("value")]
        public required JsonElement Value { get; init; }
    }

    private sealed record FencedMemoWriteReply
    {
        [JsonPropertyName("value")]
        public JsonElement Value { get; init; }

        [JsonPropertyName("schemaId")]
        public string? SchemaId { get; init; }
    }
}
