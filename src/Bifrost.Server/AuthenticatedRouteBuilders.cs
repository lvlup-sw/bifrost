// =============================================================================
// <copyright file="AuthenticatedRouteBuilders.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.IO;
using System.IO.Pipelines;
using System.Net;
using System.Net.Http;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Buffers;
using Bifrost.Concurrency;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;

namespace Bifrost.Server;

/// <summary>Closed route authentication classification attached to every mapped endpoint in <c>Bifrost.Server</c>.</summary>
[Bifrost.Conventions.ClosedOutcome]
internal enum RouteAuthKind
{
    /// <summary>Authenticated peer-to-peer cell/escrow/bucket route.</summary>
    Peer,

    /// <summary>Authenticated worker callback route (effects, memos, awakeables).</summary>
    Worker,

    /// <summary>Authenticated tenant or operator route.</summary>
    Operator,

    /// <summary>Explicitly unauthenticated liveness or readiness health probe.</summary>
    PublicHealth,
}

/// <summary>Endpoint metadata recording the explicit authentication classification of a mapped route.</summary>
/// <param name="Kind">The route authentication category.</param>
internal sealed record RouteAuthClassification(RouteAuthKind Kind);

/// <summary>
/// Typed authenticated route builders for <c>Bifrost.Server</c> (DR-29, BFI017).
/// Every endpoint registered on <c>Bifrost.Server</c> enters through one of these builders so
/// peer/worker/operator/health classification is explicit at compile time and inspectable via <see cref="EndpointDataSource"/>.
/// </summary>
internal static class AuthenticatedRouteBuilders
{
    private static readonly RouteAuthClassification PeerMetadata = new(RouteAuthKind.Peer);
    private static readonly RouteAuthClassification WorkerMetadata = new(RouteAuthKind.Worker);
    private static readonly RouteAuthClassification OperatorMetadata = new(RouteAuthKind.Operator);
    private static readonly RouteAuthClassification PublicHealthMetadata = new(RouteAuthKind.PublicHealth);

    /// <summary>Maps an authenticated peer-to-peer POST route (cell relay, escrow, bucket moves).</summary>
    /// <param name="endpoints">The endpoint route builder.</param>
    /// <param name="pattern">The route pattern.</param>
    /// <param name="handler">The request handler delegate.</param>
    /// <returns>The configured endpoint convention builder.</returns>
    public static RouteHandlerBuilder MapPeerAuthenticatedPost(
        this IEndpointRouteBuilder endpoints,
        string pattern,
        Delegate handler) => endpoints.MapPost(pattern, handler).WithMetadata(PeerMetadata);

    /// <summary>Maps an authenticated peer-to-peer GET route.</summary>
    /// <param name="endpoints">The endpoint route builder.</param>
    /// <param name="pattern">The route pattern.</param>
    /// <param name="handler">The request handler delegate.</param>
    /// <returns>The configured endpoint convention builder.</returns>
    public static RouteHandlerBuilder MapPeerAuthenticatedGet(
        this IEndpointRouteBuilder endpoints,
        string pattern,
        Delegate handler) => endpoints.MapGet(pattern, handler).WithMetadata(PeerMetadata);

    /// <summary>Maps a worker-authenticated POST route (callbacks, memos, effects, awakeables).</summary>
    /// <param name="endpoints">The endpoint route builder.</param>
    /// <param name="pattern">The route pattern.</param>
    /// <param name="handler">The request handler delegate.</param>
    /// <returns>The configured endpoint convention builder.</returns>
    public static RouteHandlerBuilder MapWorkerAuthenticatedPost(
        this IEndpointRouteBuilder endpoints,
        string pattern,
        Delegate handler) => endpoints.MapPost(pattern, handler).WithMetadata(WorkerMetadata);

    /// <summary>Maps a tenant/operator-authenticated POST route.</summary>
    /// <param name="endpoints">The endpoint route builder.</param>
    /// <param name="pattern">The route pattern.</param>
    /// <param name="handler">The request handler delegate.</param>
    /// <returns>The configured endpoint convention builder.</returns>
    public static RouteHandlerBuilder MapOperatorRoute(
        this IEndpointRouteBuilder endpoints,
        string pattern,
        Delegate handler) => endpoints.MapPost(pattern, handler).WithMetadata(OperatorMetadata);

    /// <summary>Maps a tenant/operator-authenticated GET route.</summary>
    /// <param name="endpoints">The endpoint route builder.</param>
    /// <param name="pattern">The route pattern.</param>
    /// <param name="handler">The request handler delegate.</param>
    /// <returns>The configured endpoint convention builder.</returns>
    public static RouteHandlerBuilder MapOperatorGetRoute(
        this IEndpointRouteBuilder endpoints,
        string pattern,
        Delegate handler) => endpoints.MapGet(pattern, handler).WithMetadata(OperatorMetadata);

    /// <summary>Maps a tenant/operator-authenticated PUT route.</summary>
    /// <param name="endpoints">The endpoint route builder.</param>
    /// <param name="pattern">The route pattern.</param>
    /// <param name="handler">The request handler delegate.</param>
    /// <returns>The configured endpoint convention builder.</returns>
    public static RouteHandlerBuilder MapOperatorPutRoute(
        this IEndpointRouteBuilder endpoints,
        string pattern,
        Delegate handler) => endpoints.MapPut(pattern, handler).WithMetadata(OperatorMetadata);

    /// <summary>Maps an explicitly unauthenticated liveness or readiness health endpoint.</summary>
    /// <param name="endpoints">The endpoint route builder.</param>
    /// <param name="pattern">The health route pattern.</param>
    /// <param name="handler">The health check handler delegate.</param>
    /// <returns>The configured endpoint convention builder.</returns>
    public static RouteHandlerBuilder MapExplicitlyPublicHealth(
        this IEndpointRouteBuilder endpoints,
        string pattern,
        Delegate handler) => endpoints.MapGet(pattern, handler).WithMetadata(PublicHealthMetadata);
}

/// <summary>Closed outcome returned by <see cref="BoundedIngress"/> reads (DR-29, BFI012).</summary>
/// <typeparam name="T">The decoded payload type.</typeparam>
[Bifrost.Conventions.ClosedOutcome]
internal abstract class IngressReadResult<T>
{
    private IngressReadResult()
    {
    }

    /// <summary>Exhaustive visitor over ingress read dispositions.</summary>
    /// <typeparam name="TResult">The result type.</typeparam>
    /// <param name="accepted">Invoked when the payload was decoded within byte limits.</param>
    /// <param name="badRequest">Invoked when the JSON payload was malformed or null.</param>
    /// <param name="payloadTooLarge">Invoked when the body exceeded the byte limit.</param>
    /// <returns>The mapped result.</returns>
    public abstract TResult Match<TResult>(
        Func<Accepted, TResult> accepted,
        Func<BadRequest, TResult> badRequest,
        Func<PayloadTooLarge, TResult> payloadTooLarge);

    /// <summary>Valid payload decoded within bounds.</summary>
    internal sealed class Accepted(T value) : IngressReadResult<T>
    {
        /// <summary>Gets the decoded value.</summary>
        public T Value { get; } = value;

        /// <inheritdoc/>
        public override TResult Match<TResult>(
            Func<Accepted, TResult> accepted,
            Func<BadRequest, TResult> badRequest,
            Func<PayloadTooLarge, TResult> payloadTooLarge) => accepted(this);
    }

    /// <summary>Malformed JSON or empty body.</summary>
    internal sealed class BadRequest(string reason) : IngressReadResult<T>
    {
        /// <summary>Gets the rejection reason.</summary>
        public string Reason { get; } = reason;

        /// <inheritdoc/>
        public override TResult Match<TResult>(
            Func<Accepted, TResult> accepted,
            Func<BadRequest, TResult> badRequest,
            Func<PayloadTooLarge, TResult> payloadTooLarge) => badRequest(this);
    }

    /// <summary>Inbound body exceeded the configured byte ceiling.</summary>
    internal sealed class PayloadTooLarge(long limitBytes) : IngressReadResult<T>
    {
        /// <summary>Gets the configured limit in bytes.</summary>
        public long LimitBytes { get; } = limitBytes;

        /// <inheritdoc/>
        public override TResult Match<TResult>(
            Func<Accepted, TResult> accepted,
            Func<BadRequest, TResult> badRequest,
            Func<PayloadTooLarge, TResult> payloadTooLarge) => payloadTooLarge(this);
    }
}

/// <summary>Single bounded JSON ingress chokepoint for <c>Bifrost.Server</c> (DR-29, BFI012).</summary>
internal static class BoundedIngress
{
    /// <summary>Default maximum inbound request payload size (16 MiB).</summary>
    public const int DefaultMaxBytes = BoundedStreamReader.DefaultMaxBytes;

    /// <summary>Reads and deserializes a JSON request body strictly bounded by <paramref name="maxBytes"/>.</summary>
    /// <typeparam name="T">The target payload type.</typeparam>
    /// <param name="http">The HTTP context.</param>
    /// <param name="typeInfo">The source-generated JSON type info.</param>
    /// <param name="maxBytes">Maximum accepted body length in bytes.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A closed <see cref="IngressReadResult{T}"/>.</returns>
    public static ValueTask<IngressReadResult<T>> ReadAsync<T>(
        HttpContext http,
        JsonTypeInfo<T> typeInfo,
        long maxBytes = DefaultMaxBytes,
        CancellationToken cancellationToken = default)
    {
        return ReadJsonAsync(http.Request, typeInfo, options: null, maxBytes, cancellationToken);
    }

    /// <summary>Reads and deserializes a JSON request body strictly bounded by <paramref name="maxBytes"/> using reflection options.</summary>
    /// <typeparam name="T">The target payload type.</typeparam>
    /// <param name="request">The HTTP request.</param>
    /// <param name="options">Optional serializer options.</param>
    /// <param name="maxBytes">Maximum accepted body length in bytes.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A closed <see cref="IngressReadResult{T}"/>.</returns>
    public static ValueTask<IngressReadResult<T>> ReadAsync<T>(
        HttpRequest request,
        JsonSerializerOptions? options = null,
        long maxBytes = DefaultMaxBytes,
        CancellationToken cancellationToken = default)
    {
        return ReadJsonAsync<T>(request, typeInfo: null, options ?? JsonSerializerOptions.Web, maxBytes, cancellationToken);
    }

    /// <summary>Reads the original bytes for signing or schema validation without normalizing the payload.</summary>
    public static async ValueTask<PooledByteBufferWriter> ReadBytesAsync(
        HttpRequest request,
        CancellationToken cancellationToken,
        int maxBytes = DefaultMaxBytes)
    {
        CheckLength(request, maxBytes);
        return await ReadBytesAsync(request.Body, maxBytes, cancellationToken);
    }

    /// <summary>Reads a required or optional JSON command. An empty body can use a caller-provided default.</summary>
    public static async ValueTask<T?> ReadCommandAsync<T>(
        HttpRequest request,
        JsonTypeInfo<T>? typeInfo,
        JsonSerializerOptions? options,
        CancellationToken cancellationToken,
        Func<T>? onEmpty = null)
    {
        try
        {
            return await DecodeAsync(request, typeInfo, options, DefaultMaxBytes, cancellationToken, onEmpty);
        }
        catch (JsonException)
        {
            return default;
        }
    }

    private static async ValueTask<IngressReadResult<T>> ReadJsonAsync<T>(
        HttpRequest request,
        JsonTypeInfo<T>? typeInfo,
        JsonSerializerOptions? options,
        long maxBytes,
        CancellationToken cancellationToken)
    {
        try
        {
            var decoded = await DecodeAsync(request, typeInfo, options, maxBytes, cancellationToken, onEmpty: null);
            return decoded is null
                ? new IngressReadResult<T>.BadRequest("Request body deserialized to null.")
                : new IngressReadResult<T>.Accepted(decoded);
        }
        catch (BadHttpRequestException ex) when (ex.StatusCode == StatusCodes.Status413PayloadTooLarge)
        {
            return new IngressReadResult<T>.PayloadTooLarge(maxBytes);
        }
        catch (Exception ex) when (ex is BadHttpRequestException or JsonException)
        {
            return new IngressReadResult<T>.BadRequest(ex.Message);
        }
    }

    private static async ValueTask<T?> DecodeAsync<T>(
        HttpRequest request,
        JsonTypeInfo<T>? typeInfo,
        JsonSerializerOptions? options,
        long maxBytes,
        CancellationToken cancellationToken,
        Func<T>? onEmpty)
    {
        CheckLength(request, maxBytes);
        var reader = request.BodyReader;
        var read = await reader.ReadAsync(cancellationToken);
        var buffer = read.Buffer;
        if (read.IsCanceled)
        {
            reader.AdvanceTo(buffer.Start);
            throw new OperationCanceledException(cancellationToken);
        }

        if (buffer.Length > maxBytes)
        {
            reader.AdvanceTo(buffer.End);
            throw TooLarge(maxBytes);
        }

        if (read.IsCompleted && buffer.IsSingleSegment)
        {
            using var readLease = new CompletedRead(reader, buffer.End);
            return Decode(buffer.FirstSpan, typeInfo, options, onEmpty);
        }

        reader.AdvanceTo(buffer.Start);
        await using var stream = reader.AsStream(leaveOpen: true);
        using var bytes = await ReadBytesAsync(stream, (int)Math.Min(maxBytes, Array.MaxLength), cancellationToken);
        return Decode(bytes.WrittenSpan, typeInfo, options, onEmpty);
    }

    [Bifrost.Conventions.ResourcePrimitive]
    private readonly struct CompletedRead(PipeReader reader, SequencePosition end) : IDisposable
    {
        public void Dispose() => reader.AdvanceTo(end);
    }

    private static T? Decode<T>(
        ReadOnlySpan<byte> bytes,
        JsonTypeInfo<T>? typeInfo,
        JsonSerializerOptions? options,
        Func<T>? onEmpty)
    {
        if (bytes.IsEmpty)
        {
            return onEmpty is null ? throw new JsonException("Request body is empty.") : onEmpty();
        }

        var payload = BoundedStreamReader.StripUtf8Bom(bytes);
        if (typeof(T) == typeof(ServerWorkflowStartRequest) && typeInfo is not null &&
            HttpStepExecutor.TryReadFastWorkflowStartRequest(payload, out var fast))
        {
            return (T?)(object?)fast;
        }

        return typeInfo is null ? JsonSerializer.Deserialize<T>(payload, options) : JsonSerializer.Deserialize(payload, typeInfo);
    }

    private static async ValueTask<PooledByteBufferWriter> ReadBytesAsync(Stream stream, int maxBytes, CancellationToken cancellationToken)
    {
        try
        {
            return await BoundedStreamReader.ReadToPooledWriterAsync(stream, maxBytes, cancellationToken, clearOnReturn: true);
        }
        catch (InvalidDataException)
        {
            throw TooLarge(maxBytes);
        }
    }

    private static void CheckLength(HttpRequest request, long maxBytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);
        if (request.ContentLength > maxBytes)
        {
            throw TooLarge(maxBytes);
        }
    }

    private static BadHttpRequestException TooLarge(long limit) =>
        new($"Payload exceeds the {limit}-byte limit.", StatusCodes.Status413PayloadTooLarge);
}

/// <summary>Single outbound HTTP/2 client factory chokepoint for <c>Bifrost.Server</c> (DR-29, BFI012).</summary>
internal static class Http2RelayClient
{
    /// <summary>Creates an HTTP/2-exact request message.</summary>
    /// <param name="method">The HTTP method.</param>
    /// <param name="requestUri">The target URI.</param>
    /// <param name="content">Optional request content.</param>
    /// <returns>An <see cref="HttpRequestMessage"/> pinned to HTTP/2 exact.</returns>
    public static HttpRequestMessage CreateRequest(HttpMethod method, string requestUri, HttpContent? content = null) =>
        new(method, requestUri)
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = content,
        };

    /// <summary>Creates an HTTP/2-exact request message.</summary>
    /// <param name="method">The HTTP method.</param>
    /// <param name="requestUri">The target URI.</param>
    /// <param name="content">Optional request content.</param>
    /// <returns>An <see cref="HttpRequestMessage"/> pinned to HTTP/2 exact.</returns>
    public static HttpRequestMessage CreateRequest(HttpMethod method, Uri requestUri, HttpContent? content = null) =>
        new(method, requestUri)
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = content,
        };

    /// <summary>Creates an HTTP/2-configured <see cref="HttpClient"/> with redirects disabled recursively.</summary>
    /// <param name="handler">The inner HTTP message handler.</param>
    /// <param name="disposeHandler">Whether disposing the client disposes the handler.</param>
    /// <param name="timeout">Optional client timeout.</param>
    /// <returns>The configured HTTP/2 client.</returns>
    public static HttpClient CreateClient(HttpMessageHandler handler, bool disposeHandler = true, TimeSpan? timeout = null)
    {
        using var client = ResourceAcquisition.Own(new HttpClient(handler, disposeHandler));
        DisableRedirectsRecursively(handler);
        client.Value.DefaultRequestVersion = HttpVersion.Version20;
        client.Value.DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact;
        if (timeout is { } configuredTimeout)
        {
            client.Value.Timeout = configuredTimeout;
        }

        return client.Transfer();
    }

    /// <summary>Drain all owned HTTP resources even when an earlier transport fails during shutdown.</summary>
    [Bifrost.Conventions.ResourcePrimitive]
    internal readonly struct OwnedResources(IEnumerable<IDisposable>? resources) : IDisposable
    {
        /// <inheritdoc/>
        public void Dispose()
        {
            if (resources is null)
            {
                return;
            }

            List<Exception>? errors = null;
            foreach (var resource in resources)
            {
                try
                {
                    resource.Dispose();
                }
                catch (Exception error)
                {
                    (errors ??= []).Add(error);
                }
            }

            if (errors is not null)
            {
                throw new AggregateException("Could not release all owned HTTP resources.", errors);
            }
        }
    }

    private static void DisableRedirectsRecursively(HttpMessageHandler? handler)
    {
        while (handler is not null)
        {
            if (handler is SocketsHttpHandler sockets)
            {
                sockets.AllowAutoRedirect = false;
                return;
            }

            if (handler is HttpClientHandler clientHandler)
            {
                clientHandler.AllowAutoRedirect = false;
                return;
            }

            handler = handler is DelegatingHandler delegating ? delegating.InnerHandler : null;
        }
    }
}
