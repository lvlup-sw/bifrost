// =============================================================================
// <copyright file="BifrostClient.Ndjson.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Net.Http.Headers;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Buffers;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Transport;

namespace Bifrost.Client;

public sealed partial class BifrostClient
{
    private const string NdjsonMediaType = "application/x-ndjson";

    /// <summary>
    /// The largest NDJSON record the client retains, complete or not. A response that sends a longer
    /// record (for example, an unterminated string without a line feed) is rejected before parsing.
    /// </summary>
    internal const int MaxNdjsonRecordBytes = 8 * 1024 * 1024;
    private static readonly MediaTypeWithQualityHeaderValue NdjsonAcceptHeader = new(NdjsonMediaType);

    /// <summary>Streams authorized retained work from one exact scope and generation as newline-delimited JSON.</summary>
    /// <remarks>
    /// The stream carries one page of at most <c>query.Limit</c> records, each checked against its wire
    /// contract like the JSON search. It does not expose the continuation cursor; page through larger
    /// result sets with the matching JSON search method, which returns the cursor.
    /// </remarks>
    /// <param name="query">The bounded scope search query.</param>
    /// <param name="cancellationToken">Cancels the HTTP request or stream enumeration.</param>
    /// <returns>An asynchronous sequence of validated work status records.</returns>
    public IAsyncEnumerable<JobStatusV1> StreamScopeAsync(JobScopeSearchV1 query, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        if (!JobHttpProtocol.IsValid(query))
        {
            throw new ArgumentException("Scope search requires a bounded admission window of " + WorkSearchWindow.Description + ".", nameof(query));
        }

        return this.StreamScopeCoreAsync(query, cancellationToken);
    }

    /// <summary>Streams authorized retained work from one native physical allocation pool as newline-delimited JSON.</summary>
    /// <remarks>
    /// The stream carries one page of at most <c>query.Limit</c> records, each checked against its wire
    /// contract like the JSON search. It does not expose the continuation cursor; page through larger
    /// result sets with the matching JSON search method, which returns the cursor.
    /// </remarks>
    /// <param name="query">The bounded pool search query.</param>
    /// <param name="cancellationToken">Cancels the HTTP request or stream enumeration.</param>
    /// <returns>An asynchronous sequence of validated work status records.</returns>
    public IAsyncEnumerable<JobStatusV1> StreamPoolAsync(JobPoolSearchV1 query, CancellationToken cancellationToken = default) =>
        this.StreamPoolCoreEntry(query, JobHttpProtocol.PoolSearch, cancellationToken);

    /// <summary>Streams visible retained work whose original route recorded the requested class as newline-delimited JSON.</summary>
    /// <remarks>
    /// The stream carries one page of at most <c>query.Limit</c> records, each checked against its wire
    /// contract like the JSON search. It does not expose the continuation cursor; page through larger
    /// result sets with the matching JSON search method, which returns the cursor.
    /// </remarks>
    /// <param name="query">The bounded pool search query.</param>
    /// <param name="workClass">The work class filter segment.</param>
    /// <param name="cancellationToken">Cancels the HTTP request or stream enumeration.</param>
    /// <returns>An asynchronous sequence of validated work status records.</returns>
    public IAsyncEnumerable<JobStatusV1> StreamPoolByClassAsync(
        JobPoolSearchV1 query,
        WorkflowWorkClass workClass,
        CancellationToken cancellationToken = default) =>
        this.StreamPoolCoreEntry(query, JobHttpProtocol.PoolSearch + JobHttpProtocol.ClassSearchSegment(workClass), cancellationToken);

    /// <summary>Streams discovered work in one host-bound original ledger as newline-delimited JSON.</summary>
    /// <remarks>
    /// The stream carries one page of at most <c>query.Limit</c> records, each checked against its wire
    /// contract like the JSON search. It does not expose the continuation cursor; page through larger
    /// result sets with the matching JSON search method, which returns the cursor.
    /// </remarks>
    /// <param name="query">The bounded archive discovery query.</param>
    /// <param name="cancellationToken">Cancels the HTTP request or stream enumeration.</param>
    /// <returns>An asynchronous sequence of validated archived work summaries.</returns>
    public IAsyncEnumerable<ArchivedWorkSummaryV1> StreamArchivedWorkAsync(
        ArchivedWorkSearchV1 query,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        if (!ArchivedWorkDiscovery.IsValid(query))
        {
            throw new ArgumentException("Specify a bounded archive query.", nameof(query));
        }

        return this.StreamArchivedWorkCoreAsync(query, cancellationToken);
    }

    /// <summary>Posts a JSON request with <c>Accept: application/x-ndjson</c> and streams deserialized items.</summary>
    /// <typeparam name="TRequest">The request payload type.</typeparam>
    /// <typeparam name="TItem">The streamed NDJSON item type.</typeparam>
    /// <param name="requestUri">The endpoint path relative to <see cref="HttpClient.BaseAddress"/> or an absolute URI.</param>
    /// <param name="body">The request body value.</param>
    /// <param name="requestTypeInfo">The JSON metadata for <typeparamref name="TRequest"/>.</param>
    /// <param name="itemTypeInfo">The JSON metadata for <typeparamref name="TItem"/>.</param>
    /// <param name="cancellationToken">Cancels the HTTP request or stream enumeration.</param>
    /// <returns>An asynchronous sequence of deserialized items, or empty when the server responds with 404.</returns>
    public IAsyncEnumerable<TItem> StreamNdjsonAsync<TRequest, TItem>(
        Uri requestUri,
        TRequest body,
        JsonTypeInfo<TRequest> requestTypeInfo,
        JsonTypeInfo<TItem> itemTypeInfo,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(requestUri);
        ArgumentNullException.ThrowIfNull(requestTypeInfo);
        ArgumentNullException.ThrowIfNull(itemTypeInfo);

        return this.PostNdjsonTypedAsync(requestUri, body, requestTypeInfo, itemTypeInfo, cancellationToken);
    }

    /// <summary>Streams and deserializes <c>application/x-ndjson</c> items from an HTTP response.</summary>
    /// <typeparam name="TItem">The streamed NDJSON item type.</typeparam>
    /// <param name="response">The HTTP response whose headers have been read.</param>
    /// <param name="itemTypeInfo">The JSON metadata for <typeparamref name="TItem"/>.</param>
    /// <param name="cancellationToken">Cancels stream reading and deserialization.</param>
    /// <returns>An asynchronous sequence of deserialized items, or empty when <paramref name="response"/> is 404.</returns>
    public static IAsyncEnumerable<TItem> ReadNdjsonAsync<TItem>(
        HttpResponseMessage response,
        JsonTypeInfo<TItem> itemTypeInfo,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(response);
        ArgumentNullException.ThrowIfNull(itemTypeInfo);
        return ReadNdjsonCoreAsync(response, itemTypeInfo, cancellationToken);
    }

    private IAsyncEnumerable<JobStatusV1> StreamPoolCoreEntry(
        JobPoolSearchV1 query,
        string path,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(query);
        if (!JobHttpProtocol.IsValid(query))
        {
            throw new ArgumentException("Pool search requires a bounded admission window of " + WorkSearchWindow.Description + ".", nameof(query));
        }

        return this.StreamPoolCoreAsync(query, path, cancellationToken);
    }

    private async IAsyncEnumerable<JobStatusV1> StreamScopeCoreAsync(
        JobScopeSearchV1 query,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        ReceiptV1? previous = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        long count = 0;

        await foreach (var item in this.PostNdjsonWireAsync(
            RelativeUri(JobHttpProtocol.Prefix.TrimStart('/') + JobHttpProtocol.ScopeSearch),
            query,
            WireJsonContext.Default.JobStatusV1,
            cancellationToken))
        {
            if (count >= query.Limit || !IsWireValid(item) || !JobHttpProtocol.IsValidScopeSearchItem(query, item, seen, ref previous))
            {
                throw new HttpRequestException("The server returned invalid scoped work search results.");
            }

            count++;
            yield return item;
        }
    }

    private async IAsyncEnumerable<JobStatusV1> StreamPoolCoreAsync(
        JobPoolSearchV1 query,
        string path,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        ReceiptV1? previous = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        long count = 0;

        await foreach (var item in this.PostNdjsonWireAsync(
            RelativeUri(JobHttpProtocol.Prefix.TrimStart('/') + path),
            query,
            WireJsonContext.Default.JobStatusV1,
            cancellationToken))
        {
            if (count >= query.Limit || !IsWireValid(item) || !JobHttpProtocol.IsValidPoolSearchItem(query, item, seen, ref previous))
            {
                throw new HttpRequestException("The server returned invalid pool work search results.");
            }

            count++;
            yield return item;
        }
    }

    private async IAsyncEnumerable<ArchivedWorkSummaryV1> StreamArchivedWorkCoreAsync(
        ArchivedWorkSearchV1 query,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        ArchivedWorkSummaryV1? previous = null;
        var seen = new HashSet<Guid>();
        long count = 0;

        await foreach (var item in this.PostNdjsonWireAsync(
            RelativeUri(JobHttpProtocol.Prefix.TrimStart('/') + "/archive/search"),
            query,
            WireJsonContext.Default.ArchivedWorkSummaryV1,
            cancellationToken))
        {
            if (count >= query.Limit || !IsWireValid(item) || !JobHttpProtocol.IsValidArchiveSearchItem(query, item, seen, ref previous))
            {
                throw new HttpRequestException("The archive returned invalid search results.");
            }

            count++;
            yield return item;
        }
    }

    /// <summary>
    /// Applies the generated wire contract to a typed record, as <see cref="WireJson.Deserialize{T}"/>
    /// does on the JSON path (the serializer validates the record before writing it).
    /// </summary>
    private static bool IsWireValid<T>(T item)
    {
        try
        {
            WireJson.Validate(item);
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private async IAsyncEnumerable<TItem> PostNdjsonTypedAsync<TRequest, TItem>(
        Uri requestUri,
        TRequest body,
        JsonTypeInfo<TRequest> requestTypeInfo,
        JsonTypeInfo<TItem> itemTypeInfo,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        using var buffer = new PooledByteBufferWriter(256);
        using (var writer = PooledJsonWriterScope.RentForTarget(buffer))
        {
            JsonSerializer.Serialize(writer.Writer, body, requestTypeInfo);
            writer.Writer.Flush();
        }

        await foreach (var item in this.PostNdjsonBufferAsync(requestUri, buffer, itemTypeInfo, cancellationToken))
        {
            yield return item;
        }
    }

    private async IAsyncEnumerable<TItem> PostNdjsonWireAsync<TRequest, TItem>(
        Uri requestUri,
        TRequest body,
        JsonTypeInfo<TItem> itemTypeInfo,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        using var buffer = new PooledByteBufferWriter(256);
        WireJson.SerializeTo(buffer, body);

        await foreach (var item in this.PostNdjsonBufferAsync(requestUri, buffer, itemTypeInfo, cancellationToken))
        {
            yield return item;
        }
    }

    private async IAsyncEnumerable<TItem> PostNdjsonBufferAsync<TItem>(
        Uri requestUri,
        PooledByteBufferWriter buffer,
        JsonTypeInfo<TItem> itemTypeInfo,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        using var request = new HttpRequestMessage(HttpMethod.Post, requestUri)
        {
            Content = new ReadOnlyMemoryContent(buffer.WrittenMemory),
        };
        request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        request.Headers.Accept.Add(NdjsonAcceptHeader);

        buffer.MarkSendStarted();
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        buffer.MarkConfirmedConsumed();
        await foreach (var item in ReadNdjsonCoreAsync(response, itemTypeInfo, cancellationToken))
        {
            yield return item;
        }
    }

    private static async IAsyncEnumerable<TItem> ReadNdjsonCoreAsync<TItem>(
        HttpResponseMessage response,
        JsonTypeInfo<TItem> itemTypeInfo,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            yield break;
        }

        response.EnsureSuccessStatusCode();
        if (response.StatusCode != HttpStatusCode.OK || !HasNdjsonContent(response.Content))
        {
            throw new HttpRequestException("The server did not return the expected Bifrost NDJSON response.");
        }

        await using var lines = await BoundedStreamReader.OpenLinesAsync(response.Content, MaxNdjsonRecordBytes, cancellationToken);
        while (await ReadLineAsync(lines, cancellationToken) is { } line)
        {
            yield return JsonSerializer.Deserialize(line.Span, itemTypeInfo)
                ?? throw new HttpRequestException("The server returned a null NDJSON item.");
        }
    }

    private static bool HasNdjsonContent(HttpContent content) =>
        string.Equals(content.Headers.ContentType?.MediaType, NdjsonMediaType, StringComparison.OrdinalIgnoreCase);

    private static async ValueTask<ReadOnlyMemory<byte>?> ReadLineAsync(NdjsonPipeReader lines, CancellationToken cancellationToken)
    {
        try
        {
            return await lines.ReadNextLineAsync(cancellationToken);
        }
        catch (InvalidDataException error)
        {
            throw new HttpRequestException($"The server sent an NDJSON record longer than {MaxNdjsonRecordBytes} bytes.", error);
        }
    }
}
