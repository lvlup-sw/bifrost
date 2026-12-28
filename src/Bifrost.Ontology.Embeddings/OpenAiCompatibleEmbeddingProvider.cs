using System.Net.Http.Json;
using System.Text;
using System.Text.Json.Serialization;
using Bifrost.Buffers;
using Bifrost.Concurrency;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Bifrost.Ontology.Embeddings;

namespace Bifrost.Ontology.Embeddings;

/// <summary>
/// An embedding provider that uses OpenAI-compatible HTTP APIs to generate text embeddings.
/// A text longer than <see cref="EmbeddingInput.MaxCharacters"/> is refused with an
/// <see cref="ArgumentException"/> before any request is sent.
/// </summary>
public sealed class OpenAiCompatibleEmbeddingProvider : IEmbeddingProvider
{
    private readonly HttpClient _httpClient;
    private readonly ILogger<OpenAiCompatibleEmbeddingProvider> _logger;
    private readonly OpenAiEmbeddingOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="OpenAiCompatibleEmbeddingProvider"/> class.
    /// </summary>
    /// <param name="httpClient">The HTTP client to use for API calls.</param>
    /// <param name="options">The configuration options.</param>
    /// <param name="logger">The logger instance.</param>
    public OpenAiCompatibleEmbeddingProvider(HttpClient httpClient, IOptions<OpenAiEmbeddingOptions> options, ILogger<OpenAiCompatibleEmbeddingProvider> logger)
    {
        ArgumentNullException.ThrowIfNull(httpClient);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger, nameof(logger));

        _httpClient = httpClient;
        _options = options.Value;
        _logger = logger;

        ArgumentOutOfRangeException.ThrowIfLessThan(_options.BatchSize, 1);
    }

    /// <inheritdoc />
    public int Dimensions => _options.Dimensions;

    /// <inheritdoc />
    public async Task<float[]> EmbedAsync(string text, CancellationToken cancellationToken = default)
    {
        var results = await EmbedBatchAsync([text], cancellationToken);
        return results[0];
    }

    // Order by index and place into the correct positions, validating bounds

    // Every text is checked before the first batch is posted, so an oversized text late in
    // the list cannot let earlier batches reach the endpoint.

    /// <inheritdoc />
    public async Task<IReadOnlyList<float[]>> EmbedBatchAsync(
        IReadOnlyList<string> texts,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(texts);

        for (var i = 0; i < texts.Count; i++)
        {
            EmbeddingInput.ThrowIfTooLong(texts[i], nameof(texts));
        }

        var allResults = new float[texts.Count][];
        var batchSize = _options.BatchSize;
        var offset = 0;

        while (offset < texts.Count)
        {
            var batchCount = Math.Min(batchSize, texts.Count - offset);
            var batch = new string[batchCount];
            for (var i = 0; i < batchCount; i++)
            {
                batch[i] = texts[offset + i];
            }

            var embeddings = await SendBatchRequestAsync(batch, cancellationToken);

            foreach (var item in embeddings)
            {
                var targetIndex = offset + item.Index;
                if (targetIndex < 0 || targetIndex >= allResults.Length)
                {
                    throw new InvalidOperationException(
                        $"Embedding response contains invalid index {item.Index} for batch at offset {offset} (total items: {texts.Count}).");
                }

                allResults[targetIndex] = item.Embedding;
            }

            offset += batchCount;
        }

        return allResults;
    }

    /// <remarks>
    /// ResponseHeadersRead ends HttpClient's timer when the headers arrive. Keep that timeout on the buffered body as well,
    /// including chunked and error responses.
    /// </remarks>
    private async Task<EmbeddingData[]> SendBatchRequestAsync(
        string[] inputs,
        CancellationToken cancellationToken)
    {
        var requestBody = new EmbeddingRequest
        {
            Model = _options.Model,
            Input = inputs,
        };

        var endpoint = _options.Endpoint.TrimEnd('/');
        var requestUri = $"{endpoint}/embeddings";

        _logger.LogDebug("Sending embedding batch request for {InputCount} inputs to {Endpoint}", inputs.Length, requestUri);

        using var request = new HttpRequestMessage(HttpMethod.Post, requestUri);
        request.Headers.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", _options.ApiKey);
        request.Content = JsonContent.Create(requestBody, EmbeddingsJsonContext.Default.EmbeddingRequest);

        using var deadline = DeadlineScope.Start(cancellationToken, _httpClient.Timeout);
        try
        {
            using var response = await _httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, deadline.Token);
            return await ReadResponseAsync(response, deadline.Token);
        }
        catch (OperationCanceledException exception)
        {
            throw deadline.Translate(exception, "Embedding API request timed out.");
        }
    }

    private async Task<EmbeddingData[]> ReadResponseAsync(HttpResponseMessage response, CancellationToken cancellationToken)
    {
        if (!response.IsSuccessStatusCode)
        {
            var errorBody = await ReadErrorAsync(response, cancellationToken);
            _logger.LogWarning("Embedding API request failed with status {StatusCode}: {ErrorBody}", (int)response.StatusCode, errorBody);
            throw new HttpRequestException(
                $"Embedding API request failed with status {(int)response.StatusCode}: {errorBody}",
                inner: null,
                statusCode: response.StatusCode);
        }

        var maxBytes = (int)Math.Min(_httpClient.MaxResponseContentBufferSize, BoundedStreamReader.DefaultMaxBytes);
        await BoundedStreamReader.BufferContentAsync(response.Content, maxBytes, cancellationToken);
        var result = await response.Content.ReadFromJsonAsync(EmbeddingsJsonContext.Default.EmbeddingResponse, cancellationToken);
        return result?.Data ?? [];
    }

    private async Task<string> ReadErrorAsync(HttpResponseMessage response, CancellationToken token)
    {
        var content = response.Content;
        var maxBytes = (int)Math.Min(_httpClient.MaxResponseContentBufferSize, 64 * 1024);
        try
        {
            await using var body = await BoundedStreamReader.OpenContentAsync(content, token, maxBytes);
            var charset = content.Headers.ContentType?.CharSet;
            var encoding = string.IsNullOrWhiteSpace(charset) ? Encoding.UTF8 : Encoding.GetEncoding(charset.Trim('"'));
            using var reader = new StreamReader(body, encoding, detectEncodingFromByteOrderMarks: true, leaveOpen: true);
            return await reader.ReadToEndAsync(token);
        }
        catch (HttpRequestException exception)
        {
            throw new HttpRequestException(
                $"Embedding API request failed with status {(int)response.StatusCode}. The error response could not be read.",
                exception,
                response.StatusCode);
        }
    }
}

[JsonSerializable(typeof(EmbeddingRequest))]
[JsonSerializable(typeof(EmbeddingResponse))]
internal sealed partial class EmbeddingsJsonContext : JsonSerializerContext
{
}

internal sealed class EmbeddingRequest
{
    [JsonPropertyName("model")]
    public required string Model { get; init; }

    [JsonPropertyName("input")]
    public required string[] Input { get; init; }
}

internal sealed class EmbeddingResponse
{
    [JsonPropertyName("data")]
    public EmbeddingData[] Data { get; init; } = [];
}

internal sealed class EmbeddingData
{
    [JsonPropertyName("embedding")]
    public float[] Embedding { get; init; } = [];

    [JsonPropertyName("index")]
    public int Index { get; init; }
}
