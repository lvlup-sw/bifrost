using System.Net.Http.Json;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Contracts.Generated;

namespace Bifrost.Client;

public sealed partial class BifrostClient
{
    /// <summary>Searches a fixed snapshot of the authenticated tenant's run metadata.</summary>
    public Task<RunSearchPageV1> SearchRunsAsync(RunSearchV1 query, CancellationToken cancellationToken = default) =>
        this.InspectAsync("runs", query, OperationsJson.Default.RunSearchV1, OperationsJson.Default.RunSearchPageV1, cancellationToken);

    /// <summary>Searches standalone job admissions. Use each run ID with the Operation view for live state.</summary>
    public Task<RunSearchPageV1> SearchJobsAsync(RunSearchV1 query, CancellationToken cancellationToken = default) =>
        this.InspectAsync("jobs", query, OperationsJson.Default.RunSearchV1, OperationsJson.Default.RunSearchPageV1, cancellationToken);

    /// <summary>Reads authorized operations data. Missing measurements remain absent.</summary>
    public Task<OperationsObservationV1> ObserveAsync(OperationsQueryV1 query, CancellationToken cancellationToken = default) =>
        this.InspectAsync("observe", query, OperationsJson.Default.OperationsQueryV1, OperationsJson.Default.OperationsObservationV1, cancellationToken);

    private async Task<TResult> InspectAsync<TQuery, TResult>(string path, TQuery query, JsonTypeInfo<TQuery> input,
        JsonTypeInfo<TResult> output, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(query);
        using var request = new HttpRequestMessage(HttpMethod.Post, "bifrost/v1/operations/" + path)
        {
            Content = JsonContent.Create(query, input),
        };
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, token);
        response.EnsureSuccessStatusCode();
        if (!HasJsonContent(response.Content))
        {
            throw new HttpRequestException("Expected an operations JSON response.");
        }

        return JsonSerializer.Deserialize(await ReadResponseAsync(response.Content, token, MaxRunCensusBytes), output)
            ?? throw new HttpRequestException("Expected an operations result.");
    }
}

[JsonSerializable(typeof(RunSearchV1))]
[JsonSerializable(typeof(RunSearchPageV1))]
[JsonSerializable(typeof(OperationsQueryV1))]
[JsonSerializable(typeof(OperationsObservationV1))]
[JsonSourceGenerationOptions(DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
internal sealed partial class OperationsJson : JsonSerializerContext;
