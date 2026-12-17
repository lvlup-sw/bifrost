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

    /// <summary>Reads sanitized diagnostics with the separate diagnostics grant.</summary>
    public Task<FailureDetailV1> ReadFailureAsync(FailureQueryV1 query, CancellationToken cancellationToken = default) =>
        this.InspectAsync("failure", query, OperationsJson.Default.FailureQueryV1, OperationsJson.Default.FailureDetailV1, cancellationToken);

    /// <summary>Reads one bounded page of protected task logs.</summary>
    public Task<TaskLogPageV1> ReadTaskLogAsync(TaskLogQueryV1 query, CancellationToken cancellationToken = default) =>
        this.InspectAsync("logs", query, OperationsJson.Default.TaskLogQueryV1, OperationsJson.Default.TaskLogPageV1, cancellationToken);

    /// <summary>Reads, previews or confirms a scoped queue decision. Repeat confirmation to resume a batch.</summary>
    public Task<QueueResultV1> ManageQueueAsync(QueueCommandV1 query, CancellationToken cancellationToken = default) =>
        this.InspectAsync("queue", query, OperationsJson.Default.QueueCommandV1, OperationsJson.Default.QueueResultV1, cancellationToken);

    /// <summary>Inspects an exact run or the latest generation of an opaque tenant scope with the diagnostics grant.</summary>
    public Task<RunTraceV1> ReadTraceAsync(TraceQueryV1 query, CancellationToken cancellationToken = default) =>
        this.InspectAsync("trace", query, OperationsJson.Default.TraceQueryV1, OperationsJson.Default.RunTraceV1, cancellationToken);

    private async Task<TResult> InspectAsync<TQuery, TResult>(string path, TQuery query, JsonTypeInfo<TQuery> input,
        JsonTypeInfo<TResult> output, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(query);
        using var request = new HttpRequestMessage(HttpMethod.Post, "bifrost/v1/operations/" + path)
        {
            Content = JsonContent.Create(query, input),
        };
        if (path == "queue") request.Headers.Add("X-Bifrost-Command", "1");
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

[JsonSerializable(typeof(TraceQueryV1))]
[JsonSerializable(typeof(RunTraceV1))]
[JsonSerializable(typeof(QueueCommandV1))]
[JsonSerializable(typeof(QueueResultV1))]
[JsonSerializable(typeof(RunSearchV1))]
[JsonSerializable(typeof(RunSearchPageV1))]
[JsonSerializable(typeof(TaskLogQueryV1))]
[JsonSerializable(typeof(TaskLogPageV1))]
[JsonSerializable(typeof(FailureQueryV1))]
[JsonSerializable(typeof(FailureDetailV1))]
[JsonSerializable(typeof(OperationsQueryV1))]
[JsonSerializable(typeof(OperationsObservationV1))]
[JsonSourceGenerationOptions(DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
internal sealed partial class OperationsJson : JsonSerializerContext;
