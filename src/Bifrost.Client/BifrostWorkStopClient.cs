using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Transport;
using Bifrost.Execution;

namespace Bifrost.Client;

/// <summary>Requests an exact retained work stop using operator credentials.</summary>
public sealed class BifrostWorkStopClient
{
    private const int MaxResponseBytes = 16 * 1024;
    private readonly HttpClient httpClient;

    /// <summary>Initializes the client with the operator's authenticated transport.</summary>
    public BifrostWorkStopClient(HttpClient httpClient) =>
        this.httpClient = httpClient ?? throw new ArgumentNullException(nameof(httpClient));

    /// <summary>Records a stop or retrieves its original receipt after a retry.</summary>
    public Task<RemoteJobWorkStop> RequestStopAsync(WorkDecisionTarget target, string reason,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        return this.SendStopAsync(target.Job, target.WorkId, target.DecisionId, null, reason, cancellationToken);
    }

    /// <summary>Stops work at the specified wire outcome revision or reports a conflict.</summary>
    public Task<RemoteJobWorkStop> RequestStopAsync(WorkDecisionTarget target, long expectedRevision, string reason,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        ArgumentOutOfRangeException.ThrowIfNegative(expectedRevision);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(expectedRevision, 9_007_199_254_740_991L);
        return this.SendStopAsync(target.Job, target.WorkId, target.DecisionId, expectedRevision, reason, cancellationToken);
    }

    private async Task<RemoteJobWorkStop> SendStopAsync(JobKeyV1 job, Guid workId, Guid decisionId, long? expectedRevision, string reason,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentOutOfRangeException.ThrowIfEqual(workId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(decisionId, Guid.Empty);
        if (!WorkActionAuditHttpProtocol.IsValidStopReason(reason))
        {
            throw new ArgumentException("A nonempty, bounded operator reason is required.", nameof(reason));
        }

        _ = WireJson.Serialize(job);
        using var body = new PooledByteBufferWriter(256);
        using (var writer = new Utf8JsonWriter(body))
        {
            writer.WriteStringValue(reason);
        }

        using var content = new ReadOnlyMemoryContent(body.WrittenMemory);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        using var request = new HttpRequestMessage(HttpMethod.Post,
            JobHttpProtocol.Prefix.TrimStart('/') + WorkActionAuditHttpProtocol.Path(job, workId, decisionId) +
            (expectedRevision is { } revision ? FormattableString.Invariant($"/revisions/{revision}/stop") : "/stop"))
        {
            Content = content,
        };
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        if (response.StatusCode is HttpStatusCode.NotFound or HttpStatusCode.Conflict)
        {
            return new(response.StatusCode == HttpStatusCode.Conflict ? RemoteJobWorkStopStatus.Conflict : RemoteJobWorkStopStatus.NotFound);
        }

        response.EnsureSuccessStatusCode();
        if (response.StatusCode != HttpStatusCode.OK ||
            !string.Equals(response.Content.Headers.ContentType?.MediaType, "application/json", StringComparison.OrdinalIgnoreCase))
        {
            throw new HttpRequestException("The server did not return the expected work stop receipt.");
        }

        await response.Content.LoadIntoBufferAsync(MaxResponseBytes, cancellationToken);
        var audit = WireJson.Deserialize<JobActionAuditV1>(await response.Content.ReadAsByteArrayAsync(cancellationToken));
        if (!WorkActionAuditHttpProtocol.Matches(job, workId, decisionId, audit) || audit.DecisionReason != reason ||
            (expectedRevision.HasValue && expectedRevision != audit.ExpectedRevision) ||
            audit.Outcome is not (OutcomeKindV1.Cancelled or OutcomeKindV1.ReviewRequired))
        {
            throw new HttpRequestException("The server returned a stop receipt for a different or invalid admission.");
        }

        return new(RemoteJobWorkStopStatus.Recorded, audit);
    }
}
