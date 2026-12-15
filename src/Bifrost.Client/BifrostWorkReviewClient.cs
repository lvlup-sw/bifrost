using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Transport;
using Bifrost.Execution;

namespace Bifrost.Client;

/// <summary>Fails or cancels retained work that waits in review, using operator credentials.</summary>
public sealed class BifrostWorkReviewClient
{
    private const int MaxResponseBytes = 16 * 1024;
    private readonly HttpClient httpClient;

    /// <summary>Initializes the client with the operator's authenticated transport.</summary>
    public BifrostWorkReviewClient(HttpClient httpClient) =>
        this.httpClient = httpClient ?? throw new ArgumentNullException(nameof(httpClient));

    /// <summary>Records the outcome for reviewed work at the observed revision, or retrieves the original receipt after a retry.</summary>
    /// <remarks>
    /// The server answers <see cref="RemoteJobWorkReviewResolutionStatus.Ineligible"/> when the work does not wait in review, has an effect
    /// case, or was replaced, and <see cref="RemoteJobWorkReviewResolutionStatus.Conflict"/> when the revision differs or a launch is still open.
    /// </remarks>
    public async Task<RemoteJobWorkReviewResolution> ResolveReviewAsync(WorkDecisionTarget target, long expectedRevision,
        RemoteJobReviewOutcome outcome, string reason, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        var (job, workId, decisionId) = (target.Job, target.WorkId, target.DecisionId);
        ArgumentNullException.ThrowIfNull(job);
        ArgumentOutOfRangeException.ThrowIfEqual(workId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(decisionId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfLessThan(expectedRevision, 1L);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(expectedRevision, 9_007_199_254_740_991L);
        if (!Enum.IsDefined(outcome))
        {
            throw new ArgumentOutOfRangeException(nameof(outcome));
        }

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
        var action = outcome == RemoteJobReviewOutcome.Failed ? "fail" : "cancel";
        using var request = new HttpRequestMessage(HttpMethod.Post,
            JobHttpProtocol.Prefix.TrimStart('/') + WorkActionAuditHttpProtocol.Path(job, workId, decisionId) +
            FormattableString.Invariant($"/revisions/{expectedRevision}/{action}"))
        {
            Content = content,
        };
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        switch (response.StatusCode)
        {
            case HttpStatusCode.NotFound:
                return new(RemoteJobWorkReviewResolutionStatus.NotFound);
            case HttpStatusCode.Conflict:
                return new(RemoteJobWorkReviewResolutionStatus.Conflict);
            case HttpStatusCode.UnprocessableEntity:
                return new(RemoteJobWorkReviewResolutionStatus.Ineligible);
        }

        response.EnsureSuccessStatusCode();
        if (response.StatusCode != HttpStatusCode.OK ||
            !string.Equals(response.Content.Headers.ContentType?.MediaType, "application/json", StringComparison.OrdinalIgnoreCase))
        {
            throw new HttpRequestException("The server did not return the expected review resolution receipt.");
        }

        await response.Content.LoadIntoBufferAsync(MaxResponseBytes, cancellationToken);
        var audit = WireJson.Deserialize<JobActionAuditV1>(await response.Content.ReadAsByteArrayAsync(cancellationToken));
        var expected = outcome == RemoteJobReviewOutcome.Failed ? OutcomeKindV1.Failed : OutcomeKindV1.Cancelled;
        if (!WorkActionAuditHttpProtocol.Matches(job, workId, decisionId, audit) || audit.DecisionReason != reason ||
            audit.ExpectedRevision != expectedRevision || audit.Outcome != expected)
        {
            throw new HttpRequestException("The server returned a review resolution receipt for a different or invalid admission.");
        }

        return new(RemoteJobWorkReviewResolutionStatus.Recorded, audit);
    }
}
