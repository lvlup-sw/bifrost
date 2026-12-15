using System.Net;

using Bifrost.Contracts;
using Bifrost.Transport;

namespace Bifrost.Client;

/// <summary>Reads a committed work decision using the application's operator credentials.</summary>
public sealed class BifrostWorkActionAuditClient
{
    private const int MaxResponseBytes = 16 * 1024;
    private readonly HttpClient httpClient;

    /// <summary>Initializes the audit client with the caller's authenticated transport.</summary>
    public BifrostWorkActionAuditClient(HttpClient httpClient) =>
        this.httpClient = httpClient ?? throw new ArgumentNullException(nameof(httpClient));

    /// <summary>Reads one authorized retained work decision by its exact identity.</summary>
    public async Task<JobActionAuditV1?> GetActionAuditAsync(
        WorkDecisionTarget target, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        var (job, workId, decisionId) = (target.Job, target.WorkId, target.DecisionId);
        ArgumentNullException.ThrowIfNull(job);
        ArgumentOutOfRangeException.ThrowIfEqual(workId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(decisionId, Guid.Empty);
        _ = WireJson.Serialize(job);
        using var request = new HttpRequestMessage(HttpMethod.Get,
            JobHttpProtocol.Prefix.TrimStart('/') + WorkActionAuditHttpProtocol.Path(job, workId, decisionId));
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        response.EnsureSuccessStatusCode();
        if (response.StatusCode != HttpStatusCode.OK ||
            !string.Equals(response.Content.Headers.ContentType?.MediaType, "application/json", StringComparison.OrdinalIgnoreCase))
        {
            throw new HttpRequestException("The server did not return the expected Bifrost action audit response.");
        }

        await response.Content.LoadIntoBufferAsync(MaxResponseBytes, cancellationToken);
        var audit = WireJson.Deserialize<JobActionAuditV1>(await response.Content.ReadAsByteArrayAsync(cancellationToken));
        return WorkActionAuditHttpProtocol.Matches(job, workId, decisionId, audit)
            ? audit
            : throw new HttpRequestException("The server returned an action audit for a different or invalid admission.");
    }
}
