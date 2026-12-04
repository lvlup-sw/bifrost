using System.Net;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Transport;

using Strategos.Execution;

namespace Bifrost.Client;

/// <summary>Reads exact retained replacement ancestry using the application's authenticated transport.</summary>
public sealed class BifrostWorkRerunLineageClient
{
    private const int MaxResponseBytes = 4096;
    private readonly HttpClient httpClient;

    /// <summary>Initializes the lineage client with the caller's authenticated transport.</summary>
    public BifrostWorkRerunLineageClient(HttpClient httpClient) =>
        this.httpClient = httpClient ?? throw new ArgumentNullException(nameof(httpClient));

    /// <summary>Finds the authorized parent and root of the exact replacement work ID.</summary>
    public async Task<JobRerunLineageV1?> FindRerunLineageAsync(JobKeyV1 job, Guid workId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentOutOfRangeException.ThrowIfEqual(workId, Guid.Empty);
        _ = WireJson.Serialize(job);

        using var request = new HttpRequestMessage(HttpMethod.Get, JobHttpProtocol.Prefix.TrimStart('/') + JobHttpProtocol.WorkRerunLineagePath(job, workId));
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken)
            .ConfigureAwait(false);
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        response.EnsureSuccessStatusCode();
        if (response.StatusCode != HttpStatusCode.OK ||
            !string.Equals(response.Content.Headers.ContentType?.MediaType, "application/json", StringComparison.OrdinalIgnoreCase))
        {
            throw new HttpRequestException("The server did not return the expected work lineage.");
        }

        await response.Content.LoadIntoBufferAsync(MaxResponseBytes, cancellationToken).ConfigureAwait(false);
        var lineage = JsonSerializer.Deserialize(await response.Content.ReadAsByteArrayAsync(cancellationToken).ConfigureAwait(false),
            RerunLineageJsonContext.Default.JobRerunLineageV1);
        return RerunLineageHttpProtocol.Matches(job, workId, lineage)
            ? lineage
            : throw new HttpRequestException("The server returned lineage for a different or invalid admission.");
    }
}
