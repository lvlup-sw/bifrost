using System.Net;
using System.Net.Http.Headers;

using Bifrost.Contracts;

namespace Strategos.Wolverine;

/// <summary>Obtains a compiled first visit from the producer's application-owned workflow start route.</summary>
public static class WorkflowJobProducer
{
    /// <summary>Posts stable application input to the configured service and reads its issued job.</summary>
    public static async Task<JobRequestV1> IssueAsync(
        HttpClient client, string startPath, byte[] startBody, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(startBody);
        ArgumentException.ThrowIfNullOrWhiteSpace(startPath);
        var service = client.BaseAddress ?? throw new InvalidOperationException("The producer needs a service address.");
        if (!startPath.StartsWith('/') || !Uri.TryCreate(service, startPath, out var start) ||
            start.Scheme != service.Scheme || start.Authority != service.Authority ||
            start.UserInfo.Length != 0 || start.Fragment.Length != 0)
        {
            throw new ArgumentException("Use a rooted workflow start path on the producer service.", nameof(startPath));
        }

        using var content = new ByteArrayContent(startBody);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        using var response = await client.PostAsync(start, content, cancellationToken).ConfigureAwait(false);
        response.EnsureSuccessStatusCode();
        if (response.StatusCode == HttpStatusCode.NoContent)
        {
            throw new InvalidOperationException("The workflow did not issue a job in its own scope.");
        }

        return WireJson.Deserialize<JobRequestV1>(
            await response.Content.ReadAsByteArrayAsync(cancellationToken).ConfigureAwait(false));
    }
}
