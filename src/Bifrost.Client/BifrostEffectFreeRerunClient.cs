using System.Net;
using System.Net.Http.Headers;

using Bifrost.Contracts;
using Bifrost.Transport;

using Bifrost.Execution;

namespace Bifrost.Client;

/// <summary>Requests a replacement of exact retained effect-free work with the operator's authenticated transport.</summary>
public sealed class BifrostEffectFreeRerunClient
{
    private const int MaxResponseBytes = 4096;
    private readonly HttpClient httpClient;

    /// <summary>Initializes the operator transport.</summary>
    public BifrostEffectFreeRerunClient(HttpClient httpClient) =>
        this.httpClient = httpClient ?? throw new ArgumentNullException(nameof(httpClient));

    /// <summary>Issues the replacement or reads the original decision receipt after a retry.</summary>
    public Task<RemoteJobEffectFreeRerun> IssueAsync(EffectFreeRerunTarget target,
        JobEffectFreeRerunRequestV1 request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        return SendAsync(this.httpClient, target.Job, target.WorkId, target.DecisionId, request, null, 0, cancellationToken);
    }

    internal static async Task<RemoteJobEffectFreeRerun> SendAsync(HttpClient client, JobKeyV1 job, Guid parentWorkId,
        Guid decisionId, JobEffectFreeRerunRequestV1 request, Guid? caseId, long caseRevision, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(job);
        ArgumentOutOfRangeException.ThrowIfEqual(parentWorkId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(decisionId, Guid.Empty);
        if (!RerunLineageHttpProtocol.Valid(request))
        {
            throw new ArgumentException("The decision needs an exact prior revision and bounded operator reason.", nameof(request));
        }

        _ = WireJson.Serialize(job);
        var path = caseId is { } reviewed
            ? RerunLineageHttpProtocol.ExternalRerunPath(job, parentWorkId, decisionId, reviewed, caseRevision)
            : RerunLineageHttpProtocol.EffectFreeRerunPath(job, parentWorkId, decisionId);
        using var message = new HttpRequestMessage(HttpMethod.Post, JobHttpProtocol.Prefix.TrimStart('/') + path)
        {
            Content = new ByteArrayContent(RerunLineageHttpProtocol.Write(request)),
        };
        message.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        using var response = await client.SendAsync(message, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        var status = response.StatusCode switch
        {
            HttpStatusCode.NotFound => RemoteJobEffectFreeRerunStatus.NotFound,
            HttpStatusCode.Conflict => RemoteJobEffectFreeRerunStatus.Conflict,
            HttpStatusCode.UnprocessableEntity => RemoteJobEffectFreeRerunStatus.Ineligible,
            HttpStatusCode.Gone => RemoteJobEffectFreeRerunStatus.DeadlineElapsed,
            HttpStatusCode.TooManyRequests => RemoteJobEffectFreeRerunStatus.Full,
            _ => RemoteJobEffectFreeRerunStatus.Recorded,
        };
        if (status != RemoteJobEffectFreeRerunStatus.Recorded)
        {
            return new(status);
        }

        response.EnsureSuccessStatusCode();
        if (response.StatusCode != HttpStatusCode.OK ||
            !string.Equals(response.Content.Headers.ContentType?.MediaType, "application/json", StringComparison.OrdinalIgnoreCase))
        {
            throw new HttpRequestException("The server did not return the expected replacement receipt.");
        }

        await response.Content.LoadIntoBufferAsync(MaxResponseBytes, cancellationToken);
        var receipt = RerunLineageHttpProtocol.ReadReceipt(await response.Content.ReadAsByteArrayAsync(cancellationToken));
        if (!RerunLineageHttpProtocol.Matches(job, parentWorkId, decisionId, request.ExpectedRevision, receipt))
        {
            throw new HttpRequestException("The server returned a replacement receipt for a different or invalid decision.");
        }

        return new(RemoteJobEffectFreeRerunStatus.Recorded, receipt);
    }
}
