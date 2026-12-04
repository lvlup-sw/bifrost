using System.Net;
using System.Net.Http.Headers;
using Bifrost.Contracts;
using Bifrost.Transport;

namespace Bifrost.Client;

/// <inheritdoc/>
public sealed partial class BifrostClient : IJobStartTransport, IJobResultTransport, IJobCapabilities
{
    /// <inheritdoc/>
    public ValueTask<JobStartResult> StartAsync(JobStartV1 start, CancellationToken cancellationToken = default) =>
        this.SendStartAsync(start.Job, start.DeliveryKey, WireJson.Serialize(start), false, cancellationToken);

    /// <inheritdoc/>
    public ValueTask<JobStartResult> RecoverAsync(JobStartKeyV1 key, CancellationToken cancellationToken = default) =>
        this.SendStartAsync(key.Job, key.DeliveryKey, WireJson.Serialize(key), true, cancellationToken);

    /// <inheritdoc/>
    public async ValueTask<JobStatusV1?> GetStatusAsync(JobKeyV1 job, Guid workId, CancellationToken cancellationToken = default)
    {
        ValidateWorkId(job, workId);
        using var request = new HttpRequestMessage(HttpMethod.Get,
            JobHttpProtocol.Prefix.TrimStart('/') + JobHttpProtocol.StandaloneWorkPath(job, workId) + "/status");
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken).ConfigureAwait(false);
        var status = await ReadJobResponseAsync<JobStatusV1>(response, MaxReceiptBytes, cancellationToken).ConfigureAwait(false);
        return status is null || JobHttpProtocol.Matches(job, workId, status) ? status :
            throw new HttpRequestException("The server returned another standalone admission.");
    }

    /// <inheritdoc/>
    public async ValueTask<JobResultV1?> GetResultAsync(JobKeyV1 job, Guid workId, CancellationToken cancellationToken = default)
    {
        ValidateWorkId(job, workId);
        using var request = new HttpRequestMessage(HttpMethod.Get,
            JobHttpProtocol.Prefix.TrimStart('/') + JobHttpProtocol.StandaloneWorkPath(job, workId) + "/result");
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken).ConfigureAwait(false);
        var result = await ReadJobResponseAsync<JobResultV1>(response, 1_048_576, cancellationToken).ConfigureAwait(false);
        return result is null || (result.Job == job && result.WorkId == workId.ToString("N")) ? result :
            throw new HttpRequestException("The server returned another standalone job's result.");
    }

    /// <inheritdoc/>
    public async ValueTask<JobCarrierCapabilities?> GetCapabilitiesAsync(JobKeyV1 job, CancellationToken cancellationToken = default)
    {
        _ = WireJson.Serialize(job);
        using var request = new HttpRequestMessage(HttpMethod.Get,
            JobHttpProtocol.Prefix.TrimStart('/') + JobHttpProtocol.StandaloneCapabilitiesPath(job));
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken).ConfigureAwait(false);
        var wire = await ReadJobResponseAsync<JobCapabilitiesV1>(response, MaxReceiptBytes, cancellationToken).ConfigureAwait(false);
        if (wire is null)
        {
            return null;
        }

        if (wire.Job != job || !TimeSpan.TryParseExact(wire.ReceiptRetention, "c", System.Globalization.CultureInfo.InvariantCulture, out var retention)
            || retention < TimeSpan.Zero)
        {
            throw new HttpRequestException("The capabilities do not match the job or contain an invalid retention interval.");
        }

        return new(wire.Durable, retention, wire.DependencyLimits, wire.ExternalWait, wire.Scheduling, wire.Management);
    }

    private async ValueTask<JobStartResult> SendStartAsync(JobKeyV1 job, string deliveryKey, byte[] body, bool lookup,
        CancellationToken cancellationToken)
    {
        var route = lookup ? JobHttpProtocol.StandaloneReceipt : JobHttpProtocol.StandaloneStart;
        using var request = new HttpRequestMessage(HttpMethod.Post, JobHttpProtocol.Prefix.TrimStart('/') + route)
        {
            Content = new ByteArrayContent(body),
        };
        request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken)
            .ConfigureAwait(false);
        if (response.StatusCode == HttpStatusCode.OK || (!lookup && response.StatusCode == HttpStatusCode.Accepted))
        {
            if (!HasJsonContent(response.Content))
            {
                throw new HttpRequestException("The job start response requires a JSON receipt.");
            }

            var receipt = WireJson.Deserialize<ReceiptV1>(await ReadResponseAsync(response.Content, cancellationToken).ConfigureAwait(false));
            if (receipt.Job != job || receipt.OperationKey != deliveryKey || !Guid.TryParseExact(receipt.WorkId, "N", out var workId) ||
                workId == Guid.Empty || receipt.AcceptedAt >= receipt.AdmissionDeadline)
            {
                throw new HttpRequestException("The start receipt does not match the submitted request.");
            }

            return new JobStartResult.Accepted(receipt, response.StatusCode == HttpStatusCode.OK);
        }

        var reason = response.StatusCode switch
        {
            HttpStatusCode.BadRequest => JobStartFailure.InvalidRequest,
            HttpStatusCode.Unauthorized => JobStartFailure.Unauthenticated,
            HttpStatusCode.Forbidden => JobStartFailure.Forbidden,
            HttpStatusCode.NotFound => JobStartFailure.NotFound,
            HttpStatusCode.Gone => JobStartFailure.Expired,
            HttpStatusCode.Conflict => JobStartFailure.Conflict,
            HttpStatusCode.TooManyRequests => JobStartFailure.Full,
            HttpStatusCode.NotImplemented => JobStartFailure.Unsupported,
            _ => throw new HttpRequestException("Unexpected job start response.", null, response.StatusCode),
        };
        return new JobStartResult.Rejected(reason, response.Headers.RetryAfter?.Delta);
    }
}
