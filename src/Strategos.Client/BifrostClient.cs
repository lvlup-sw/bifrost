using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts;
using Bifrost.Transport;

namespace Bifrost.Client;

/// <summary>Submits typed jobs and retrieves retained receipts using an authenticated HTTP transport.</summary>
public sealed class BifrostClient
{
    private const int MaxReceiptBytes = 16 * 1024;
    private readonly HttpClient httpClient;

    /// <summary>Initializes a client with the host's transport and credentials.</summary>
    /// <param name="httpClient">The caller-owned client configured with a service base address and authentication.</param>
    public BifrostClient(HttpClient httpClient) =>
        this.httpClient = httpClient ?? throw new ArgumentNullException(nameof(httpClient));

    /// <summary>Creates a portable request from an application value and its serializer metadata.</summary>
    /// <typeparam name="T">The application's request type.</typeparam>
    /// <param name="job">The versioned job key.</param>
    /// <param name="tenantId">The authenticated tenant expected by the server.</param>
    /// <param name="invocationId">The visit identity to keep across retries.</param>
    /// <param name="operationKey">The original operation key.</param>
    /// <param name="generation">The request generation.</param>
    /// <param name="inputSchema">The job's declared input schema ID.</param>
    /// <param name="input">The application request.</param>
    /// <param name="inputType">The request's JSON metadata.</param>
    /// <param name="admissionDeadline">The last instant before which first admission is allowed.</param>
    /// <returns>The unchanging portable request to retain and submit.</returns>
    public static JobRequestV1 CreateRequest<T>(
        JobKeyV1 job, string tenantId, string invocationId, string operationKey, long generation, string inputSchema,
        T input, JsonTypeInfo<T> inputType, DateTimeOffset admissionDeadline)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(inputType);
        return new JobRequestV1(1, job, tenantId, invocationId, operationKey, generation, inputSchema,
            JsonSerializer.SerializeToElement(input, inputType), admissionDeadline);
    }

    /// <summary>Submits a job or recovers its receipt after an ambiguous HTTP response.</summary>
    /// <param name="request">The immutable original request, including operation key and deadline.</param>
    /// <param name="cancellationToken">Cancels both submission and any receipt lookup.</param>
    /// <returns>The identity-checked committed receipt.</returns>
    /// <exception cref="BifrostDispatchConflictException">A distinct visit already owns this operation key.</exception>
    /// <remarks>
    /// After an uncertain response it issues one receipt lookup using the same serialized request.
    /// If the result remains uncertain, retain the original request for reconciliation or retry.
    /// </remarks>
    public async Task<ReceiptV1> SubmitAsync(JobRequestV1 request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        byte[] body = WireJson.Serialize(request);
        try
        {
            return (await this.SendAsync(request, body, lookup: false, cancellationToken).ConfigureAwait(false))!;
        }
        catch (Exception submissionError) when (IsAmbiguous(submissionError, cancellationToken))
        {
            ReceiptV1? recovered;
            try
            {
                recovered = await this.SendAsync(request, body, lookup: true, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception recoveryError) when (IsLookupError(recoveryError, cancellationToken))
            {
                throw new BifrostSubmissionUncertainException(WireJson.Deserialize<JobRequestV1>(body),
                    new AggregateException(submissionError, recoveryError));
            }

            return recovered ?? throw new BifrostSubmissionUncertainException(
                WireJson.Deserialize<JobRequestV1>(body), submissionError);
        }
    }

    /// <summary>Looks up a retained receipt for the exact original job request without admitting work.</summary>
    /// <param name="request">The immutable original request.</param>
    /// <param name="cancellationToken">Cancels the lookup.</param>
    /// <returns>The identity-checked receipt, or null when this authorized request has no retained receipt.</returns>
    /// <exception cref="BifrostDispatchConflictException">A distinct visit already owns this operation key.</exception>
    public Task<ReceiptV1?> FindReceiptAsync(JobRequestV1 request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return this.SendAsync(request, WireJson.Serialize(request), lookup: true, cancellationToken);
    }

    private static bool IsAmbiguous(Exception exception, CancellationToken cancellationToken) =>
        !cancellationToken.IsCancellationRequested && exception switch
        {
            HttpRequestException http => http.StatusCode is null || (int)http.StatusCode >= 500,
            IOException or JsonException or OperationCanceledException => true,
            _ => false,
        };

    private static bool IsLookupError(Exception exception, CancellationToken cancellationToken) =>
        !cancellationToken.IsCancellationRequested && exception is not BifrostDispatchConflictException &&
            exception is HttpRequestException or IOException or JsonException or OperationCanceledException;

    private async Task<ReceiptV1?> SendAsync(
        JobRequestV1 job, byte[] body, bool lookup, CancellationToken cancellationToken)
    {
        string path = JobHttpProtocol.Prefix.TrimStart('/') + (lookup ? JobHttpProtocol.ReceiptLookup : JobHttpProtocol.Jobs);
        using var request = new HttpRequestMessage(HttpMethod.Post, path)
        {
            Content = new ByteArrayContent(body),
        };
        request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        request.Headers.Add(JobHttpProtocol.OperationHeader, job.OperationKey);
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken)
            .ConfigureAwait(false);
        if (lookup && response.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        if (response.StatusCode == HttpStatusCode.Conflict &&
            await ReadCollisionAsync(response.Content, job, cancellationToken).ConfigureAwait(false) is { } collision)
        {
            throw new BifrostDispatchConflictException(collision);
        }

        response.EnsureSuccessStatusCode();
        if (response.StatusCode != (lookup ? HttpStatusCode.OK : HttpStatusCode.Accepted)
            || !string.Equals(response.Content.Headers.ContentType?.MediaType, "application/json", StringComparison.OrdinalIgnoreCase))
        {
            throw new HttpRequestException("The server did not return the expected Bifrost receipt response.");
        }

        await response.Content.LoadIntoBufferAsync(MaxReceiptBytes, cancellationToken).ConfigureAwait(false);
        var bytes = await response.Content.ReadAsByteArrayAsync(cancellationToken).ConfigureAwait(false);
        var receipt = WireJson.Deserialize<ReceiptV1>(bytes);
        if (!JobHttpProtocol.Matches(job, receipt))
        {
            throw new HttpRequestException("The server returned a receipt for a different admission.");
        }

        return receipt;
    }

    private static async Task<DispatchConflictV2?> ReadCollisionAsync(
        HttpContent content, JobRequestV1 request, CancellationToken cancellationToken)
    {
        if (!string.Equals(content.Headers.ContentType?.MediaType, "application/json", StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        try
        {
            await content.LoadIntoBufferAsync(MaxReceiptBytes, cancellationToken).ConfigureAwait(false);
            var bytes = await content.ReadAsByteArrayAsync(cancellationToken).ConfigureAwait(false);
            var collision = WireJson.Deserialize<DispatchConflictV2>(bytes);
            return JobHttpProtocol.Matches(request, collision) ? collision : null;
        }
        catch (Exception error) when (IsLookupError(error, cancellationToken))
        {
            // Older hosts and intermediaries can return plain or malformed 409 bodies.
            // Preserve the HTTP error when the typed payload cannot be verified.
            return null;
        }
    }
}

/// <summary>The authenticated operation key already belongs to a different invocation.</summary>
public sealed class BifrostDispatchConflictException : HttpRequestException
{
    internal BifrostDispatchConflictException(DispatchConflictV2 conflict)
        : base("The operation key already belongs to a different invocation.", null, HttpStatusCode.Conflict) =>
        this.Conflict = conflict;

    /// <summary>Gets the verified conflict for the rejected request without exposing the original visit.</summary>
    public DispatchConflictV2 Conflict { get; }
}

/// <summary>The submission could not be confirmed, including after looking up the original receipt.</summary>
public sealed class BifrostSubmissionUncertainException : HttpRequestException
{
    internal BifrostSubmissionUncertainException(JobRequestV1 original, Exception innerException)
        : base("Submission is uncertain. Reconcile or retry the original request using its operation key and deadline.",
            innerException) => this.OriginalRequest = original;

    /// <summary>Gets an owned copy of the original portable request.</summary>
    public JobRequestV1 OriginalRequest { get; }
}
