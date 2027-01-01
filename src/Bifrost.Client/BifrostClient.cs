using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Concurrency;
using Bifrost.Buffers;
using Bifrost.Contracts;
using Bifrost.Transport;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;

namespace Bifrost.Client;

/// <summary>Submits typed jobs and reads retained receipts or status using an authenticated HTTP transport.</summary>
public sealed partial class BifrostClient
{
    /// <summary>The OpenTelemetry activity source name emitted by the Bifrost HTTP client.</summary>
    public const string ActivitySourceName = "Bifrost.Client";

    private const int MaxReceiptBytes = 16 * 1024;
    private const int MaxHistoryBytes = 64 * 1024;
    private const int MaxSearchPageBytes = 384 * 1024;
    private const int MaxRunCensusBytes = 1024 * 1024;
    private static readonly ActivitySource Source = ProcessLifetime.Own(new ActivitySource(ActivitySourceName, "1.0.0")).Value;
    private readonly HttpClient httpClient;

    /// <summary>Initializes a client with the host's transport and credentials.</summary>
    /// <param name="httpClient">The caller-owned client configured with a service base address and authentication.</param>
    public BifrostClient(HttpClient httpClient) =>
        this.httpClient = httpClient ?? throw new ArgumentNullException(nameof(httpClient));

    /// <summary>
    /// Creates a caller-owned multiplexed HTTP/2 <see cref="HttpClient"/> configured for high-throughput
    /// <c>Bifrost.Server</c> and job ingress (<c>EnableMultipleHttp2Connections = true</c>,
    /// <c>MaxConnectionsPerServer = 256</c>, exact HTTP/2, redirects disabled).
    /// </summary>
    /// <param name="baseAddress">The absolute base URI of the Bifrost server.</param>
    /// <param name="timeout">Optional per-request timeout; defaults to 100 seconds when omitted.</param>
    /// <returns>A caller-owned <see cref="HttpClient"/> ready for <see cref="BifrostClient"/>.</returns>
    public static HttpClient CreateHttp2Client(Uri baseAddress, TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(baseAddress);
        if (!baseAddress.IsAbsoluteUri)
        {
            throw new ArgumentException("Base address must be an absolute URI.", nameof(baseAddress));
        }

        if (timeout is { } configuredTimeout && configuredTimeout <= TimeSpan.Zero && configuredTimeout != Timeout.InfiniteTimeSpan)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), "Timeout must be positive or Timeout.InfiniteTimeSpan.");
        }

        using var sockets = ResourceAcquisition.Own(new SocketsHttpHandler
        {
            AllowAutoRedirect = false,
            EnableMultipleHttp2Connections = true,
            MaxConnectionsPerServer = 256,
            PooledConnectionIdleTimeout = TimeSpan.FromMinutes(5),
            KeepAlivePingDelay = TimeSpan.FromSeconds(30),
            KeepAlivePingTimeout = TimeSpan.FromSeconds(15),
            KeepAlivePingPolicy = HttpKeepAlivePingPolicy.WithActiveRequests,
        });
        return sockets.TransferTo(new HttpClient(sockets.Value, disposeHandler: true)
        {
            BaseAddress = baseAddress,
            Timeout = timeout ?? TimeSpan.FromSeconds(100),
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        });
    }

    /// <summary>Issues or replays a replacement under the original external effect identity and reviewed case revision.</summary>
    public Task<RemoteJobEffectFreeRerun> IssueExternalRerunAsync(EffectReviewTarget target, long caseRevision,
        JobEffectFreeRerunRequestV1 request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        ArgumentNullException.ThrowIfNull(request);
        return BifrostEffectFreeRerunClient.SendAsync(this.httpClient, target.Job, target.WorkId, target.DecisionId, request, target.CaseId,
            caseRevision, cancellationToken);
    }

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
            return (await this.SendAsync(request, body, lookup: false, cancellationToken))!;
        }
        catch (Exception submissionError) when (IsAmbiguous(submissionError, cancellationToken))
        {
            ReceiptV1? recovered;
            try
            {
                recovered = await this.SendAsync(request, body, lookup: true, cancellationToken);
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

    /// <summary>Reads the verified status for the exact immutable request without submitting it.</summary>
    public async Task<JobStatusV1?> FindStatusAsync(JobRequestV1 request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        using var response = await this.SendRequestAsync(JobHttpProtocol.StatusLookup, request, WireJson.Serialize(request),
            cancellationToken);
        var status = await ReadJobResponseAsync<JobStatusV1>(response, MaxReceiptBytes, cancellationToken);
        return status is null || JobHttpProtocol.Matches(request, status)
            ? status
            : throw new HttpRequestException("The server returned status for a different or invalid admission.");
    }

    /// <summary>Reads retained status for a versioned job and allocated work ID using the current authenticated caller.</summary>
    public async Task<JobStatusV1?> FindStatusByWorkIdAsync(JobKeyV1 job, Guid workId, CancellationToken cancellationToken = default)
    {
        ValidateWorkId(job, workId);
        using var request = new HttpRequestMessage(HttpMethod.Get,
            JobHttpProtocol.Prefix.TrimStart('/') + JobHttpProtocol.WorkStatusPath(job, workId));
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        var status = await ReadJobResponseAsync<JobStatusV1>(response, MaxReceiptBytes, cancellationToken);
        return status is null || JobHttpProtocol.Matches(job, workId, status)
            ? status
            : throw new HttpRequestException("The server returned status for a different or invalid admission.");
    }

    /// <summary>Reads the committed outcomes after the exclusive revision cursor for retained, authorized work.</summary>
    public async Task<JobOutcomeHistoryV1?> FindOutcomeHistoryByWorkIdAsync(JobKeyV1 job, Guid workId,
        long after = 0, int limit = JobOutcomeHistoryPaging.DefaultLimit, CancellationToken cancellationToken = default)
    {
        ValidateWorkId(job, workId);
        if (!JobOutcomeHistoryPaging.IsValid(after, limit))
        {
            throw new ArgumentOutOfRangeException(nameof(limit), "The outcome history requires a bounded page and a valid revision cursor.");
        }

        using var request = new HttpRequestMessage(HttpMethod.Get,
            JobHttpProtocol.Prefix.TrimStart('/') + JobHttpProtocol.WorkHistoryPath(job, workId, after, limit));
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        var page = await ReadJobResponseAsync<JobOutcomeHistoryV1>(response, MaxHistoryBytes, cancellationToken);
        return page is null || JobHttpProtocol.Matches(job, workId, after, limit, page)
            ? page
            : throw new HttpRequestException("The server returned outcomes for a different or invalid admission.");
    }

    /// <summary>Reads tracked lease activity and committed outcome correlations after the exclusive event sequence for retained, authorized work.</summary>
    public async Task<JobAttemptHistoryV2?> FindAttemptHistoryByWorkIdAsync(JobKeyV1 job, Guid workId,
        long after = 0, int limit = JobOutcomeHistoryPaging.DefaultLimit, CancellationToken cancellationToken = default)
    {
        ValidateWorkId(job, workId);
        if (!JobOutcomeHistoryPaging.IsValid(after, limit))
        {
            throw new ArgumentOutOfRangeException(nameof(limit), "Attempt history requires a bounded page and sequence cursor.");
        }

        using var request = new HttpRequestMessage(HttpMethod.Get,
            JobHttpProtocol.Prefix.TrimStart('/') + JobHttpProtocol.AttemptHistoryPath(job, workId, after, limit));
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        var page = await ReadJobResponseAsync<JobAttemptHistoryV2>(response, MaxHistoryBytes, cancellationToken);
        return page is null || JobHttpProtocol.Matches(job, workId, after, limit, page)
            ? page
            : throw new HttpRequestException("The server returned attempt history for a different or invalid admission.");
    }

    /// <summary>Reads retained supervisor launches after the exclusive launch number for authorized work.</summary>
    public async Task<JobWorkerLaunchHistoryV1?> FindWorkerLaunchHistoryByWorkIdAsync(JobKeyV1 job, Guid workId,
        long after = 0, int limit = JobOutcomeHistoryPaging.DefaultLimit, CancellationToken cancellationToken = default)
    {
        ValidateWorkId(job, workId);
        if (!JobOutcomeHistoryPaging.IsValid(after, limit))
        {
            throw new ArgumentOutOfRangeException(nameof(limit), "Worker launch history requires a bounded page and launch number.");
        }

        using var request = new HttpRequestMessage(HttpMethod.Get,
            JobHttpProtocol.Prefix.TrimStart('/') + JobHttpProtocol.WorkerLaunchHistoryPath(job, workId, after, limit));
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        var page = await ReadJobResponseAsync<JobWorkerLaunchHistoryV1>(response, MaxHistoryBytes, cancellationToken);
        return page is null || JobHttpProtocol.Matches(job, workId, after, limit, page)
            ? page
            : throw new HttpRequestException("The server returned launch history for a different or invalid admission.");
    }

    /// <summary>Finds authorized retained work from one exact scope and generation.</summary>
    /// <remarks>Use the returned cursor with the same query and credentials to read the next page.</remarks>
    public async Task<JobScopeSearchPageV1?> SearchScopeAsync(JobScopeSearchV1 query, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        if (!JobHttpProtocol.IsValid(query))
        {
            throw new ArgumentException("Scope search requires a bounded admission window of " + WorkSearchWindow.Description + ".", nameof(query));
        }

        using var request = new HttpRequestMessage(HttpMethod.Post, JobHttpProtocol.Prefix.TrimStart('/') + JobHttpProtocol.ScopeSearch)
        {
            Content = new ByteArrayContent(WireJson.Serialize(query)),
        };
        request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        var page = await ReadJobResponseAsync<JobScopeSearchPageV1>(response, MaxSearchPageBytes, cancellationToken);
        return page is null || JobHttpProtocol.Matches(query, page)
            ? page
            : throw new HttpRequestException("The server returned invalid scoped work search results.");
    }

    /// <summary>Reads external polling evidence from an exact retained work receipt.</summary>
    public async Task<JobExternalWaitHistoryV1?> FindExternalWaitHistoryAsync(string tenant, JobKeyV1 job, Guid workId,
        long after = 0, int limit = JobOutcomeHistoryPaging.DefaultLimit, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ValidateWorkId(job, workId);
        if (!JobOutcomeHistoryPaging.IsValid(after, limit))
        {
            throw new ArgumentOutOfRangeException(nameof(limit));
        }

        var path = JobHttpProtocol.Prefix.TrimStart('/') + JobHttpProtocol.ExternalWaitHistoryPath(job, workId, after, limit);
        using var response = await this.httpClient.GetAsync(RelativeUri(path), HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        var page = await ReadJobResponseAsync<JobExternalWaitHistoryV1>(response, MaxSearchPageBytes, cancellationToken);
        return page is null || JobHttpProtocol.Matches(tenant, job, workId, after, limit, page)
            ? page : throw new HttpRequestException("The server returned an invalid external wait history.");
    }

    /// <summary>Reads the authorized work timeline in committed revision order.</summary>
    public async Task<JobWorkHistoryV1?> FindWorkHistoryAsync(string tenant, JobKeyV1 job, Guid workId,
        long after = 0, int limit = JobOutcomeHistoryPaging.DefaultLimit, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ValidateWorkId(job, workId);
        if (!JobOutcomeHistoryPaging.IsValid(after, limit))
        {
            throw new ArgumentOutOfRangeException(nameof(limit));
        }

        var path = JobHttpProtocol.Prefix.TrimStart('/') + JobHttpProtocol.WorkTimelinePath(job, workId, after, limit);
        using var response = await this.httpClient.GetAsync(RelativeUri(path), HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        var page = await ReadJobResponseAsync<JobWorkHistoryV1>(response, MaxSearchPageBytes, cancellationToken);
        return page is null || JobHttpProtocol.Matches(tenant, job, workId, after, limit, page)
            ? page : throw new HttpRequestException("The server returned an invalid work history.");
    }

    /// <summary>Reads the retained permit and committed dependency transitions from an exact retained work receipt.</summary>
    public async Task<JobDependencyHistoryV1?> FindDependencyHistoryAsync(string tenant, JobKeyV1 job, Guid workId,
        long after = 0, int limit = JobOutcomeHistoryPaging.DefaultLimit, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ValidateWorkId(job, workId);
        if (!JobOutcomeHistoryPaging.IsValid(after, limit))
        {
            throw new ArgumentOutOfRangeException(nameof(limit));
        }

        var path = JobHttpProtocol.Prefix.TrimStart('/') + JobHttpProtocol.DependencyHistoryPath(job, workId, after, limit);
        using var response = await this.httpClient.GetAsync(RelativeUri(path), HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        var page = await ReadJobResponseAsync<JobDependencyHistoryV1>(response, MaxSearchPageBytes, cancellationToken);
        return page is null || JobHttpProtocol.Matches(tenant, job, workId, after, limit, page)
            ? page : throw new HttpRequestException("The server returned an invalid dependency history.");
    }

    /// <summary>Finds authorized retained work from one native physical allocation pool.</summary>
    /// <remarks>Use the returned cursor with the same query and credentials to read the next page.</remarks>
    public Task<JobPoolSearchPageV1?> SearchPoolAsync(JobPoolSearchV1 query, CancellationToken cancellationToken = default) =>
        this.ReadPoolPageAsync(query, JobHttpProtocol.PoolSearch, cancellationToken);

    /// <summary>Finds visible retained work whose original route recorded the requested class.</summary>
    public Task<JobPoolSearchPageV1?> SearchPoolByClassAsync(JobPoolSearchV1 query, WorkflowWorkClass workClass,
        CancellationToken cancellationToken = default) =>
        this.ReadPoolPageAsync(query, JobHttpProtocol.PoolSearch + JobHttpProtocol.ClassSearchSegment(workClass), cancellationToken);

    private async Task<JobPoolSearchPageV1?> ReadPoolPageAsync(JobPoolSearchV1 query, string path, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(query);
        if (!JobHttpProtocol.IsValid(query))
        {
            throw new ArgumentException("Pool search requires a bounded admission window of " + WorkSearchWindow.Description + ".", nameof(query));
        }

        using var request = new HttpRequestMessage(HttpMethod.Post, JobHttpProtocol.Prefix.TrimStart('/') + path)
        {
            Content = new ByteArrayContent(WireJson.Serialize(query)),
        };
        request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        var page = await ReadJobResponseAsync<JobPoolSearchPageV1>(response, MaxSearchPageBytes, cancellationToken);
        return page is null || JobHttpProtocol.Matches(query, page)
            ? page
            : throw new HttpRequestException("The server returned invalid pool work search results.");
    }

    /// <summary>Reads the authorized tenant's shared backlog and retained allocation counts in one physical pool.</summary>
    public async Task<JobTenantCountsV1?> ReadTenantCountsAsync(JobKeyV1 job, string tenant, string physicalPool,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(job);

        _ = WireJson.Serialize(job);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(physicalPool);
        string path = FormattableString.Invariant($"bifrost/v1/jobs/tenant-counts/{Uri.EscapeDataString(job.Service)}/{Uri.EscapeDataString(job.Job)}/{job.Version}/{Uri.EscapeDataString(physicalPool)}");
        using var request = new HttpRequestMessage(HttpMethod.Get, path);
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        var counts = await ReadJobResponseAsync<JobTenantCountsV1>(response, MaxReceiptBytes, cancellationToken);
        return counts is null || (counts.TenantId == tenant && counts.Job == job && counts.PhysicalPool == physicalPool)
            ? counts : throw new HttpRequestException("The server returned counts outside the requested tenant, pool or job scope.");
    }

    /// <summary>Reads the authorized tenant's backlog and retained allocation counts in one physical pool, across every job of the service.</summary>
    public async Task<PoolTenantCountsV1?> ReadPoolTenantCountsAsync(string service, string tenant, string physicalPool,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(physicalPool);
        string path = $"bifrost/v1/jobs/tenant-counts/{Uri.EscapeDataString(service)}/{Uri.EscapeDataString(physicalPool)}";
        using var request = new HttpRequestMessage(HttpMethod.Get, path);
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        var counts = await ReadJobResponseAsync<PoolTenantCountsV1>(response, MaxReceiptBytes, cancellationToken);
        return counts is null || (counts.TenantId == tenant && counts.Service == service && counts.PhysicalPool == physicalPool)
            ? counts : throw new HttpRequestException("The server returned counts outside the requested tenant, service or pool.");
    }

    /// <summary>Reads the unfinished runs of a service per activation and workflow version, for a drain before a graph change.</summary>
    /// <param name="service">The service whose runs to count.</param>
    /// <param name="tenant">The tenant to count, or null for every tenant the caller may read.</param>
    /// <param name="activationId">The activation to count, or null for every activation.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    public async Task<WorkflowRunCensusV1?> ReadRunCensusAsync(string service, string? tenant = null, string? activationId = null,
        CancellationToken cancellationToken = default)
    {
        if (!JobHttpProtocol.IsValidRunCensusQuery(service ?? throw new ArgumentNullException(nameof(service)), tenant, activationId))
        {
            throw new ArgumentException("Specify a service identifier, an optional tenant identifier and an optional activation digest.");
        }

        var query = new List<string>(2);
        if (tenant is not null)
        {
            query.Add("tenant=" + Uri.EscapeDataString(tenant));
        }

        if (activationId is not null)
        {
            query.Add("activation=" + activationId);
        }

        string path = $"bifrost/v1/workflows/run-census/{Uri.EscapeDataString(service)}" + (query.Count == 0 ? string.Empty : "?" + string.Join('&', query));
        using var request = new HttpRequestMessage(HttpMethod.Get, path);
        using var response = await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        var census = await ReadJobResponseAsync<WorkflowRunCensusV1>(response, MaxRunCensusBytes, cancellationToken);
        return census is null || JobHttpProtocol.Matches(service, tenant, activationId, census)
            ? census : throw new HttpRequestException("The server returned a run census outside the requested service, tenant or activation.");
    }

    private static void ValidateWorkId(JobKeyV1 job, Guid workId)
    {
        ArgumentNullException.ThrowIfNull(job);
        _ = WireJson.Serialize(job);
        if (workId == Guid.Empty)
        {
            throw new ArgumentException("A nonempty allocated work ID is required.", nameof(workId));
        }
    }

    private static async Task<T?> ReadJobResponseAsync<T>(HttpResponseMessage response, int maxBytes, CancellationToken cancellationToken)
        where T : class
    {
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        response.EnsureSuccessStatusCode();
        if (response.StatusCode != HttpStatusCode.OK || !HasJsonContent(response.Content))
        {
            throw new HttpRequestException("The server did not return the expected Bifrost job response.");
        }

        return WireJson.Deserialize<T>(await ReadResponseAsync(response.Content, cancellationToken, maxBytes));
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
        using var response = await this.SendRequestAsync(lookup ? JobHttpProtocol.ReceiptLookup : JobHttpProtocol.Jobs,
            job, body, cancellationToken);
        if (lookup && response.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        if (response.StatusCode == HttpStatusCode.Conflict &&
            await ReadCollisionAsync(response.Content, job, cancellationToken) is { } collision)
        {
            throw new BifrostDispatchConflictException(collision);
        }

        response.EnsureSuccessStatusCode();
        if (response.StatusCode != (lookup ? HttpStatusCode.OK : HttpStatusCode.Accepted)
            || !HasJsonContent(response.Content))
        {
            throw new HttpRequestException("The server did not return the expected Bifrost receipt response.");
        }

        var receipt = WireJson.Deserialize<ReceiptV1>(await ReadResponseAsync(response.Content, cancellationToken));
        if (!JobHttpProtocol.Matches(job, receipt))
        {
            throw new HttpRequestException("The server returned a receipt for a different admission.");
        }

        return receipt;
    }

    private async Task<HttpResponseMessage> SendRequestAsync(
        string route, JobRequestV1 job, byte[] body, CancellationToken cancellationToken)
    {
        using var activity = Source.StartActivity("bifrost.client.request", ActivityKind.Client);
        activity?.SetTag("bifrost.job", $"{job.Job.Service}/{job.Job.Job}@{job.Job.Version}");
        activity?.SetTag("bifrost.invocation.id", job.InvocationId);
        using var request = new HttpRequestMessage(HttpMethod.Post, JobHttpProtocol.Prefix.TrimStart('/') + route)
        {
            Content = new ByteArrayContent(body),
        };
        request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        request.Headers.Add(JobHttpProtocol.OperationHeader, job.OperationKey);
        InjectTraceHeaders(request, activity ?? Activity.Current);
        try
        {
            using var pending = ResourceAcquisition.Own(await this.httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken));
            var response = pending.Value;
            activity?.SetTag("http.response.status_code", (int)response.StatusCode);
            if ((int)response.StatusCode >= 500)
            {
                activity?.SetStatus(ActivityStatusCode.Error, ((int)response.StatusCode).ToString(CultureInfo.InvariantCulture));
            }

            return pending.Transfer();
        }
        catch (Exception error)
        {
            if (activity is not null)
            {
                activity.SetStatus(ActivityStatusCode.Error, error.GetType().Name);
                activity.AddException(error);
            }

            throw;
        }
    }

    internal static void InjectTraceHeaders(HttpRequestMessage request, Activity? activity)
    {
        if (activity is not { IdFormat: ActivityIdFormat.W3C, Id: { Length: > 0 } traceParent })
        {
            return;
        }

        if (request.Headers.Contains("traceparent"))
        {
            return;
        }

        request.Headers.TryAddWithoutValidation("traceparent", traceParent);
        if (!string.IsNullOrWhiteSpace(activity.TraceStateString))
        {
            request.Headers.TryAddWithoutValidation("tracestate", activity.TraceStateString);
        }
    }

    private static bool HasJsonContent(HttpContent content) =>
        string.Equals(content.Headers.ContentType?.MediaType, "application/json", StringComparison.OrdinalIgnoreCase);

    private static Task<byte[]> ReadResponseAsync(HttpContent content, CancellationToken cancellationToken, int maxBytes = MaxReceiptBytes) =>
        BoundedStreamReader.ReadContentAsync(content, maxBytes, cancellationToken);

    // Older hosts and intermediaries can return plain or malformed 409 bodies.
    // Preserve the HTTP error when the typed payload cannot be verified.
    private static async Task<DispatchConflictV2?> ReadCollisionAsync(
        HttpContent content, JobRequestV1 request, CancellationToken cancellationToken)
    {
        if (!HasJsonContent(content))
        {
            return null;
        }

        try
        {
            var collision = WireJson.Deserialize<DispatchConflictV2>(
                await ReadResponseAsync(content, cancellationToken));
            return JobHttpProtocol.Matches(request, collision) ? collision : null;
        }
        catch (Exception error) when (IsLookupError(error, cancellationToken))
        {
            return null;
        }
    }

    /// <summary>Parses a path relative to <see cref="HttpClient.BaseAddress"/>, or an absolute URI, the way HttpClient parses a string.</summary>
    private static Uri RelativeUri(string path) => new(path, UriKind.RelativeOrAbsolute);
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
