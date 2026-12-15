// =============================================================================
// <copyright file="JobHttpEndpoints.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Diagnostics;
using System.Globalization;
using System.Security.Claims;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Transport;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Primitives;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;

namespace Bifrost.AspNetCore;

/// <summary>Maps the authorized Bifrost submission, receipt and status routes.</summary>
public static partial class JobHttpEndpoints
{
    /// <summary>The OpenTelemetry activity source name emitted by Bifrost HTTP transport endpoints.</summary>
    public const string ActivitySourceName = "Bifrost.AspNetCore";

    private const int DefaultPooledChunkBytes = 4096;
    private static readonly ActivitySource Source = new(ActivitySourceName, "1.0.0");
    private static readonly StringValues NoStoreHeaderValue = new("no-store");

    /// <summary>Maps the versioned job protocol beneath a host-selected path prefix.</summary>
    /// <param name="endpoints">The host route builder.</param>
    /// <param name="configure">Changes the protocol options, such as the maximum body size. When null, the defaults apply.</param>
    /// <returns>The route group for host-specific authorization configuration.</returns>
    public static RouteGroupBuilder MapBifrostJobHttp(this IEndpointRouteBuilder endpoints, Action<JobHttpOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var options = new JobHttpOptions();
        configure?.Invoke(options);
        var maxBodyBytes = options.MaxBodyBytes;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBodyBytes, nameof(JobHttpOptions.MaxBodyBytes));
        var group = endpoints.MapGroup(JobHttpProtocol.Prefix).RequireAuthorization();
        group.AddEndpointFilter(async (invocationContext, next) =>
        {
            var http = invocationContext.HttpContext;
            using var activity = StartHttpActivity(http);
            try
            {
                var result = await next(invocationContext);
                activity?.SetTag("http.response.status_code", http.Response.StatusCode);
                if (http.Response.StatusCode >= 500)
                {
                    activity?.SetStatus(ActivityStatusCode.Error);
                }

                return result;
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
        });
        var registered = endpoints.ServiceProvider.GetService<IServiceProviderIsService>();
        var cachedCatalog = endpoints.ServiceProvider.GetService<JobHttpCatalog>();

        if (registered?.IsService(typeof(IJobAdmissionStore)) == true)
        {
            group.MapPost(JobHttpProtocol.Jobs, (HttpContext context) =>
                HandleAsync(context, JobHttpOperation.Submit, maxBodyBytes, cachedCatalog));
            group.MapPost(JobHttpProtocol.ReceiptLookup, (HttpContext context) =>
                HandleAsync(context, JobHttpOperation.Lookup, maxBodyBytes, cachedCatalog));
        }

        if (registered?.IsService(typeof(IRemoteJobStatus)) == true)
        {
            group.MapPost(JobHttpProtocol.StatusLookup, (HttpContext context) =>
                HandleAsync(context, JobHttpOperation.Status, maxBodyBytes, cachedCatalog));
        }

        if (registered?.IsService(typeof(IRemoteJobStatusByWorkId)) == true)
        {
            group.MapGet(JobHttpProtocol.WorkStatusPattern,
                (HttpContext context, string service, string job, long version, Guid workId) =>
                    ReadWorkStatusAsync(context, new(service, job, version), workId));
        }

        if (registered?.IsService(typeof(IRemoteJobOutcomeHistory)) == true)
        {
            group.MapGet(JobHttpProtocol.WorkHistoryPattern,
                (HttpContext context, string service, string job, long version, Guid workId) =>
                    ReadWorkHistoryAsync(context, new(service, job, version), workId));
        }

        if (registered?.IsService(typeof(IRemoteJobAttemptHistory)) == true)
        {
            group.MapGet(JobHttpProtocol.AttemptHistoryPattern,
                (HttpContext context, string service, string job, long version, Guid workId) =>
                    ReadAttemptHistoryAsync(context, new(service, job, version), workId));
        }

        if (registered?.IsService(typeof(IRemoteJobAttemptHistoryV2)) == true)
        {
            group.MapGet(JobHttpProtocol.AttemptHistoryV2Pattern,
                (HttpContext context, string service, string job, long version, Guid workId) =>
                    ReadAttemptHistoryV2Async(context, new(service, job, version), workId));
        }

        if (registered?.IsService(typeof(IStandaloneJobCapabilities)) == true)
        {
            group.MapGet(JobHttpProtocol.StandaloneCapabilitiesPattern,
                (HttpContext context, string service, string job, long version) => ReadCapabilitiesAsync(context, new(service, job, version)));
        }

        if (registered?.IsService(typeof(IBatchItemStore)) == true)
        {
            group.MapGet(JobHttpProtocol.BatchItemPattern,
                (HttpContext context, string service, string job, long version, Guid workId) =>
                    BatchItemAsync(context, new(service, job, version), workId, false));
            group.MapDelete(JobHttpProtocol.BatchItemPattern,
                (HttpContext context, string service, string job, long version, Guid workId) =>
                    BatchItemAsync(context, new(service, job, version), workId, true));
        }

        if (registered?.IsService(typeof(IStandaloneJobStore)) == true)
        {
            group.MapGet(JobHttpProtocol.StandaloneResultPattern, (HttpContext context, string service, string job, long version, Guid workId) =>
                ReadStandaloneResultAsync(context, new(service, job, version), workId));
            group.MapGet(JobHttpProtocol.StandaloneStatusPattern,
                (HttpContext context, string service, string job, long version, Guid workId) =>
                    ReadStandaloneStatusAsync(context, new(service, job, version), workId));
            group.MapPost(JobHttpProtocol.StandaloneStart, (HttpContext context) => HandleStandaloneAsync(context, maxBodyBytes, false));
            group.MapPost(JobHttpProtocol.StandaloneReceipt, (HttpContext context) => HandleStandaloneAsync(context, 4096, true));
        }

        if (registered?.IsService(typeof(IRemoteExternalWaitHistory)) == true)
        {
            group.MapGet(JobHttpProtocol.ExternalWaitHistoryPattern,
                (HttpContext context, string service, string job, long version, Guid workId) =>
                    ReadExternalWaitHistoryAsync(context, new(service, job, version), workId));
        }

        if (registered?.IsService(typeof(IRemoteJobWorkHistory)) == true)
        {
            group.MapGet(JobHttpProtocol.WorkTimelinePattern,
                (HttpContext context, string service, string job, long version, Guid workId) =>
                    ReadWorkTimelineAsync(context, new(service, job, version), workId));
        }

        if (registered?.IsService(typeof(IRemoteJobDependencyHistory)) == true)
        {
            group.MapGet(JobHttpProtocol.DependencyHistoryPattern,
                (HttpContext context, string service, string job, long version, Guid workId) =>
                    ReadDependencyHistoryAsync(context, new(service, job, version), workId));
        }

        if (registered?.IsService(typeof(IRemoteJobWorkerLaunchHistory)) == true)
        {
            group.MapGet(JobHttpProtocol.WorkerLaunchHistoryPattern,
                (HttpContext context, string service, string job, long version, Guid workId) =>
                    ReadWorkerLaunchHistoryAsync(context, new(service, job, version), workId));
        }

        if (registered?.IsService(typeof(ScopeSearchHttpRegistration)) == true &&
            registered.IsService(typeof(IRemoteWorkflowWorkSearch)))
        {
            int scopeSearchLimit = Math.Min(maxBodyBytes, 4096);
            group.MapPost(JobHttpProtocol.ScopeSearch,
                (HttpContext context) => SearchScopeAsync(context, scopeSearchLimit));
        }

        if (registered?.IsService(typeof(PoolSearchHttpRegistration)) == true &&
            registered.IsService(typeof(IRemoteWorkflowPoolWorkSearch)))
        {
            int poolSearchLimit = Math.Min(maxBodyBytes, 4096);
            group.MapPost(JobHttpProtocol.PoolSearch,
                (HttpContext context) => SearchPoolAsync(context, poolSearchLimit));
            foreach (var workClass in Enum.GetValues<WorkflowWorkClass>())
            {
                var capturedClass = workClass;
                group.MapPost(JobHttpProtocol.PoolSearch + JobHttpProtocol.ClassSearchSegment(capturedClass),
                    (HttpContext context) => SearchPoolAsync(context, poolSearchLimit, capturedClass));
            }
        }

        if (registered?.IsService(typeof(IRemoteTenantCounts)) == true)
        {
            group.MapGet(JobHttpProtocol.TenantCountsPattern, (HttpContext context, string service, string job, long version, string physicalPool) =>
                ReadTenantCountsAsync(context, new(service, job, version), physicalPool));
        }

        if (registered?.IsService(typeof(IRemotePoolTenantCounts)) == true)
        {
            group.MapGet(JobHttpProtocol.PoolTenantCountsPattern, (HttpContext context, string service, string physicalPool) =>
                ReadPoolTenantCountsAsync(context, service, physicalPool));
        }

        if (registered?.IsService(typeof(IWorkflowRunCensus)) == true)
        {
            group.MapGet(JobHttpProtocol.RunCensusPattern, (HttpContext context, string service) => ReadRunCensusAsync(context, service));
        }

        return group;
    }

    private static JobHttpPrincipal? ResolvePrincipal(HttpContext context)
    {
        var user = context.User;
        if (user.Identity is not { IsAuthenticated: true } && !HasAuthenticatedIdentity(user))
        {
            return null;
        }

        return context.RequestServices.GetRequiredService<IJobHttpPrincipalResolver>().Resolve(user);
    }

    private static Activity? StartHttpActivity(HttpContext http)
    {
        Activity? activity;
        try
        {
            string? traceParent = http.Request.Headers["traceparent"].FirstOrDefault();
            string? traceState = http.Request.Headers["tracestate"].FirstOrDefault();
            if (!string.IsNullOrWhiteSpace(traceParent) &&
                ActivityContext.TryParse(traceParent, traceState, isRemote: true, out var parentContext))
            {
                activity = Source.StartActivity("bifrost.http.request", ActivityKind.Server, parentContext);
            }
            else
            {
                activity = Source.StartActivity("bifrost.http.request", ActivityKind.Server);
            }
        }
        catch (Exception exception)
        {
            http.RequestServices.GetService<ILoggerFactory>()?
                .CreateLogger("Bifrost.AspNetCore.JobHttpEndpoints")
                .LogWarning(exception, "Bifrost could not start the HTTP request activity; tracing is skipped for this request.");
            return null;
        }

        activity?.SetTag("http.request.method", http.Request.Method);
        return activity;
    }

    private static bool HasAuthenticatedIdentity(ClaimsPrincipal user)
    {
        foreach (var identity in user.Identities)
        {
            if (identity.IsAuthenticated)
            {
                return true;
            }
        }

        return false;
    }

    private static async Task HandleAsync(
        HttpContext context,
        JobHttpOperation operation,
        int maxBodyBytes,
        JobHttpCatalog? cachedCatalog)
    {
        var response = context.Response;
        var services = context.RequestServices;
        if (ResolvePrincipal(context) is not { } principal)
        {
            response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        if (!context.Request.HasJsonContentType())
        {
            response.StatusCode = StatusCodes.Status415UnsupportedMediaType;
            return;
        }

        var operationKeys = context.Request.Headers[JobHttpProtocol.OperationHeader];
        if (operationKeys.Count != 1)
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var operationKey = operationKeys[0];
        if (string.IsNullOrWhiteSpace(operationKey))
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var ct = context.RequestAborted;
        JobRequestV1 request;
        var pooledBody = await ReadPooledRequestAsync(context.Request, maxBodyBytes, ct);
        try
        {
            if (pooledBody.IsTooLarge)
            {
                response.StatusCode = StatusCodes.Status413PayloadTooLarge;
                return;
            }

            try
            {
                request = WireJson.Deserialize<JobRequestV1>(pooledBody.Memory);
            }
            catch (JsonException)
            {
                response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }
        }
        finally
        {
            pooledBody.Dispose();
        }

        if (!string.Equals(request.OperationKey, operationKey, StringComparison.Ordinal))
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        if (!string.Equals(principal.TenantId, request.TenantId, StringComparison.Ordinal))
        {
            response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        var catalog = cachedCatalog ?? services.GetRequiredService<JobHttpCatalog>();
        var job = catalog.Find(request.Job);
        if (job is null || !job.Authorize(principal, operation))
        {
            response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        var input = job.Input.Check(request);
        if (input != RemoteJobInput.InputDecision.Accepted)
        {
            if (input == RemoteJobInput.InputDecision.Rejected && operation is JobHttpOperation.Lookup or JobHttpOperation.Submit &&
                job.Authorize(principal, JobHttpOperation.Lookup) &&
                services.GetRequiredService<IJobAdmissionStore>() is RemoteJobHttpStore remote)
            {
                var retained = await remote.RecoverValidatedReceiptAsync(principal, request, ct);
                await RespondAsync(response, operation, request, retained, ct);
                return;
            }

            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        if (operation == JobHttpOperation.Status)
        {
            await ReadStatusAsync(context, principal, request);
            return;
        }

        var store = services.GetRequiredService<IJobAdmissionStore>();
        var decision = operation == JobHttpOperation.Submit
            ? await store.SubmitAsync(principal, request, ct)
            : await store.FindReceiptAsync(principal, request, ct);
        await RespondAsync(response, operation, request, decision, ct);
    }

    private static async Task ReadStatusAsync(HttpContext context, JobHttpPrincipal principal, JobRequestV1 request)
    {
        var reader = context.RequestServices.GetService<IRemoteJobStatus>();
        var status = reader is null ? null : await reader.FindStatusAsync(new() { TenantId = principal.TenantId, ActorId = principal.ActorId },
            request, context.RequestAborted);
        if (status is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!JobHttpProtocol.Matches(request, status))
        {
            throw new InvalidOperationException("The job store returned status outside the requested admission scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(status), context.RequestAborted);
    }

    private static async Task ReadWorkStatusAsync(HttpContext context, JobKeyV1 job, Guid workId)
    {
        if (AuthorizeWorkRead(context, job, workId) is not { } principal)
        {
            return;
        }

        var reader = context.RequestServices.GetRequiredService<IRemoteJobStatusByWorkId>();
        var status = await reader.FindStatusByWorkIdAsync(new() { TenantId = principal.TenantId, ActorId = principal.ActorId }, job, workId, context.RequestAborted);
        if (status is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!JobHttpProtocol.Matches(job, workId, status) || status.Receipt.TenantId != principal.TenantId)
        {
            throw new InvalidOperationException("The job store returned status outside the requested admission scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(status), context.RequestAborted);
    }

    private static async Task ReadWorkHistoryAsync(HttpContext context, JobKeyV1 job, Guid workId)
    {
        if (AuthorizeWorkRead(context, job, workId) is not { } principal)
        {
            return;
        }

        if (!TryReadHistoryPage(context.Request, out long after, out int limit))
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var reader = context.RequestServices.GetRequiredService<IRemoteJobOutcomeHistory>();
        var page = await reader.FindOutcomeHistoryAsync(new() { TenantId = principal.TenantId, ActorId = principal.ActorId }, job, workId, after, limit, context.RequestAborted);
        if (page is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!JobHttpProtocol.Matches(job, workId, after, limit, page) || page.Receipt.TenantId != principal.TenantId)
        {
            throw new InvalidOperationException("The job store returned outcomes outside the requested admission scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(page), context.RequestAborted);
    }

    private static async Task ReadAttemptHistoryAsync(HttpContext context, JobKeyV1 job, Guid workId)
    {
        if (AuthorizeWorkRead(context, job, workId) is not { } principal)
        {
            return;
        }

        if (!TryReadHistoryPage(context.Request, out long after, out int limit))
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var reader = context.RequestServices.GetRequiredService<IRemoteJobAttemptHistory>();
        var page = await reader.FindAttemptHistoryAsync(new() { TenantId = principal.TenantId, ActorId = principal.ActorId }, job, workId, after, limit, context.RequestAborted);
        if (page is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!JobHttpProtocol.Matches(job, workId, after, limit, page) || page.Receipt.TenantId != principal.TenantId)
        {
            throw new InvalidOperationException("The job store returned attempt history outside the requested admission scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(page), context.RequestAborted);
    }

    private static async Task ReadAttemptHistoryV2Async(HttpContext context, JobKeyV1 job, Guid workId)
    {
        if (AuthorizeWorkRead(context, job, workId) is not { } principal)
        {
            return;
        }

        if (!TryReadHistoryPage(context.Request, out long after, out int limit))
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var reader = context.RequestServices.GetRequiredService<IRemoteJobAttemptHistoryV2>();
        var page = await reader.FindAttemptHistoryV2Async(new() { TenantId = principal.TenantId, ActorId = principal.ActorId }, job, workId, after, limit, context.RequestAborted);
        if (page is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!JobHttpProtocol.Matches(job, workId, after, limit, page) || page.Receipt.TenantId != principal.TenantId)
        {
            throw new InvalidOperationException("The job store returned attempt history outside the requested admission scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(page), context.RequestAborted);
    }

    private static bool TryReadHistoryPage(HttpRequest request, out long after, out int limit)
    {
        after = 0;
        limit = JobOutcomeHistoryPaging.DefaultLimit;
        var query = request.Query;
        return (!query.TryGetValue("after", out var revision) ||
                (revision.Count == 1 && long.TryParse(revision[0], NumberStyles.None, CultureInfo.InvariantCulture, out after))) &&
            (!query.TryGetValue("limit", out var size) ||
                (size.Count == 1 && int.TryParse(size[0], NumberStyles.None, CultureInfo.InvariantCulture, out limit))) &&
            JobOutcomeHistoryPaging.IsValid(after, limit);
    }

    private static JobHttpPrincipal? AuthorizeWorkRead(HttpContext context, JobKeyV1 job, Guid workId)
    {
        var response = context.Response;
        response.Headers.CacheControl = NoStoreHeaderValue;
        if (ResolvePrincipal(context) is not { } principal)
        {
            response.StatusCode = StatusCodes.Status403Forbidden;
            return null;
        }

        return CanReadRegisteredJob(context, principal, workId == Guid.Empty ? null : job) ? principal : null;
    }

    // A version-spanning search shows another version only when the host declares it and lets the caller read its status.
    private static JobStatusV1[] ReadableVersions(HttpContext context, JobHttpPrincipal principal, JobKeyV1 named, IEnumerable<JobStatusV1> items)
    {
        var catalog = context.RequestServices.GetRequiredService<JobHttpCatalog>();
        return [.. items.Where(item => item.Receipt.Job == named ||
            catalog.Find(item.Receipt.Job)?.Authorize(principal, JobHttpOperation.Status) == true)];
    }

    private static bool CanReadRegisteredJob(HttpContext context, JobHttpPrincipal principal, JobKeyV1? job)
    {
        var declaration = job is null ? null : context.RequestServices.GetRequiredService<JobHttpCatalog>().Find(job);
        if (declaration?.Authorize(principal, JobHttpOperation.Status) == true)
        {
            return true;
        }

        context.Response.StatusCode = declaration?.Authorize(principal, JobHttpOperation.Submit) == true
            ? StatusCodes.Status403Forbidden : StatusCodes.Status404NotFound;
        return false;
    }

    private static async Task RespondAsync(
        HttpResponse response, JobHttpOperation operation, JobRequestV1 request, JobHttpAdmission decision,
        CancellationToken cancellationToken)
    {
        if (decision.Disposition is JobHttpAdmissionDisposition.Admitted or JobHttpAdmissionDisposition.Existing)
        {
            if ((operation == JobHttpOperation.Lookup && decision.Disposition == JobHttpAdmissionDisposition.Admitted)
                || decision.Receipt is not { } receipt || !JobHttpProtocol.Matches(request, receipt))
            {
                throw new InvalidOperationException("The job store returned a receipt outside the requested admission scope.");
            }

            var code = operation == JobHttpOperation.Submit ? StatusCodes.Status202Accepted : StatusCodes.Status200OK;
            await WriteJsonAsync(response, code, WireJson.Serialize(receipt), cancellationToken);
            return;
        }

        if (decision.Receipt is not null)
        {
            throw new InvalidOperationException("A rejected or missing admission cannot return a receipt.");
        }

        if (decision.Disposition == JobHttpAdmissionDisposition.OperationKeyCollision)
        {
            await WriteJsonAsync(response, StatusCodes.Status409Conflict,
                WireJson.Serialize(JobHttpProtocol.OperationKeyCollision(request)), cancellationToken);
            return;
        }

        response.StatusCode = decision.Disposition switch
        {
            JobHttpAdmissionDisposition.NotFound => StatusCodes.Status404NotFound,
            JobHttpAdmissionDisposition.Conflict => StatusCodes.Status409Conflict,
            JobHttpAdmissionDisposition.DeadlineElapsed => StatusCodes.Status410Gone,
            JobHttpAdmissionDisposition.Full => StatusCodes.Status429TooManyRequests,
            JobHttpAdmissionDisposition.ReplayWindowTooLong => StatusCodes.Status422UnprocessableEntity,
            JobHttpAdmissionDisposition.InvalidPayload => StatusCodes.Status400BadRequest,
            _ => throw new InvalidOperationException("The job store returned an unknown admission decision."),
        };
    }

    private static async Task WriteJsonAsync(HttpResponse response, int status, byte[] body, CancellationToken cancellationToken)
    {
        response.StatusCode = status;
        response.ContentType = "application/json";
        response.Headers.CacheControl = NoStoreHeaderValue;
        await response.Body.WriteAsync(body.AsMemory(), cancellationToken);
    }

    private static async ValueTask<PooledRequestBody> ReadPooledRequestAsync(
        HttpRequest request,
        int maxBytes,
        CancellationToken cancellationToken)
    {
        if (request.ContentLength is { } contentLength)
        {
            if (contentLength > maxBytes || contentLength < 0)
            {
                return PooledRequestBody.TooLarge;
            }
        }

        int maxRentBytes = (int)Math.Min((long)maxBytes + 1L, Array.MaxLength);
        int initialRent = request.ContentLength is { } knownLength
            ? (int)Math.Min(Math.Max(knownLength + 1L, 256L), maxRentBytes)
            : Math.Min(maxRentBytes, DefaultPooledChunkBytes);

        byte[] buffer = ArrayPool<byte>.Shared.Rent(initialRent);
        int total = 0;
        try
        {
            while (true)
            {
                int limitCapacity = Math.Min(buffer.Length, maxRentBytes);
                int space = limitCapacity - total;
                if (space == 0)
                {
                    if (total > maxBytes)
                    {
                        ClearAndReturn(buffer, total);
                        return PooledRequestBody.TooLarge;
                    }

                    if (buffer.Length >= maxRentBytes)
                    {
                        byte[] probe = ArrayPool<byte>.Shared.Rent(1);
                        try
                        {
                            int extra = await request.Body.ReadAsync(probe.AsMemory(0, 1), cancellationToken);
                            if (extra == 0)
                            {
                                break;
                            }
                        }
                        finally
                        {
                            ArrayPool<byte>.Shared.Return(probe, clearArray: true);
                        }

                        ClearAndReturn(buffer, total);
                        return PooledRequestBody.TooLarge;
                    }

                    int nextSize = (int)Math.Min(Math.Max((long)buffer.Length * 2L, DefaultPooledChunkBytes), maxRentBytes);
                    byte[] grown = ArrayPool<byte>.Shared.Rent(nextSize);
                    buffer.AsSpan(0, total).CopyTo(grown);
                    ClearAndReturn(buffer, total);
                    buffer = grown;
                    limitCapacity = Math.Min(buffer.Length, maxRentBytes);
                    space = limitCapacity - total;
                }

                int read = await request.Body.ReadAsync(buffer.AsMemory(total, space), cancellationToken);
                if (read == 0)
                {
                    break;
                }

                total += read;
                if (total > maxBytes)
                {
                    ClearAndReturn(buffer, total);
                    return PooledRequestBody.TooLarge;
                }
            }

            if (total == 0)
            {
                ArrayPool<byte>.Shared.Return(buffer, clearArray: false);
                return PooledRequestBody.Empty;
            }

            return new PooledRequestBody(buffer, total, isTooLarge: false);
        }
        catch
        {
            ClearAndReturn(buffer, total);
            throw;
        }
    }

    private static void ClearAndReturn(byte[] buffer, int writtenLength)
    {
        if (writtenLength > 0)
        {
            buffer.AsSpan(0, writtenLength).Clear();
        }

        ArrayPool<byte>.Shared.Return(buffer, clearArray: false);
    }

    private readonly struct PooledRequestBody(byte[]? buffer, int length, bool isTooLarge) : IDisposable
    {
        public static PooledRequestBody Empty => new(null, 0, isTooLarge: false);

        public static PooledRequestBody TooLarge => new(null, 0, isTooLarge: true);

        public bool IsTooLarge => isTooLarge;

        public ReadOnlyMemory<byte> Memory => buffer is null ? ReadOnlyMemory<byte>.Empty : buffer.AsMemory(0, length);

        public void Dispose()
        {
            if (buffer is not null)
            {
                ClearAndReturn(buffer, length);
            }
        }
    }
}
