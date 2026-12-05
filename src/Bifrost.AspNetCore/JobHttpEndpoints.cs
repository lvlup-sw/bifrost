using System.Buffers;
using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Transport;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Strategos.Durable.Workflow;
using Strategos.Execution;

namespace Bifrost.AspNetCore;

/// <summary>Maps the authorized Bifrost submission, receipt and status routes.</summary>
public static partial class JobHttpEndpoints
{
    /// <summary>Maps the versioned job protocol beneath a host-selected path prefix.</summary>
    /// <param name="endpoints">The host route builder.</param>
    /// <param name="maxBodyBytes">The maximum UTF-8 body size for a request envelope.</param>
    /// <returns>The route group for host-specific authorization configuration.</returns>
    public static RouteGroupBuilder MapBifrostJobHttp(this IEndpointRouteBuilder endpoints, int maxBodyBytes = 1_048_576)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBodyBytes);
        var group = endpoints.MapGroup(JobHttpProtocol.Prefix).RequireAuthorization();
        if (endpoints.ServiceProvider.GetService<IServiceProviderIsService>()?.IsService(typeof(IJobAdmissionStore)) == true)
        {
            group.MapPost(JobHttpProtocol.Jobs, (HttpContext context) =>
                HandleAsync(context, JobHttpOperation.Submit, maxBodyBytes));
            group.MapPost(JobHttpProtocol.ReceiptLookup, (HttpContext context) =>
                HandleAsync(context, JobHttpOperation.Lookup, maxBodyBytes));
        }

        if (endpoints.ServiceProvider.GetService<IServiceProviderIsService>()?.IsService(typeof(IRemoteJobStatus)) == true)
        {
            group.MapPost(JobHttpProtocol.StatusLookup, (HttpContext context) =>
                HandleAsync(context, JobHttpOperation.Status, maxBodyBytes));
        }

        if (endpoints.ServiceProvider.GetService<IServiceProviderIsService>()?.IsService(typeof(IRemoteJobStatusByWorkId)) == true)
        {
            group.MapGet(JobHttpProtocol.WorkStatusPattern,
                (HttpContext context, string service, string job, long version, Guid workId) =>
                    ReadWorkStatusAsync(context, new(service, job, version), workId));
        }

        if (endpoints.ServiceProvider.GetService<IServiceProviderIsService>()?.IsService(typeof(IRemoteJobOutcomeHistory)) == true)
        {
            group.MapGet(JobHttpProtocol.WorkHistoryPattern,
                (HttpContext context, string service, string job, long version, Guid workId) =>
                    ReadWorkHistoryAsync(context, new(service, job, version), workId));
        }

        if (endpoints.ServiceProvider.GetService<IServiceProviderIsService>()?.IsService(typeof(IRemoteJobAttemptHistory)) == true)
        {
            group.MapGet(JobHttpProtocol.AttemptHistoryPattern,
                (HttpContext context, string service, string job, long version, Guid workId) =>
                    ReadAttemptHistoryAsync(context, new(service, job, version), workId));
        }

        if (endpoints.ServiceProvider.GetService<IServiceProviderIsService>()?.IsService(typeof(IRemoteJobAttemptHistoryV2)) == true)
        {
            group.MapGet(JobHttpProtocol.AttemptHistoryV2Pattern,
                (HttpContext context, string service, string job, long version, Guid workId) =>
                    ReadAttemptHistoryV2Async(context, new(service, job, version), workId));
        }

        var registered = endpoints.ServiceProvider.GetService<IServiceProviderIsService>();
        if (registered?.IsService(typeof(IStandaloneJobCapabilities)) == true)
        {
            group.MapGet(JobHttpProtocol.StandaloneCapabilitiesPattern,
                (HttpContext context, string service, string job, long version) => ReadCapabilitiesAsync(context, new(service, job, version)));
        }

        if (registered?.IsService(typeof(IStandaloneJobResults)) == true)
        {
            group.MapGet(JobHttpProtocol.StandaloneResultPattern, (HttpContext context, string service, string job, long version, Guid workId) =>
                ReadStandaloneResultAsync(context, new(service, job, version), workId));
        }

        if (registered?.IsService(typeof(IStandaloneJobStore)) == true)
        {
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
            group.MapPost(JobHttpProtocol.ScopeSearch,
                (HttpContext context) => SearchScopeAsync(context, Math.Min(maxBodyBytes, 4096)));
        }

        if (registered?.IsService(typeof(PoolSearchHttpRegistration)) == true &&
            registered.IsService(typeof(IRemoteWorkflowPoolWorkSearch)))
        {
            group.MapPost(JobHttpProtocol.PoolSearch,
                (HttpContext context) => SearchPoolAsync(context, Math.Min(maxBodyBytes, 4096)));
            foreach (var workClass in Enum.GetValues<WorkflowWorkClass>())
            {
                group.MapPost(JobHttpProtocol.PoolSearch + JobHttpProtocol.ClassSearchSegment(workClass),
                    (HttpContext context) => SearchPoolAsync(context, Math.Min(maxBodyBytes, 4096), workClass));
            }
        }

        if (registered?.IsService(typeof(IRemoteTenantCounts)) == true)
        {
            group.MapGet(JobHttpProtocol.TenantCountsPattern, (HttpContext context, string service, string job, long version, string physicalPool) =>
                ReadTenantCountsAsync(context, new(service, job, version), physicalPool));
        }

        return group;
    }

    private static JobHttpPrincipal? ResolvePrincipal(HttpContext context) =>
        context.User.Identities.Any(identity => identity.IsAuthenticated)
            ? context.RequestServices.GetRequiredService<IJobHttpPrincipalResolver>().Resolve(context.User)
            : null;

    private static async Task HandleAsync(HttpContext context, JobHttpOperation operation, int maxBodyBytes)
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
        if (operationKeys.Count != 1 || string.IsNullOrWhiteSpace(operationKeys[0]))
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        byte[]? bytes = await ReadRequestAsync(context.Request, maxBodyBytes, context.RequestAborted).ConfigureAwait(false);
        if (bytes is null)
        {
            response.StatusCode = StatusCodes.Status413PayloadTooLarge;
            return;
        }

        JobRequestV1 request;
        try
        {
            request = WireJson.Deserialize<JobRequestV1>(bytes);
        }
        catch (JsonException)
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        if (!string.Equals(request.OperationKey, operationKeys[0], StringComparison.Ordinal))
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        if (!string.Equals(principal.TenantId, request.TenantId, StringComparison.Ordinal))
        {
            response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        var job = services.GetRequiredService<JobHttpCatalog>().Find(request.Job);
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
                var retained = await remote.RecoverValidatedReceiptAsync(principal, request, context.RequestAborted).ConfigureAwait(false);
                await RespondAsync(response, operation, request, retained, context.RequestAborted).ConfigureAwait(false);
                return;
            }

            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        if (operation == JobHttpOperation.Status)
        {
            await ReadStatusAsync(context, principal, request).ConfigureAwait(false);
            return;
        }

        var store = services.GetRequiredService<IJobAdmissionStore>();
        var decision = operation == JobHttpOperation.Submit
            ? await store.SubmitAsync(principal, request, context.RequestAborted).ConfigureAwait(false)
            : await store.FindReceiptAsync(principal, request, context.RequestAborted).ConfigureAwait(false);
        await RespondAsync(response, operation, request, decision, context.RequestAborted).ConfigureAwait(false);
    }

    private static async Task ReadStatusAsync(HttpContext context, JobHttpPrincipal principal, JobRequestV1 request)
    {
        var reader = context.RequestServices.GetService<IRemoteJobStatus>();
        var status = reader is null ? null : await reader.FindStatusAsync(new(principal.TenantId, principal.ActorId),
            request, context.RequestAborted).ConfigureAwait(false);
        if (status is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!JobHttpProtocol.Matches(request, status))
        {
            throw new InvalidOperationException("The job store returned status outside the requested admission scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(status), context.RequestAborted)
            .ConfigureAwait(false);
    }

    private static async Task ReadWorkStatusAsync(HttpContext context, JobKeyV1 job, Guid workId)
    {
        if (AuthorizeWorkRead(context, job, workId) is not { } principal)
        {
            return;
        }

        var reader = context.RequestServices.GetRequiredService<IRemoteJobStatusByWorkId>();
        var status = await reader.FindStatusByWorkIdAsync(new(principal.TenantId, principal.ActorId), job, workId, context.RequestAborted)
            .ConfigureAwait(false);
        if (status is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!JobHttpProtocol.Matches(job, workId, status) || status.Receipt.TenantId != principal.TenantId)
        {
            throw new InvalidOperationException("The job store returned status outside the requested admission scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(status), context.RequestAborted)
            .ConfigureAwait(false);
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
        var page = await reader.FindOutcomeHistoryAsync(new(principal.TenantId, principal.ActorId), job, workId, after, limit, context.RequestAborted)
            .ConfigureAwait(false);
        if (page is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!JobHttpProtocol.Matches(job, workId, after, limit, page) || page.Receipt.TenantId != principal.TenantId)
        {
            throw new InvalidOperationException("The job store returned outcomes outside the requested admission scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(page), context.RequestAborted)
            .ConfigureAwait(false);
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
        var page = await reader.FindAttemptHistoryAsync(new(principal.TenantId, principal.ActorId), job, workId, after, limit, context.RequestAborted)
            .ConfigureAwait(false);
        if (page is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!JobHttpProtocol.Matches(job, workId, after, limit, page) || page.Receipt.TenantId != principal.TenantId)
        {
            throw new InvalidOperationException("The job store returned attempt history outside the requested admission scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(page), context.RequestAborted)
            .ConfigureAwait(false);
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
        var page = await reader.FindAttemptHistoryV2Async(new(principal.TenantId, principal.ActorId), job, workId, after, limit, context.RequestAborted)
            .ConfigureAwait(false);
        if (page is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!JobHttpProtocol.Matches(job, workId, after, limit, page) || page.Receipt.TenantId != principal.TenantId)
        {
            throw new InvalidOperationException("The job store returned attempt history outside the requested admission scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(page), context.RequestAborted)
            .ConfigureAwait(false);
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
        response.Headers.CacheControl = "no-store";
        if (ResolvePrincipal(context) is not { } principal)
        {
            response.StatusCode = StatusCodes.Status403Forbidden;
            return null;
        }

        return CanReadRegisteredJob(context, principal, workId == Guid.Empty ? null : job) ? principal : null;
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
            await WriteJsonAsync(response, code, WireJson.Serialize(receipt), cancellationToken).ConfigureAwait(false);
            return;
        }

        if (decision.Receipt is not null)
        {
            throw new InvalidOperationException("A rejected or missing admission cannot return a receipt.");
        }

        if (decision.Disposition == JobHttpAdmissionDisposition.OperationKeyCollision)
        {
            await WriteJsonAsync(response, StatusCodes.Status409Conflict,
                WireJson.Serialize(JobHttpProtocol.OperationKeyCollision(request)), cancellationToken).ConfigureAwait(false);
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
        response.Headers.CacheControl = "no-store";
        await response.Body.WriteAsync(body, cancellationToken).ConfigureAwait(false);
    }

    private static async Task<byte[]?> ReadRequestAsync(HttpRequest request, int maxBytes, CancellationToken cancellationToken)
    {
        if (request.ContentLength > maxBytes)
        {
            return null;
        }

        using var output = new MemoryStream();
        var buffer = ArrayPool<byte>.Shared.Rent(Math.Min(maxBytes, 8192));
        try
        {
            int read;
            while ((read = await request.Body.ReadAsync(buffer.AsMemory(), cancellationToken).ConfigureAwait(false)) > 0)
            {
                if (output.Length + read > maxBytes)
                {
                    return null;
                }

                await output.WriteAsync(buffer.AsMemory(0, read), cancellationToken).ConfigureAwait(false);
            }

            return output.ToArray();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer, clearArray: true);
        }
    }
}
