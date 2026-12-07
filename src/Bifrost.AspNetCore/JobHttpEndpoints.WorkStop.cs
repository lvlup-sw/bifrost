using System.Text;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Transport;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;

using Strategos.Execution;

namespace Bifrost.AspNetCore;

public static partial class JobHttpEndpoints
{
    /// <summary>Opt in to the exact scoped operator stop route.</summary>
    public static RouteGroupBuilder MapBifrostWorkStop(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var group = endpoints.MapGroup(JobHttpProtocol.Prefix).RequireAuthorization();
        if (endpoints.ServiceProvider.GetService<IServiceProviderIsService>()?.IsService(typeof(IRemoteJobWorkStop)) == true)
        {
            group.MapPost(WorkActionAuditHttpProtocol.StopRoute,
                (HttpContext context, string service, string job, long version, Guid workId, Guid decisionId) =>
                    RequestStopAsync(context, new(service, job, version), workId, decisionId, null));
            group.MapPost(WorkActionAuditHttpProtocol.Route + "/revisions/{expectedRevision:long}/stop",
                (HttpContext context, string service, string job, long version, Guid workId, Guid decisionId, long expectedRevision) =>
                    RequestStopAsync(context, new(service, job, version), workId, decisionId, expectedRevision));
        }

        return group;
    }

    private static async Task RequestStopAsync(HttpContext context, JobKeyV1 job, Guid workId, Guid decisionId, long? expectedRevision)
    {
        if (AuthorizeWorkRead(context, job, workId) is not { } principal)
        {
            return;
        }

        if (principal.ActorId.Contains('\0') || Encoding.UTF8.GetByteCount(principal.ActorId) > 512)
        {
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        if (decisionId == Guid.Empty || expectedRevision is < 0 or >= 9_007_199_254_740_991)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var reason = await ReadStopReasonAsync(context).ConfigureAwait(false);
        if (reason is null) return;

        var stop = context.RequestServices.GetRequiredService<IRemoteJobWorkStop>();
        if (expectedRevision.HasValue && stop is not IRemoteRevisionCheckedJobWorkStop)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        var actor = new RemoteJobPrincipal(principal.TenantId, principal.ActorId);
        var result = expectedRevision is { } revision
            ? await ((IRemoteRevisionCheckedJobWorkStop)stop).RequestStopAsync(actor, job, workId, decisionId, revision, reason!, context.RequestAborted).ConfigureAwait(false)
            : await stop.RequestStopAsync(actor, job, workId, decisionId, reason!, context.RequestAborted).ConfigureAwait(false);
        if (result.Status != RemoteJobWorkStopStatus.Recorded)
        {
            context.Response.StatusCode = result.Status == RemoteJobWorkStopStatus.Conflict
                ? StatusCodes.Status409Conflict : StatusCodes.Status404NotFound;
            return;
        }

        var audit = result.Audit;
        if (audit is null || !WorkActionAuditHttpProtocol.Matches(job, workId, decisionId, audit) ||
            audit.Receipt.TenantId != principal.TenantId || audit.Actor != principal.ActorId || audit.DecisionReason != reason ||
            (expectedRevision.HasValue && expectedRevision != audit.ExpectedRevision) ||
            audit.Outcome is not (OutcomeKindV1.Cancelled or OutcomeKindV1.ReviewRequired))
        {
            throw new InvalidOperationException("The job store returned a stop receipt outside the requested admission scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(audit), context.RequestAborted).ConfigureAwait(false);
    }

    private static async Task<string?> ReadStopReasonAsync(HttpContext context)
    {
        if (!context.Request.HasJsonContentType())
        {
            context.Response.StatusCode = StatusCodes.Status415UnsupportedMediaType;
            return null;
        }

        string? reason;
        var pooledBody = await ReadPooledRequestAsync(context.Request, 8192, context.RequestAborted).ConfigureAwait(false);
        try
        {
            if (pooledBody.IsTooLarge)
            {
                context.Response.StatusCode = StatusCodes.Status413PayloadTooLarge;
                return null;
            }

            try
            {
                using var document = JsonDocument.Parse(pooledBody.Memory);
                reason = document.RootElement.ValueKind == JsonValueKind.String ? document.RootElement.GetString() : null;
            }
            catch (Exception error) when (error is JsonException or InvalidOperationException)
            {
                reason = null;
            }
        }
        finally
        {
            pooledBody.Dispose();
        }

        if (!WorkActionAuditHttpProtocol.IsValidStopReason(reason))
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return null;
        }

        return reason;
    }
}
