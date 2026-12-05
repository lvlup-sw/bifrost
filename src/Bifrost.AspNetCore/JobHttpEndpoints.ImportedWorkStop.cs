using System.Text;
using Bifrost.Contracts;
using Bifrost.Transport;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Strategos.Durable.Workflow;
using Strategos.Execution;

namespace Bifrost.AspNetCore;

public static partial class JobHttpEndpoints
{
    /// <summary>Enables source-addressed operator stops only for hosts with an approved native handoff port.</summary>
    public static RouteGroupBuilder MapBifrostImportedWorkStop(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var group = endpoints.MapGroup(JobHttpProtocol.Prefix).RequireAuthorization();
        if (endpoints.ServiceProvider.GetService<IServiceProviderIsService>()?.IsService(typeof(IImportedWorkStop)) == true)
        {
            group.MapPost(JobHttpProtocol.ArchiveWork + "/actions/{decision:guid}/stop/{sourceRevision:long}/{nativeRevision:long}",
                (HttpContext context, string sourceSchema, Guid workId, Guid decision, long sourceRevision, long nativeRevision) =>
                    StopImportedAsync(context, sourceSchema, workId, decision, sourceRevision, nativeRevision));
        }

        return group;
    }

    private static async Task StopImportedAsync(HttpContext context, string sourceSchema, Guid workId, Guid decision, long sourceRevision, long nativeRevision)
    {
        context.Response.Headers.CacheControl = "no-store";
        if (ResolvePrincipal(context) is not { } principal || principal.ActorId.Contains('\0') || Encoding.UTF8.GetByteCount(principal.ActorId) > 512)
        {
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        var tenant = context.Request.Query["tenant"];
        var pool = context.Request.Query["pool"];
        if (tenant.Count != 1 || pool.Count != 1 || string.IsNullOrWhiteSpace(pool[0]) || workId == Guid.Empty || decision == Guid.Empty ||
            sourceRevision is < 1 or > 9_007_199_254_740_991 || nativeRevision is < 0 or >= 9_007_199_254_740_991)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        if (tenant[0] != principal.TenantId)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        var reason = await ReadStopReasonAsync(context).ConfigureAwait(false);
        if (reason is null) return;
        var port = context.RequestServices.GetRequiredService<IImportedWorkStop>();
        var result = await port.RequestStopAsync(new(principal.TenantId, principal.ActorId), new(sourceSchema, pool[0]!, workId),
            sourceRevision, nativeRevision, decision, reason, context.RequestAborted).ConfigureAwait(false);
        if (result.Status != RemoteJobWorkStopStatus.Recorded)
        {
            context.Response.StatusCode = result.Status == RemoteJobWorkStopStatus.Conflict ? StatusCodes.Status409Conflict : StatusCodes.Status404NotFound;
            return;
        }

        var bound = new ImportedWorkStopReceiptV1(1, sourceSchema, principal.TenantId, pool[0]!, workId.ToString("D"), sourceRevision,
            result.Audit ?? throw new InvalidOperationException("The imported stop returned no native audit."));
        if (bound.Audit.Actor != principal.ActorId ||
            !WorkActionAuditHttpProtocol.MatchesImported(sourceSchema, principal.TenantId, pool[0]!, workId, sourceRevision, nativeRevision, decision, reason, bound))
            throw new InvalidOperationException("The imported stop returned an inconsistent native audit.");
        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(bound), context.RequestAborted).ConfigureAwait(false);
    }
}
