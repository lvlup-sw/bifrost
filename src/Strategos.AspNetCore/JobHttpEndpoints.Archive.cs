using Bifrost.Contracts;
using Bifrost.Transport;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Strategos.Durable.Workflow;

namespace Bifrost.AspNetCore;

public static partial class JobHttpEndpoints
{
    /// <summary>Opts in to authenticated, read-only access to the registered original journal.</summary>
    public static RouteGroupBuilder MapBifrostArchivedWork(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var group = endpoints.MapGroup(JobHttpProtocol.Prefix).RequireAuthorization();
        group.MapPost("/archive/search", (HttpContext context) => SearchArchiveAsync(context));
        group.MapGet(JobHttpProtocol.ArchiveWork + "/history", (HttpContext context, string sourceSchema, Guid workId) =>
            ReadArchiveAsync(context, sourceSchema, workId, null));
        group.MapGet(JobHttpProtocol.ArchiveWork + "/actions/{actionId:guid}", (HttpContext context, string sourceSchema, Guid workId, Guid actionId) =>
            ReadArchiveAsync(context, sourceSchema, workId, actionId));
        return group;
    }

    private static async Task ReadArchiveAsync(HttpContext context, string sourceSchema, Guid workId, Guid? actionId)
    {
        var response = context.Response;
        response.Headers.CacheControl = "no-store";
        if (ResolvePrincipal(context) is not { } principal)
        {
            response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        var pool = context.Request.Query["pool"];
        if (pool.Count != 1 || string.IsNullOrWhiteSpace(pool[0]) || workId == Guid.Empty || actionId == Guid.Empty ||
            !TryReadHistoryPage(context.Request, out long after, out int limit))
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var reader = context.RequestServices.GetRequiredService<IRetainedBifrostJournal>();
        var work = new RetainedBifrostWork(sourceSchema, pool[0]!, workId);
        var caller = new Strategos.Execution.RemoteJobPrincipal(principal.TenantId, principal.ActorId);
        var ct = context.RequestAborted;
        byte[]? bytes = null;
        if (actionId is { } decision)
        {
            var audit = await reader.ReadActionAsync(caller, work, decision, ct).ConfigureAwait(false);
            if (audit is not null)
            {
                bytes = JobHttpProtocol.Matches(work, caller.TenantId, decision, audit) ? WireJson.Serialize(audit)
                    : throw new InvalidOperationException("The archive returned an action outside the authorized scope.");
            }
        }
        else
        {
            var page = await reader.ReadHistoryAsync(caller, work, after, limit, ct).ConfigureAwait(false);
            if (page is not null)
            {
                bytes = JobHttpProtocol.Matches(work, caller.TenantId, after, limit, page) ? WireJson.Serialize(page)
                    : throw new InvalidOperationException("The archive returned a different scope or invalid event sequence.");
            }
        }

        if (bytes is null)
        {
            response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        await WriteJsonAsync(response, StatusCodes.Status200OK, bytes, ct).ConfigureAwait(false);
    }
}
