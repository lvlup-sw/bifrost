using Bifrost.Contracts;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;

using Strategos.Execution;

namespace Bifrost.AspNetCore;

public static partial class JobHttpEndpoints
{
    /// <summary>Opts in to the historical operator audit URL for recorded stop actions.</summary>
    public static RouteGroupBuilder MapBifrostLegacyWorkStopAudit(this IEndpointRouteBuilder endpoints) =>
        MapBifrostLegacyWorkAudit(endpoints);

    /// <summary>Opts in to the historical audit URL for the registered stop and effect-free replacement readers.</summary>
    public static RouteGroupBuilder MapBifrostLegacyWorkAudit(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var group = endpoints.MapGroup("/pools/{pool}").RequireAuthorization();
        var registrations = endpoints.ServiceProvider.GetService<IServiceProviderIsService>();
        if (registrations?.IsService(typeof(ILegacyWorkStatusAliasResolver)) == true &&
            (registrations.IsService(typeof(IRemoteLegacyWorkStopAudit)) ||
                registrations.IsService(typeof(IRemoteLegacyWorkRerunAudit))))
        {
            group.MapGet("/work/{workId:guid}/actions/{actionId:guid}", ReadLegacyWorkAuditAsync);
        }

        return group;
    }

    private static async Task ReadLegacyWorkAuditAsync(HttpContext context, string pool, Guid workId, Guid actionId)
    {
        if (await ResolveLegacyWorkTargetAsync(context, pool, workId).ConfigureAwait(false) is not { } access)
        {
            return;
        }

        if (actionId == Guid.Empty)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        var (principal, target) = access;
        var remote = new RemoteJobPrincipal(principal.TenantId, principal.ActorId);
        var services = context.RequestServices;
        var stop = services.GetService<IRemoteLegacyWorkStopAudit>();
        if (stop is not null && await stop.FindLegacyWorkStopAuditAsync(remote, target.Job, target.PhysicalPool,
                workId, actionId, context.RequestAborted).ConfigureAwait(false) is { } stopAudit)
        {
            await WriteLegacyWorkAuditAsync(context, stopAudit, stopAudit.Action.ActionId, actionId).ConfigureAwait(false);
            return;
        }

        var rerun = services.GetService<IRemoteLegacyWorkRerunAudit>();
        if (rerun is not null && await rerun.FindLegacyWorkRerunAuditAsync(remote, target.Job, target.PhysicalPool,
                workId, actionId, context.RequestAborted).ConfigureAwait(false) is { } rerunAudit)
        {
            await WriteLegacyWorkAuditAsync(context, rerunAudit, rerunAudit.Action.ActionId, actionId).ConfigureAwait(false);
            return;
        }

        context.Response.StatusCode = StatusCodes.Status404NotFound;
    }

    private static Task WriteLegacyWorkAuditAsync<T>(HttpContext context, T audit, string auditedActionId, Guid requestedActionId)
    {
        if (auditedActionId != requestedActionId.ToString("D"))
        {
            throw new InvalidOperationException("Legacy audit belongs to a different action.");
        }

        return WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(audit), context.RequestAborted);
    }
}
