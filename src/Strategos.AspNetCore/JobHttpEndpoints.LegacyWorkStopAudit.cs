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
    public static RouteGroupBuilder MapBifrostLegacyWorkStopAudit(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var group = endpoints.MapGroup("/pools/{pool}").RequireAuthorization();
        var registrations = endpoints.ServiceProvider.GetService<IServiceProviderIsService>();
        if (registrations?.IsService(typeof(ILegacyWorkStatusAliasResolver)) == true &&
            registrations.IsService(typeof(IRemoteLegacyWorkStopAudit)))
        {
            group.MapGet("/work/{workId:guid}/actions/{actionId:guid}", ReadLegacyWorkStopAuditAsync);
        }

        return group;
    }

    private static async Task ReadLegacyWorkStopAuditAsync(HttpContext context, string pool, Guid workId, Guid actionId)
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
        var reader = context.RequestServices.GetRequiredService<IRemoteLegacyWorkStopAudit>();
        var audit = await reader.FindLegacyWorkStopAuditAsync(new(principal.TenantId, principal.ActorId), target.Job, target.PhysicalPool,
            workId, actionId, context.RequestAborted).ConfigureAwait(false);
        if (audit is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (audit.Action.ActionId != actionId.ToString("D"))
        {
            throw new InvalidOperationException("Legacy audit belongs to a different action.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(audit), context.RequestAborted).ConfigureAwait(false);
    }
}
