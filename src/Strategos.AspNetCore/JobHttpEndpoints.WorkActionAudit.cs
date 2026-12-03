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
    /// <summary>Opt in to the exact operator audit route after registering its authorized reader.</summary>
    public static RouteGroupBuilder MapBifrostWorkActionAudit(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var group = endpoints.MapGroup(JobHttpProtocol.Prefix).RequireAuthorization();
        if (endpoints.ServiceProvider.GetService<IServiceProviderIsService>()?.IsService(typeof(IRemoteJobActionAudit)) == true)
        {
            group.MapGet(WorkActionAuditHttpProtocol.Route,
                (HttpContext context, string service, string job, long version, Guid workId, Guid decisionId) =>
                    ReadActionAuditAsync(context, new(service, job, version), workId, decisionId));
        }

        return group;
    }

    private static async Task ReadActionAuditAsync(HttpContext context, JobKeyV1 job, Guid workId, Guid decisionId)
    {
        if (AuthorizeWorkRead(context, job, workId) is not { } principal)
        {
            return;
        }

        var store = context.RequestServices.GetRequiredService<IRemoteJobActionAudit>();
        var audit = await store.FindActionAuditAsync(new(principal.TenantId, principal.ActorId), job, workId, decisionId, context.RequestAborted)
            .ConfigureAwait(false);
        if (audit is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!WorkActionAuditHttpProtocol.Matches(job, workId, decisionId, audit) || audit.Receipt.TenantId != principal.TenantId)
        {
            throw new InvalidOperationException("The job store returned a decision outside the requested admission scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(audit), context.RequestAborted)
            .ConfigureAwait(false);
    }
}
