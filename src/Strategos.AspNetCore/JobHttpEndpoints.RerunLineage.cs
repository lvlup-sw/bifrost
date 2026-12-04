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
    /// <summary>Opts in to exact replacement lineage reads after registering the application's reader.</summary>
    public static RouteGroupBuilder MapBifrostWorkRerunLineage(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var group = endpoints.MapGroup(JobHttpProtocol.Prefix).RequireAuthorization();
        if (endpoints.ServiceProvider.GetService<IServiceProviderIsService>()?.IsService(typeof(IRemoteJobRerunLineage)) == true)
        {
            group.MapGet(JobHttpProtocol.WorkRerunLineagePattern,
                (HttpContext context, string service, string job, long version, Guid workId) =>
                    ReadRerunLineageAsync(context, new(service, job, version), workId));
        }

        return group;
    }

    private static async Task ReadRerunLineageAsync(HttpContext context, JobKeyV1 job, Guid workId)
    {
        if (AuthorizeWorkRead(context, job, workId) is not { } principal)
        {
            return;
        }

        var store = context.RequestServices.GetRequiredService<IRemoteJobRerunLineage>();
        var lineage = await store.FindRerunLineageAsync(new(principal.TenantId, principal.ActorId), job, workId, context.RequestAborted)
            .ConfigureAwait(false);
        if (lineage is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!RerunLineageHttpProtocol.Matches(job, workId, lineage))
        {
            throw new InvalidOperationException("The job store returned lineage outside the requested admission.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK,
            JsonSerializer.SerializeToUtf8Bytes(lineage, RerunLineageJsonContext.Default.JobRerunLineageV1), context.RequestAborted)
            .ConfigureAwait(false);
    }
}
