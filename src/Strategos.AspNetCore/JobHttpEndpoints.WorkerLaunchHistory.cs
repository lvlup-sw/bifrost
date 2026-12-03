using Bifrost.Contracts;
using Bifrost.Transport;

using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;

using Strategos.Execution;

namespace Bifrost.AspNetCore;

public static partial class JobHttpEndpoints
{
    private static async Task ReadWorkerLaunchHistoryAsync(HttpContext context, JobKeyV1 job, Guid workId)
    {
        var principal = AuthorizeWorkRead(context, job, workId);
        if (principal is null)
        {
            return;
        }

        if (!TryReadHistoryPage(context.Request, out long after, out int limit))
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var reader = context.RequestServices.GetRequiredService<IRemoteJobWorkerLaunchHistory>();
        var page = await reader.FindWorkerLaunchHistoryAsync(new(principal.TenantId, principal.ActorId), job, workId, after, limit,
            context.RequestAborted).ConfigureAwait(false);
        if (page is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!JobHttpProtocol.Matches(job, workId, after, limit, page) || page.Receipt.TenantId != principal.TenantId)
        {
            throw new InvalidOperationException("The job store returned launch history outside the requested admission scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(page), context.RequestAborted)
            .ConfigureAwait(false);
    }
}
