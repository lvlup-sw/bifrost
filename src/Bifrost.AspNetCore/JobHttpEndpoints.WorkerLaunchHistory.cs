using Bifrost.Contracts;
using Bifrost.Transport;

using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;

using Strategos.Execution;

namespace Bifrost.AspNetCore;

public static partial class JobHttpEndpoints
{
    private static async Task ReadExternalWaitHistoryAsync(HttpContext context, JobKeyV1 job, Guid workId)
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

        var ct = context.RequestAborted;
        var reader = context.RequestServices.GetRequiredService<IRemoteExternalWaitHistory>();
        var page = await reader.FindWaitHistoryAsync(new(principal.TenantId, principal.ActorId), job, workId, after, limit, ct).ConfigureAwait(false);
        if (page is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!JobHttpProtocol.Matches(principal.TenantId, job, workId, after, limit, page))
        {
            throw new InvalidOperationException("The store returned external waits outside the authorized work receipt.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(page), ct).ConfigureAwait(false);
    }

    private static async Task ReadWorkTimelineAsync(HttpContext context, JobKeyV1 job, Guid workId)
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

        var ct = context.RequestAborted;
        var reader = context.RequestServices.GetRequiredService<IRemoteJobWorkHistory>();
        var page = await reader.FindWorkHistoryAsync(new(principal.TenantId, principal.ActorId), job, workId, after, limit, ct).ConfigureAwait(false);
        if (page is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!JobHttpProtocol.Matches(principal.TenantId, job, workId, after, limit, page))
        {
            throw new InvalidOperationException("The store returned work history outside the authorized work receipt.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(page), ct).ConfigureAwait(false);
    }

    private static async Task ReadDependencyHistoryAsync(HttpContext context, JobKeyV1 job, Guid workId)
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

        var ct = context.RequestAborted;
        var reader = context.RequestServices.GetRequiredService<IRemoteJobDependencyHistory>();
        var page = await reader.FindDependencyHistoryAsync(new(principal.TenantId, principal.ActorId), job, workId, after, limit, ct).ConfigureAwait(false);
        if (page is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!JobHttpProtocol.Matches(principal.TenantId, job, workId, after, limit, page))
        {
            throw new InvalidOperationException("The store returned dependency history outside the authorized work receipt.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(page), ct).ConfigureAwait(false);
    }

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
