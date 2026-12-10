using Bifrost.Contracts;

using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;

using Bifrost.Execution;
using Bifrost.Services;

namespace Bifrost.AspNetCore;

public static partial class JobHttpEndpoints
{
    private static async Task ReadTenantCountsAsync(HttpContext context, JobKeyV1 job, string physicalPool)
    {
        context.Response.Headers.CacheControl = "no-store";
        var services = context.RequestServices;
        var principal = ResolvePrincipal(context);
        if (principal is null || services.GetRequiredService<JobHttpCatalog>().Find(job) is not { } declaration ||
            !declaration.Authorize(principal, JobHttpOperation.Status))
        {
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        try
        {
            _ = new OperationKey(physicalPool);
        }
        catch (ArgumentException)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var counts = await services.GetRequiredService<IRemoteTenantCounts>()
            .ReadAsync(new() { TenantId = principal.TenantId, ActorId = principal.ActorId }, job, physicalPool, context.RequestAborted);
        if (counts is null)
        {
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        if (counts.TenantId != principal.TenantId || counts.Job != job || counts.PhysicalPool != physicalPool)
        {
            throw new InvalidOperationException("The admission census belongs to a different scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(counts), context.RequestAborted);
    }

    private static async Task ReadPoolTenantCountsAsync(HttpContext context, string service, string physicalPool)
    {
        context.Response.Headers.CacheControl = "no-store";
        if (ResolvePrincipal(context) is not { } principal)
        {
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        try
        {
            _ = new OperationKey(service);
            _ = new OperationKey(physicalPool);
        }
        catch (ArgumentException)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var counts = await context.RequestServices.GetRequiredService<IRemotePoolTenantCounts>()
            .ReadAsync(new() { TenantId = principal.TenantId, ActorId = principal.ActorId }, service, physicalPool, context.RequestAborted);
        if (counts is null)
        {
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        if (counts.TenantId != principal.TenantId || counts.Service != service || counts.PhysicalPool != physicalPool)
        {
            throw new InvalidOperationException("The pool census belongs to a different scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(counts), context.RequestAborted);
    }
}
