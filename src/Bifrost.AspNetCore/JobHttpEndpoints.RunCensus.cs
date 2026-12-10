using Bifrost.Contracts;

using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;

using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Transport;

namespace Bifrost.AspNetCore;

public static partial class JobHttpEndpoints
{
    private static async Task ReadRunCensusAsync(HttpContext context, string service)
    {
        context.Response.Headers.CacheControl = "no-store";
        if (ResolvePrincipal(context) is not { } principal)
        {
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        string? tenant = context.Request.Query["tenant"].Count == 1 ? context.Request.Query["tenant"][0] : null;
        string? activation = context.Request.Query["activation"].Count == 1 ? context.Request.Query["activation"][0] : null;
        if (context.Request.Query["tenant"].Count > 1 || context.Request.Query["activation"].Count > 1 ||
            !JobHttpProtocol.IsValidRunCensusQuery(service, tenant, activation))
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var census = await context.RequestServices.GetRequiredService<IWorkflowRunCensus>()
            .ReadAsync(new() { TenantId = principal.TenantId, ActorId = principal.ActorId }, service, tenant, activation, context.RequestAborted);
        if (census is null)
        {
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        if (!JobHttpProtocol.Matches(service, tenant, activation, census))
        {
            throw new InvalidOperationException("The run census belongs to a different scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(census), context.RequestAborted);
    }
}
