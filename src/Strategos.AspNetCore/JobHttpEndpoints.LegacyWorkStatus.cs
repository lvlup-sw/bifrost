using Bifrost.Contracts;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;

using Strategos.Execution;

namespace Bifrost.AspNetCore;

/// <summary>The exact job and allocation pool represented by an approved historical route alias.</summary>
public sealed record LegacyWorkStatusTarget(JobKeyV1 Job, string PhysicalPool);

/// <summary>Resolves and authorizes a historical pool alias for the authenticated tenant and actor.</summary>
/// <remarks>The host supplies explicit aliases and current grants. The route cannot select another tenant.</remarks>
public interface ILegacyWorkStatusAliasResolver
{
    /// <summary>Returns the exact scoped target or null when the alias is unavailable to this caller.</summary>
    ValueTask<LegacyWorkStatusTarget?> ResolveAsync(JobHttpPrincipal principal, string alias, CancellationToken cancellationToken);
}

public static partial class JobHttpEndpoints
{
    /// <summary>Opts in to the original Bifrost status v2 URL using a host-owned legacy pool mapping.</summary>
    public static RouteGroupBuilder MapBifrostLegacyWorkStatus(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var group = endpoints.MapGroup("/pools/{pool}").RequireAuthorization();
        var registrations = endpoints.ServiceProvider.GetService<IServiceProviderIsService>();
        if (registrations?.IsService(typeof(ILegacyWorkStatusAliasResolver)) == true &&
            registrations.IsService(typeof(IRemoteLegacyWorkStatus)))
        {
            group.MapGet("/work/{workId:guid}/status/v2", ReadLegacyWorkStatusAsync);
        }

        return group;
    }

    private static async Task ReadLegacyWorkStatusAsync(HttpContext context, string pool, Guid workId)
    {
        if (await ResolveLegacyWorkTargetAsync(context, pool, workId).ConfigureAwait(false) is not { } access)
        {
            return;
        }

        var (principal, target) = access;
        var reader = context.RequestServices.GetRequiredService<IRemoteLegacyWorkStatus>();
        var status = await reader.FindLegacyWorkStatusAsync(new(principal.TenantId, principal.ActorId), target.Job, target.PhysicalPool,
            workId, context.RequestAborted).ConfigureAwait(false);
        if (status is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (status.WorkId != workId.ToString("D") || status.JobType != target.Job.Job)
        {
            throw new InvalidOperationException("Legacy status belongs to a different work admission.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(status), context.RequestAborted).ConfigureAwait(false);
    }

    private static async ValueTask<(JobHttpPrincipal Principal, LegacyWorkStatusTarget Target)?> ResolveLegacyWorkTargetAsync(
        HttpContext context, string pool, Guid workId)
    {
        context.Response.Headers.CacheControl = "no-store";
        if (ResolvePrincipal(context) is not { } principal)
        {
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return null;
        }

        if (workId == Guid.Empty || pool.Length is 0 or > 128 || pool is "." or ".." ||
            pool.Any(character => !char.IsAsciiLetterOrDigit(character) && character is not ('-' or '_' or '.' or '~')))
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return null;
        }

        var services = context.RequestServices;
        var resolver = services.GetRequiredService<ILegacyWorkStatusAliasResolver>();
        var target = await resolver.ResolveAsync(principal, pool, context.RequestAborted).ConfigureAwait(false);
        if (target is null || services.GetRequiredService<JobHttpCatalog>().Find(target.Job) is not { } declaration ||
            !declaration.Authorize(principal, JobHttpOperation.Status))
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return null;
        }

        return (principal, target);
    }
}
