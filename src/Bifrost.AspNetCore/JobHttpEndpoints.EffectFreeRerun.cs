using System.Text;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Transport;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;

using Bifrost.Execution;

namespace Bifrost.AspNetCore;

public static partial class JobHttpEndpoints
{
    /// <summary>Opts in to the operator command for exact retained and proven effect-free work.</summary>
    public static RouteGroupBuilder MapBifrostEffectFreeReruns(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var group = endpoints.MapGroup(JobHttpProtocol.Prefix).RequireAuthorization();
        if (endpoints.ServiceProvider.GetService<IServiceProviderIsService>()?.IsService(typeof(IRemoteJobEffectFreeRerun)) == true)
        {
            group.MapPost(RerunLineageHttpProtocol.EffectFreeRerunRoute,
                (HttpContext context, string service, string job, long version, Guid workId, Guid decisionId) =>
                    IssueRerunAsync(context, new(service, job, version), workId, decisionId, null, 0));
        }

        return group;
    }

    /// <summary>Maps separately authorized replacements for work with an authoritative external exclusion.</summary>
    public static RouteGroupBuilder MapBifrostExternalReruns(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var group = endpoints.MapGroup(JobHttpProtocol.Prefix).RequireAuthorization();
        if (endpoints.ServiceProvider.GetService<IServiceProviderIsService>()?.IsService(typeof(IRemoteJobExternalRerun)) == true)
        {
            group.MapPost(JobHttpProtocol.WorkPattern + "/effects/{caseId:guid}/revisions/{caseRevision:long}/reruns/{decisionId:guid}",
                (HttpContext context, string service, string job, long version, Guid workId, Guid decisionId, Guid caseId, long caseRevision) =>
                    IssueRerunAsync(context, new(service, job, version), workId, decisionId, caseId, caseRevision));
        }

        return group;
    }

    private static async Task IssueRerunAsync(HttpContext context, JobKeyV1 job, Guid workId, Guid decisionId, Guid? caseId, long caseRevision)
    {
        if (AuthorizeWorkRead(context, job, workId) is not { } principal)
        {
            return;
        }

        if (principal.ActorId.Contains('\0') || Encoding.UTF8.GetByteCount(principal.ActorId) > 512)
        {
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        if (!context.Request.HasJsonContentType())
        {
            context.Response.StatusCode = StatusCodes.Status415UnsupportedMediaType;
            return;
        }

        JobEffectFreeRerunRequestV1? body;
        var pooledBody = await ReadPooledRequestAsync(context.Request, 8192, context.RequestAborted);
        try
        {
            if (pooledBody.IsTooLarge)
            {
                context.Response.StatusCode = StatusCodes.Status413PayloadTooLarge;
                return;
            }

            body = ReadRerunRequest(pooledBody.Memory);
        }
        finally
        {
            pooledBody.Dispose();
        }

        if (decisionId == Guid.Empty || (caseId.HasValue && (caseId == Guid.Empty || caseRevision < 1)) || !RerunLineageHttpProtocol.Valid(body))
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var actor = new RemoteJobPrincipal { TenantId = principal.TenantId, ActorId = principal.ActorId };
        var result = caseId is { } effect
            ? await context.RequestServices.GetRequiredService<IRemoteJobExternalRerun>()
                .IssueExternalRerunAsync(actor, new EffectReviewTarget { Job = job, WorkId = workId, CaseId = effect, DecisionId = decisionId },
                    caseRevision, body!, context.RequestAborted)
            : await context.RequestServices.GetRequiredService<IRemoteJobEffectFreeRerun>()
                .IssueEffectFreeRerunAsync(actor, new EffectFreeRerunTarget { Job = job, WorkId = workId, DecisionId = decisionId }, body!, context.RequestAborted);
        if (result.Status != RemoteJobEffectFreeRerunStatus.Recorded)
        {
            context.Response.StatusCode = result.Status switch
            {
                RemoteJobEffectFreeRerunStatus.NotFound => StatusCodes.Status404NotFound,
                RemoteJobEffectFreeRerunStatus.Conflict => StatusCodes.Status409Conflict,
                RemoteJobEffectFreeRerunStatus.Ineligible => StatusCodes.Status422UnprocessableEntity,
                RemoteJobEffectFreeRerunStatus.DeadlineElapsed => StatusCodes.Status410Gone,
                RemoteJobEffectFreeRerunStatus.Full => StatusCodes.Status429TooManyRequests,
                _ => throw new InvalidOperationException("The job store returned an unknown rerun disposition."),
            };
            return;
        }

        if (result.Receipt is not { } receipt || !RerunLineageHttpProtocol.Matches(job, workId, decisionId, body!.ExpectedRevision, receipt))
        {
            throw new InvalidOperationException("The job store returned a rerun receipt outside the requested admission.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK,
            RerunLineageHttpProtocol.Write(receipt),
            context.RequestAborted);
    }

    private static JobEffectFreeRerunRequestV1? ReadRerunRequest(ReadOnlyMemory<byte> bytes)
    {
        try
        {
            return RerunLineageHttpProtocol.ReadRequest(bytes);
        }
        catch (JsonException)
        {
            return null;
        }
    }
}
