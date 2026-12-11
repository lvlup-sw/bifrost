using System.Text;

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
    /// <summary>Opt in to the exact scoped operator routes that fail or cancel reviewed work with no effect case.</summary>
    public static RouteGroupBuilder MapBifrostWorkReviewResolution(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var group = endpoints.MapGroup(JobHttpProtocol.Prefix).RequireAuthorization();
        if (endpoints.ServiceProvider.GetService<IServiceProviderIsService>()?.IsService(typeof(IRemoteJobWorkReviewResolution)) == true)
        {
            group.MapPost(WorkActionAuditHttpProtocol.FailReviewRoute,
                (HttpContext context, string service, string job, long version, Guid workId, Guid decisionId, long expectedRevision) =>
                    ResolveReviewAsync(context, new(service, job, version), workId, decisionId, expectedRevision, RemoteJobReviewOutcome.Failed));
            group.MapPost(WorkActionAuditHttpProtocol.CancelReviewRoute,
                (HttpContext context, string service, string job, long version, Guid workId, Guid decisionId, long expectedRevision) =>
                    ResolveReviewAsync(context, new(service, job, version), workId, decisionId, expectedRevision, RemoteJobReviewOutcome.Cancelled));
        }

        return group;
    }

    private static async Task ResolveReviewAsync(HttpContext context, JobKeyV1 job, Guid workId, Guid decisionId, long expectedRevision,
        RemoteJobReviewOutcome outcome)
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

        if (decisionId == Guid.Empty || expectedRevision is < 1 or >= 9_007_199_254_740_991)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var reason = await ReadStopReasonAsync(context);
        if (reason is null) return;

        var actor = new RemoteJobPrincipal { TenantId = principal.TenantId, ActorId = principal.ActorId };
        var result = await context.RequestServices.GetRequiredService<IRemoteJobWorkReviewResolution>()
            .ResolveReviewAsync(actor, job, workId, decisionId, expectedRevision, outcome, reason, context.RequestAborted);
        if (result.Status != RemoteJobWorkReviewResolutionStatus.Recorded)
        {
            context.Response.StatusCode = result.Status switch
            {
                RemoteJobWorkReviewResolutionStatus.NotFound => StatusCodes.Status404NotFound,
                RemoteJobWorkReviewResolutionStatus.Conflict => StatusCodes.Status409Conflict,
                RemoteJobWorkReviewResolutionStatus.Ineligible => StatusCodes.Status422UnprocessableEntity,
                _ => throw new InvalidOperationException("The job store returned an unknown review resolution disposition."),
            };
            return;
        }

        var audit = result.Audit;
        var expected = outcome == RemoteJobReviewOutcome.Failed ? OutcomeKindV1.Failed : OutcomeKindV1.Cancelled;
        if (audit is null || !WorkActionAuditHttpProtocol.Matches(job, workId, decisionId, audit) ||
            audit.Receipt.TenantId != principal.TenantId || audit.Actor != principal.ActorId || audit.DecisionReason != reason ||
            audit.ExpectedRevision != expectedRevision || audit.Outcome != expected)
        {
            throw new InvalidOperationException("The job store returned a review resolution receipt outside the requested admission scope.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(audit), context.RequestAborted);
    }
}
