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
    /// <summary>Maps the opt-in operator decision and independently granted audit reads for admitted effects.</summary>
    public static RouteGroupBuilder MapBifrostEffectReviews(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var group = endpoints.MapGroup(JobHttpProtocol.Prefix).RequireAuthorization();
        group.MapMethods(JobHttpProtocol.EffectReviewPattern, [HttpMethods.Put, HttpMethods.Get],
            (HttpContext context, string service, string job, long version, Guid workId, Guid caseId, Guid decisionId) =>
                ReviewEffectAsync(context, new() { Job = new(service, job, version), WorkId = workId, CaseId = caseId, DecisionId = decisionId }));
        return group;
    }

    private static async Task ReviewEffectAsync(HttpContext context, EffectReviewTarget target)
    {
        if (AuthorizeWorkRead(context, target.Job, target.WorkId) is not { } principal)
        {
            return;
        }

        var response = context.Response;
        if (!target.IsValid)
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var store = context.RequestServices.GetRequiredService<IRemoteEffectReview>();
        var caller = new RemoteJobPrincipal { TenantId = principal.TenantId, ActorId = principal.ActorId };
        var ct = context.RequestAborted;
        if (HttpMethods.IsGet(context.Request.Method))
        {
            var audit = await store.ReadAuditAsync(caller, target, ct);
            if (audit is null)
            {
                response.StatusCode = StatusCodes.Status404NotFound;
                return;
            }

            if (!JobHttpProtocol.Matches(caller.TenantId, target, audit.Receipt))
            {
                throw new InvalidOperationException("The review journal returned an audit outside the requested work.");
            }

            await WriteJsonAsync(response, StatusCodes.Status200OK, WireJson.Serialize(audit), ct);
            return;
        }

        if (!context.Request.HasJsonContentType())
        {
            response.StatusCode = StatusCodes.Status415UnsupportedMediaType;
            return;
        }

        EffectReviewCommandV1 command;
        var pooledBody = await ReadPooledRequestAsync(context.Request, 1_048_576, ct);
        try
        {
            if (pooledBody.IsTooLarge)
            {
                response.StatusCode = StatusCodes.Status413PayloadTooLarge;
                return;
            }

            try
            {
                command = WireJson.Deserialize<EffectReviewCommandV1>(pooledBody.Memory);
            }
            catch (JsonException)
            {
                response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }
        }
        finally
        {
            pooledBody.Dispose();
        }

        if (!EffectReviewCommand.IsValid(command))
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var decision = await store.DecideAsync(caller, target, command, ct);
        if (decision.Status != EffectReviewStatus.Recorded)
        {
            response.StatusCode = decision.Status == EffectReviewStatus.Conflict ? StatusCodes.Status409Conflict : StatusCodes.Status404NotFound;
            return;
        }

        if (decision.Receipt is not { } receipt || !JobHttpProtocol.Matches(caller.TenantId, target, command, receipt))
        {
            throw new InvalidOperationException("The journal returned a different case, work or decision revision.");
        }

        await WriteJsonAsync(response, StatusCodes.Status200OK, WireJson.Serialize(receipt), ct);
    }
}
