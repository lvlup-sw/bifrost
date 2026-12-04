using System.Text;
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
    /// <summary>Opts in to the operator command for exact retained and proven effect-free work.</summary>
    public static RouteGroupBuilder MapBifrostEffectFreeReruns(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var group = endpoints.MapGroup(JobHttpProtocol.Prefix).RequireAuthorization();
        if (endpoints.ServiceProvider.GetService<IServiceProviderIsService>()?.IsService(typeof(IRemoteJobEffectFreeRerun)) == true)
        {
            group.MapPost(RerunLineageHttpProtocol.EffectFreeRerunRoute,
                (HttpContext context, string service, string job, long version, Guid workId, Guid decisionId) =>
                    IssueEffectFreeRerunAsync(context, new(service, job, version), workId, decisionId));
        }

        return group;
    }

    private static async Task IssueEffectFreeRerunAsync(HttpContext context, JobKeyV1 job, Guid workId, Guid decisionId)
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

        var bytes = await ReadRequestAsync(context.Request, 8192, context.RequestAborted).ConfigureAwait(false);
        if (bytes is null)
        {
            context.Response.StatusCode = StatusCodes.Status413PayloadTooLarge;
            return;
        }

        var body = ReadRerunRequest(bytes);
        if (decisionId == Guid.Empty || !RerunLineageHttpProtocol.Valid(body))
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var reruns = context.RequestServices.GetRequiredService<IRemoteJobEffectFreeRerun>();
        var result = await reruns.IssueEffectFreeRerunAsync(new(principal.TenantId, principal.ActorId), job, workId, decisionId, body!,
            context.RequestAborted).ConfigureAwait(false);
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

        if (!RerunLineageHttpProtocol.Matches(job, workId, decisionId, body!.ExpectedRevision, result.Receipt))
        {
            throw new InvalidOperationException("The job store returned a rerun receipt outside the requested admission.");
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK,
            JsonSerializer.SerializeToUtf8Bytes(result.Receipt!, RerunLineageJsonContext.Default.JobEffectFreeRerunReceiptV1),
            context.RequestAborted).ConfigureAwait(false);
    }

    private static JobEffectFreeRerunRequestV1? ReadRerunRequest(byte[] bytes)
    {
        try
        {
            using var document = JsonDocument.Parse(bytes, new JsonDocumentOptions { AllowDuplicateProperties = false });
            return document.RootElement.Deserialize(RerunLineageJsonContext.Default.JobEffectFreeRerunRequestV1);
        }
        catch (JsonException)
        {
            return null;
        }
    }
}
