using System.Buffers;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Transport;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.AspNetCore;

/// <summary>Maps the authorized Bifrost submission and retained receipt routes.</summary>
public static class JobHttpEndpoints
{
    /// <summary>Maps the versioned job protocol beneath a host-selected path prefix.</summary>
    /// <param name="endpoints">The host route builder.</param>
    /// <param name="maxBodyBytes">The maximum UTF-8 body size for a request envelope.</param>
    /// <returns>The route group for host-specific authorization configuration.</returns>
    public static RouteGroupBuilder MapBifrostJobHttp(this IEndpointRouteBuilder endpoints, int maxBodyBytes = 1_048_576)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBodyBytes);
        var group = endpoints.MapGroup(JobHttpProtocol.Prefix).RequireAuthorization();
        group.MapPost(JobHttpProtocol.Jobs, (HttpContext context) =>
            HandleAsync(context, JobHttpOperation.Submit, maxBodyBytes));
        group.MapPost(JobHttpProtocol.ReceiptLookup, (HttpContext context) =>
            HandleAsync(context, JobHttpOperation.Lookup, maxBodyBytes));
        return group;
    }

    private static async Task HandleAsync(HttpContext context, JobHttpOperation operation, int maxBodyBytes)
    {
        var response = context.Response;
        var services = context.RequestServices;
        if (!context.User.Identities.Any(identity => identity.IsAuthenticated)
            || services.GetRequiredService<IJobHttpPrincipalResolver>().Resolve(context.User) is not { } principal)
        {
            response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        if (!context.Request.HasJsonContentType())
        {
            response.StatusCode = StatusCodes.Status415UnsupportedMediaType;
            return;
        }

        var operationKeys = context.Request.Headers[JobHttpProtocol.OperationHeader];
        if (operationKeys.Count != 1 || string.IsNullOrWhiteSpace(operationKeys[0]))
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        byte[]? bytes = await ReadRequestAsync(context.Request, maxBodyBytes, context.RequestAborted).ConfigureAwait(false);
        if (bytes is null)
        {
            response.StatusCode = StatusCodes.Status413PayloadTooLarge;
            return;
        }

        JobRequestV1 request;
        try
        {
            request = WireJson.Deserialize<JobRequestV1>(bytes);
        }
        catch (JsonException)
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        if (!string.Equals(request.OperationKey, operationKeys[0], StringComparison.Ordinal))
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        if (!string.Equals(principal.TenantId, request.TenantId, StringComparison.Ordinal))
        {
            response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        var job = services.GetRequiredService<JobHttpCatalog>().Find(request.Job);
        if (job is null || !job.Authorize(principal, operation))
        {
            response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (!string.Equals(request.InputSchema, job.InputSchema, StringComparison.Ordinal) || !job.Validate(request.Input))
        {
            response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var store = services.GetRequiredService<IJobAdmissionStore>();
        var decision = operation == JobHttpOperation.Submit
            ? await store.SubmitAsync(principal, request, context.RequestAborted).ConfigureAwait(false)
            : await store.FindReceiptAsync(principal, request, context.RequestAborted).ConfigureAwait(false);
        await RespondAsync(response, operation, request, decision, context.RequestAborted).ConfigureAwait(false);
    }

    private static async Task RespondAsync(
        HttpResponse response, JobHttpOperation operation, JobRequestV1 request, JobHttpAdmission decision,
        CancellationToken cancellationToken)
    {
        if (decision.Disposition is JobHttpAdmissionDisposition.Admitted or JobHttpAdmissionDisposition.Existing)
        {
            if ((operation == JobHttpOperation.Lookup && decision.Disposition == JobHttpAdmissionDisposition.Admitted)
                || decision.Receipt is not { } receipt || !JobHttpProtocol.Matches(request, receipt))
            {
                throw new InvalidOperationException("The job store returned a receipt outside the requested admission scope.");
            }

            var body = WireJson.Serialize(receipt);
            response.StatusCode = operation == JobHttpOperation.Submit ? StatusCodes.Status202Accepted : StatusCodes.Status200OK;
            response.ContentType = "application/json";
            response.Headers.CacheControl = "no-store";
            await response.Body.WriteAsync(body, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (decision.Receipt is not null)
        {
            throw new InvalidOperationException("A rejected or missing admission cannot return a receipt.");
        }

        if (decision.Disposition == JobHttpAdmissionDisposition.OperationKeyCollision)
        {
            var body = WireJson.Serialize(JobHttpProtocol.OperationKeyCollision(request));
            response.StatusCode = StatusCodes.Status409Conflict;
            response.ContentType = "application/json";
            response.Headers.CacheControl = "no-store";
            await response.Body.WriteAsync(body, cancellationToken).ConfigureAwait(false);
            return;
        }

        response.StatusCode = decision.Disposition switch
        {
            JobHttpAdmissionDisposition.NotFound => StatusCodes.Status404NotFound,
            JobHttpAdmissionDisposition.Conflict => StatusCodes.Status409Conflict,
            JobHttpAdmissionDisposition.DeadlineElapsed => StatusCodes.Status410Gone,
            JobHttpAdmissionDisposition.Full => StatusCodes.Status429TooManyRequests,
            JobHttpAdmissionDisposition.ReplayWindowTooLong => StatusCodes.Status422UnprocessableEntity,
            JobHttpAdmissionDisposition.InvalidPayload => StatusCodes.Status400BadRequest,
            _ => throw new InvalidOperationException("The job store returned an unknown admission decision."),
        };
    }

    private static async Task<byte[]?> ReadRequestAsync(HttpRequest request, int maxBytes, CancellationToken cancellationToken)
    {
        if (request.ContentLength > maxBytes)
        {
            return null;
        }

        using var output = new MemoryStream();
        var buffer = ArrayPool<byte>.Shared.Rent(Math.Min(maxBytes, 8192));
        try
        {
            int read;
            while ((read = await request.Body.ReadAsync(buffer.AsMemory(), cancellationToken).ConfigureAwait(false)) > 0)
            {
                if (output.Length + read > maxBytes)
                {
                    return null;
                }

                await output.WriteAsync(buffer.AsMemory(0, read), cancellationToken).ConfigureAwait(false);
            }

            return output.ToArray();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer, clearArray: true);
        }
    }
}
