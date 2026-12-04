using System.Text.Json;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;

using Strategos.Durable.Workflow.Recovery;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Durable.Workflow.Supervisor.Runner;

namespace Strategos.WorkerRunner.Hosting;

/// <summary>Maps the private control-plane endpoint contract for the trusted isolated worker runner.</summary>
public static class TrustedWorkerRunnerEndpoints
{
    private const int MaximumBody = 1024 * 1024;

    /// <summary>Maps worker launch, lookup, stop and retirement for an explicitly authorized dispatcher installation.</summary>
    public static RouteGroupBuilder MapStrategosTrustedWorkerRunner(this IEndpointRouteBuilder endpoints, string authorizationPolicy)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        ArgumentException.ThrowIfNullOrWhiteSpace(authorizationPolicy);

        var group = endpoints.MapGroup("launches").RequireAuthorization(authorizationPolicy);
        group.WithMetadata(new RequestSizeLimitAttribute(MaximumBody));
        group.MapGet("/{launchId:guid}", (Guid launchId, TrustedWorkerRunner runner, HttpContext context) =>
            ExecuteAsync(launchId, async (_, ct) =>
            {
                var observed = await runner.LookupAsync(launchId, ct).ConfigureAwait(false);
                return observed.State == IsolatedWorkerState.Missing ? Results.NotFound() : Respond(observed);
            }, context));

        group.MapPut("/{launchId:guid}", (Guid launchId, TrustedWorkerRunner runner, HttpContext context) =>
            ExecuteAsync(launchId, async (http, ct) =>
            {
                if (!http.Request.HasJsonContentType())
                {
                    return Results.StatusCode(StatusCodes.Status415UnsupportedMediaType);
                }

                var command = await http.Request.ReadFromJsonAsync(SupervisorWireContext.Default.WorkerLaunchCommand, ct).ConfigureAwait(false);
                if (command?.Worker is not { } request || command.Authority is null || request.LaunchId != launchId)
                {
                    return Results.BadRequest();
                }

                return Respond(await runner.StartAsync(request, command.Authority, ct).ConfigureAwait(false));
            }, context));

        group.MapPut("/{launchId:guid}/stop", (Guid launchId, TrustedWorkerRunner runner, HttpContext context) =>
            ExecuteAsync(launchId, async (http, ct) =>
            {
                if (!http.Request.HasJsonContentType())
                {
                    return Results.StatusCode(StatusCodes.Status415UnsupportedMediaType);
                }

                using var json = await JsonDocument.ParseAsync(http.Request.Body,
                    new JsonDocumentOptions { AllowDuplicateProperties = false }, ct).ConfigureAwait(false);
                if (json.RootElement.ValueKind == JsonValueKind.Object && json.RootElement.TryGetProperty("authority", out _))
                {
                    var command = json.RootElement.Deserialize(SupervisorWireContext.Default.WorkerStopCommand);
                    return command?.Authority is null || command.RecoveryEpoch is null ? Results.BadRequest()
                        : Respond(await runner.StopAsync(launchId, command.Authority, command.RecoveryEpoch, ct).ConfigureAwait(false));
                }

                var authority = json.RootElement.Deserialize(SupervisorWireContext.Default.SupervisedClaim);
                return authority is null ? Results.BadRequest() : Respond(await runner.StopAsync(launchId, authority, ct).ConfigureAwait(false));
            }, context));

        group.MapPut("/{launchId:guid}/retire", (Guid launchId, TrustedWorkerRunner runner, HttpContext context) =>
            ExecuteAsync(launchId, async (http, ct) =>
            {
                if (http.Features.Get<IHttpRequestBodyDetectionFeature>() is { CanHaveBody: false })
                {
                    return Respond(await runner.StopRetiredAsync(launchId, ct).ConfigureAwait(false));
                }

                if (!http.Request.HasJsonContentType())
                {
                    return Results.StatusCode(StatusCodes.Status415UnsupportedMediaType);
                }

                var command = await http.Request.ReadFromJsonAsync(SupervisorWireContext.Default.WorkerRetireCommand, ct).ConfigureAwait(false);
                return command?.Scope is null || command.RecoveryEpoch is null ? Results.BadRequest()
                    : Respond(await runner.StopRetiredAsync(launchId, command.Scope, command.RecoveryEpoch, ct).ConfigureAwait(false));
            }, context));

        return group;
    }

    private static IResult Respond(IsolatedWorkerObservation observation) =>
        Results.Json(observation, SupervisorWireContext.Default.IsolatedWorkerObservation);

    private static async Task<IResult> ExecuteAsync(Guid id, Func<HttpContext, CancellationToken, Task<IResult>> operation, HttpContext context)
    {
        if (id == Guid.Empty)
        {
            return Results.BadRequest();
        }

        try
        {
            return await operation(context, context.RequestAborted).ConfigureAwait(false);
        }
        catch (JsonException)
        {
            return Results.BadRequest();
        }
        catch (Exception error) when (error is RecoveryGateException or WorkerLaunchUncertainException)
        {
            return Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
        }
    }
}
