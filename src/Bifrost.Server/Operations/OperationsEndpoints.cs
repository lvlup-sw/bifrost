using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using System.Security.Claims;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;

namespace Bifrost.Server;

/// <summary>Authenticated operations reads scoped to one tenant and named actor.</summary>
public static class OperationsEndpoints
{
    private const long MaxOperationsBodyBytes = 32768;

    /// <summary>Maps the versioned run search endpoint. Requires tenant, subject and bifrost.operations=read claims.</summary>
    public static RouteGroupBuilder MapBifrostOperations(this IEndpointRouteBuilder endpoints, OperationsStore store)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        ArgumentNullException.ThrowIfNull(store);
        var group = endpoints.MapGroup("/bifrost/v1/operations");
        var handlers = new OperationsHandlers(store);
        group.MapOperatorRoute("/runs", handlers.SearchRunsAsync);
        group.MapOperatorRoute("/jobs", handlers.SearchJobsAsync);
        group.MapOperatorRoute("/observe", handlers.ObserveAsync);
        group.MapOperatorRoute("/ready", handlers.ReadyAsync);
        group.MapOperatorRoute("/trace", handlers.TraceAsync);
        group.MapOperatorRoute("/failure", handlers.FailureAsync);
        group.MapOperatorRoute("/logs", handlers.LogsAsync);
        group.MapOperatorRoute("/queue", handlers.QueueAsync);
        return group;
    }

    private sealed class OperationsHandlers(OperationsStore store)
    {
        internal Task<IResult> SearchRunsAsync(HttpContext context) =>
            this.ReadAsync(context, static (source, http, tenant, actor, token) =>
                SearchAsync(source, http, tenant, actor, token, jobs: false));

        internal Task<IResult> SearchJobsAsync(HttpContext context) =>
            this.ReadAsync(context, static (source, http, tenant, actor, token) =>
                SearchAsync(source, http, tenant, actor, token, jobs: true));

        private static async Task<IResult> SearchAsync(
            OperationsStore source, HttpContext context, string tenant, string actor, CancellationToken token, bool jobs)
        {
            var (query, failure) = await ReadBoundedJsonAsync(context, OperationsHttpJson.Default.RunSearchV1, token);
            if (failure is not null) return failure;
            var page = await source.SearchAsync(tenant, actor, query!, token, jobs);
            return Results.Json(page, OperationsHttpJson.Default.RunSearchPageV1);
        }

        internal Task<IResult> ObserveAsync(HttpContext context) =>
            this.ReadAsync(context, static async (source, http, tenant, _, token) =>
            {
                var (query, failure) = await ReadBoundedJsonAsync(http, OperationsHttpJson.Default.OperationsQueryV1, token);
                if (failure is not null) return failure;
                if (query!.View == "Fleet" && http.User.Identity is ClaimsIdentity identity && !identity.HasClaim("bifrost.operations", "fleet"))
                {
                    return Results.StatusCode(StatusCodes.Status403Forbidden);
                }

                if (query.View == "FleetTenant" && http.User.Identity is ClaimsIdentity subject && !subject.HasClaim("bifrost.operations", "fleet-tenant"))
                {
                    return Results.StatusCode(StatusCodes.Status403Forbidden);
                }

                var result = await source.ObserveAsync(tenant, query, token);
                return Results.Json(result, OperationsHttpJson.Default.OperationsObservationV1);
            });

        internal Task<IResult> ReadyAsync(HttpContext context) =>
            this.ReadAsync(context, static async (source, http, _, _, token) =>
            {
                var checks = http.RequestServices.GetService<HealthCheckService>();
                if (checks is null) return Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
                var report = await checks.CheckHealthAsync(static check => check.Tags.Contains("bifrost.worker"), token);
                return report.Entries.Count > 0 && report.Status == HealthStatus.Healthy
                    ? Results.NoContent() : Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
            });

        internal Task<IResult> TraceAsync(HttpContext context) =>
            this.ReadAsync(context, static async (source, http, tenant, _, token) =>
            {
                if (http.User.Identity is not ClaimsIdentity identity || !identity.HasClaim("bifrost.operations", "diagnostics"))
                    return Results.StatusCode(StatusCodes.Status403Forbidden);
                var (query, failure) = await ReadBoundedJsonAsync(http, OperationsHttpJson.Default.TraceQueryV1, token);
                if (failure is not null) return failure;
                var trace = await source.TraceAsync(tenant, query!, token);
                return trace is null ? Results.NotFound() : Results.Json(trace, OperationsHttpJson.Default.RunTraceV1);
            });

        internal Task<IResult> FailureAsync(HttpContext context) =>
            this.ReadAsync(context, static async (source, http, tenant, _, token) =>
            {
                if (http.User.Identity is not ClaimsIdentity identity || !identity.HasClaim("bifrost.operations", "diagnostics"))
                    return Results.StatusCode(StatusCodes.Status403Forbidden);
                var (query, failure) = await ReadBoundedJsonAsync(http, OperationsHttpJson.Default.FailureQueryV1, token);
                if (failure is not null) return failure;
                if (!Guid.TryParseExact(query!.LaunchId, "D", out var id)) return Results.BadRequest();
                var detail = await source.ReadFailureAsync(tenant, id, token);
                return detail is null ? Results.NotFound() : Results.Json(detail, OperationsHttpJson.Default.FailureDetailV1);
            });

        internal Task<IResult> LogsAsync(HttpContext context) =>
            this.ReadAsync(context, static async (source, http, tenant, actor, token) =>
            {
                if (http.User.Identity is not ClaimsIdentity identity || !identity.HasClaim("bifrost.operations", "diagnostics"))
                    return Results.StatusCode(StatusCodes.Status403Forbidden);
                var (query, failure) = await ReadBoundedJsonAsync(http, OperationsHttpJson.Default.TaskLogQueryV1, token);
                if (failure is not null) return failure;
                var page = await source.ReadTaskLogAsync(tenant, actor, query!, token);
                return page is null ? Results.NotFound() : Results.Json(page, OperationsHttpJson.Default.TaskLogPageV1);
            });

        internal Task<IResult> QueueAsync(HttpContext context) =>
            this.ReadAsync(context, static async (source, http, tenant, actor, token) =>
            {
                var (query, failure) = await ReadBoundedJsonAsync(http, OperationsHttpJson.Default.QueueCommandV1, token);
                if (failure is not null) return failure;
                if (string.IsNullOrEmpty(query!.Action) || !Guid.TryParseExact(query.Environment, "D", out var environment)) return Results.BadRequest();
                if (http.User.Identity is not ClaimsIdentity identity ||
                    !identity.HasClaim("bifrost.environment", environment.ToString("D")) ||
                    !identity.HasClaim("bifrost.queue", query.Action) || http.Request.Headers["X-Bifrost-Command"] != "1" ||
                    (http.Request.Headers.Origin.Count != 0 && http.Request.Headers.Origin != $"{http.Request.Scheme}://{http.Request.Host}"))
                    return Results.StatusCode(StatusCodes.Status403Forbidden);
                var reruns = http.RequestServices.GetService(typeof(Bifrost.Durable.Workflow.DurableWorkReruns)) as Bifrost.Durable.Workflow.DurableWorkReruns;
                var result = await source.QueueAsync(tenant, actor, query, reruns, token);
                return result is null ? Results.NotFound() : Results.Json(result, OperationsHttpJson.Default.QueueResultV1);
            });

        private async Task<IResult> ReadAsync(
            HttpContext context,
            Func<OperationsStore, HttpContext, string, string, CancellationToken, Task<IResult>> read)
        {
            context.Response.Headers.CacheControl = "no-store";
            if (context.User.Identity is not ClaimsIdentity { IsAuthenticated: true } identity) return Results.Unauthorized();
            var tenants = identity.FindAll("tenant").ToArray();
            var actor = identity.FindFirst("sub")?.Value ?? identity.FindFirst(ClaimTypes.NameIdentifier)?.Value;
            if (tenants.Length != 1 || string.IsNullOrWhiteSpace(tenants[0].Value) || string.IsNullOrWhiteSpace(actor) ||
                !identity.HasClaim("bifrost.operations", "read")) return Results.StatusCode(StatusCodes.Status403Forbidden);
            if (!context.Request.HasJsonContentType()) return Results.StatusCode(StatusCodes.Status415UnsupportedMediaType);
            if (context.Request.ContentLength > MaxOperationsBodyBytes) return Results.StatusCode(StatusCodes.Status413PayloadTooLarge);
            var size = context.Features.Get<Microsoft.AspNetCore.Http.Features.IHttpMaxRequestBodySizeFeature>();
            if (size is { IsReadOnly: false }) size.MaxRequestBodySize = Math.Min(size.MaxRequestBodySize ?? MaxOperationsBodyBytes, MaxOperationsBodyBytes);
            try
            {
                return await read(store, context, tenants[0].Value, actor, context.RequestAborted);
            }
            catch (OperationsStore.SampleLimitException)
            {
                return Results.StatusCode(StatusCodes.Status429TooManyRequests);
            }
            catch (Exception error) when (error is ArgumentException or JsonException)
            {
                return Results.BadRequest();
            }
        }
    }

    private static async ValueTask<(T? Body, IResult? Failure)> ReadBoundedJsonAsync<T>(
        HttpContext context,
        JsonTypeInfo<T> typeInfo,
        CancellationToken token)
        where T : class
    {
        var read = await BoundedIngress.ReadAsync(context, typeInfo, MaxOperationsBodyBytes, token);
        return read.Match<(T?, IResult?)>(
            accepted => (accepted.Value, null),
            _ => (null, Results.BadRequest()),
            _ => (null, Results.StatusCode(StatusCodes.Status413PayloadTooLarge)));
    }
}
