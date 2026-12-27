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
        foreach (var path in new[] { "/runs", "/jobs" })
        {
            group.MapOperatorRoute(path, (Func<HttpContext, Task<IResult>>)(context => ReadAsync(context, async (tenant, actor, token) =>
            {
                var (query, failure) = await ReadBoundedJsonAsync(context, OperationsHttpJson.Default.RunSearchV1, token);
                if (failure is not null) return failure;
                var page = await store.SearchAsync(tenant, actor, query!, token, jobs: path == "/jobs");
                return Results.Json(page, OperationsHttpJson.Default.RunSearchPageV1);
            })));
        }

        group.MapOperatorRoute("/observe", (Func<HttpContext, Task<IResult>>)(context => ReadAsync(context, async (tenant, _, token) =>
        {
            var (query, failure) = await ReadBoundedJsonAsync(context, OperationsHttpJson.Default.OperationsQueryV1, token);
            if (failure is not null) return failure;
            if (query!.View == "Fleet" && context.User.Identity is ClaimsIdentity identity && !identity.HasClaim("bifrost.operations", "fleet"))
            {
                return Results.StatusCode(StatusCodes.Status403Forbidden);
            }

            if (query.View == "FleetTenant" && context.User.Identity is ClaimsIdentity subject && !subject.HasClaim("bifrost.operations", "fleet-tenant"))
            {
                return Results.StatusCode(StatusCodes.Status403Forbidden);
            }

            var result = await store.ObserveAsync(tenant, query, token);
            return Results.Json(result, OperationsHttpJson.Default.OperationsObservationV1);
        })));
        group.MapOperatorRoute("/ready", (Func<HttpContext, Task<IResult>>)(context => ReadAsync(context, async (_, _, token) =>
        {
            var checks = context.RequestServices.GetService<HealthCheckService>();
            if (checks is null) return Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
            var report = await checks.CheckHealthAsync(check => check.Tags.Contains("bifrost.worker"), token);
            return report.Entries.Count > 0 && report.Status == HealthStatus.Healthy
                ? Results.NoContent() : Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
        })));
        group.MapOperatorRoute("/trace", (Func<HttpContext, Task<IResult>>)(context => ReadAsync(context, async (tenant, _, token) =>
        {
            if (context.User.Identity is not ClaimsIdentity identity || !identity.HasClaim("bifrost.operations", "diagnostics"))
                return Results.StatusCode(StatusCodes.Status403Forbidden);
            var (query, failure) = await ReadBoundedJsonAsync(context, OperationsHttpJson.Default.TraceQueryV1, token);
            if (failure is not null) return failure;
            var trace = await store.TraceAsync(tenant, query!, token);
            return trace is null ? Results.NotFound() : Results.Json(trace, OperationsHttpJson.Default.RunTraceV1);
        })));
        group.MapOperatorRoute("/failure", (Func<HttpContext, Task<IResult>>)(context => ReadAsync(context, async (tenant, _, token) =>
        {
            if (context.User.Identity is not ClaimsIdentity identity || !identity.HasClaim("bifrost.operations", "diagnostics"))
                return Results.StatusCode(StatusCodes.Status403Forbidden);
            var (query, failure) = await ReadBoundedJsonAsync(context, OperationsHttpJson.Default.FailureQueryV1, token);
            if (failure is not null) return failure;
            if (!Guid.TryParseExact(query!.LaunchId, "D", out var id)) return Results.BadRequest();
            var detail = await store.ReadFailureAsync(tenant, id, token);
            return detail is null ? Results.NotFound() : Results.Json(detail, OperationsHttpJson.Default.FailureDetailV1);
        })));
        group.MapOperatorRoute("/logs", (Func<HttpContext, Task<IResult>>)(context => ReadAsync(context, async (tenant, actor, token) =>
        {
            if (context.User.Identity is not ClaimsIdentity identity || !identity.HasClaim("bifrost.operations", "diagnostics"))
                return Results.StatusCode(StatusCodes.Status403Forbidden);
            var (query, failure) = await ReadBoundedJsonAsync(context, OperationsHttpJson.Default.TaskLogQueryV1, token);
            if (failure is not null) return failure;
            var page = await store.ReadTaskLogAsync(tenant, actor, query!, token);
            return page is null ? Results.NotFound() : Results.Json(page, OperationsHttpJson.Default.TaskLogPageV1);
        })));
        group.MapOperatorRoute("/queue", (Func<HttpContext, Task<IResult>>)(context => ReadAsync(context, async (tenant, actor, token) =>
        {
            var (query, failure) = await ReadBoundedJsonAsync(context, OperationsHttpJson.Default.QueueCommandV1, token);
            if (failure is not null) return failure;
            if (string.IsNullOrEmpty(query!.Action) || !Guid.TryParseExact(query.Environment, "D", out var environment)) return Results.BadRequest();
            if (context.User.Identity is not ClaimsIdentity identity ||
                !identity.HasClaim("bifrost.environment", environment.ToString("D")) ||
                !identity.HasClaim("bifrost.queue", query.Action) || context.Request.Headers["X-Bifrost-Command"] != "1" ||
                (context.Request.Headers.Origin.Count != 0 && context.Request.Headers.Origin != $"{context.Request.Scheme}://{context.Request.Host}"))
                return Results.StatusCode(StatusCodes.Status403Forbidden);
            var reruns = context.RequestServices.GetService(typeof(Bifrost.Durable.Workflow.DurableWorkReruns)) as Bifrost.Durable.Workflow.DurableWorkReruns;
            var result = await store.QueueAsync(tenant, actor, query, reruns, token);
            return result is null ? Results.NotFound() : Results.Json(result, OperationsHttpJson.Default.QueueResultV1);
        })));
        return group;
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

    private static async Task<IResult> ReadAsync(HttpContext context, Func<string, string, CancellationToken, Task<IResult>> read)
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
            return await read(tenants[0].Value, actor, context.RequestAborted);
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
