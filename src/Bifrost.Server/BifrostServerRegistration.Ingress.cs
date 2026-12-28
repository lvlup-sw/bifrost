// =============================================================================
// <copyright file="BifrostServerRegistration.Ingress.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;
using Bifrost.Concurrency;
using Bifrost.Durable.Hosting;
using Microsoft.AspNetCore.Http;

namespace Bifrost.Server;

public static partial class BifrostServerRegistration
{
    private sealed class IngressReadiness(DeferredPoolStartup? startup, DurableWorkerDrain? drain)
    {
        private bool Ready => startup is not { Ready: false } && drain is not { IsAccepting: false };

        public IResult Check() => this.Ready ? Results.Ok() : Results.StatusCode(StatusCodes.Status503ServiceUnavailable);

        public async ValueTask<object?> FilterAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
        {
            bool settles = drain is not null && context.HttpContext.GetEndpoint()?.Metadata.GetMetadata<SettlesOpenAttempt>() is not null;
            using var activity = settles ? drain?.TryBeginSettlement() : drain?.TryBeginActivity();
            if ((drain is not null && activity is null) || (settles ? startup is { Ready: false } : !this.Ready))
            {
                return Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
            }

            return await next(context);
        }
    }

    [Bifrost.Conventions.ResourcePrimitive]
    private readonly struct DeferredJobDispatch(Action? postDispatch) : IDisposable
    {
        public void Dispose() => postDispatch?.Invoke();
    }

    private sealed class IngressRoutes(BifrostServerOptions options)
    {
        public async Task<IResult> StartJobAsync(
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken)
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.job_start");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants, options);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var request = await ReadSpanOrStreamJsonBodyAsync(http, ServerWireJson.ServerJobStartRequest, cancellationToken);
            if (request is null || string.IsNullOrWhiteSpace(request.JobName) || string.IsNullOrWhiteSpace(request.OperationKey))
            {
                return Results.BadRequest();
            }

            try
            {
                var (receipt, postDispatch) = await runtime.StartJobDeferredDispatchAsync(tenant, request, cancellationToken);
                using var dispatch = new DeferredJobDispatch(postDispatch);
                http.Response.StatusCode = StatusCodes.Status202Accepted;
                http.Response.ContentType = "application/json; charset=utf-8";
                HttpStepExecutor.SerializeToBuffer(http.Response.BodyWriter, receipt, ServerWireJson.ServerJobStatusReceipt);
                _ = await http.Response.BodyWriter.FlushAsync(cancellationToken);

                return Results.Empty;
            }
            catch (DeploymentConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
            catch (JobAdmissionConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
            catch (JobAdmissionOverloadedException overloaded)
            {
                return Results.Json(new { error = overloaded.Message }, WireOptions, statusCode: StatusCodes.Status429TooManyRequests);
            }
        }

        public async Task<IResult> StartJobBatchAsync(
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken)
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.job_start_batch");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants, options);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var requests = await ReadSpanOrStreamJsonBodyAsync(http, ServerWireJson.ServerJobStartRequestArray, cancellationToken);
            if (requests is null ||
                Array.Exists(requests, static request =>
                    request is null ||
                    string.IsNullOrWhiteSpace(request.JobName) ||
                    string.IsNullOrWhiteSpace(request.OperationKey)))
            {
                return Results.BadRequest();
            }

            try
            {
                var ids = await runtime.StartJobBatchAsync(tenant, requests, cancellationToken);
                return Results.Json(new { workIds = ids }, WireOptions, statusCode: StatusCodes.Status202Accepted);
            }
            catch (DeploymentConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
            catch (JobAdmissionConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
            catch (JobAdmissionOverloadedException overloaded)
            {
                return Results.Json(new { error = overloaded.Message }, WireOptions, statusCode: StatusCodes.Status429TooManyRequests);
            }
        }

        public async Task<IResult> GetJobStatusAsync(
            Guid id,
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken)
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.job_status");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants, options);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var status = await runtime.GetJobStatusAsync(tenant, id, cancellationToken);
            return status is null
                ? Results.NotFound()
                : Results.Json(status, WireOptions);
        }

        public async Task<IResult> StartWorkflowWithDeadlineAsync(
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken)
        {
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants, options);
            if (authFailure is not null)
            {
                return authFailure;
            }

            if (!DateTimeOffset.TryParseExact(http.Request.Headers["Bifrost-Call-Deadline"].ToString(), "O",
                CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var deadline))
            {
                return Results.BadRequest();
            }

            ServerWorkflowStartRequest? request;
            try
            {
                request = await ReadWorkflowStartRequestAsync(http, cancellationToken);
            }
            catch (JsonException)
            {
                return Results.BadRequest();
            }

            if (request is null)
            {
                return Results.BadRequest();
            }

            var remaining = deadline - DateTimeOffset.UtcNow;
            if (remaining <= TimeSpan.Zero)
            {
                return Results.StatusCode(StatusCodes.Status408RequestTimeout);
            }

            if (remaining.TotalMilliseconds > uint.MaxValue - 1d)
            {
                return Results.BadRequest();
            }

            using var timeout = DeadlineScope.Start(cancellationToken, remaining);
            try
            {
                var snapshot = await runtime.StartWithDeadlineAsync(tenant, request, deadline, timeout.Token);
                http.Response.StatusCode = StatusCodes.Status201Created;
                http.Response.ContentType = "application/json; charset=utf-8";
                HttpStepExecutor.WriteWorkflowSnapshotToBuffer(http.Response.BodyWriter, snapshot);
                _ = await http.Response.BodyWriter.FlushAsync(http.RequestAborted);
                return Results.Empty;
            }
            catch (ArgumentException invalid)
            {
                return Results.BadRequest(new { error = invalid.Message });
            }
            catch (DeploymentConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
            catch (OperationCanceledException error) when (timeout.Translate(error) is TimeoutException)
            {
                return Results.StatusCode(StatusCodes.Status408RequestTimeout);
            }
            catch (TimeoutException)
            {
                return Results.StatusCode(StatusCodes.Status408RequestTimeout);
            }
        }

        public async Task<IResult> StartWorkflowAsync(
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken)
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.workflow_start");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants, options);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var request = await ReadWorkflowStartRequestAsync(http, cancellationToken);
            if (request is null)
            {
                return Results.BadRequest();
            }

            try
            {
                var snapshot = await runtime.StartWorkflowAsync(tenant, request, cancellationToken);
                http.Response.StatusCode = StatusCodes.Status201Created;
                http.Response.ContentType = "application/json; charset=utf-8";
                HttpStepExecutor.WriteWorkflowSnapshotToBuffer(http.Response.BodyWriter, snapshot);
                _ = await http.Response.BodyWriter.FlushAsync(http.RequestAborted);
                return Results.Empty;
            }
            catch (ArgumentException invalid)
            {
                return Results.BadRequest(new { error = invalid.Message });
            }
            catch (DeploymentConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
        }

        public async Task<IResult> StartWorkflowBatchAsync(
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken)
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.workflow_start_batch");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants, options);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var requests = await ReadSpanOrStreamJsonBodyAsync(http, ServerWireJson.ServerWorkflowStartRequestArray, cancellationToken);
            if (requests is null ||
                Array.Exists(requests, request =>
                    request is null ||
                    string.IsNullOrWhiteSpace(request.WorkflowName) ||
                    request.WorkflowVersion < 1 ||
                    string.IsNullOrWhiteSpace(request.Scope) ||
                    request.InitialState is null))
            {
                return Results.BadRequest();
            }

            try
            {
                var snapshots = await runtime.StartWorkflowBatchAsync(tenant, requests, cancellationToken);
                http.Response.StatusCode = StatusCodes.Status201Created;
                http.Response.ContentType = "application/json; charset=utf-8";
                WriteWorkflowSnapshotBatchToBuffer(http.Response.BodyWriter, snapshots);
                _ = await http.Response.BodyWriter.FlushAsync(http.RequestAborted);
                return Results.Empty;
            }
            catch (ArgumentException invalid)
            {
                return Results.BadRequest(new { error = invalid.Message });
            }
            catch (DeploymentConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
        }
    }
}
