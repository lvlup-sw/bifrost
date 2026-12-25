// =============================================================================
// <copyright file="BifrostServerRegistration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Data.Common;
using System.Globalization;
using System.IO.Pipelines;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Server.Sdk;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Bifrost.Server;

/// <summary>
/// Dependency-injection and ASP.NET Core endpoint registration extensions for <c>LevelUp.Bifrost.Server</c>.
/// </summary>
public static class BifrostServerRegistration
{
    private static JsonSerializerOptions WireOptions => ServerWireJson.Options;

    private static ReadOnlySpan<byte> Utf8Bom => [0xEF, 0xBB, 0xBF];

    /// <summary>
    /// Registers <c>Bifrost.Server</c> services backed by a PostgreSQL data source created from <paramref name="connectionString"/>
    /// with Bifrost's <c>NoResetOnClose</c> and auto-prepare defaults.
    /// </summary>
    /// <param name="services">The host service collection.</param>
    /// <param name="connectionString">The PostgreSQL connection string.</param>
    /// <param name="configure">Optional callback configuring <see cref="BifrostServerOptions"/>.</param>
    /// <returns>The same <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddBifrostServer(
        this IServiceCollection services,
        string connectionString,
        Action<BifrostServerOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

        string normalized = NormalizeConnectionString(connectionString);
        services.AddSingleton(provider =>
        {
            int capacity = provider.GetRequiredService<BifrostServerOptions>().DefaultPoolCapacity;
            string sized = DurableWorkflowRegistration.SizeConnectionPool(normalized, Math.Min(capacity, 128) + 32);
            return new ServerDataSourceHolder(NpgsqlDataSource.Create(sized), OwnsDataSource: true);
        });
        services.TryAddSingleton(static provider => provider.GetRequiredService<ServerDataSourceHolder>().DataSource);
        return RegisterCore(
            services,
            static provider => provider.GetRequiredService<ServerDataSourceHolder>().DataSource,
            configure);
    }

    /// <summary>
    /// Registers <c>Bifrost.Server</c> services backed by <paramref name="dataSource"/>.
    /// </summary>
    /// <param name="services">The host service collection.</param>
    /// <param name="dataSource">The PostgreSQL data source.</param>
    /// <param name="configure">Optional callback configuring <see cref="BifrostServerOptions"/>.</param>
    /// <returns>The same <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddBifrostServer(
        this IServiceCollection services,
        NpgsqlDataSource dataSource,
        Action<BifrostServerOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(dataSource);

        services.AddSingleton(_ => new ServerDataSourceHolder(dataSource, OwnsDataSource: false));
        services.TryAddSingleton(dataSource);
        return RegisterCore(
            services,
            static provider => provider.GetRequiredService<ServerDataSourceHolder>().DataSource,
            configure);
    }

    /// <summary>
    /// Registers <c>Bifrost.Server</c> services backed by the <see cref="NpgsqlDataSource"/> resolved from <paramref name="dataSourceFactory"/>.
    /// </summary>
    /// <param name="services">The host service collection.</param>
    /// <param name="dataSourceFactory">Factory resolving the PostgreSQL data source.</param>
    /// <param name="configure">Optional callback configuring <see cref="BifrostServerOptions"/>.</param>
    /// <returns>The same <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddBifrostServer(
        this IServiceCollection services,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
        Action<BifrostServerOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(dataSourceFactory);

        services.AddSingleton(provider =>
        {
            var resolved = dataSourceFactory(provider)
                ?? throw new InvalidOperationException("The Bifrost Server data source factory returned null.");
            return new ServerDataSourceHolder(resolved, OwnsDataSource: false);
        });
        services.TryAddSingleton(static provider => provider.GetRequiredService<ServerDataSourceHolder>().DataSource);
        return RegisterCore(
            services,
            static provider => provider.GetRequiredService<ServerDataSourceHolder>().DataSource,
            configure);
    }

    // A distinct route fails closed on older hosts that do not enforce admission deadlines.
    /// <summary>
    /// Maps the stateless <c>Bifrost.Server</c> ingress, workflow query/attach/signal, and fenced handler callback HTTP/2 routes
    /// beneath <paramref name="prefix"/> (defaults to <c>/bifrost/v1</c>).
    /// </summary>
    /// <param name="endpoints">The ASP.NET Core endpoint route builder.</param>
    /// <param name="prefix">The URL route prefix (defaults to <c>/bifrost/v1</c>).</param>
    /// <returns>The configured <see cref="RouteGroupBuilder"/>.</returns>
    public static RouteGroupBuilder MapBifrostServer(
        this IEndpointRouteBuilder endpoints,
        string prefix = "/bifrost/v1")
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        ArgumentException.ThrowIfNullOrWhiteSpace(prefix);

        string normalizedPrefix = "/" + prefix.Trim('/');
        var root = endpoints.MapGroup(normalizedPrefix);
        var group = root;
        var cachedServerOptions = endpoints.ServiceProvider.GetRequiredService<BifrostServerOptions>();
        var startup = endpoints.ServiceProvider.GetKeyedService<DeferredPoolStartup>(cachedServerOptions.DefaultPool);
        var drain = endpoints.ServiceProvider.GetService<DurableWorkerDrain>();
        if (startup is not null || drain is not null)
        {
            bool Ready() => startup is not { Ready: false } && drain is not { IsAccepting: false };
            root.MapGet("/health/live", () => Results.Ok());
            root.MapGet("/health/ready", () => Ready() ? Results.Ok() : Results.StatusCode(StatusCodes.Status503ServiceUnavailable));
            group = root.MapGroup("");
            group.AddEndpointFilter((context, next) => Ready()
                ? next(context)
                : ValueTask.FromResult<object?>(Results.StatusCode(StatusCodes.Status503ServiceUnavailable)));
        }

        group.MapPost("/jobs:start", async (HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.job_start");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants, cachedServerOptions);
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
                try
                {
                    http.Response.StatusCode = StatusCodes.Status202Accepted;
                    http.Response.ContentType = "application/json; charset=utf-8";
                    HttpStepExecutor.SerializeToBuffer(http.Response.BodyWriter, receipt, ServerWireJson.ServerJobStatusReceipt);
                    _ = await http.Response.BodyWriter.FlushAsync(cancellationToken);
                }
                finally
                {
                    postDispatch?.Invoke();
                }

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
        });

        group.MapPost("/jobs:start-batch", async (HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.job_start_batch");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants, cachedServerOptions);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var requests = await ReadSpanOrStreamJsonBodyAsync(http, ServerWireJson.ServerJobStartRequestArray, cancellationToken);
            if (requests is null || Array.Exists(requests, request => request is null))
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
        });

        group.MapGet("/jobs/{id:guid}", async (Guid id, HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.job_status");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants, cachedServerOptions);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var status = await runtime.GetJobStatusAsync(tenant, id, cancellationToken);
            return status is null
                ? Results.NotFound()
                : Results.Json(status, WireOptions);
        });

        group.MapPost("/workflows:start-with-deadline", async (HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
        {
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants, cachedServerOptions);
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

            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeout.CancelAfter(remaining);
            try
            {
                var snapshot = await runtime.StartWithDeadlineAsync(tenant, request, deadline, timeout.Token);
                http.Response.StatusCode = StatusCodes.Status201Created;
                http.Response.ContentType = "application/json; charset=utf-8";
                HttpStepExecutor.WriteWorkflowSnapshotToBuffer(http.Response.BodyWriter, snapshot);
                _ = await http.Response.BodyWriter.FlushAsync(http.RequestAborted);
                return Results.Empty;
            }
            catch (DeploymentConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
            catch (Exception error) when (error is TimeoutException || (error is OperationCanceledException && !cancellationToken.IsCancellationRequested))
            {
                return Results.StatusCode(StatusCodes.Status408RequestTimeout);
            }
        });

        group.MapPost("/workflows:start", async (HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.workflow_start");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants, cachedServerOptions);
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
            catch (DeploymentConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
        });

        group.MapPost("/workflows:start-batch", async (HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.workflow_start_batch");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants, cachedServerOptions);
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
        });

        group.MapPost("/workflows:signal-with-start", async (HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.signal_with_start");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var request = await JsonSerializer.DeserializeAsync<ServerWorkflowSignalWithStartRequest>(http.Request.Body, WireOptions, cancellationToken);
            if (request is null)
            {
                return Results.BadRequest();
            }

            try
            {
                var snapshot = await runtime.SignalWithStartWorkflowAsync(tenant, request, cancellationToken);
                return Results.Json(snapshot, WireOptions);
            }
            catch (InvalidOperationException error)
            {
                return Results.Conflict(new { error = error.Message });
            }
        });

        group.MapPost("/workflows:signal", async (
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.workflow_signal");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var request = await ReadRequiredJsonBodyAsync<ServerWorkflowSignalRequest>(http, cancellationToken);
            if (request is null ||
                string.IsNullOrWhiteSpace(request.WorkflowName) ||
                string.IsNullOrWhiteSpace(request.Scope) ||
                string.IsNullOrWhiteSpace(request.SignalName) ||
                string.IsNullOrWhiteSpace(request.DeduplicationId))
            {
                return Results.BadRequest();
            }

            try
            {
                var snapshot = await runtime.SignalWorkflowAsync(
                    tenant,
                    request.WorkflowName,
                    request.WorkflowVersion,
                    request.Scope,
                    request,
                    cancellationToken);
                return Results.Json(snapshot, WireOptions);
            }
            catch (KeyNotFoundException)
            {
                return Results.NotFound();
            }
            catch (InvalidOperationException error)
            {
                return Results.Conflict(new { error = error.Message });
            }
        });

        group.MapGet("/workflows/{workflowName}/{version:int}:query", async (
            string workflowName,
            int version,
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.workflow_query");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants);
            if (authFailure is not null)
            {
                return authFailure;
            }

            string? scope = http.Request.Query["scope"];
            if (string.IsNullOrWhiteSpace(scope))
            {
                return Results.BadRequest(new { error = "Query parameter 'scope' is required." });
            }

            var snapshot = await runtime.QueryWorkflowStateAsync(tenant, workflowName, version, scope, cancellationToken);
            return snapshot is null
                ? Results.NotFound()
                : Results.Json(snapshot, WireOptions);
        });

        group.MapGet("/workflows/{workflowName}/{version:int}:attach", async (
            string workflowName,
            int version,
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.workflow_attach");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants);
            if (authFailure is not null)
            {
                return authFailure;
            }

            string? scope = http.Request.Query["scope"];
            if (string.IsNullOrWhiteSpace(scope))
            {
                return Results.BadRequest(new { error = "Query parameter 'scope' is required." });
            }

            var snapshot = await runtime.AttachWorkflowAsync(tenant, workflowName, version, scope, cancellationToken);
            return snapshot is null
                ? Results.NotFound()
                : Results.Json(snapshot, WireOptions);
        });

        group.MapPost("/workflows:pause", async (
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.operator.workflow_pause");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var request = await ReadJsonBodyOrDefaultAsync<ServerWorkflowPauseRequest>(http, cancellationToken);
            if (request is null || string.IsNullOrWhiteSpace(request.WorkflowName) || string.IsNullOrWhiteSpace(request.Scope))
            {
                return Results.BadRequest();
            }

            try
            {
                var snapshot = await runtime.PauseWorkflowAsync(
                    tenant,
                    request.WorkflowName,
                    request.WorkflowVersion,
                    request.Scope,
                    request,
                    cancellationToken);
                return Results.Json(snapshot, WireOptions);
            }
            catch (KeyNotFoundException)
            {
                return Results.NotFound();
            }
            catch (WorkflowOperatorConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
        });

        group.MapPost("/workflows:resume", async (
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.operator.workflow_resume");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var request = await ReadJsonBodyOrDefaultAsync<ServerWorkflowResumeRequest>(http, cancellationToken);
            if (request is null || string.IsNullOrWhiteSpace(request.WorkflowName) || string.IsNullOrWhiteSpace(request.Scope))
            {
                return Results.BadRequest();
            }

            try
            {
                var snapshot = await runtime.ResumeWorkflowAsync(
                    tenant,
                    request.WorkflowName,
                    request.WorkflowVersion,
                    request.Scope,
                    request,
                    cancellationToken);
                return Results.Json(snapshot, WireOptions);
            }
            catch (KeyNotFoundException)
            {
                return Results.NotFound();
            }
            catch (DeploymentPreflightException preflight)
            {
                return Results.BadRequest(new { error = preflight.Message });
            }
            catch (DeploymentConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
            catch (WorkflowOperatorConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
        });

        group.MapPost("/workflows:restart", async (
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.operator.workflow_restart");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var request = await ReadRequiredJsonBodyAsync<ServerWorkflowRestartRequest>(http, cancellationToken);
            if (request is null ||
                string.IsNullOrWhiteSpace(request.WorkflowName) ||
                string.IsNullOrWhiteSpace(request.Scope) ||
                string.IsNullOrWhiteSpace(request.FromNode))
            {
                return Results.BadRequest();
            }

            try
            {
                var snapshot = await runtime.RestartWorkflowAsync(
                    tenant,
                    request.WorkflowName,
                    request.WorkflowVersion,
                    request.Scope,
                    request,
                    cancellationToken);
                return Results.Json(snapshot, WireOptions);
            }
            catch (KeyNotFoundException)
            {
                return Results.NotFound();
            }
            catch (DeploymentPreflightException preflight)
            {
                return Results.BadRequest(new { error = preflight.Message });
            }
            catch (DeploymentConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
            catch (WorkflowOperatorConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
        });

        group.MapPost("/awakeables:create", async (
            HttpContext http,
            BifrostServerOptions serverOptions,
            ServerWorkflowRuntime runtime,
            ServerLeaseTokenCodec leaseCodec,
            AwakeableTokenCodec awakeableCodec,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.callback.awakeable_create");
            var transportFailure = await VerifyHandlerCallbackTransportAsync(http, serverOptions);
            if (transportFailure is not null)
            {
                return transportFailure;
            }

            var request = await JsonSerializer.DeserializeAsync<ServerAwakeableCreateRequest>(http.Request.Body, WireOptions, cancellationToken);
            if (request is null)
            {
                return Results.BadRequest();
            }

            var (status, awakeable) = await runtime.CreateAwakeableAsync(request, leaseCodec, awakeableCodec, cancellationToken);
            return status switch
            {
                LeaseFenceStatus.Applied => Results.Json(awakeable, WireOptions),
                LeaseFenceStatus.Unauthorized => Results.StatusCode(StatusCodes.Status401Unauthorized),
                LeaseFenceStatus.Forbidden => Results.StatusCode(StatusCodes.Status403Forbidden),
                _ => Results.StatusCode(StatusCodes.Status409Conflict),
            };
        });

        group.MapPost("/awakeables:resolve", async (
            HttpContext http,
            BifrostServerOptions serverOptions,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            AwakeableTokenCodec awakeableCodec,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.awakeable_resolve");
            string? callerTenant;
            if (serverOptions.RequireAuthenticatedCalls || !string.IsNullOrWhiteSpace(serverOptions.AuthorizationPolicy))
            {
                var (authorizedTenant, authFailure) = await AuthorizeTenantAsync(http, tenants);
                if (authFailure is not null)
                {
                    return authFailure;
                }

                callerTenant = authorizedTenant;
            }
            else
            {
                var verdict = tenants.EvaluateAuthorization(out callerTenant);
                if (verdict == TenantAuthorizationVerdict.Forbidden)
                {
                    return Results.StatusCode(StatusCodes.Status403Forbidden);
                }
            }

            var request = await JsonSerializer.DeserializeAsync<ServerAwakeableResolveRequest>(http.Request.Body, WireOptions, cancellationToken);
            if (request is null || string.IsNullOrWhiteSpace(request.AwakeableId))
            {
                return Results.BadRequest();
            }

            var (status, snapshot) = await runtime.ResolveAwakeableAsync(callerTenant, request, awakeableCodec, cancellationToken);
            return status switch
            {
                LeaseFenceStatus.Applied => Results.Json(snapshot, WireOptions),
                LeaseFenceStatus.Unauthorized => Results.StatusCode(StatusCodes.Status401Unauthorized),
                LeaseFenceStatus.Forbidden => Results.StatusCode(StatusCodes.Status403Forbidden),
                _ => Results.StatusCode(StatusCodes.Status409Conflict),
            };
        });

        group.MapPost("/awakeables:reject", async (
            HttpContext http,
            BifrostServerOptions serverOptions,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            AwakeableTokenCodec awakeableCodec,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.awakeable_reject");
            string? callerTenant;
            if (serverOptions.RequireAuthenticatedCalls || !string.IsNullOrWhiteSpace(serverOptions.AuthorizationPolicy))
            {
                var (authorizedTenant, authFailure) = await AuthorizeTenantAsync(http, tenants);
                if (authFailure is not null)
                {
                    return authFailure;
                }

                callerTenant = authorizedTenant;
            }
            else
            {
                var verdict = tenants.EvaluateAuthorization(out callerTenant);
                if (verdict == TenantAuthorizationVerdict.Forbidden)
                {
                    return Results.StatusCode(StatusCodes.Status403Forbidden);
                }
            }

            var request = await JsonSerializer.DeserializeAsync<ServerAwakeableRejectRequest>(http.Request.Body, WireOptions, cancellationToken);
            if (request is null || string.IsNullOrWhiteSpace(request.AwakeableId))
            {
                return Results.BadRequest();
            }

            var (status, snapshot) = await runtime.RejectAwakeableAsync(callerTenant, request, awakeableCodec, cancellationToken);
            return status switch
            {
                LeaseFenceStatus.Applied => Results.Json(snapshot, WireOptions),
                LeaseFenceStatus.Unauthorized => Results.StatusCode(StatusCodes.Status401Unauthorized),
                LeaseFenceStatus.Forbidden => Results.StatusCode(StatusCodes.Status403Forbidden),
                _ => Results.StatusCode(StatusCodes.Status409Conflict),
            };
        });

        group.MapPost("/memos:write", async (
            HttpContext http,
            BifrostServerOptions serverOptions,
            ServerStepStore stepStore,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.callback.memo_write");
            var transportFailure = await VerifyHandlerCallbackTransportAsync(http, serverOptions);
            if (transportFailure is not null)
            {
                return transportFailure;
            }

            var request = await JsonSerializer.DeserializeAsync<ServerMemoWriteRequest>(http.Request.Body, WireOptions, cancellationToken);
            if (request is null)
            {
                return Results.BadRequest();
            }

            var (status, stored, storedSchemaId) = await stepStore.WriteFencedMemoAsync(request, cancellationToken);
            return status switch
            {
                LeaseFenceStatus.Applied => Results.Json(new { value = stored, schemaId = storedSchemaId }, WireOptions),
                LeaseFenceStatus.Unauthorized => Results.StatusCode(StatusCodes.Status401Unauthorized),
                LeaseFenceStatus.Forbidden => Results.StatusCode(StatusCodes.Status403Forbidden),
                _ => Results.StatusCode(StatusCodes.Status409Conflict),
            };
        });

        group.MapPost("/operations:advance", async (
            HttpContext http, BifrostServerOptions serverOptions, ServerStepStore stepStore, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.callback.operation");
            if (serverOptions.HandlerTransportSigningKey.IsEmpty)
                return Results.StatusCode(StatusCodes.Status403Forbidden);
            var transportFailure = await VerifyHandlerCallbackTransportAsync(http, serverOptions);
            if (transportFailure is not null) return transportFailure;
            var request = await JsonSerializer.DeserializeAsync<OperationCallbackRequestV1>(http.Request.Body, WireOptions, cancellationToken);
            if (request is null) return Results.BadRequest();
            activity?.SetTag("bifrost.operation.transition", request.Transition);
            activity?.SetTag("bifrost.operation.grant", request.GrantId);
            return await stepStore.AdvanceOperationAsync(http.RequestServices, request, cancellationToken);
        });

        group.MapPost("/effects:authorize", async (
            HttpContext http,
            BifrostServerOptions serverOptions,
            ServerStepStore stepStore,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.callback.effect_authorize");
            var transportFailure = await VerifyHandlerCallbackTransportAsync(http, serverOptions);
            if (transportFailure is not null)
            {
                return transportFailure;
            }

            var request = await JsonSerializer.DeserializeAsync<EffectAuthorizeRequestV1>(http.Request.Body, WireOptions, cancellationToken);
            if (request is null)
            {
                return Results.BadRequest();
            }

            var (status, response) = await stepStore.AuthorizeEffectAsync(request, cancellationToken);
            return status switch
            {
                LeaseFenceStatus.Applied => Results.Json(response, WireOptions),
                LeaseFenceStatus.Unauthorized => Results.StatusCode(StatusCodes.Status401Unauthorized),
                LeaseFenceStatus.Forbidden => Results.StatusCode(StatusCodes.Status403Forbidden),
                _ => Results.StatusCode(StatusCodes.Status409Conflict),
            };
        });

        group.MapPost("/effects:observe", async (
            HttpContext http,
            BifrostServerOptions serverOptions,
            ServerStepStore stepStore,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.callback.effect_observe");
            var transportFailure = await VerifyHandlerCallbackTransportAsync(http, serverOptions);
            if (transportFailure is not null)
            {
                return transportFailure;
            }

            var request = await JsonSerializer.DeserializeAsync<EffectObserveRequestV1>(http.Request.Body, WireOptions, cancellationToken);
            if (request is null)
            {
                return Results.BadRequest();
            }

            var (status, response) = await stepStore.ObserveEffectAsync(request, cancellationToken);
            return status switch
            {
                LeaseFenceStatus.Applied => Results.Json(response, WireOptions),
                LeaseFenceStatus.Unauthorized => Results.StatusCode(StatusCodes.Status401Unauthorized),
                LeaseFenceStatus.Forbidden => Results.StatusCode(StatusCodes.Status403Forbidden),
                _ => Results.StatusCode(StatusCodes.Status409Conflict),
            };
        });

        group.MapPost("/deployments", async (
            HttpContext http,
            ServerDeploymentRegistry deployments,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.admin.deployment_register");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var request = await JsonSerializer.DeserializeAsync<ServerRegisterDeploymentRequest>(http.Request.Body, WireOptions, cancellationToken);
            if (request is null)
            {
                return Results.BadRequest();
            }

            try
            {
                var registered = await deployments.RegisterDeploymentAsync(tenant, request, cancellationToken);
                return Results.Json(registered, WireOptions, statusCode: StatusCodes.Status201Created);
            }
            catch (DeploymentPreflightException preflight)
            {
                return Results.BadRequest(new { error = preflight.Message });
            }
            catch (DeploymentConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
        });

        group.MapGet("/deployments", async (
            HttpContext http,
            ServerDeploymentRegistry deployments,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.admin.deployment_list");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var list = await deployments.ListDeploymentsAsync(tenant, cancellationToken);
            return Results.Json(list, WireOptions);
        });

        group.MapGet("/deployments/{deploymentId}", async (
            string deploymentId,
            HttpContext http,
            ServerDeploymentRegistry deployments,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.admin.deployment_get");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var status = await deployments.GetDeploymentStatusAsync(tenant, deploymentId, cancellationToken);
            return status is null ? Results.NotFound() : Results.Json(status, WireOptions);
        });

        group.MapGet("/deployments/{deploymentId}/drain", async (
            string deploymentId,
            HttpContext http,
            ServerDeploymentRegistry deployments,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.admin.deployment_drain_status");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var status = await deployments.GetDeploymentStatusAsync(tenant, deploymentId, cancellationToken);
            return status is null ? Results.NotFound() : Results.Json(status, WireOptions);
        });

        group.MapPost("/deployments/{deploymentId}:drain", async (
            string deploymentId,
            HttpContext http,
            ServerDeploymentRegistry deployments,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.admin.deployment_drain");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var status = await deployments.MarkDrainingAsync(tenant, deploymentId, cancellationToken);
            return status is null ? Results.NotFound() : Results.Json(status, WireOptions);
        });

        return root;
    }

    private static IServiceCollection RegisterCore(
        IServiceCollection services,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceResolver,
        Action<BifrostServerOptions>? configure)
    {
        var options = new BifrostServerOptions();
        configure?.Invoke(options);

        services.AddHttpContextAccessor();
        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton(options);
        services.AddSingleton<IValidateOptions<BifrostServerOptions>>(provider => new BifrostServerOptionsValidator(provider));
        services.AddSingleton(provider => new ServerLeaseTokenCodec(ResolveValidatedSigningKey(provider, options)));
        services.AddSingleton(provider => new AwakeableTokenCodec(ResolveValidatedSigningKey(provider, options)));
        services.AddSingleton(_ => new ServerHandlerEndpointRegistry(options.DefaultHandlerBaseUri));
        services.TryAddSingleton<IServerHandlerEndpointResolver>(provider => provider.GetRequiredService<ServerHandlerEndpointRegistry>());
        services.TryAddSingleton<IBifrostTenantContextAccessor, HttpContextBifrostTenantContextAccessor>();

        services.AddSingleton(provider => new ServerStepStore(
            dataSourceResolver(provider),
            provider.GetRequiredService<ServerLeaseTokenCodec>(),
            provider.GetService<TimeProvider>()));

        services.AddSingleton(provider =>
        {
            var clock = provider.GetService<TimeProvider>();
            var clients = CreateStripedHttp2Clients(options, clock);
            bool allowDuplexSessions = options.HandlerTransportSigningKey.IsEmpty &&
                options.HandlerHttpMessageHandlerFactory is null;
            return new HttpStepExecutor(
                clients,
                ownsHttpClient: true,
                provider.GetRequiredService<IServerHandlerEndpointResolver>(),
                provider.GetRequiredService<ServerStepStore>(),
                provider.GetRequiredService<ServerLeaseTokenCodec>(),
                allowDuplexSessions);
        });
        services.Replace(ServiceDescriptor.Singleton<IStepExecutor>(provider => provider.GetRequiredService<HttpStepExecutor>()));

        services.AddSingleton(provider =>
        {
            var clock = provider.GetService<TimeProvider>();
            var clients = CreateStripedHttp2Clients(options, clock);
            return new HttpRemoteContinuationBindings(
                clients,
                ownsHttpClient: true,
                provider.GetRequiredService<IServerHandlerEndpointResolver>(),
                options.MaxBindingBatchSize,
                options.HandlerUnaryTimeout);
        });

        services.AddSingleton(provider =>
        {
            var client = CreateHttp2Client(options, provider.GetService<TimeProvider>());
            return new ServerDeploymentRegistry(
                dataSourceResolver(provider),
                provider.GetRequiredService<ServerHandlerEndpointRegistry>(),
                provider.GetRequiredService<HttpRemoteContinuationBindings>(),
                client,
                ownsClient: true,
                options.HandlerUnaryTimeout);
        });

        services.AddSingleton(provider => new ServerSchemaInitializerHostedService(
            provider, dataSourceResolver(provider), options, provider.GetRequiredService<ServerDeploymentRegistry>()));
        services.AddSingleton<IHostedService>(provider => provider.GetRequiredService<ServerSchemaInitializerHostedService>());
        if (options.DeferredStartupSystemIdentifier is { } systemId)
        {
            if (!ulong.TryParse(systemId, System.Globalization.NumberStyles.None,
                    System.Globalization.CultureInfo.InvariantCulture, out var id) || id == 0)
                throw new ArgumentException("A numeric PostgreSQL system identifier is required.", nameof(configure));
            services.AddKeyedSingleton<DeferredPoolStartup>(options.DefaultPool, (provider, _) =>
                new(provider.GetRequiredService<ServerSchemaInitializerHostedService>().InitializeAsync));
        }

        services.TryAddSingleton(_ => new BifrostServerSharedDatabaseAdmission(options.DefaultPool));

        services.TryAddSingleton<IPoolWakeNotifier>(provider => PostgresWakeNotifier.SharedFor(dataSourceResolver(provider)));

        int cap = options.DefaultPoolCapacity;
        int threadFloor = Math.Max(16, cap);
        ThreadPool.GetMinThreads(out int minWorkers, out int minIo);
        int targetMinThreads = Math.Max(32, Math.Min(threadFloor, 64));
        if (minWorkers < targetMinThreads || minIo < targetMinThreads)
        {
            ThreadPool.SetMinThreads(Math.Max(minWorkers, targetMinThreads), Math.Max(minIo, targetMinThreads));
        }

        int workerCount = Math.Clamp(cap, 1, 64);
        services.AddBifrostSingletonPostgresWorkDispatcher(
            options.DefaultPool,
            new AllocationLimits { Pool = cap, PerTenant = cap, FirstInFirstOut = true },
            static provider =>
            {
                ServerWorkflowRuntime? cachedRuntime = null;
                return (grant, ct) => (cachedRuntime ??= provider.GetRequiredService<ServerWorkflowRuntime>()).ExecuteDispatchedGrantAsync(grant, ct);
            },
            dataSourceResolver,
            dispatcherOptions =>
            {
                dispatcherOptions.RequireCommittedLease = true;
                dispatcherOptions.ExcludedRecoveryScopePrefix = ServerWorkflowRuntime.WorkflowScopePrefix;
                dispatcherOptions.WorkerCount = workerCount;
                dispatcherOptions.PrefetchPerWorker = Math.Max(1, (cap / workerCount) - 1);
                dispatcherOptions.LeaseDuration = options.StepLeaseDuration;
            });

        services.AddSingleton(provider => new ServerDirectClaimSession(dataSourceResolver(provider)));

        services.AddSingleton(provider => new ServerWorkflowRuntime(
            dataSourceResolver(provider),
            options,
            provider.GetRequiredService<HttpStepExecutor>(),
            provider.GetRequiredService<HttpRemoteContinuationBindings>(),
            provider.GetRequiredKeyedService<PostgresWorkDispatcher>(options.DefaultPool),
            provider.GetRequiredService<ServerDeploymentRegistry>(),
            provider.GetRequiredService<ServerDirectClaimSession>(),
            provider.GetService<TimeProvider>()));

        services.AddSingleton<IHostedService>(provider => new ServerRecoverySweeperHostedService(
                provider.GetRequiredService<ServerWorkflowRuntime>(),
                options,
                provider.GetKeyedService<DeferredPoolStartup>(options.DefaultPool),
                provider.GetService<ILoggerFactory>()?.CreateLogger("Bifrost.Server.Recovery") ?? NullLogger.Instance));

        var existingInspection = services.FirstOrDefault(d => d.ServiceType == typeof(IWorkflowInspectionSource));
        if (existingInspection is not null)
        {
            services.Remove(existingInspection);
            services.Add(new ServiceDescriptor(
                typeof(InnerInspectionHolder),
                provider =>
                {
                    IWorkflowInspectionSource inner = existingInspection.ImplementationInstance is IWorkflowInspectionSource instance
                        ? instance
                        : existingInspection.ImplementationFactory is not null
                            ? (IWorkflowInspectionSource)existingInspection.ImplementationFactory(provider)
                            : (IWorkflowInspectionSource)ActivatorUtilities.GetServiceOrCreateInstance(provider, existingInspection.ImplementationType!);
                    return new InnerInspectionHolder(inner);
                },
                existingInspection.Lifetime));
            services.AddSingleton<IWorkflowInspectionSource>(provider => new TenantScopedWorkflowInspectionSource(
                provider.GetRequiredService<InnerInspectionHolder>().Inner,
                provider.GetRequiredService<IBifrostTenantContextAccessor>()));
        }
        else
        {
            services.AddSingleton<IWorkflowInspectionSource>(provider => new TenantScopedWorkflowInspectionSource(
                new ServerPostgresInspectionSource(
                    dataSourceResolver(provider),
                    provider.GetRequiredService<ServerWorkflowRuntime>()),
                provider.GetRequiredService<IBifrostTenantContextAccessor>()));
        }

        return services;
    }

    private static ValueTask<(string Tenant, IResult? Failure)> AuthorizeTenantAsync(
        HttpContext http,
        IBifrostTenantContextAccessor tenants,
        BifrostServerOptions? cachedOptions = null)
    {
        var serverOptions = cachedOptions ?? http.RequestServices.GetRequiredService<BifrostServerOptions>();
        if (!string.IsNullOrWhiteSpace(serverOptions.AuthorizationPolicy))
        {
            return AuthorizeTenantWithPolicyAsync(http, tenants, serverOptions.AuthorizationPolicy);
        }

        return new ValueTask<(string Tenant, IResult? Failure)>(EvaluateTenantVerdict(tenants));
    }

    private static async ValueTask<(string Tenant, IResult? Failure)> AuthorizeTenantWithPolicyAsync(
        HttpContext http,
        IBifrostTenantContextAccessor tenants,
        string authorizationPolicy)
    {
        bool isAuthenticated = http.User.Identities.Any(id => id.IsAuthenticated);
        if (!isAuthenticated)
        {
            return (string.Empty, Results.StatusCode(StatusCodes.Status401Unauthorized));
        }

        var authz = http.RequestServices.GetService<IAuthorizationService>()
            ?? throw new InvalidOperationException("BifrostServerOptions.AuthorizationPolicy requires ASP.NET Core authorization services.");
        var policyResult = await authz.AuthorizeAsync(http.User, null, authorizationPolicy);
        if (!policyResult.Succeeded)
        {
            return (string.Empty, Results.StatusCode(StatusCodes.Status403Forbidden));
        }

        return EvaluateTenantVerdict(tenants);
    }

    private static (string Tenant, IResult? Failure) EvaluateTenantVerdict(IBifrostTenantContextAccessor tenants)
    {
        var verdict = tenants.EvaluateAuthorization(out string? resolved);
        if (verdict == TenantAuthorizationVerdict.Authorized && !string.IsNullOrWhiteSpace(resolved))
        {
            return (resolved, null);
        }

        return (
            string.Empty,
            Results.StatusCode(
                verdict == TenantAuthorizationVerdict.Forbidden
                    ? StatusCodes.Status403Forbidden
                    : StatusCodes.Status401Unauthorized));
    }

    private static void WriteWorkflowSnapshotBatchToBuffer(
        IBufferWriter<byte> bufferWriter,
        IReadOnlyList<ServerWorkflowSnapshot> snapshots)
    {
        ReadOnlySpan<byte> prefix = "{\"snapshots\":["u8;
        Span<byte> prefixDest = bufferWriter.GetSpan(prefix.Length);
        prefix.CopyTo(prefixDest);
        bufferWriter.Advance(prefix.Length);

        for (int i = 0; i < snapshots.Count; i++)
        {
            if (i > 0)
            {
                Span<byte> comma = bufferWriter.GetSpan(1);
                comma[0] = (byte)',';
                bufferWriter.Advance(1);
            }

            HttpStepExecutor.WriteWorkflowSnapshotToBuffer(bufferWriter, snapshots[i]);
        }

        ReadOnlySpan<byte> suffix = "]}"u8;
        Span<byte> suffixDest = bufferWriter.GetSpan(suffix.Length);
        suffix.CopyTo(suffixDest);
        bufferWriter.Advance(suffix.Length);
    }

    private static async ValueTask<IResult?> VerifyHandlerCallbackTransportAsync(
        HttpContext http,
        BifrostServerOptions options)
    {
        var clock = http.RequestServices.GetService<TimeProvider>() ?? TimeProvider.System;
        DateTimeOffset nowUtc = clock.GetUtcNow();

        if (options.RequireHandlerClientCertificate)
        {
            var cert = await http.Connection.GetClientCertificateAsync(http.RequestAborted);
            var verdict = BifrostHandlerTransportSecurity.VerifyClientCertificate(
                cert,
                nowUtc,
                (IReadOnlySet<string>)options.AllowedHandlerCertificateThumbprints,
                (IReadOnlySet<string>)options.AllowedHandlerCertificateSubjects);
            if (verdict == TransportAuthVerdict.Unauthorized)
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            if (verdict == TransportAuthVerdict.Forbidden)
            {
                return Results.StatusCode(StatusCodes.Status403Forbidden);
            }
        }

        if (!options.HandlerTransportSigningKey.IsEmpty)
        {
            http.Request.EnableBuffering();
            byte[] bodyBytes;
            using (var ms = new MemoryStream())
            {
                await http.Request.Body.CopyToAsync(ms, http.RequestAborted);
                bodyBytes = ms.ToArray();
            }

            http.Request.Body.Position = 0;
            string pathAndQuery = string.Concat(http.Request.PathBase.ToUriComponent(), http.Request.Path.ToUriComponent(), http.Request.QueryString.ToUriComponent());
            if (string.IsNullOrEmpty(pathAndQuery))
            {
                pathAndQuery = "/";
            }

            string? tsHeader = http.Request.Headers[BifrostHandlerTransportSecurity.TimestampHeaderName].ToString();
            string? sigHeader = http.Request.Headers[BifrostHandlerTransportSecurity.SignatureHeaderName].ToString();
            bool valid = BifrostHandlerTransportSecurity.TryVerifySignature(
                options.HandlerTransportSigningKey.Span,
                tsHeader,
                sigHeader,
                http.Request.Method,
                pathAndQuery,
                bodyBytes,
                nowUtc,
                options.HandlerSignatureReplayWindow);
            if (!valid)
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }
        }

        return null;
    }

    private static HttpClient[] CreateStripedHttp2Clients(BifrostServerOptions options, TimeProvider? timeProvider) =>
        [CreateHttp2Client(options, timeProvider)];

    private static HttpClient CreateHttp2Client(BifrostServerOptions options, TimeProvider? timeProvider)
    {
        HttpMessageHandler handler;
        if (options.HandlerHttpMessageHandlerFactory is not null)
        {
            handler = options.HandlerHttpMessageHandlerFactory();
        }
        else
        {
            var sockets = new SocketsHttpHandler
            {
                EnableMultipleHttp2Connections = true,
                MaxConnectionsPerServer = 256,
                PooledConnectionIdleTimeout = TimeSpan.FromMinutes(5),
                KeepAlivePingDelay = TimeSpan.FromSeconds(30),
                KeepAlivePingTimeout = TimeSpan.FromSeconds(15),
                KeepAlivePingPolicy = HttpKeepAlivePingPolicy.WithActiveRequests,
            };
            if (options.HandlerClientCertificate is not null)
            {
                sockets.SslOptions.ClientCertificates ??= [];
                sockets.SslOptions.ClientCertificates.Add(options.HandlerClientCertificate);
            }

            handler = sockets;
        }

        if (!options.HandlerTransportSigningKey.IsEmpty)
        {
            handler = new BifrostTransportSigningHandler(handler, options.HandlerTransportSigningKey, timeProvider);
        }

        return new HttpClient(handler, disposeHandler: true)
        {
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Timeout = Timeout.InfiniteTimeSpan,
        };
    }

    private static string NormalizeConnectionString(string connectionString)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        var raw = new DbConnectionStringBuilder { ConnectionString = builder.ConnectionString };
        if (!raw.ContainsKey("No Reset On Close") && !raw.ContainsKey("NoResetOnClose"))
        {
            builder.NoResetOnClose = true;
        }

        if (!raw.ContainsKey("Max Auto Prepare") && !raw.ContainsKey("MaxAutoPrepare"))
        {
            builder.MaxAutoPrepare = 64;
        }

        if (!raw.ContainsKey("Auto Prepare Min Usages") && !raw.ContainsKey("AutoPrepareMinUsages") && builder.MaxAutoPrepare > 0)
        {
            builder.AutoPrepareMinUsages = 2;
        }

        return builder.ConnectionString;
    }

    private static async ValueTask<ServerWorkflowStartRequest?> ReadWorkflowStartRequestAsync(
        HttpContext http,
        CancellationToken cancellationToken)
    {
        PipeReader reader = http.Request.BodyReader;
        while (true)
        {
            ReadResult read = await reader.ReadAsync(cancellationToken);
            ReadOnlySequence<byte> buffer = read.Buffer;
            if (read.IsCompleted)
            {
                if (buffer.IsEmpty)
                {
                    reader.AdvanceTo(buffer.End);
                    return null;
                }

                if (buffer.IsSingleSegment)
                {
                    ReadOnlySpan<byte> span = buffer.FirstSpan;
                    if (!span.StartsWith(Utf8Bom))
                    {
                        try
                        {
                            return HttpStepExecutor.TryReadFastWorkflowStartRequest(span, out var fast)
                                ? fast
                                : JsonSerializer.Deserialize(span, ServerWireJson.ServerWorkflowStartRequest);
                        }
                        finally
                        {
                            reader.AdvanceTo(buffer.End);
                        }
                    }
                }

                reader.AdvanceTo(buffer.Start);
                return await DeserializeStreamWithBomSupportAsync(reader, ServerWireJson.ServerWorkflowStartRequest, cancellationToken);
            }

            if (!buffer.IsSingleSegment || (buffer.Length >= 3 && buffer.FirstSpan.StartsWith(Utf8Bom)))
            {
                reader.AdvanceTo(buffer.Start);
                return await DeserializeStreamWithBomSupportAsync(reader, ServerWireJson.ServerWorkflowStartRequest, cancellationToken);
            }

            reader.AdvanceTo(buffer.Start, buffer.End);
        }
    }

    private static async ValueTask<T?> ReadSpanOrStreamJsonBodyAsync<T>(
        HttpContext http,
        JsonTypeInfo<T> typeInfo,
        CancellationToken cancellationToken)
    {
        PipeReader reader = http.Request.BodyReader;
        while (true)
        {
            ReadResult read = await reader.ReadAsync(cancellationToken);
            ReadOnlySequence<byte> buffer = read.Buffer;
            if (read.IsCompleted)
            {
                if (buffer.IsEmpty)
                {
                    reader.AdvanceTo(buffer.End);
                    return default;
                }

                if (buffer.IsSingleSegment)
                {
                    ReadOnlySpan<byte> span = buffer.FirstSpan;
                    if (!span.StartsWith(Utf8Bom))
                    {
                        try
                        {
                            return JsonSerializer.Deserialize(span, typeInfo);
                        }
                        finally
                        {
                            reader.AdvanceTo(buffer.End);
                        }
                    }
                }

                reader.AdvanceTo(buffer.Start);
                return await DeserializeStreamWithBomSupportAsync(reader, typeInfo, cancellationToken);
            }

            if (!buffer.IsSingleSegment || (buffer.Length >= 3 && buffer.FirstSpan.StartsWith(Utf8Bom)))
            {
                reader.AdvanceTo(buffer.Start);
                return await DeserializeStreamWithBomSupportAsync(reader, typeInfo, cancellationToken);
            }

            reader.AdvanceTo(buffer.Start, buffer.End);
        }
    }

    private static async ValueTask<T?> DeserializeStreamWithBomSupportAsync<T>(
        PipeReader reader,
        JsonTypeInfo<T> typeInfo,
        CancellationToken cancellationToken)
    {
        Stream rawStream = reader.AsStream();
        byte[] prefix = new byte[3];
        int totalRead = 0;
        while (totalRead < 3)
        {
            int n = await rawStream.ReadAsync(prefix.AsMemory(totalRead, 3 - totalRead), cancellationToken);
            if (n == 0)
            {
                break;
            }

            totalRead += n;
        }

        if (totalRead == 0)
        {
            return default;
        }

        if (totalRead == 3 && prefix.AsSpan().SequenceEqual(Utf8Bom))
        {
            return await JsonSerializer.DeserializeAsync(rawStream, typeInfo, cancellationToken);
        }

        await using var combined = new PrefixedReadStream(prefix, totalRead, rawStream);
        return await JsonSerializer.DeserializeAsync(combined, typeInfo, cancellationToken);
    }

    private sealed class PrefixedReadStream(byte[] prefix, int prefixLength, Stream inner) : Stream
    {
        private int prefixOffset;

        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count) =>
            this.Read(buffer.AsSpan(offset, count));

        public override int Read(Span<byte> buffer)
        {
            if (this.prefixOffset < prefixLength)
            {
                int copy = Math.Min(buffer.Length, prefixLength - this.prefixOffset);
                prefix.AsSpan(this.prefixOffset, copy).CopyTo(buffer);
                this.prefixOffset += copy;
                return copy;
            }

            return inner.Read(buffer);
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (this.prefixOffset < prefixLength)
            {
                int copy = Math.Min(buffer.Length, prefixLength - this.prefixOffset);
                prefix.AsMemory(this.prefixOffset, copy).CopyTo(buffer);
                this.prefixOffset += copy;
                return ValueTask.FromResult(copy);
            }

            return inner.ReadAsync(buffer, cancellationToken);
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    private static async ValueTask<T?> ReadRequiredJsonBodyAsync<T>(
        HttpContext http,
        CancellationToken cancellationToken)
        where T : class
    {
        var bodyDetection = http.Features.Get<IHttpRequestBodyDetectionFeature>();
        if (bodyDetection is { CanHaveBody: false })
        {
            return null;
        }

        using var ms = new MemoryStream();
        await http.Request.Body.CopyToAsync(ms, cancellationToken);
        if (ms.Length == 0)
        {
            return null;
        }

        ms.Position = 0;
        try
        {
            return await JsonSerializer.DeserializeAsync<T>(ms, WireOptions, cancellationToken);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static async ValueTask<T?> ReadJsonBodyOrDefaultAsync<T>(
        HttpContext http,
        CancellationToken cancellationToken)
        where T : class, new()
    {
        var bodyDetection = http.Features.Get<IHttpRequestBodyDetectionFeature>();
        if (bodyDetection is { CanHaveBody: false })
        {
            return new T();
        }

        using var ms = new MemoryStream();
        await http.Request.Body.CopyToAsync(ms, cancellationToken);
        if (ms.Length == 0)
        {
            return new T();
        }

        ms.Position = 0;
        try
        {
            return await JsonSerializer.DeserializeAsync<T>(ms, WireOptions, cancellationToken);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static ReadOnlyMemory<byte> ResolveValidatedSigningKey(
        IServiceProvider provider,
        BifrostServerOptions options)
    {
        var hostEnvironment = provider.GetService<IHostEnvironment>();
        if (hostEnvironment is not null && hostEnvironment.IsProduction() && options.UsedInsecureDevelopmentDefaults)
        {
            throw new InvalidOperationException(
                "BifrostServerOptions.UseInsecureDevelopmentDefaults() cannot be used in the Production environment.");
        }

        if (options.LeaseSigningKey.Length >= 32)
        {
            return options.LeaseSigningKey;
        }

        string? configuredKey = provider.GetService<IConfiguration>()?["BIFROST_SERVER_SIGNING_KEY"]
            ?? Environment.GetEnvironmentVariable("BIFROST_SERVER_SIGNING_KEY");
        if (!string.IsNullOrWhiteSpace(configuredKey))
        {
            string trimmed = configuredKey.Trim();
            byte[] decoded = new byte[((trimmed.Length * 3) / 4) + 4];
            if (Convert.TryFromBase64String(trimmed, decoded, out int bytesWritten) && bytesWritten >= 32)
            {
                options.LeaseSigningKey = decoded.AsMemory(0, bytesWritten);
                return options.LeaseSigningKey;
            }

            byte[] utf8 = Encoding.UTF8.GetBytes(trimmed);
            if (utf8.Length >= 32)
            {
                options.LeaseSigningKey = utf8;
                return options.LeaseSigningKey;
            }

            throw new OptionsValidationException(
                nameof(BifrostServerOptions),
                typeof(BifrostServerOptions),
                ["BIFROST_SERVER_SIGNING_KEY must contain at least 32 bytes (Base64 or UTF-8)."]);
        }

        if (options.AllowEphemeralSigningKey)
        {
            return options.ResolveOrGenerateEphemeralKey();
        }

        throw new OptionsValidationException(
            nameof(BifrostServerOptions),
            typeof(BifrostServerOptions),
            ["BifrostServerOptions.LeaseSigningKey (or BIFROST_SERVER_SIGNING_KEY) must be configured with a persistent 32+-byte secret, or call options.UseInsecureDevelopmentDefaults() in Development."]);
    }

    private sealed class BifrostServerOptionsValidator(IServiceProvider provider) : IValidateOptions<BifrostServerOptions>
    {
        public ValidateOptionsResult Validate(string? name, BifrostServerOptions options)
        {
            try
            {
                _ = ResolveValidatedSigningKey(provider, options);
                return ValidateOptionsResult.Success;
            }
            catch (OptionsValidationException ex)
            {
                return ValidateOptionsResult.Fail(ex.Failures);
            }
            catch (InvalidOperationException ex)
            {
                return ValidateOptionsResult.Fail(ex.Message);
            }
        }
    }

    private sealed record ServerDataSourceHolder(NpgsqlDataSource DataSource, bool OwnsDataSource) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() =>
            this.OwnsDataSource ? this.DataSource.DisposeAsync() : ValueTask.CompletedTask;
    }

    private sealed record InnerInspectionHolder(IWorkflowInspectionSource Inner);

    private sealed class PostExecuteResult(IResult inner, Action onExecuted) : IResult
    {
        public async Task ExecuteAsync(HttpContext httpContext)
        {
            try
            {
                await inner.ExecuteAsync(httpContext);
            }
            finally
            {
                onExecuted();
            }
        }
    }

    private sealed class ServerSchemaInitializerHostedService(
        IServiceProvider provider,
        NpgsqlDataSource dataSource,
        BifrostServerOptions options,
        ServerDeploymentRegistry deploymentRegistry) : IHostedLifecycleService
    {
        public Task StartingAsync(CancellationToken cancellationToken)
        {
            _ = ResolveValidatedSigningKey(provider, options);
            return options.DeferredStartupSystemIdentifier is null ? this.InitializeAsync(cancellationToken) : Task.CompletedTask;
        }

        internal async Task InitializeAsync(CancellationToken cancellationToken)
        {
            var defaultDispatcher = provider.GetKeyedService<PostgresWorkDispatcher>(options.DefaultPool);
            AllocationLimits effectiveLimits = defaultDispatcher?.Limits ?? new AllocationLimits
            {
                Pool = options.DefaultPoolCapacity,
                PerTenant = options.DefaultPoolCapacity,
                FirstInFirstOut = true,
            };
            int cap = Math.Max(options.DefaultPoolCapacity, effectiveLimits.Pool);
            int pendingCap = effectiveLimits.FairnessKey?.Pending ?? Math.Max(131_072, cap * 1024);
            await ServerWorkflowRuntime.InitializeStorageAsync(
                dataSource,
                cancellationToken,
                options.DefaultPool,
                pendingCap,
                pendingCap,
                effectiveLimits,
                options.DeferredStartupSystemIdentifier);
            await deploymentRegistry.HydrateFromDatabaseAsync(cancellationToken);
        }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class ServerRecoverySweeperHostedService(
        ServerWorkflowRuntime runtime,
        BifrostServerOptions options,
        DeferredPoolStartup? startup,
        ILogger logger) : BackgroundService
    {
        private static readonly Action<ILogger, Exception?> SweepFailed = LoggerMessage.Define(
            LogLevel.Warning,
            new EventId(1, "RecoverySweepFailed"),
            "The recovery sweep could not reach the database. It runs again on the next tick.");

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            TimeSpan cadence = TimeSpan.FromMilliseconds(Math.Clamp(options.StepLeaseDuration.TotalMilliseconds / 2.0, 50.0, 500.0));
            try
            {
                if (!options.EnableBackgroundRecovery)
            {
                return;
            }

                using var timer = new PeriodicTimer(cadence);
                while (!stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        if (startup is null || startup.Ready)
                            await runtime.RecoverInFlightWorkflowsAsync(stoppingToken);
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (NpgsqlException ex) when (ex is not PostgresException)
                    {
                        SweepFailed(logger, ex);
                    }

                    if (!await timer.WaitForNextTickAsync(stoppingToken))
                    {
                        break;
                    }
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
            }
        }

        public override async Task StopAsync(CancellationToken cancellationToken)
        {
            await base.StopAsync(cancellationToken);
            await runtime.DisposeTimersAsync();
            await runtime.WaitForRecoveredTasksAsync(cancellationToken);
        }
    }
}
