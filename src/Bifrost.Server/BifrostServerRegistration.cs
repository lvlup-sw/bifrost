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
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution;
using Bifrost.Server.Sdk;
using Bifrost.Services.Compilation;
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
public static partial class BifrostServerRegistration
{
    /// <summary>The claim type of the grants that an approver holds. The approval grant of a node must be one of them.</summary>
    private const string ApprovalGrantClaimType = "grant";

    /// <summary>The format of a published program. Format 4 is the first portable format, and the only one that the program routes accept.</summary>
    private const int PublishedProgramFormat = 4;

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
            var serverOptions = provider.GetRequiredService<BifrostServerOptions>();
            int totalWorkers = WorkersOf(serverOptions.DefaultPoolCapacity);
            foreach (int poolCapacity in serverOptions.AdditionalPools.Values)
            {
                totalWorkers += WorkersOf(poolCapacity);
            }

            string sized = DurableWorkflowRegistration.SizeConnectionPool(normalized, totalWorkers + 32);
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
            root.MapExplicitlyPublicHealth("/health/live", () => Results.Ok());
            root.MapExplicitlyPublicHealth("/health/ready", () => Ready() ? Results.Ok() : Results.StatusCode(StatusCodes.Status503ServiceUnavailable));
            group = root.MapGroup("");
            group.AddEndpointFilter(async (context, next) =>
            {
                bool settles = drain is not null && context.HttpContext.GetEndpoint()?.Metadata.GetMetadata<SettlesOpenAttempt>() is not null;
                using var activity = settles ? drain?.TryBeginSettlement() : drain?.TryBeginActivity();
                if ((drain is not null && activity is null) || !(settles ? startup is not { Ready: false } : Ready()))
                {
                    return Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
                }

                return await next(context);
            });
        }

        group.MapOperatorRoute("/jobs:start", async (HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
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

        group.MapOperatorRoute("/jobs:start-batch", async (HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.job_start_batch");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants, cachedServerOptions);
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
        });

        group.MapOperatorGetRoute("/jobs/{id:guid}", async (Guid id, HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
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

        group.MapOperatorRoute("/workflows:start-with-deadline", async (HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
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
            catch (ArgumentException invalid)
            {
                return Results.BadRequest(new { error = invalid.Message });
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

        group.MapOperatorRoute("/workflows:start", async (HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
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
            catch (ArgumentException invalid)
            {
                return Results.BadRequest(new { error = invalid.Message });
            }
            catch (DeploymentConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
        });

        group.MapOperatorRoute("/workflows:start-batch", async (HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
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

        group.MapOperatorRoute("/workflows:signal-with-start", async (HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.signal_with_start");
            var (tenant, authFailure) = await AuthorizeTenantAsync(http, tenants);
            if (authFailure is not null)
            {
                return authFailure;
            }

            var request = await ReadRequiredJsonBodyAsync<ServerWorkflowSignalWithStartRequest>(http, cancellationToken);
            if (request is null)
            {
                return Results.BadRequest();
            }

            try
            {
                var snapshot = await runtime.SignalWithStartWorkflowAsync(tenant, request, cancellationToken);
                return Results.Json(snapshot, WireOptions);
            }
            catch (ArgumentException invalid)
            {
                return Results.BadRequest(new { error = invalid.Message });
            }
            catch (DeploymentConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
            catch (InvalidOperationException error)
            {
                return Results.Conflict(new { error = error.Message });
            }
        });

        group.MapOperatorRoute("/workflows:signal", async (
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

        group.MapOperatorGetRoute("/workflows/{workflowName}/{version:int}:query", async (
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

        group.MapOperatorGetRoute("/workflows/{workflowName}/{version:int}:attach", async (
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

        group.MapOperatorRoute("/workflows:pause", async (
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.operator.workflow_pause");
            var (tenant, authFailure) = await AuthorizeOperatorAsync(http, tenants);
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

        group.MapOperatorRoute("/workflows:resume", async (
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.operator.workflow_resume");
            var (tenant, authFailure) = await AuthorizeOperatorAsync(http, tenants);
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

        group.MapOperatorRoute("/workflows:restart", async (
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.operator.workflow_restart");
            var (tenant, authFailure) = await AuthorizeOperatorAsync(http, tenants);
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

        group.MapOperatorRoute("/workflows:migrate", async (
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.operator.workflow_migrate");
            var (tenant, authFailure) = await AuthorizeOperatorAsync(http, tenants);
            if (authFailure is not null)
            {
                return authFailure;
            }

            if (ActorOf(http.User) is not { } actor)
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            var request = await ReadRequiredJsonBodyAsync<RunMigrateRequestV1>(http, cancellationToken);
            if (request is null || string.IsNullOrWhiteSpace(request.WorkflowName) || string.IsNullOrWhiteSpace(request.Scope)
                || !TryDigest(request.TargetDigest, out _) || request.ExpectedGeneration < 1)
            {
                return Results.BadRequest();
            }

            var result = await runtime.MigrateWorkflowAsync(tenant, actor, request, cancellationToken);
            return result.Match(
                resolved => Results.Json(
                    new RunMigrateReceiptV1
                    {
                        RunId = resolved.RunId.ToString("D"),
                        Generation = resolved.Generation,
                        TargetDigest = resolved.TargetDigest!,
                        TargetStep = resolved.TargetStep!,
                    },
                    WireOptions),
                ReviewRefusalResult);
        });

        group.MapOperatorRoute("/workflows:abandon", async (
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.operator.workflow_abandon");
            var (tenant, authFailure) = await AuthorizeOperatorAsync(http, tenants);
            if (authFailure is not null)
            {
                return authFailure;
            }

            if (ActorOf(http.User) is not { } actor)
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            var request = await ReadRequiredJsonBodyAsync<RunAbandonRequestV1>(http, cancellationToken);
            if (request is null || string.IsNullOrWhiteSpace(request.WorkflowName) || string.IsNullOrWhiteSpace(request.Scope)
                || string.IsNullOrWhiteSpace(request.Reason) || request.ExpectedGeneration < 1)
            {
                return Results.BadRequest();
            }

            var result = await runtime.AbandonWorkflowAsync(tenant, actor, request, cancellationToken);
            return result.Match(
                resolved => Results.Json(
                    new RunAbandonReceiptV1
                    {
                        RunId = resolved.RunId.ToString("D"),
                        Generation = resolved.Generation,
                        Disposition = resolved.Replayed ? ServerCommitDispositionV1.Duplicate : ServerCommitDispositionV1.Committed,
                    },
                    WireOptions),
                ReviewRefusalResult);
        });

        group.MapWorkerAuthenticatedPost("/awakeables:create", async (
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

            var request = await ReadRequiredJsonBodyAsync<ServerAwakeableCreateRequest>(http, cancellationToken);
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
                LeaseFenceStatus.StaleLease => Results.StatusCode(StatusCodes.Status409Conflict),
                _ => throw new System.Diagnostics.UnreachableException(),
            };
        });

        group.MapWorkerAuthenticatedPost("/awakeables:resolve", async (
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

            var request = await ReadRequiredJsonBodyAsync<ServerAwakeableResolveRequest>(http, cancellationToken);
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
                LeaseFenceStatus.StaleLease => Results.StatusCode(StatusCodes.Status409Conflict),
                _ => throw new System.Diagnostics.UnreachableException(),
            };
        });

        group.MapWorkerAuthenticatedPost("/awakeables:reject", async (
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

            var request = await ReadRequiredJsonBodyAsync<ServerAwakeableRejectRequest>(http, cancellationToken);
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
                LeaseFenceStatus.StaleLease => Results.StatusCode(StatusCodes.Status409Conflict),
                _ => throw new System.Diagnostics.UnreachableException(),
            };
        });

        MapAttemptCallbacks(group);

        group.MapOperatorRoute("/operations:advance", async (
            HttpContext http, BifrostServerOptions serverOptions, ServerStepStore stepStore, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.callback.operation");
            if (serverOptions.HandlerTransportSigningKey.IsEmpty)
                return Results.StatusCode(StatusCodes.Status403Forbidden);
            var transportFailure = await VerifyHandlerCallbackTransportAsync(http, serverOptions);
            if (transportFailure is not null) return transportFailure;
            var request = await ReadRequiredJsonBodyAsync<OperationCallbackRequestV1>(http, cancellationToken);
            if (request is null) return Results.BadRequest();
            activity?.SetTag("bifrost.operation.transition", request.Transition);
            activity?.SetTag("bifrost.operation.grant", request.GrantId);
            return await stepStore.AdvanceOperationAsync(http.RequestServices, request, cancellationToken);
        });

        group.MapOperatorRoute("/deployments", async (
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

            var request = await ReadRequiredJsonBodyAsync<ServerRegisterDeploymentRequest>(http, cancellationToken);
            if (request is null || request.BaseUri is null)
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

        group.MapOperatorGetRoute("/deployments", async (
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

        group.MapOperatorGetRoute("/deployments/{deploymentId}", async (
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

        group.MapOperatorGetRoute("/deployments/{deploymentId}/drain", async (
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

        group.MapOperatorRoute("/deployments/{deploymentId}:drain", async (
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

        MapProgramRoutes(group);
        MapApprovalRoute(group);
        group.MapDefaultDistributedR14Routes(
            endpoints as IApplicationBuilder,
            normalizedPrefix,
            cachedServerOptions,
            endpoints.ServiceProvider.GetRequiredService<NpgsqlDataSource>(),
            endpoints.ServiceProvider.GetRequiredService<Bifrost.Durable.Workflow.Kernel.BucketEpochDirectoryCache>(),
            escrowCoordinator: null,
            endpoints.ServiceProvider);
        return root;
    }

    /// <summary>
    /// Refuses a program with a node that the server cannot run, with the node in the reason. Activation checks it too,
    /// because another host, or a server of an earlier version, can have stored the program.
    /// </summary>
    /// <param name="program">The compiled program.</param>
    /// <returns>The refusal, or null when the server can run the program.</returns>
    private static IResult? RefuseUnservedProgram(CompiledService program) =>
        ServerDeploymentRegistry.UnservedProgramNode(program) is { } unserved
            ? Results.BadRequest(new { error = "The server cannot run this program: " + unserved })
            : null;

    private static readonly Action<ILogger, string, string, int, string, int, Exception?> TenantLimitNotApplied =
        LoggerMessage.Define<string, string, int, string, int>(
            LogLevel.Warning,
            new EventId(5411, "TenantLimitNotApplied"),
            "The program {Digest} states for its pool {Pool} a perTenantConcurrency of {Stated}. The server does not apply it. In the served pool {ServedPool}, one tenant can run {TenantLimit} steps at the same time.");

    /// <summary>
    /// Logs each pool of a stored program whose <c>perTenantConcurrency</c> the server does not apply. Publish and
    /// activate do it one time for each new commit, so a repeated call logs nothing.
    /// </summary>
    /// <param name="services">The services of the host.</param>
    /// <param name="program">The compiled program, or null when it does not compile.</param>
    private static void ReportUnappliedTenantLimits(IServiceProvider services, CompiledService? program)
    {
        if (program is null)
        {
            return;
        }

        var logger = services.GetService<ILoggerFactory>()?.CreateLogger("Bifrost.Server.Programs") ?? NullLogger.Instance;
        foreach (var (pool, stated, servedPool, tenantLimit) in services.GetRequiredService<ServerWorkflowRuntime>().UnappliedTenantLimits(program))
        {
            TenantLimitNotApplied(logger, program.Digest, pool, stated, servedPool, tenantLimit, null);
        }
    }

    /// <summary>
    /// Maps the program routes (DR-9): publish, activate and retire. Each route needs an authenticated actor, and the
    /// program registry asks <see cref="BifrostServerOptions.ProgramAuthorizationPolicy"/>. Without that policy each
    /// route answers 403 and stores nothing. Publish and activate refuse a program with a node that the server cannot run.
    /// </summary>
    private static void MapProgramRoutes(RouteGroupBuilder group)
    {
        group.MapOperatorRoute("/programs:publish", async (
            HttpContext http,
            ProgramRegistry programs,
            ServerProgramPlanner planner,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.program.publish");
            var (principal, failure) = await AuthorizeActorAsync(http, tenants, policy: null);
            if (failure is not null)
            {
                return failure;
            }

            var request = await ReadRequiredJsonBodyAsync<ProgramPublishRequestV1>(http, cancellationToken);
            if (request is null || request.Format != PublishedProgramFormat || string.IsNullOrEmpty(request.Document))
            {
                return Results.BadRequest();
            }

            byte[] document = Encoding.UTF8.GetBytes(request.Document);
            if (!string.Equals(Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(document)), request.Digest, StringComparison.Ordinal))
            {
                return Results.BadRequest(new { error = "The digest is not the SHA-256 of the UTF-8 bytes of the document." });
            }

            var candidate = await programs.AllowsAsync(principal!, ProgramRegistryOperation.Publish, cancellationToken)
                ? ProgramRegistry.CompileProgram(document)
                : null;
            if (candidate is not null && RefuseUnservedProgram(candidate) is { } refusal)
            {
                return refusal;
            }

            var outcome = await programs.PublishAsync(principal!, document, proved: null, cancellationToken);
            planner.Invalidate(principal!.TenantId);
            return outcome.Match(
                published: stored =>
                {
                    ReportUnappliedTenantLimits(http.RequestServices, candidate);
                    return Results.Json(PublishReceipt(stored, ServerCommitDispositionV1.Committed), WireOptions, statusCode: StatusCodes.Status201Created);
                },
                duplicate: stored => Results.Json(PublishReceipt(stored, ServerCommitDispositionV1.Duplicate), WireOptions),
                invalid: reason => Results.BadRequest(new { error = reason }),
                overByteLimit: _ => Results.Json(new { error = "The tenant has no room for the bytes of this program." }, WireOptions, statusCode: StatusCodes.Status413PayloadTooLarge),
                overRateLimit: _ => Results.Json(new { error = "The tenant published too many programs in the rate window." }, WireOptions, statusCode: StatusCodes.Status429TooManyRequests),
                forbidden: static () => Results.StatusCode(StatusCodes.Status403Forbidden));
        });

        group.MapOperatorRoute("/programs:activate", async (
            HttpContext http,
            ProgramRegistry programs,
            ServerProgramPlanner planner,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.program.activate");
            var (principal, failure) = await AuthorizeActorAsync(http, tenants, policy: null);
            if (failure is not null)
            {
                return failure;
            }

            var request = await ReadRequiredJsonBodyAsync<ProgramActivateRequestV1>(http, cancellationToken);
            Guid expected = Guid.Empty;
            if (request is null ||
                request.ServiceSchema is null ||
                string.IsNullOrWhiteSpace(request.ServiceKey) ||
                !TryDigest(request.Digest, out var digest) ||
                (request.ExpectedActivationId is { } expectedText && !Guid.TryParse(expectedText, out expected)))
            {
                return Results.BadRequest();
            }

            if (!await programs.AllowsAsync(principal!, ProgramRegistryOperation.Activate, cancellationToken))
            {
                return Results.StatusCode(StatusCodes.Status403Forbidden);
            }

            var service = new ProgramService(request.ServiceSchema, request.ServiceKey);
            var view = await programs.ReadCatalogAsync(principal!.TenantId, service, [digest.Value], held: null, cancellationToken);
            var target = view.Programs.FirstOrDefault(entry => entry.Digest == digest && entry.Bytes is not null);
            if (target is null)
            {
                return Results.NotFound();
            }

            var active = view.Active;
            bool expectedHolds = request.ExpectedActivationId is null
                ? active is null
                : active?.ActivationId is { } activeId && Guid.TryParse(activeId, out var activeGuid) && activeGuid == expected;
            bool repeat = active is not null && active.Digest == digest && (request.ExpectedActivationId is null || expectedHolds);
            if (!repeat && !expectedHolds)
            {
                return Results.Conflict(new { error = "The active program of the service is not the one that the request expects." });
            }

            var program = ProgramRegistry.CompileProgram(target.Bytes!)
                ?? throw new InvalidOperationException($"The stored program '{digest}' does not compile.");
            if (RefuseUnservedProgram(program) is { } refusal)
            {
                return refusal;
            }

            string activationId = repeat && active!.ActivationId is { } held ? held : Guid.NewGuid().ToString("D");
            string? expectedActivationId = request.ExpectedActivationId is null
                ? active?.ActivationId
                : active?.ActivationId ?? expected.ToString("D");
            var command = ProgramActivation.For(service, program, activationId, active?.Digest, expectedActivationId);
            var outcome = await programs.ActivateAsync(principal, command, cancellationToken);
            planner.Invalidate(principal.TenantId);
            return outcome.Match(
                activated: pointer =>
                {
                    ReportUnappliedTenantLimits(http.RequestServices, program);
                    return Results.Json(ActivationReceipt(pointer, active?.ActivationId), WireOptions);
                },
                duplicate: pointer => Results.Json(ActivationReceipt(pointer, previous: null), WireOptions),
                conflict: static _ => Results.Conflict(new { error = "Another activation changed the service first." }),
                notFound: static () => Results.NotFound(),
                retired: static () => Results.Conflict(new { error = "The program is retired." }),
                nameOwned: owner => Results.Conflict(new { error = $"The workflow '{owner.WorkflowName}' belongs to the service '{owner.Owner.Schema}/{owner.Owner.Key}'." }),
                forbidden: static () => Results.StatusCode(StatusCodes.Status403Forbidden));
        });

        group.MapOperatorRoute("/adapters:publish", async (
            HttpContext http,
            ProgramRegistry programs,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.program.publish_adapter");
            var (principal, failure) = await AuthorizeActorAsync(http, tenants, policy: null);
            if (failure is not null)
            {
                return failure;
            }

            using var body = new MemoryStream();
            await http.Request.Body.CopyToAsync(body, cancellationToken);
            if (SchemaAdapterDocument.Canonicalize(body.GetBuffer().AsSpan(0, (int)body.Length)) is not { } canonical
                || AdapterEnds(canonical) is not { } ends)
            {
                return Results.BadRequest();
            }

            var outcome = await programs.PublishAdapterAsync(principal!, canonical, shapes: null, cancellationToken);
            return outcome.Match(
                published: _ => Results.Json(AdapterReceipt(ends, ServerCommitDispositionV1.Committed), WireOptions, statusCode: StatusCodes.Status201Created),
                duplicate: _ => Results.Json(AdapterReceipt(ends, ServerCommitDispositionV1.Duplicate), WireOptions),
                invalid: reason => Results.BadRequest(new { error = reason }),
                conflict: static () => Results.Conflict(new { error = "The tenant has another adapter between these two schemas." }),
                forbidden: static () => Results.StatusCode(StatusCodes.Status403Forbidden));
        });

        group.MapOperatorRoute("/programs:retire", async (
            HttpContext http,
            ProgramRegistry programs,
            ServerProgramPlanner planner,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.program.retire");
            var (principal, failure) = await AuthorizeActorAsync(http, tenants, policy: null);
            if (failure is not null)
            {
                return failure;
            }

            var request = await ReadRequiredJsonBodyAsync<ProgramRetireRequestV1>(http, cancellationToken);
            if (request is null || !TryDigest(request.Digest, out var digest))
            {
                return Results.BadRequest();
            }

            var outcome = await programs.RetireAsync(principal!, digest, cancellationToken);
            planner.Invalidate(principal!.TenantId);
            return outcome.Match(
                retired: static _ => Results.NoContent(),
                duplicate: static _ => Results.NoContent(),
                notFound: static () => Results.NotFound(),
                active: static () => Results.Conflict(new { error = "The program is active. Activate another program first." }),
                forbidden: static () => Results.StatusCode(StatusCodes.Status403Forbidden));
        });
    }

    /// <summary>Gives the receipt of an adapter publication.</summary>
    private static SchemaAdapterReceiptV1 AdapterReceipt((ServiceSchemaReferenceV4 Source, ServiceSchemaReferenceV4 Target) ends, ServerCommitDispositionV1 disposition) =>
        new() { Source = ends.Source, Target = ends.Target, Disposition = disposition };

    /// <summary>
    /// Reads the two schema references of an adapter body (<c>SchemaAdapterPublishRequestV1</c>) for its receipt. The
    /// registry checks the closed contract of the whole document; this read only needs the two references.
    /// </summary>
    /// <returns>The source and the target, or null when the body has no such members.</returns>
    private static (ServiceSchemaReferenceV4 Source, ServiceSchemaReferenceV4 Target)? AdapterEnds(byte[] canonical)
    {
        try
        {
            using var document = JsonDocument.Parse(canonical);
            var root = document.RootElement;
            return root.ValueKind == JsonValueKind.Object
                && root.TryGetProperty("source", out var source) && root.TryGetProperty("target", out var target)
                && root.TryGetProperty("expression", out _)
                && source.Deserialize<ServiceSchemaReferenceV4>(WireOptions) is { } from
                && target.Deserialize<ServiceSchemaReferenceV4>(WireOptions) is { } to
                ? (from, to)
                : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// Gives the answer of a refused migration or abandon: 404 for no run or no program, 403 for no grant, 422 for a
    /// run migration that the target does not declare or that fails, 400 for a command that cannot be stored, and 409
    /// for a claim that no longer holds.
    /// </summary>
    private static IResult ReviewRefusalResult(DurableReviewRefusal refusal) => refusal.Kind switch
    {
        DurableReviewRefusalKind.NotFound => Results.NotFound(new { error = refusal.Reason }),
        DurableReviewRefusalKind.Forbidden => Results.StatusCode(StatusCodes.Status403Forbidden),
        DurableReviewRefusalKind.NoMigration or DurableReviewRefusalKind.MigrationFailed =>
            Results.Json(new { error = refusal.Reason }, WireOptions, statusCode: StatusCodes.Status422UnprocessableEntity),
        DurableReviewRefusalKind.Invalid => Results.BadRequest(new { error = refusal.Reason }),
        DurableReviewRefusalKind.NotInReview or DurableReviewRefusalKind.Stale or DurableReviewRefusalKind.Superseded
            or DurableReviewRefusalKind.Busy or DurableReviewRefusalKind.Conflict => Results.Conflict(new { error = refusal.Reason }),
        _ => Results.Conflict(new { error = refusal.Reason }),
    };

    /// <summary>
    /// Maps the approval route (DR-12): <c>POST /approvals/{approvalId}/decisions</c>. The actor and the grants come
    /// from the principal, and the tenant check is part of the route: an approval of another tenant is not found. The
    /// same decision id with the same outcome returns the first receipt, and with another outcome is a conflict (U-17).
    /// A decision that the server cannot store now, because another transaction holds the run or the worker does not
    /// evaluate it, is a conflict as on the signal route, and the caller sends it again.
    /// </summary>
    private static void MapApprovalRoute(RouteGroupBuilder group)
    {
        group.MapOperatorRoute("/approvals/{approvalId:guid}/decisions", async (
            Guid approvalId,
            HttpContext http,
            ServerWorkflowRuntime runtime,
            BifrostServerOptions serverOptions,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.approval_decide");
            string? policy = string.IsNullOrWhiteSpace(serverOptions.ApprovalAuthorizationPolicy)
                ? serverOptions.AuthorizationPolicy
                : serverOptions.ApprovalAuthorizationPolicy;
            var (principal, failure) = await AuthorizeActorAsync(http, tenants, policy);
            if (failure is not null)
            {
                return failure;
            }

            var request = await ReadRequiredJsonBodyAsync<ApprovalDecisionRequestV1>(http, cancellationToken);
            if (request is null || !Guid.TryParse(request.DecisionId, out Guid decisionId) || decisionId == Guid.Empty)
            {
                return Results.BadRequest();
            }

            bool approved = request.Outcome == ApprovalOutcomeV1.Approved;
            ServerApprovalDecision decision;
            try
            {
                decision = await runtime.DecideTenantApprovalAsync(
                    principal!.TenantId, approvalId, decisionId, principal.ActorId, approved, GrantsOf(http.User), cancellationToken);
            }
            catch (InvalidOperationException error)
            {
                return Results.Conflict(new { error = error.Message });
            }

            return decision.Match(
                committed: approval => Results.Json(ApprovalReceipt(approval, request.Outcome, ServerCommitDispositionV1.Committed), WireOptions),
                replayed: approval => Results.Json(ApprovalReceipt(approval, request.Outcome, ServerCommitDispositionV1.Duplicate), WireOptions),
                conflict: static approval => Results.Conflict(new { error = $"The approval is no longer pending: '{approval?.Status ?? "Closed"}'." }),
                notFound: static () => Results.NotFound(),
                forbidden: static () => Results.StatusCode(StatusCodes.Status403Forbidden));
        });
    }

    private static bool TryDigest(string? text, out ProgramDigest digest)
    {
        bool valid = text is { Length: 64 } && text.All(static c => c is (>= '0' and <= '9') or (>= 'a' and <= 'f'));
        digest = valid ? ProgramDigest.From(text!) : default;
        return valid;
    }

    private static ProgramPublishReceiptV1 PublishReceipt(ProgramPublishOutcome.Stored stored, ServerCommitDispositionV1 disposition) => new()
    {
        Digest = stored.Digest.Value,
        Disposition = disposition,
        UnprovedActions = [.. stored.UnprovedActions],
    };

    private static ProgramActivationReceiptV1 ActivationReceipt(ProgramActivationOutcome.Pointer pointer, string? previous) => new()
    {
        ActivationId = pointer.ActivationId,
        Digest = pointer.Digest.Value,
        PreviousActivationId = previous,
    };

    private static ApprovalDecisionReceiptV1 ApprovalReceipt(WorkflowInspectedApproval approval, ApprovalOutcomeV1 outcome, ServerCommitDispositionV1 disposition) => new()
    {
        ApprovalId = approval.CursorId.ToString("D"),
        DecisionId = (approval.DecisionId ?? Guid.Empty).ToString("D"),
        RunId = approval.RunId.ToString("D"),
        Outcome = outcome,
        Disposition = disposition,
        Generation = approval.Generation,
    };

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
        services.AddSingleton(provider => HandlerAddressAllowlist.Create(
            options,
            provider.GetService<IHostEnvironment>()?.IsDevelopment() == true));
        services.AddSingleton(_ => new ServerHandlerEndpointRegistry(options.DefaultHandlerBaseUri));
        services.TryAddSingleton<IServerHandlerEndpointResolver>(provider => provider.GetRequiredService<ServerHandlerEndpointRegistry>());
        services.TryAddSingleton<IBifrostTenantContextAccessor, HttpContextBifrostTenantContextAccessor>();
        services.TryAddSingleton(provider => new ProgramRegistry(
            dataSourceResolver(provider),
            ProgramPolicyOf(options, provider.GetRequiredService<IHttpContextAccessor>()),
            provider.GetService<ProgramPublicationLimits>()));
        services.TryAddSingleton(provider => new ServerProgramPlanner(
            provider.GetRequiredService<ProgramRegistry>(),
            provider.GetService<TimeProvider>()));

        services.AddSingleton(provider => new ServerStepStore(
            dataSourceResolver(provider),
            provider.GetRequiredService<ServerLeaseTokenCodec>(),
            provider.GetService<TimeProvider>()));

        services.AddSingleton(provider =>
        {
            var clock = provider.GetService<TimeProvider>();
            var clients = CreateStripedHandlerClients(options, clock, provider.GetRequiredService<HandlerAddressAllowlist>());
            bool allowDuplexSessions = options.HandlerTransportSigningKey.IsEmpty &&
                options.HandlerHttpMessageHandlerFactory is null;
            return new HttpStepExecutor(
                clients,
                ownsHttpClient: true,
                provider.GetRequiredService<IServerHandlerEndpointResolver>(),
                provider.GetRequiredService<ServerStepStore>(),
                provider.GetRequiredService<ServerLeaseTokenCodec>(),
                allowDuplexSessions)
            {
                FetchHandler = options.FetchHandler,
                FetchTimeout = options.HandlerUnaryTimeout,
                Logger = provider.GetService<ILoggerFactory>()?.CreateLogger<HttpStepExecutor>() ?? (ILogger)NullLogger.Instance,
                SessionClock = clock ?? TimeProvider.System,
                StepSessionMaxAge = options.StepSessionMaxAge,
            };
        });
        services.Replace(ServiceDescriptor.Singleton<IStepExecutor>(provider => provider.GetRequiredService<HttpStepExecutor>()));

        services.AddSingleton(provider =>
        {
            var clock = provider.GetService<TimeProvider>();
            var clients = CreateStripedHandlerClients(options, clock, provider.GetRequiredService<HandlerAddressAllowlist>());
            return new HttpRemoteContinuationBindings(
                clients,
                ownsHttpClient: true,
                provider.GetRequiredService<IServerHandlerEndpointResolver>(),
                options.MaxBindingBatchSize,
                options.HandlerUnaryTimeout);
        });

        services.AddSingleton(provider =>
        {
            var client = CreateHandlerClient(
                options,
                provider.GetService<TimeProvider>(),
                provider.GetRequiredService<HandlerAddressAllowlist>());
            return new ServerDeploymentRegistry(
                dataSourceResolver(provider),
                provider.GetRequiredService<ServerHandlerEndpointRegistry>(),
                provider.GetRequiredService<HttpRemoteContinuationBindings>(),
                client,
                ownsClient: true,
                options.HandlerUnaryTimeout)
            {
                FetchHandler = options.FetchHandler,
                DiscoveryClock = provider.GetService<TimeProvider>() ?? TimeProvider.System,
                Logger = provider.GetService<ILoggerFactory>()?.CreateLogger<ServerDeploymentRegistry>() ?? (ILogger)NullLogger.Instance,
                Programs = provider.GetRequiredService<ServerProgramPlanner>(),
            };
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

        int workerCount = WorkersOf(cap);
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

        string[] additionalPools = RegisterAdditionalPoolDispatchers(services, options, dataSourceResolver);

        services.AddSingleton(provider =>
        {
            if (!options.EnableBackgroundRecovery)
            {
                throw new InvalidOperationException("On-demand hosting needs server background recovery.");
            }

            if (options.PeerDomainEndpoints.Count != 0)
            {
                throw new InvalidOperationException("On-demand hosting requires one database. Keep cross-domain relay hosts resident.");
            }

            var startup = provider.GetKeyedService<DeferredPoolStartup>(options.DefaultPool);
            var runtime = provider.GetRequiredService<ServerWorkflowRuntime>();
            return new WorkflowWakeScope(dataSourceResolver(provider), string.Empty,
                runtime.WakePools, [],
                () => startup is not { Ready: false } && !runtime.HasActiveRecovery && runtime.IsTimedSweepQuiescent,
                CheckpointGrace: runtime.CheckpointGrace);
        });
        services.AddSingleton(provider => new ServerWorkflowStore.DirectClaimSession(dataSourceResolver(provider)));

        services.TryAddSingleton<Bifrost.Durable.Workflow.Kernel.BucketEpochDirectoryCache>();
        services.AddSingleton(provider =>
        {
            var runtime = new ServerWorkflowRuntime(
                dataSourceResolver(provider),
                options,
                provider.GetRequiredService<HttpStepExecutor>(),
                provider.GetRequiredService<HttpRemoteContinuationBindings>(),
                provider.GetRequiredKeyedService<PostgresWorkDispatcher>(options.DefaultPool),
                provider.GetRequiredService<ServerDeploymentRegistry>(),
                provider.GetRequiredService<ServerWorkflowStore.DirectClaimSession>(),
                provider.GetService<TimeProvider>(),
                additionalPools.ToDictionary(static pool => pool, pool => provider.GetRequiredKeyedService<PostgresWorkDispatcher>(pool), StringComparer.Ordinal))
            {
                Drain = provider.GetService<DurableWorkerDrain>(),
                Programs = provider.GetRequiredService<ServerProgramPlanner>(),
                Logger = provider.GetService<ILoggerFactory>()?.CreateLogger<ServerWorkflowRuntime>() ?? (ILogger)NullLogger.Instance,
            };
            runtime.AttachBucketDirectoryCache(provider.GetRequiredService<Bifrost.Durable.Workflow.Kernel.BucketEpochDirectoryCache>());
            return runtime;
        });

        services.AddSingleton<IHostedService>(static provider => new OpenAttemptDrain(provider.GetService<DurableWorkerDrain>()));
        services.AddSingleton<IHostedService>(provider => new ServerRecoverySweeperHostedService(
                provider.GetRequiredService<ServerWorkflowRuntime>(),
                options,
                provider.GetKeyedService<DeferredPoolStartup>(options.DefaultPool),
                provider.GetService<DurableWorkerDrain>(),
                provider.GetService<ILoggerFactory>()?.CreateLogger("Bifrost.Server.Recovery") ?? NullLogger.Instance));

        services.TryAddSingleton(provider =>
        {
            byte[] key = options.EscrowAuthKey.IsEmpty
                ? System.Security.Cryptography.HMACSHA256.HashData(
                    ResolveValidatedSigningKey(provider, options).Span,
                    "bifrost-escrow-auth-v1"u8)
                : options.EscrowAuthKey.ToArray();
            return new Bifrost.Durable.Workflow.Kernel.CapacityEscrowCoordinator(key);
        });
        services.TryAddSingleton(provider =>
        {
            HttpMessageHandler handler;
            if (options.R14RelayHttpMessageHandlerFactory is not null)
            {
                handler = options.R14RelayHttpMessageHandlerFactory();
                for (HttpMessageHandler? current = handler; current is not null; current = (current as DelegatingHandler)?.InnerHandler)
                {
                    switch (current)
                    {
                        case SocketsHttpHandler { AllowAutoRedirect: true } custom:
                            custom.AllowAutoRedirect = false;
                            break;
                        case HttpClientHandler { AllowAutoRedirect: true } custom:
                            custom.AllowAutoRedirect = false;
                            break;
                    }
                }
            }
            else
            {
                handler = new SocketsHttpHandler { AllowAutoRedirect = false, EnableMultipleHttp2Connections = true };
            }

            var client = Http2RelayClient.CreateClient(handler, disposeHandler: true);
            return new CrossDomainHttpRelayClient(
                client,
                ownsClient: true,
                provider.GetService<Bifrost.Durable.Workflow.Kernel.CapacityEscrowCoordinator>());
        });
        if (options.EnableBackgroundR14Relays)
        {
            services.AddSingleton(provider =>
            {
                var runtime = provider.GetRequiredService<ServerWorkflowRuntime>();
                var relay = new CrossDomainRelayHostedService(
                    dataSourceResolver(provider),
                    options,
                    provider.GetRequiredService<CrossDomainHttpRelayClient>(),
                    runtime,
                    provider.GetService<ILoggerFactory>()?.CreateLogger("Bifrost.Server.CrossDomainRelay") ?? NullLogger.Instance);
                runtime.CrossDomainRelayWake = relay.Pulse;
                return relay;
            });
            services.AddSingleton<IHostedService>(provider => provider.GetRequiredService<CrossDomainRelayHostedService>());
            services.AddSingleton(provider => new CapacityEscrowOutboxHostedService(
                dataSourceResolver(provider),
                options,
                provider.GetRequiredService<CrossDomainHttpRelayClient>(),
                provider.GetRequiredService<Bifrost.Durable.Workflow.Kernel.BucketEpochDirectoryCache>(),
                provider.GetRequiredService<Bifrost.Durable.Workflow.Kernel.CapacityEscrowCoordinator>(),
                provider.GetService<IPoolWakeNotifier>(),
                provider.GetService<ILoggerFactory>()?.CreateLogger("Bifrost.Server.CapacityEscrowRelay") ?? NullLogger.Instance));
            services.AddSingleton<IHostedService>(provider => provider.GetRequiredService<CapacityEscrowOutboxHostedService>());
        }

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

    /// <summary>
    /// Gives the number of handlers that a pool runs at the same time: its capacity, up to 128. The dispatcher of each
    /// pool and the connection pool of the server are sized from it.
    /// </summary>
    private static int WorkersOf(int capacity) => Math.Clamp(capacity, 1, 128);

    /// <summary>
    /// Registers one dispatcher for each pool of <see cref="BifrostServerOptions.AdditionalPools"/> (DR-12). Each one
    /// runs the steps of its pool with its own capacity, through <see cref="ServerWorkflowRuntime.ExecutePoolGrantAsync"/>.
    /// </summary>
    /// <returns>The names of the pools, in name order.</returns>
    /// <exception cref="ArgumentException">A pool has the name of the default pool.</exception>
    private static string[] RegisterAdditionalPoolDispatchers(
        IServiceCollection services,
        BifrostServerOptions options,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceResolver)
    {
        string[] pools = [.. options.AdditionalPools.Keys.Order(StringComparer.Ordinal)];
        foreach (string pool in pools)
        {
            if (string.Equals(pool, options.DefaultPool, StringComparison.Ordinal))
            {
                throw new ArgumentException($"The pool '{pool}' is the default pool. Add only other pools.", nameof(options));
            }

            int capacity = options.AdditionalPools[pool];
            int workers = WorkersOf(capacity);
            if (options.DeferredStartupSystemIdentifier is not null)
            {
                services.AddKeyedSingleton<DeferredPoolStartup>(pool, (provider, _) =>
                    provider.GetRequiredKeyedService<DeferredPoolStartup>(options.DefaultPool));
            }

            services.AddBifrostSingletonPostgresWorkDispatcher(
                pool,
                new AllocationLimits { Pool = capacity, PerTenant = capacity, FirstInFirstOut = true },
                provider =>
                {
                    ServerWorkflowRuntime? cachedRuntime = null;
                    return (grant, ct) => (cachedRuntime ??= provider.GetRequiredService<ServerWorkflowRuntime>()).ExecutePoolGrantAsync(pool, grant, ct);
                },
                dataSourceResolver,
                dispatcherOptions =>
                {
                    dispatcherOptions.RequireCommittedLease = true;
                    dispatcherOptions.ExcludedRecoveryScopePrefix = ServerWorkflowRuntime.WorkflowScopePrefix;
                    dispatcherOptions.WorkerCount = workers;
                    dispatcherOptions.PrefetchPerWorker = Math.Max(1, (capacity / workers) - 1);
                    dispatcherOptions.LeaseDuration = options.StepLeaseDuration;
                });
        }

        return pools;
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

    /// <summary>
    /// Authorizes an operator route: <see cref="BifrostServerOptions.OperatorAuthorizationPolicy"/> when it is set,
    /// and <see cref="BifrostServerOptions.AuthorizationPolicy"/> otherwise.
    /// </summary>
    private static ValueTask<(string Tenant, IResult? Failure)> AuthorizeOperatorAsync(
        HttpContext http,
        IBifrostTenantContextAccessor tenants)
    {
        var serverOptions = http.RequestServices.GetRequiredService<BifrostServerOptions>();
        string? policy = string.IsNullOrWhiteSpace(serverOptions.OperatorAuthorizationPolicy)
            ? serverOptions.AuthorizationPolicy
            : serverOptions.OperatorAuthorizationPolicy;
        return string.IsNullOrWhiteSpace(policy)
            ? new ValueTask<(string Tenant, IResult? Failure)>(EvaluateTenantVerdict(tenants))
            : AuthorizeTenantWithPolicyAsync(http, tenants, policy);
    }

    /// <summary>
    /// Authorizes a caller that acts as itself: an approver or a publisher. The caller must be authenticated, because
    /// the actor of the decision comes from the principal and never from the body. When <paramref name="policy"/> is
    /// set, the caller must also satisfy it. The tenant comes from the tenant accessor.
    /// </summary>
    /// <returns>The principal, or the failure: 401 for no authenticated actor, 403 for a refused policy or tenant.</returns>
    private static async ValueTask<(RemoteJobPrincipal? Principal, IResult? Failure)> AuthorizeActorAsync(
        HttpContext http,
        IBifrostTenantContextAccessor tenants,
        string? policy)
    {
        string? actor = ActorOf(http.User);
        if (actor is null)
        {
            return (null, Results.StatusCode(StatusCodes.Status401Unauthorized));
        }

        var (tenant, failure) = string.IsNullOrWhiteSpace(policy)
            ? EvaluateTenantVerdict(tenants)
            : await AuthorizeTenantWithPolicyAsync(http, tenants, policy);
        return failure is not null
            ? (null, failure)
            : (new RemoteJobPrincipal { TenantId = tenant, ActorId = actor }, null);
    }

    /// <summary>Gives the actor of an authenticated principal: its name identifier, or else its name. Null when no identity is authenticated.</summary>
    private static string? ActorOf(System.Security.Claims.ClaimsPrincipal user)
    {
        foreach (var identity in user.Identities)
        {
            if (!identity.IsAuthenticated)
            {
                continue;
            }

            string? actor = identity.FindFirst(System.Security.Claims.ClaimTypes.NameIdentifier)?.Value ?? identity.Name;
            if (!string.IsNullOrWhiteSpace(actor))
            {
                return actor;
            }
        }

        return null;
    }

    /// <summary>Gives the <c>grant</c> claims of the authenticated identities of a principal.</summary>
    private static HashSet<string> GrantsOf(System.Security.Claims.ClaimsPrincipal user) =>
        user.Identities
            .Where(static identity => identity.IsAuthenticated)
            .SelectMany(static identity => identity.FindAll(ApprovalGrantClaimType))
            .Select(static claim => claim.Value)
            .ToHashSet(StringComparer.Ordinal);

    /// <summary>
    /// Makes the publication policy of the program registry from <see cref="BifrostServerOptions.ProgramAuthorizationPolicy"/>.
    /// Null when the option is not set: the registry then refuses every write, so the program routes fail closed (DR-9).
    /// The policy is evaluated for the principal of the current request, with the name of the operation as its resource.
    /// </summary>
    private static AuthorizeProgramOperation? ProgramPolicyOf(BifrostServerOptions options, IHttpContextAccessor requests)
    {
        if (string.IsNullOrWhiteSpace(options.ProgramAuthorizationPolicy))
        {
            return null;
        }

        string policy = options.ProgramAuthorizationPolicy;
        return async (principal, operation, _) =>
        {
            if (requests.HttpContext is not { } http || !string.Equals(ActorOf(http.User), principal.ActorId, StringComparison.Ordinal))
            {
                return false;
            }

            var authorization = http.RequestServices.GetService<IAuthorizationService>()
                ?? throw new InvalidOperationException("BifrostServerOptions.ProgramAuthorizationPolicy requires ASP.NET Core authorization services.");
            return (await authorization.AuthorizeAsync(http.User, operation.ToString(), policy)).Succeeded;
        };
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

    // An attempt that started before the drain can still record its memo and the result of an effect that it ran.
    // A new effect permit is new work, so the drain refuses it.
    private sealed class SettlesOpenAttempt;

    // The web server stops before the dispatchers, because the host adds it last. Hold the stop of every service until
    // the open attempts end, so their callbacks still reach this host.
    private sealed class OpenAttemptDrain(DurableWorkerDrain? drain) : IHostedLifecycleService
    {
        public Task StartingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken) =>
            drain?.DrainActivitiesAsync(cancellationToken) ?? Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private static void MapAttemptCallbacks(RouteGroupBuilder group)
    {
        group.MapWorkerAuthenticatedPost("/memos:write", async (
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

            var request = await ReadRequiredJsonBodyAsync<ServerMemoWriteRequest>(http, cancellationToken);
            if (request is null)
            {
                return Results.BadRequest();
            }

            if (!stepStore.AdmitsCallback(http.Request.QueryString.Value, http.Request.Query.ContainsKey("binding"),
                request.Tenant, request.LeaseToken))
                return Results.StatusCode(StatusCodes.Status403Forbidden);

            var (status, stored, storedSchemaId) = await stepStore.WriteFencedMemoAsync(request, cancellationToken);
            return status switch
            {
                LeaseFenceStatus.Applied => Results.Json(new { value = stored, schemaId = storedSchemaId }, WireOptions),
                LeaseFenceStatus.Unauthorized => Results.StatusCode(StatusCodes.Status401Unauthorized),
                LeaseFenceStatus.Forbidden => Results.StatusCode(StatusCodes.Status403Forbidden),
                LeaseFenceStatus.StaleLease => Results.StatusCode(StatusCodes.Status409Conflict),
                _ => throw new System.Diagnostics.UnreachableException(),
            };
        }).WithMetadata(new SettlesOpenAttempt());

        group.MapWorkerAuthenticatedPost("/effects:authorize", async (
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

            var request = await ReadRequiredJsonBodyAsync<EffectAuthorizeRequestV1>(http, cancellationToken);
            if (request is null)
            {
                return Results.BadRequest();
            }

            if (!stepStore.AdmitsCallback(http.Request.QueryString.Value, http.Request.Query.ContainsKey("binding"),
                request.Tenant, request.LeaseToken))
                return Results.StatusCode(StatusCodes.Status403Forbidden);

            var (status, response) = await stepStore.AuthorizeEffectAsync(request, cancellationToken);
            return status switch
            {
                LeaseFenceStatus.Applied => Results.Json(response, WireOptions),
                LeaseFenceStatus.Unauthorized => Results.StatusCode(StatusCodes.Status401Unauthorized),
                LeaseFenceStatus.Forbidden => Results.StatusCode(StatusCodes.Status403Forbidden),
                LeaseFenceStatus.StaleLease => Results.StatusCode(StatusCodes.Status409Conflict),
                _ => throw new System.Diagnostics.UnreachableException(),
            };
        });

        group.MapWorkerAuthenticatedPost("/effects:observe", async (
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

            var request = await ReadRequiredJsonBodyAsync<EffectObserveRequestV1>(http, cancellationToken);
            if (request is null)
            {
                return Results.BadRequest();
            }

            if (!stepStore.AdmitsCallback(http.Request.QueryString.Value, http.Request.Query.ContainsKey("binding"),
                request.Tenant, request.LeaseToken))
                return Results.StatusCode(StatusCodes.Status403Forbidden);

            var (status, response) = await stepStore.ObserveEffectAsync(request, cancellationToken);
            return status switch
            {
                LeaseFenceStatus.Applied => Results.Json(response, WireOptions),
                LeaseFenceStatus.Unauthorized => Results.StatusCode(StatusCodes.Status401Unauthorized),
                LeaseFenceStatus.Forbidden => Results.StatusCode(StatusCodes.Status403Forbidden),
                LeaseFenceStatus.StaleLease => Results.StatusCode(StatusCodes.Status409Conflict),
                _ => throw new System.Diagnostics.UnreachableException(),
            };
        }).WithMetadata(new SettlesOpenAttempt());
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
                if (options.FetchHandler is not null)
                {
                    var buffer = new byte[16_384];
                    int count;
                    while ((count = await http.Request.Body.ReadAsync(buffer.AsMemory(), http.RequestAborted)) > 0)
                    {
                        if (ms.Length + count > FetchHandlerBinding.MaxBytes)
                            return Results.StatusCode(StatusCodes.Status413PayloadTooLarge);
                        await ms.WriteAsync(buffer.AsMemory(0, count), http.RequestAborted);
                    }
                }
                else
                {
                    await http.Request.Body.CopyToAsync(ms, http.RequestAborted);
                }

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
            string? keyIdHeader = http.Request.Headers[BifrostHandlerTransportSecurity.KeyIdHeaderName].ToString();
            bool valid = BifrostHandlerTransportSecurity.TrySelectVerificationKey(
                    options.HandlerTransportSigningKey,
                    options.HandlerTransportSigningKeyId,
                    (IReadOnlyDictionary<string, ReadOnlyMemory<byte>>)options.HandlerTransportVerificationKeys,
                    keyIdHeader,
                    out var verificationKey) &&
                BifrostHandlerTransportSecurity.TryVerifySignature(
                    verificationKey.Span,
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

    private static HttpClient[] CreateStripedHandlerClients(
        BifrostServerOptions options,
        TimeProvider? timeProvider,
        HandlerAddressAllowlist allowlist) =>
        [CreateHandlerClient(options, timeProvider, allowlist)];

    /// <summary>
    /// Builds a server-to-worker HTTP/2 client. Redirects are off, so a worker cannot send the server to another address.
    /// Mutual TLS uses the same handler as plain HTTP/2, so step sessions stay available with it. When the allowlist is
    /// restricted, the outermost handler refuses an address outside it before any connection opens.
    /// </summary>
    private static HttpClient CreateHandlerClient(
        BifrostServerOptions options,
        TimeProvider? timeProvider,
        HandlerAddressAllowlist allowlist)
    {
        HttpMessageHandler handler;
        if (options.HandlerHttpMessageHandlerFactory is not null)
        {
            handler = options.HandlerHttpMessageHandlerFactory();
            for (HttpMessageHandler? current = handler; current is not null; current = (current as DelegatingHandler)?.InnerHandler)
            {
                switch (current)
                {
                    case SocketsHttpHandler { AllowAutoRedirect: true } custom:
                        custom.AllowAutoRedirect = false;
                        break;
                    case HttpClientHandler { AllowAutoRedirect: true } custom:
                        custom.AllowAutoRedirect = false;
                        break;
                }
            }
        }
        else
        {
            var sockets = new SocketsHttpHandler
            {
                AllowAutoRedirect = false,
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

            if (options.HandlerTrustedRootCertificates.Count > 0)
            {
                var chainPolicy = new X509ChainPolicy { TrustMode = X509ChainTrustMode.CustomRootTrust };
                chainPolicy.CustomTrustStore.AddRange(options.HandlerTrustedRootCertificates);
                sockets.SslOptions.CertificateChainPolicy = chainPolicy;
            }

            handler = sockets;
        }

        if (!options.HandlerTransportSigningKey.IsEmpty)
        {
            handler = new BifrostTransportSigningHandler(handler, options.HandlerTransportSigningKey, timeProvider)
            {
                SigningKeyId = options.HandlerTransportSigningKeyId,
            };
        }

        if (!allowlist.IsUnrestricted)
        {
            handler = new HandlerAddressGuardHandler(handler, allowlist);
        }

        return Http2RelayClient.CreateClient(handler, disposeHandler: true, timeout: Timeout.InfiniteTimeSpan);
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

    /// <summary>
    /// Reads the body of a start. A body that does not parse as a start, such as an array, a member of the wrong type
    /// or a missing required member, gives <see langword="null"/>, which the routes answer with 400: the server refuses
    /// at ingress the same documents that the contracts schema refuses (DR-18), and never answers them with 500.
    /// </summary>
    private static async ValueTask<ServerWorkflowStartRequest?> ReadWorkflowStartRequestAsync(
        HttpContext http,
        CancellationToken cancellationToken)
    {
        try
        {
            return await ReadWorkflowStartRequestCoreAsync(http, cancellationToken);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static async ValueTask<ServerWorkflowStartRequest?> ReadWorkflowStartRequestCoreAsync(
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
        try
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
        catch (JsonException)
        {
            return default;
        }
    }

    private static async ValueTask<T?> DeserializeStreamWithBomSupportAsync<T>(
        PipeReader reader,
        JsonTypeInfo<T> typeInfo,
        CancellationToken cancellationToken)
    {
        try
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
        catch (JsonException)
        {
            return default;
        }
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

    /// <summary>
    /// Checks the transport settings before the server starts. Every allowlist entry, key id and verification key must be
    /// valid. Outside the Development environment the worker address allowlist must not be empty, and a server without
    /// mutual TLS must name its one tenant in <see cref="BifrostServerOptions.SingleTenant"/>. A host without an
    /// environment counts as outside Development.
    /// </summary>
    private static void ValidateTransportSecurity(IServiceProvider provider, BifrostServerOptions options)
    {
        var failures = new List<string>();
        try
        {
            var addresses = HandlerAddressAllowlist.Create(options, isDevelopment: true);
            if (options.FetchHandler is { } binding &&
                (options.HandlerTransportSigningKey.IsEmpty || !addresses.Allows(binding.Address) ||
                 options.SingleTenant is not null && options.SingleTenant != binding.Tenant ||
                 options.RequireHandlerClientCertificate || options.HandlerClientCertificate is not null))
            {
                failures.Add("Fetch requires an allowed private origin, a matching tenant and signed HTTP transport without mutual TLS.");
            }
        }
        catch (ArgumentException ex)
        {
            failures.Add(ex.Message);
        }

        foreach (var (keyId, key) in options.HandlerTransportVerificationKeys)
        {
            if (!BifrostHandlerTransportSecurity.IsValidKeyId(keyId) || key.Length < 32)
            {
                failures.Add($"HandlerTransportVerificationKeys entry '{keyId}' needs a valid key id and a key of at least 32 bytes.");
            }
        }

        if (options.HandlerTransportSigningKeyId is not null && options.HandlerTransportSigningKey.IsEmpty)
        {
            failures.Add("HandlerTransportSigningKeyId is set, but HandlerTransportSigningKey is empty.");
        }

        if (options.HandlerTransportVerificationKeys.Count > 0)
        {
            if (options.HandlerTransportSigningKey.IsEmpty)
            {
                failures.Add("HandlerTransportVerificationKeys requires HandlerTransportSigningKey to be configured.");
            }
            else if (string.IsNullOrWhiteSpace(options.HandlerTransportSigningKeyId))
            {
                failures.Add("HandlerTransportVerificationKeys requires HandlerTransportSigningKeyId to distinguish the active signing key.");
            }
        }

        if (!string.IsNullOrWhiteSpace(options.HandlerTransportSigningKeyId) &&
            !options.HandlerTransportSigningKey.IsEmpty &&
            options.HandlerTransportVerificationKeys.TryGetValue(options.HandlerTransportSigningKeyId, out var duplicateKey) &&
            !duplicateKey.Span.SequenceEqual(options.HandlerTransportSigningKey.Span))
        {
            failures.Add($"HandlerTransportVerificationKeys entry '{options.HandlerTransportSigningKeyId}' conflicts with HandlerTransportSigningKey.");
        }

        if (provider.GetService<IHostEnvironment>()?.IsDevelopment() != true)
        {
            if (options.AllowedHandlerAddresses.Count == 0)
            {
                failures.Add("Outside Development, BifrostServerOptions.AllowedHandlerAddresses must list the worker addresses.");
            }

            if (!options.UsesMutualTls && options.SingleTenant is null)
            {
                failures.Add(
                    "Outside Development, a server without mutual TLS (HandlerClientCertificate and RequireHandlerClientCertificate) must name its one tenant in BifrostServerOptions.SingleTenant.");
            }

            if (!options.UsesMutualTls && options.HandlerTransportSigningKey.IsEmpty)
            {
                failures.Add(
                    "Outside Development, worker callbacks need transport authentication: set mutual TLS (HandlerClientCertificate and RequireHandlerClientCertificate) or HandlerTransportSigningKey. A lease token alone does not authenticate a callback (DR-12).");
            }
        }

        if (failures.Count > 0)
        {
            throw new OptionsValidationException(nameof(BifrostServerOptions), typeof(BifrostServerOptions), failures);
        }
    }

    private sealed class BifrostServerOptionsValidator(IServiceProvider provider) : IValidateOptions<BifrostServerOptions>
    {
        public ValidateOptionsResult Validate(string? name, BifrostServerOptions options)
        {
            try
            {
                _ = ResolveValidatedSigningKey(provider, options);
                ValidateTransportSecurity(provider, options);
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
        private static readonly Action<ILogger, int, int, int, Exception?> AdoptedRuns = LoggerMessage.Define<int, int, int>(
            LogLevel.Information,
            new EventId(5410, "ReleasedRunsAdopted"),
            "Adopted the waiting runs of a 4.1.0 store: {Visits} got a visit, {Sleeps} a wake time from their worker, {Reviews} moved to review.");

        private ILogger Logger => provider.GetService<ILoggerFactory>()?.CreateLogger("Bifrost.Server.Adoption") ?? NullLogger.Instance;

        public Task StartingAsync(CancellationToken cancellationToken)
        {
            _ = ResolveValidatedSigningKey(provider, options);
            ValidateTransportSecurity(provider, options);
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
            var additionalPools = new List<(string Pool, int PendingCapacity, AllocationLimits Limits)>(options.AdditionalPools.Count);
            foreach (var (pool, capacity) in options.AdditionalPools.OrderBy(static pair => pair.Key, StringComparer.Ordinal))
            {
                AllocationLimits poolLimits = provider.GetKeyedService<PostgresWorkDispatcher>(pool)?.Limits
                    ?? new AllocationLimits { Pool = capacity, PerTenant = capacity, FirstInFirstOut = true };
                additionalPools.Add((pool, ServerWorkflowRuntime.PoolLimits(capacity, poolLimits).Pending.Pool, poolLimits));
            }

            await ServerWorkflowRuntime.InitializeStorageAsync(
                dataSource,
                cancellationToken,
                options.DefaultPool,
                pendingCap,
                pendingCap,
                effectiveLimits,
                options.DeferredStartupSystemIdentifier,
                additionalPools,
                requireCurrent: provider.GetService<IWorkflowHostController>() is not null);
            await deploymentRegistry.HydrateFromDatabaseAsync(cancellationToken);
            var runtime = provider.GetRequiredService<ServerWorkflowRuntime>();
            var adopted = await runtime.AdoptReleasedRunsAsync(cancellationToken);
            if (adopted.Total > 0)
            {
                AdoptedRuns(this.Logger, adopted.Visits, adopted.Sleeps, adopted.Reviews, null);
            }

            if (options.DeferredStartupSystemIdentifier is not null)
            {
                await runtime.OfferSignalsOfUnnamedWaitsAsync(cancellationToken);
            }
        }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        /// <summary>
        /// Offers the stored signals of the runs on the unnamed signal wait once the host serves, so a signal that a
        /// 4.1.0 server stored for an adopted run moves it. A deferred start does this at the end of its initialization.
        /// </summary>
        public Task StartedAsync(CancellationToken cancellationToken) =>
            options.DeferredStartupSystemIdentifier is null
                ? provider.GetRequiredService<ServerWorkflowRuntime>().OfferSignalsOfUnnamedWaitsAsync(cancellationToken)
                : Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        /// <summary>
        /// Marks the runtime stopped, so that no outcome of a step still in flight commits after the stop, and waits for the
        /// detached work of its kernels (U-18).
        /// </summary>
        public async Task StoppedAsync(CancellationToken cancellationToken)
        {
            if (provider.GetService<ServerWorkflowRuntime>() is not { } runtime)
            {
                return;
            }

            runtime.MarkLifecycleStopped();
            await runtime.WaitForDetachedTasksAsync(cancellationToken);
        }
    }

    private sealed class ServerRecoverySweeperHostedService(
        ServerWorkflowRuntime runtime,
        BifrostServerOptions options,
        DeferredPoolStartup? startup,
        DurableWorkerDrain? drain,
        ILogger logger) : BackgroundService
    {
        private static readonly Action<ILogger, Exception?> SweepFailed = LoggerMessage.Define(
            LogLevel.Warning,
            new EventId(1, "RecoverySweepFailed"),
            "The recovery sweep could not reach the database. It runs again on the next tick.");

        private static readonly Action<ILogger, Exception?> DueWaitNotServed = LoggerMessage.Define(
            LogLevel.Warning,
            new EventId(2, "DueWaitNotServed"),
            "The recovery sweep could not serve a due wait. It claims the wait again when its claim ends.");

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
                        using var maintenance = drain?.TryBeginMaintenance();
                        if ((drain is null || (maintenance is not null && drain.IsAccepting)) && (startup is null || startup.Ready))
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
                    catch (ServerWorkflowRuntime.DueWaitNotServedException ex)
                    {
                        DueWaitNotServed(logger, ex);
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
