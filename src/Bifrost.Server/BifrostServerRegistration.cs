// =============================================================================
// <copyright file="BifrostServerRegistration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Buffers;
using Bifrost.Client;
using Bifrost.Collections;
using Bifrost.Concurrency;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution;
using Bifrost.Postgres;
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

        string normalized = BifrostNpgsqlDataSourceDefaults.Normalize(connectionString);
        services.AddSingleton(new PooledDatabase(normalized).Create);
        services.TryAddSingleton(ServerDatabase);
        return RegisterCore(services, configure);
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

        services.AddSingleton(new ServerDataSourceHolder(dataSource, OwnsDataSource: false));
        services.TryAddSingleton(dataSource);
        return RegisterCore(services, configure);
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

        services.AddSingleton(new ResolvedDatabase(dataSourceFactory).Create);
        services.TryAddSingleton(ServerDatabase);
        return RegisterCore(services, configure);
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
            var readiness = new IngressReadiness(startup, drain);
            root.MapExplicitlyPublicHealth("/health/live", static () => Results.Ok());
            root.MapExplicitlyPublicHealth("/health/ready", readiness.Check);
            group = root.MapGroup("");
            group.AddEndpointFilter(readiness.FilterAsync);
        }

        var ingress = new IngressRoutes(cachedServerOptions);
        group.MapOperatorRoute("/jobs:start", ingress.StartJobAsync);
        group.MapOperatorRoute("/jobs:start-batch", ingress.StartJobBatchAsync);
        group.MapOperatorGetRoute("/jobs/{id:guid}", ingress.GetJobStatusAsync);
        group.MapOperatorRoute("/workflows:start-with-deadline", ingress.StartWorkflowWithDeadlineAsync);
        group.MapOperatorRoute("/workflows:start", ingress.StartWorkflowAsync);
        group.MapOperatorRoute("/workflows:start-batch", ingress.StartWorkflowBatchAsync);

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

            var snapshot = await runtime.ObserveWorkflowStateAsync(tenant, workflowName, version, scope, cancellationToken);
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
            if (!string.Equals(Utf8Sha256.HexLower(document), request.Digest, StringComparison.Ordinal))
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
            var (stored, reply) = outcome.Match<(ProgramPublishOutcome.Stored?, IResult?)>(
                published: static stored => (stored, null),
                duplicate: static stored => (null, Results.Json(PublishReceipt(stored, ServerCommitDispositionV1.Duplicate), WireOptions)),
                invalid: static reason => (null, Results.BadRequest(new { error = reason })),
                overByteLimit: static _ => (null, Results.Json(new { error = "The tenant has no room for the bytes of this program." }, WireOptions, statusCode: StatusCodes.Status413PayloadTooLarge)),
                overRateLimit: static _ => (null, Results.Json(new { error = "The tenant published too many programs in the rate window." }, WireOptions, statusCode: StatusCodes.Status429TooManyRequests)),
                forbidden: static () => (null, Results.StatusCode(StatusCodes.Status403Forbidden)));
            if (reply is not null)
            {
                return reply;
            }

            ReportUnappliedTenantLimits(http.RequestServices, candidate);
            return Results.Json(PublishReceipt(stored!, ServerCommitDispositionV1.Committed), WireOptions, statusCode: StatusCodes.Status201Created);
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
            var target = view.Programs.FirstOrDefault(digest, static (digest, entry) => entry.Digest == digest && entry.Bytes is not null);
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
            var (pointer, reply) = outcome.Match<(ProgramActivationOutcome.Pointer?, IResult?)>(
                activated: static pointer => (pointer, null),
                duplicate: static pointer => (null, Results.Json(ActivationReceipt(pointer, previous: null), WireOptions)),
                conflict: static _ => (null, Results.Conflict(new { error = "Another activation changed the service first." })),
                notFound: static () => (null, Results.NotFound()),
                retired: static () => (null, Results.Conflict(new { error = "The program is retired." })),
                nameOwned: static owner => (null, Results.Conflict(new { error = $"The workflow '{owner.WorkflowName}' belongs to the service '{owner.Owner.Schema}/{owner.Owner.Key}'." })),
                forbidden: static () => (null, Results.StatusCode(StatusCodes.Status403Forbidden)));
            if (reply is not null)
            {
                return reply;
            }

            ReportUnappliedTenantLimits(http.RequestServices, program);
            return Results.Json(ActivationReceipt(pointer!, active?.ActivationId), WireOptions);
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

            using var body = await BoundedIngress.ReadBytesAsync(http.Request, cancellationToken);
            if (SchemaAdapterDocument.Canonicalize(body.WrittenSpan) is not { } canonical
                || AdapterEnds(canonical) is not { } ends)
            {
                return Results.BadRequest();
            }

            var outcome = await programs.PublishAdapterAsync(principal!, canonical, shapes: null, cancellationToken);
            var (disposition, reply) = outcome.Match<(ServerCommitDispositionV1, IResult?)>(
                published: static _ => (ServerCommitDispositionV1.Committed, null),
                duplicate: static _ => (ServerCommitDispositionV1.Duplicate, null),
                invalid: static reason => (default, Results.BadRequest(new { error = reason })),
                conflict: static () => (default, Results.Conflict(new { error = "The tenant has another adapter between these two schemas." })),
                forbidden: static () => (default, Results.StatusCode(StatusCodes.Status403Forbidden)));
            return reply ?? Results.Json(
                AdapterReceipt(ends, disposition),
                WireOptions,
                statusCode: disposition == ServerCommitDispositionV1.Committed ? StatusCodes.Status201Created : null);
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

            var (approval, disposition, reply) = decision.Match<(WorkflowInspectedApproval?, ServerCommitDispositionV1, IResult?)>(
                committed: static approval => (approval, ServerCommitDispositionV1.Committed, null),
                replayed: static approval => (approval, ServerCommitDispositionV1.Duplicate, null),
                conflict: static approval => (null, default, Results.Conflict(new { error = $"The approval is no longer pending: '{approval?.Status ?? "Closed"}'." })),
                notFound: static () => (null, default, Results.NotFound()),
                forbidden: static () => (null, default, Results.StatusCode(StatusCodes.Status403Forbidden)));
            return reply ?? Results.Json(ApprovalReceipt(approval!, request.Outcome, disposition), WireOptions);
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

    /// <summary>
    /// Gives the number of handlers that a pool runs at the same time: its capacity, up to 128. The dispatcher of each
    /// pool and the connection pool of the server are sized from it.
    /// </summary>
    private static int WorkersOf(int capacity) => Math.Clamp(capacity, 1, 128);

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

        return new ProgramAuthorizer(requests, options.ProgramAuthorizationPolicy).AuthorizeAsync;
    }

    private sealed class ProgramAuthorizer(IHttpContextAccessor requests, string policy)
    {
        public async ValueTask<bool> AuthorizeAsync(
            RemoteJobPrincipal principal,
            ProgramRegistryOperation operation,
            CancellationToken cancellationToken)
        {
            if (requests.HttpContext is not { } http || !string.Equals(ActorOf(http.User), principal.ActorId, StringComparison.Ordinal))
            {
                return false;
            }

            var authorization = http.RequestServices.GetService<IAuthorizationService>()
                ?? throw new InvalidOperationException("BifrostServerOptions.ProgramAuthorizationPolicy requires ASP.NET Core authorization services.");
            return (await authorization.AuthorizeAsync(http.User, operation.ToString(), policy)).Succeeded;
        }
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
            var verdict = BifrostHandlerTransportSecurity.VerifyClientCertificate(
                await http.Connection.GetClientCertificateAsync(http.RequestAborted),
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

        if (options.HandlerTransportSigningKey.IsEmpty)
        {
            return null;
        }

        http.Request.EnableBuffering();
        using var body = await ReadSignedBodyAsync(http, options);
        if (body is null)
        {
            return Results.StatusCode(StatusCodes.Status413PayloadTooLarge);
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
                body.WrittenSpan,
                nowUtc,
                options.HandlerSignatureReplayWindow);
        return valid ? null : Results.StatusCode(StatusCodes.Status401Unauthorized);
    }

    private static async ValueTask<PooledByteBufferWriter?> ReadSignedBodyAsync(HttpContext http, BifrostServerOptions options)
    {
        int limit = options.FetchHandler is null ? BoundedIngress.DefaultMaxBytes : FetchHandlerBinding.MaxBytes;
        try
        {
            return await BoundedIngress.ReadBytesAsync(http.Request, http.RequestAborted, limit);
        }
        catch (BadHttpRequestException ex) when (ex.StatusCode == StatusCodes.Status413PayloadTooLarge)
        {
            return null;
        }
    }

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
        using var handler = ResourceAcquisition.Own(CreateSignedHandler(options, timeProvider));
        if (allowlist.IsUnrestricted)
        {
            return Http2RelayClient.CreateClient(handler.Transfer(), disposeHandler: true, timeout: Timeout.InfiniteTimeSpan);
        }

        return Http2RelayClient.CreateClient(
            handler.TransferTo(new HandlerAddressGuardHandler(handler.Value, allowlist)),
            disposeHandler: true,
            timeout: Timeout.InfiniteTimeSpan);
    }

    private static HttpMessageHandler CreateSignedHandler(BifrostServerOptions options, TimeProvider? timeProvider)
    {
        using var handler = ResourceAcquisition.Own(options.HandlerHttpMessageHandlerFactory is { } factory
            ? factory()
            : CreateSocketsHandler(options));
        if (options.HandlerTransportSigningKey.IsEmpty)
        {
            return handler.Transfer();
        }

        return handler.TransferTo(new BifrostTransportSigningHandler(handler.Value, options.HandlerTransportSigningKey, timeProvider)
        {
            SigningKeyId = options.HandlerTransportSigningKeyId,
        });
    }

    private static SocketsHttpHandler CreateSocketsHandler(BifrostServerOptions options)
    {
        using var sockets = ResourceAcquisition.Own(new SocketsHttpHandler
        {
            AllowAutoRedirect = false,
            EnableMultipleHttp2Connections = true,
            MaxConnectionsPerServer = 256,
            PooledConnectionIdleTimeout = TimeSpan.FromMinutes(5),
            KeepAlivePingDelay = TimeSpan.FromSeconds(30),
            KeepAlivePingTimeout = TimeSpan.FromSeconds(15),
            KeepAlivePingPolicy = HttpKeepAlivePingPolicy.WithActiveRequests,
        });
        if (options.HandlerClientCertificate is not null)
        {
            sockets.Value.SslOptions.ClientCertificates ??= [];
            sockets.Value.SslOptions.ClientCertificates.Add(options.HandlerClientCertificate);
        }

        if (options.HandlerTrustedRootCertificates.Count > 0)
        {
            var chainPolicy = new X509ChainPolicy { TrustMode = X509ChainTrustMode.CustomRootTrust };
            chainPolicy.CustomTrustStore.AddRange(options.HandlerTrustedRootCertificates);
            sockets.Value.SslOptions.CertificateChainPolicy = chainPolicy;
        }

        return sockets.Transfer();
    }

    /// <summary>
    /// Reads the body of a start. A body that does not parse as a start, such as an array, a member of the wrong type
    /// or a missing required member, gives <see langword="null"/>, which the routes answer with 400: the server refuses
    /// at ingress the same documents that the contracts schema refuses (DR-18), and never answers them with 500.
    /// </summary>
    private static ValueTask<ServerWorkflowStartRequest?> ReadWorkflowStartRequestAsync(
        HttpContext http,
        CancellationToken cancellationToken) =>
        ReadSpanOrStreamJsonBodyAsync(http, ServerWireJson.ServerWorkflowStartRequest, cancellationToken);

    private static ValueTask<T?> ReadSpanOrStreamJsonBodyAsync<T>(
        HttpContext http,
        JsonTypeInfo<T> typeInfo,
        CancellationToken cancellationToken) =>
        BoundedIngress.ReadCommandAsync(http.Request, typeInfo, options: null, cancellationToken);

    private static ValueTask<T?> ReadRequiredJsonBodyAsync<T>(
        HttpContext http,
        CancellationToken cancellationToken)
        where T : class
    {
        if (http.Features.Get<IHttpRequestBodyDetectionFeature>() is { CanHaveBody: false })
        {
            return ValueTask.FromResult<T?>(null);
        }

        return BoundedIngress.ReadCommandAsync<T>(http.Request, typeInfo: null, WireOptions, cancellationToken);
    }

    private static ValueTask<T?> ReadJsonBodyOrDefaultAsync<T>(
        HttpContext http,
        CancellationToken cancellationToken)
        where T : class, new()
    {
        if (http.Features.Get<IHttpRequestBodyDetectionFeature>() is { CanHaveBody: false })
        {
            return ValueTask.FromResult<T?>(new T());
        }

        return BoundedIngress.ReadCommandAsync(http.Request, typeInfo: null, WireOptions, cancellationToken, static () => new T());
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
            int defaultPerTenant = options.ResolveDefaultPoolPerTenantCapacity();
            AllocationLimits effectiveLimits = defaultDispatcher?.Limits ?? new AllocationLimits
            {
                Pool = options.DefaultPoolCapacity,
                PerTenant = defaultPerTenant,
                FirstInFirstOut = true,
            };
            int cap = Math.Max(options.DefaultPoolCapacity, effectiveLimits.Pool);
            int pendingCap = effectiveLimits.FairnessKey?.Pending ?? Math.Max(131_072, cap * 1024);
            var additionalPools = new List<(string Pool, int PendingCapacity, AllocationLimits Limits)>(options.AdditionalPools.Count);
            foreach (var (pool, capacity) in options.AdditionalPools.OrderBy(static pair => pair.Key, StringComparer.Ordinal))
            {
                int perTenant = options.ResolvePoolPerTenantCapacity(pool);
                AllocationLimits poolLimits = provider.GetKeyedService<PostgresWorkDispatcher>(pool)?.Limits
                    ?? new AllocationLimits { Pool = capacity, PerTenant = perTenant, FirstInFirstOut = true };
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
            if (!options.EnableBackgroundRecovery) return;
            var cadence = TimeSpan.FromMilliseconds(Math.Clamp(options.StepLeaseDuration.TotalMilliseconds / 2.0, 50.0, 500.0));
            using var timer = new PeriodicTimer(cadence);
            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    await this.SweepOnceAsync(stoppingToken);
                    if (!await timer.WaitForNextTickAsync(stoppingToken)) break;
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
            }
        }

        private async Task SweepOnceAsync(CancellationToken stoppingToken)
        {
            using var maintenance = drain?.TryBeginMaintenance();
            if (drain is not null && (maintenance is null || !drain.IsAccepting)) return;
            if (startup is { Ready: false }) return;
            try
            {
                await runtime.RecoverInFlightWorkflowsAsync(stoppingToken);
            }
            catch (NpgsqlException ex) when (ex is not PostgresException)
            {
                SweepFailed(logger, ex);
            }
            catch (ServerWorkflowRuntime.DueWaitNotServedException ex)
            {
                DueWaitNotServed(logger, ex);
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
