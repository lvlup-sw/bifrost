// =============================================================================
// <copyright file="BifrostServerRegistration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data.Common;
using System.Net;
using System.Text.Json;

using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Npgsql;

namespace Bifrost.Server;

/// <summary>
/// Dependency-injection and ASP.NET Core endpoint registration extensions for <c>LevelUp.Bifrost.Server</c>.
/// </summary>
public static class BifrostServerRegistration
{
    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
    };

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
        var dataSource = NpgsqlDataSource.Create(normalized);
        services.AddSingleton(dataSource);
        return RegisterCore(services, _ => dataSource, configure);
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

        services.TryAddSingleton(dataSource);
        return RegisterCore(services, _ => dataSource, configure);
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

        services.TryAddSingleton(provider => dataSourceFactory(provider)
            ?? throw new InvalidOperationException("The Bifrost Server data source factory returned null."));
        return RegisterCore(services, provider => provider.GetRequiredService<NpgsqlDataSource>(), configure);
    }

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
        var group = endpoints.MapGroup(normalizedPrefix);

        group.MapPost("/jobs:start", async (HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.job_start");
            string? tenant = tenants.ResolveAuthorizedTenant();
            if (string.IsNullOrWhiteSpace(tenant))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            var request = await JsonSerializer.DeserializeAsync<ServerJobStartRequest>(http.Request.Body, WireOptions, cancellationToken);
            if (request is null || string.IsNullOrWhiteSpace(request.JobName) || string.IsNullOrWhiteSpace(request.OperationKey))
            {
                return Results.BadRequest();
            }

            try
            {
                var receipt = await runtime.StartJobAsync(tenant, request, cancellationToken);
                return Results.Json(receipt, WireOptions, statusCode: StatusCodes.Status202Accepted);
            }
            catch (DeploymentConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
        });

        group.MapPost("/jobs:start-batch", async (HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.job_start_batch");
            string? tenant = tenants.ResolveAuthorizedTenant();
            if (string.IsNullOrWhiteSpace(tenant))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            var requests = await JsonSerializer.DeserializeAsync<ServerJobStartRequest[]>(http.Request.Body, WireOptions, cancellationToken);
            if (requests is null)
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
        });

        group.MapGet("/jobs/{id:guid}", async (Guid id, HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.job_status");
            string? tenant = tenants.ResolveAuthorizedTenant();
            if (string.IsNullOrWhiteSpace(tenant))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            var status = await runtime.GetJobStatusAsync(tenant, id, cancellationToken);
            return status is null
                ? Results.NotFound()
                : Results.Json(status, WireOptions);
        });

        group.MapPost("/workflows:start", async (HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.workflow_start");
            string? tenant = tenants.ResolveAuthorizedTenant();
            if (string.IsNullOrWhiteSpace(tenant))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            var request = await JsonSerializer.DeserializeAsync<ServerWorkflowStartRequest>(http.Request.Body, WireOptions, cancellationToken);
            if (request is null)
            {
                return Results.BadRequest();
            }

            try
            {
                var snapshot = await runtime.StartWorkflowAsync(tenant, request, cancellationToken);
                return Results.Json(snapshot, WireOptions, statusCode: StatusCodes.Status201Created);
            }
            catch (DeploymentConflictException conflict)
            {
                return Results.Conflict(new { error = conflict.Message });
            }
        });

        group.MapPost("/workflows:signal-with-start", async (HttpContext http, ServerWorkflowRuntime runtime, IBifrostTenantContextAccessor tenants, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.signal_with_start");
            string? tenant = tenants.ResolveAuthorizedTenant();
            if (string.IsNullOrWhiteSpace(tenant))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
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

        group.MapPost("/workflows/{workflowName}/{version:int}/{scope}:signal", async (
            string workflowName,
            int version,
            string scope,
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.workflow_signal");
            string? tenant = tenants.ResolveAuthorizedTenant();
            if (string.IsNullOrWhiteSpace(tenant))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            var request = await JsonSerializer.DeserializeAsync<ServerWorkflowSignalRequest>(http.Request.Body, WireOptions, cancellationToken);
            if (request is null)
            {
                return Results.BadRequest();
            }

            try
            {
                var snapshot = await runtime.SignalWorkflowAsync(tenant, workflowName, version, scope, request, cancellationToken);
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

        group.MapGet("/workflows/{workflowName}/{version:int}/{scope}:query", async (
            string workflowName,
            int version,
            string scope,
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.workflow_query");
            string? tenant = tenants.ResolveAuthorizedTenant();
            if (string.IsNullOrWhiteSpace(tenant))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            var snapshot = await runtime.QueryWorkflowStateAsync(tenant, workflowName, version, scope, cancellationToken);
            return snapshot is null
                ? Results.NotFound()
                : Results.Json(snapshot, WireOptions);
        });

        group.MapGet("/workflows/{workflowName}/{version:int}/{scope}:attach", async (
            string workflowName,
            int version,
            string scope,
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.workflow_attach");
            string? tenant = tenants.ResolveAuthorizedTenant();
            if (string.IsNullOrWhiteSpace(tenant))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            var snapshot = await runtime.AttachWorkflowAsync(tenant, workflowName, version, scope, cancellationToken);
            return snapshot is null
                ? Results.NotFound()
                : Results.Json(snapshot, WireOptions);
        });

        group.MapPost("/workflows/{workflowName}/{version:int}/{scope}:pause", async (
            string workflowName,
            int version,
            string scope,
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.operator.workflow_pause");
            string? tenant = tenants.ResolveAuthorizedTenant();
            if (string.IsNullOrWhiteSpace(tenant))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            ServerWorkflowPauseRequest? request = http.Request.ContentLength is > 0
                ? await JsonSerializer.DeserializeAsync<ServerWorkflowPauseRequest>(http.Request.Body, WireOptions, cancellationToken)
                : new ServerWorkflowPauseRequest();
            try
            {
                var snapshot = await runtime.PauseWorkflowAsync(tenant, workflowName, version, scope, request, cancellationToken);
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

        group.MapPost("/workflows/{workflowName}/{version:int}/{scope}:resume", async (
            string workflowName,
            int version,
            string scope,
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.operator.workflow_resume");
            string? tenant = tenants.ResolveAuthorizedTenant();
            if (string.IsNullOrWhiteSpace(tenant))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            ServerWorkflowResumeRequest? request = http.Request.ContentLength is > 0
                ? await JsonSerializer.DeserializeAsync<ServerWorkflowResumeRequest>(http.Request.Body, WireOptions, cancellationToken)
                : new ServerWorkflowResumeRequest();
            try
            {
                var snapshot = await runtime.ResumeWorkflowAsync(tenant, workflowName, version, scope, request, cancellationToken);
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

        group.MapPost("/workflows/{workflowName}/{version:int}/{scope}:restart", async (
            string workflowName,
            int version,
            string scope,
            HttpContext http,
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.operator.workflow_restart");
            string? tenant = tenants.ResolveAuthorizedTenant();
            if (string.IsNullOrWhiteSpace(tenant))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            var request = await JsonSerializer.DeserializeAsync<ServerWorkflowRestartRequest>(http.Request.Body, WireOptions, cancellationToken);
            if (request is null || string.IsNullOrWhiteSpace(request.FromNode))
            {
                return Results.BadRequest();
            }

            try
            {
                var snapshot = await runtime.RestartWorkflowAsync(tenant, workflowName, version, scope, request, cancellationToken);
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
            ServerWorkflowRuntime runtime,
            ServerLeaseTokenCodec leaseCodec,
            AwakeableTokenCodec awakeableCodec,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.callback.awakeable_create");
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
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            AwakeableTokenCodec awakeableCodec,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.awakeable_resolve");
            var request = await JsonSerializer.DeserializeAsync<ServerAwakeableResolveRequest>(http.Request.Body, WireOptions, cancellationToken);
            if (request is null || string.IsNullOrWhiteSpace(request.AwakeableId))
            {
                return Results.BadRequest();
            }

            string? callerTenant = tenants.ResolveAuthorizedTenant();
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
            ServerWorkflowRuntime runtime,
            IBifrostTenantContextAccessor tenants,
            AwakeableTokenCodec awakeableCodec,
            CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.ingress.awakeable_reject");
            var request = await JsonSerializer.DeserializeAsync<ServerAwakeableRejectRequest>(http.Request.Body, WireOptions, cancellationToken);
            if (request is null || string.IsNullOrWhiteSpace(request.AwakeableId))
            {
                return Results.BadRequest();
            }

            string? callerTenant = tenants.ResolveAuthorizedTenant();
            var (status, snapshot) = await runtime.RejectAwakeableAsync(callerTenant, request, awakeableCodec, cancellationToken);
            return status switch
            {
                LeaseFenceStatus.Applied => Results.Json(snapshot, WireOptions),
                LeaseFenceStatus.Unauthorized => Results.StatusCode(StatusCodes.Status401Unauthorized),
                LeaseFenceStatus.Forbidden => Results.StatusCode(StatusCodes.Status403Forbidden),
                _ => Results.StatusCode(StatusCodes.Status409Conflict),
            };
        });

        group.MapPost("/memos:write", async (HttpContext http, ServerStepStore stepStore, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.callback.memo_write");
            var request = await JsonSerializer.DeserializeAsync<ServerMemoWriteRequest>(http.Request.Body, WireOptions, cancellationToken);
            if (request is null)
            {
                return Results.BadRequest();
            }

            JsonElement value = request.Value is JsonElement element
                ? element.Clone()
                : JsonSerializer.SerializeToElement(request.Value, WireOptions);
            var (status, stored) = await stepStore.WriteFencedMemoAsync(
                request.LeaseToken,
                request.Tenant,
                request.EffectScope,
                request.StepKey,
                request.SchemaId,
                value,
                cancellationToken);
            return status switch
            {
                LeaseFenceStatus.Applied => Results.Json(new { value = stored }, WireOptions),
                LeaseFenceStatus.Unauthorized => Results.StatusCode(StatusCodes.Status401Unauthorized),
                LeaseFenceStatus.Forbidden => Results.StatusCode(StatusCodes.Status403Forbidden),
                _ => Results.StatusCode(StatusCodes.Status409Conflict),
            };
        });

        group.MapPost("/effects:authorize", async (HttpContext http, ServerStepStore stepStore, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.callback.effect_authorize");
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

        group.MapPost("/effects:observe", async (HttpContext http, ServerStepStore stepStore, CancellationToken cancellationToken) =>
        {
            using var activity = BifrostServerTelemetry.StartIngressActivity(http, "bifrost.server.callback.effect_observe");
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
            string? tenant = tenants.ResolveAuthorizedTenant();
            if (string.IsNullOrWhiteSpace(tenant))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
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
            string? tenant = tenants.ResolveAuthorizedTenant();
            if (string.IsNullOrWhiteSpace(tenant))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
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
            string? tenant = tenants.ResolveAuthorizedTenant();
            if (string.IsNullOrWhiteSpace(tenant))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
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
            string? tenant = tenants.ResolveAuthorizedTenant();
            if (string.IsNullOrWhiteSpace(tenant))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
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
            string? tenant = tenants.ResolveAuthorizedTenant();
            if (string.IsNullOrWhiteSpace(tenant))
            {
                return Results.StatusCode(StatusCodes.Status401Unauthorized);
            }

            var status = await deployments.MarkDrainingAsync(tenant, deploymentId, cancellationToken);
            return status is null ? Results.NotFound() : Results.Json(status, WireOptions);
        });

        return group;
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
        services.AddSingleton(new ServerLeaseTokenCodec(options.LeaseSigningKey));
        services.AddSingleton(new AwakeableTokenCodec(options.LeaseSigningKey));
        services.AddSingleton(_ => new ServerHandlerEndpointRegistry(options.DefaultHandlerBaseUri));
        services.TryAddSingleton<IServerHandlerEndpointResolver>(provider => provider.GetRequiredService<ServerHandlerEndpointRegistry>());
        services.TryAddSingleton<IBifrostTenantContextAccessor, HttpContextBifrostTenantContextAccessor>();

        services.AddSingleton(provider => new ServerStepStore(
            dataSourceResolver(provider),
            provider.GetRequiredService<ServerLeaseTokenCodec>(),
            provider.GetService<TimeProvider>()));

        services.AddSingleton(provider =>
        {
            var client = CreateHttp2Client(options.HandlerHttpMessageHandlerFactory);
            return new HttpStepExecutor(
                client,
                ownsHttpClient: true,
                provider.GetRequiredService<IServerHandlerEndpointResolver>(),
                provider.GetRequiredService<ServerStepStore>(),
                provider.GetRequiredService<ServerLeaseTokenCodec>());
        });
        services.Replace(ServiceDescriptor.Singleton<IStepExecutor>(provider => provider.GetRequiredService<HttpStepExecutor>()));

        services.AddSingleton(provider =>
        {
            var client = CreateHttp2Client(options.HandlerHttpMessageHandlerFactory);
            return new HttpRemoteContinuationBindings(
                client,
                ownsHttpClient: true,
                provider.GetRequiredService<IServerHandlerEndpointResolver>(),
                options.MaxBindingBatchSize);
        });

        services.AddSingleton(provider =>
        {
            var client = CreateHttp2Client(options.HandlerHttpMessageHandlerFactory);
            return new ServerDeploymentRegistry(
                dataSourceResolver(provider),
                provider.GetRequiredService<ServerHandlerEndpointRegistry>(),
                provider.GetRequiredService<HttpRemoteContinuationBindings>(),
                client,
                ownsClient: true);
        });

        services.AddSingleton<IHostedService>(provider => new ServerSchemaInitializerHostedService(
            dataSourceResolver(provider),
            options,
            provider.GetRequiredService<ServerDeploymentRegistry>()));

        services.TryAddSingleton(_ => new BifrostServerSharedDatabaseAdmission(options.DefaultPool));

        services.TryAddSingleton<IPoolWakeNotifier>(provider => new PostgresWakeNotifier(dataSourceResolver(provider)));

        int cap = Math.Max(16, options.DefaultPoolCapacity);
        services.AddBifrostPostgresWorkDispatcher(
            options.DefaultPool,
            new AllocationLimits { Pool = cap, PerTenant = cap, FirstInFirstOut = true },
            static (provider, grant, ct) =>
                provider.GetRequiredService<ServerWorkflowRuntime>().ExecuteDispatchedGrantAsync(grant, ct),
            dispatcherOptions =>
            {
                dispatcherOptions.WorkerCount = Math.Clamp(cap, 4, 64);
                dispatcherOptions.PrefetchPerWorker = Math.Max(1, cap / Math.Clamp(cap, 4, 64));
                dispatcherOptions.LeaseDuration = options.StepLeaseDuration;
                dispatcherOptions.PollDelay = TimeSpan.FromMilliseconds(25);
            });

        services.AddSingleton(provider => new ServerWorkflowRuntime(
            dataSourceResolver(provider),
            options,
            provider.GetRequiredService<HttpStepExecutor>(),
            provider.GetRequiredService<HttpRemoteContinuationBindings>(),
            provider.GetRequiredKeyedService<PostgresWorkDispatcher>(options.DefaultPool),
            provider.GetRequiredService<ServerDeploymentRegistry>()));

        var existingInspection = services.FirstOrDefault(d => d.ServiceType == typeof(IWorkflowInspectionSource));
        if (existingInspection is not null)
        {
            services.Remove(existingInspection);
            services.Add(new ServiceDescriptor(
                typeof(InnerInspectionHolder),
                provider =>
                {
                    var inner = existingInspection.ImplementationFactory is not null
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

    private static HttpClient CreateHttp2Client(Func<HttpMessageHandler>? handlerFactory)
    {
        HttpMessageHandler handler = handlerFactory is not null
            ? handlerFactory()
            : new SocketsHttpHandler
            {
                EnableMultipleHttp2Connections = true,
                PooledConnectionIdleTimeout = TimeSpan.FromMinutes(5),
                KeepAlivePingDelay = TimeSpan.FromSeconds(30),
                KeepAlivePingTimeout = TimeSpan.FromSeconds(15),
                KeepAlivePingPolicy = HttpKeepAlivePingPolicy.WithActiveRequests,
            };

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

    private sealed record InnerInspectionHolder(IWorkflowInspectionSource Inner);

    private sealed class ServerSchemaInitializerHostedService(
        NpgsqlDataSource dataSource,
        BifrostServerOptions options,
        ServerDeploymentRegistry deploymentRegistry) : IHostedLifecycleService
    {
        public async Task StartingAsync(CancellationToken cancellationToken)
        {
            int cap = Math.Max(16, options.DefaultPoolCapacity);
            int pendingCap = Math.Max(65_536, cap * 64);
            await ServerWorkflowRuntime.InitializeStorageAsync(
                dataSource,
                cancellationToken,
                options.DefaultPool,
                pendingCap,
                pendingCap);
            await deploymentRegistry.HydrateFromDatabaseAsync(cancellationToken);
        }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
