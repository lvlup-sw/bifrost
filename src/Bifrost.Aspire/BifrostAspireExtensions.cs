// =============================================================================
// <copyright file="BifrostAspireExtensions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Dotnet;

namespace Bifrost.Aspire;

/// <summary>
/// Records the configured Bifrost Inspector dashboard route on an Aspire resource.
/// </summary>
/// <param name="Path">The relative inspector path registered on the resource.</param>
/// <param name="DisplayText">The link label shown in the Aspire Dashboard.</param>
/// <param name="EndpointName">The optional endpoint name targeted by the inspector link.</param>
public sealed record BifrostInspectorAnnotation(string Path, string DisplayText, string? EndpointName) : IResourceAnnotation;

/// <summary>
/// Represents a stateless <c>Bifrost.Server</c> container resource exposing an HTTP/2 TCP endpoint over PostgreSQL.
/// </summary>
/// <param name="name">The Aspire resource name.</param>
public sealed class BifrostServerResource(string name)
    : ContainerResource(name), IResourceWithServiceDiscovery, IResourceWithConnectionString
{
    /// <summary>The primary HTTP/2 TCP endpoint name on a <see cref="BifrostServerResource"/>.</summary>
    public const string PrimaryEndpointName = "http";

    /// <summary>Gets the primary HTTP/2 TCP endpoint reference exposed by this server resource.</summary>
    public EndpointReference Http2Endpoint => new(this, PrimaryEndpointName);

    /// <inheritdoc />
    public ReferenceExpression ConnectionStringExpression =>
        ReferenceExpression.Create($"{this.Http2Endpoint.Property(EndpointProperty.Url)}");
}

/// <summary>
/// Resource builder extensions for wiring <c>Bifrost.Server</c>, Bifrost Inspector, telemetry hints, and operator HTTP commands into a .NET Aspire AppHost.
/// </summary>
public static class BifrostAspireExtensions
{
    /// <summary>The environment variable indicating that Bifrost telemetry hints are enabled.</summary>
    public const string TelemetryEnabledVariable = "BIFROST_TELEMETRY_ENABLED";

    /// <summary>The environment variable listing Bifrost OpenTelemetry meter names.</summary>
    public const string MetersVariable = "BIFROST_OTEL_METERS";

    /// <summary>The environment variable listing Bifrost OpenTelemetry activity source names.</summary>
    public const string ActivitySourcesVariable = "BIFROST_OTEL_ACTIVITY_SOURCES";

    /// <summary>The environment variable injected into Handler SDK workers pointing to the <c>Bifrost.Server</c> HTTP/2 base URL.</summary>
    public const string ServerUrlVariable = "BIFROST_SERVER_URL";

    /// <summary>The environment variable carrying the PostgreSQL connection string into <c>Bifrost.Server</c>.</summary>
    public const string PostgresConnectionVariable = "BIFROST_POSTGRES_CONNECTION";

    /// <summary>The environment variable instructing <c>Bifrost.Server</c> to apply versioned store migrations on startup.</summary>
    public const string MigrateOnStartupVariable = "BIFROST_MIGRATE_ON_STARTUP";

    /// <summary>The environment variable advertising an optional logical deployment identifier on a Handler SDK worker.</summary>
    public const string DeploymentIdVariable = "BIFROST_DEPLOYMENT_ID";

    /// <summary>The default container image repository for <see cref="BifrostServerResource"/>.</summary>
    public const string DefaultServerImage = "ghcr.io/lvlup-sw/bifrost-server";

    /// <summary>The meters Bifrost emits: local execution, durable dispatch, durable scaling, scheduling and step telemetry.</summary>
    public const string MeterNames = Bifrost.Diagnostics.BifrostTelemetryNames.Meters;

    /// <summary>The activity sources Bifrost emits across HTTP transport, client, durable execution, agent framework hosting, server, and step execution.</summary>
    public const string ActivitySourceNames = Bifrost.Diagnostics.BifrostTelemetryNames.ActivitySources;

    /// <summary>The command name registered for triggering a sample or burst probe.</summary>
    public const string BurstProbeCommandName = "bifrost-burst-probe";

    /// <summary>The command name registered for refreshing schedule and pool health.</summary>
    public const string RefreshHealthCommandName = "bifrost-refresh-health";

    /// <summary>
    /// Adds a stateless <c>Bifrost.Server</c> container resource wired to <paramref name="database"/> over TCP HTTP/2,
    /// with startup schema migration, OpenTelemetry waterfall hints, Bifrost Inspector URL pill, and operator HTTP commands.
    /// </summary>
    /// <param name="builder">The distributed application builder.</param>
    /// <param name="name">The server resource name.</param>
    /// <param name="database">The PostgreSQL database resource providing durability.</param>
    /// <param name="http2Port">Optional host TCP port bound to the server's HTTP/2 endpoint.</param>
    /// <returns>The configured <see cref="BifrostServerResource"/> builder.</returns>
    public static IResourceBuilder<BifrostServerResource> AddBifrostServer(
        this IDistributedApplicationBuilder builder,
        string name,
        IResourceBuilder<IResourceWithConnectionString> database,
        int? http2Port = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(database);

        var resource = new BifrostServerResource(name);
        return builder.AddResource(resource)
            .WithImage(DefaultServerImage, "latest")
            .WithHttpEndpoint(port: http2Port, targetPort: 8080, name: BifrostServerResource.PrimaryEndpointName)
            .WithEndpoint(BifrostServerResource.PrimaryEndpointName, endpoint => endpoint.Transport = "http2")
            .WithReference(database)
            .WithEnvironment(PostgresConnectionVariable, database.Resource.ConnectionStringExpression)
            .WithEnvironment(MigrateOnStartupVariable, "true")
            .WaitFor(database)
            .WithBifrostInspector(endpointName: BifrostServerResource.PrimaryEndpointName)
            .WithBifrostTelemetry()
            .WithBifrostOperatorCommands(endpointName: BifrostServerResource.PrimaryEndpointName);
    }

    /// <summary>
    /// Adds a .NET <c>Bifrost.Server</c> project resource wired to <paramref name="database"/> over TCP HTTP/2,
    /// with startup schema migration, OpenTelemetry waterfall hints, Bifrost Inspector URL pill, and operator HTTP commands.
    /// </summary>
    /// <param name="builder">The distributed application builder.</param>
    /// <param name="name">The server resource name.</param>
    /// <param name="database">The PostgreSQL database resource providing durability.</param>
    /// <param name="projectPath">The path of the server's project file, relative to the AppHost project.</param>
    /// <param name="http2Port">Optional host TCP port bound to the server's HTTP/2 endpoint.</param>
    /// <returns>The configured <see cref="DotnetProjectResource"/> builder.</returns>
    public static IResourceBuilder<DotnetProjectResource> AddBifrostServer(
        this IDistributedApplicationBuilder builder,
        string name,
        IResourceBuilder<IResourceWithConnectionString> database,
        string projectPath,
        int? http2Port = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(projectPath);
        ArgumentNullException.ThrowIfNull(database);

        return builder.AddDotnetProject(name, projectPath)
            .WithHttpEndpoint(port: http2Port, name: BifrostServerResource.PrimaryEndpointName)
            .WithEndpoint(BifrostServerResource.PrimaryEndpointName, endpoint => endpoint.Transport = "http2")
            .WithReference(database)
            .WithEnvironment(PostgresConnectionVariable, database.Resource.ConnectionStringExpression)
            .WithEnvironment(MigrateOnStartupVariable, "true")
            .WaitFor(database)
            .WithBifrostInspector(endpointName: BifrostServerResource.PrimaryEndpointName)
            .WithBifrostTelemetry()
            .WithBifrostOperatorCommands(endpointName: BifrostServerResource.PrimaryEndpointName);
    }

    /// <summary>
    /// Wires a Handler SDK worker or client resource to a <see cref="BifrostServerResource"/>, injecting
    /// <see cref="ServerUrlVariable"/>, OpenTelemetry trace-waterfall sources, and startup dependency ordering.
    /// </summary>
    /// <typeparam name="TDestination">The destination worker or client resource type.</typeparam>
    /// <param name="builder">The worker or client resource builder.</param>
    /// <param name="server">The target <see cref="BifrostServerResource"/>.</param>
    /// <param name="deploymentId">Optional immutable deployment identifier advertised by the worker.</param>
    /// <returns>The same <paramref name="builder"/> for chaining.</returns>
    public static IResourceBuilder<TDestination> WithBifrostServer<TDestination>(
        this IResourceBuilder<TDestination> builder,
        IResourceBuilder<BifrostServerResource> server,
        string? deploymentId = null)
        where TDestination : IResourceWithEnvironment, IResourceWithWaitSupport
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(server);

        builder
            .WithReference(server)
            .WithEnvironment(ServerUrlVariable, server.Resource.Http2Endpoint)
            .WithBifrostTelemetry()
            .WaitFor(server);

        if (!string.IsNullOrWhiteSpace(deploymentId))
        {
            builder.WithEnvironment(DeploymentIdVariable, deploymentId.Trim());
        }

        return builder;
    }

    /// <summary>
    /// Wires a Handler SDK worker or client resource to a project-hosted <c>Bifrost.Server</c> resource, injecting
    /// <see cref="ServerUrlVariable"/>, OpenTelemetry trace-waterfall sources, and startup dependency ordering.
    /// </summary>
    /// <typeparam name="TDestination">The destination worker or client resource type.</typeparam>
    /// <param name="builder">The worker or client resource builder.</param>
    /// <param name="server">The project-hosted <c>Bifrost.Server</c> resource.</param>
    /// <param name="endpointName">The HTTP/2 endpoint name on <paramref name="server"/> (defaults to <c>http</c>).</param>
    /// <param name="deploymentId">Optional immutable deployment identifier advertised by the worker.</param>
    /// <returns>The same <paramref name="builder"/> for chaining.</returns>
    public static IResourceBuilder<TDestination> WithBifrostServer<TDestination>(
        this IResourceBuilder<TDestination> builder,
        IResourceBuilder<DotnetProjectResource> server,
        string endpointName = BifrostServerResource.PrimaryEndpointName,
        string? deploymentId = null)
        where TDestination : IResourceWithEnvironment, IResourceWithWaitSupport
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(server);
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);

        var endpoint = server.GetEndpoint(endpointName);
        builder
            .WithEnvironment(ServerUrlVariable, endpoint)
            .WithBifrostTelemetry()
            .WaitFor(server);

        if (!string.IsNullOrWhiteSpace(deploymentId))
        {
            builder.WithEnvironment(DeploymentIdVariable, deploymentId.Trim());
        }

        return builder;
    }

    /// <summary>
    /// Registers a one-click Bifrost Inspector URL pill in the .NET Aspire Dashboard.
    /// </summary>
    /// <typeparam name="T">The resource type exposing HTTP endpoints.</typeparam>
    /// <param name="builder">The target resource builder.</param>
    /// <param name="path">The relative path where Bifrost Inspector is mapped.</param>
    /// <param name="displayText">The display label rendered on the Aspire Dashboard pill.</param>
    /// <param name="endpointName">An optional named HTTP endpoint on the resource.</param>
    /// <returns>The same resource builder for chaining.</returns>
    public static IResourceBuilder<T> WithBifrostInspector<T>(
        this IResourceBuilder<T> builder,
        string path = "/bifrost",
        string displayText = "Workflows & Pools",
        string? endpointName = null)
        where T : IResourceWithEndpoints
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        ArgumentException.ThrowIfNullOrWhiteSpace(displayText);

        var normalizedPath = NormalizePath(path);
        string? trimmedEndpoint = string.IsNullOrWhiteSpace(endpointName) ? null : endpointName.Trim();
        builder.WithAnnotation(new BifrostInspectorAnnotation(normalizedPath, displayText, trimmedEndpoint));

        if (trimmedEndpoint is not null)
        {
            return builder.WithUrlForEndpoint(
                trimmedEndpoint,
                _ => new ResourceUrlAnnotation
                {
                    Url = normalizedPath,
                    DisplayText = displayText,
                });
        }

        return builder.WithUrls(context =>
        {
            var url = context.Urls.FirstOrDefault(url => url.Endpoint?.Scheme == "https")
                ?? context.Urls.FirstOrDefault(url => url.Endpoint?.Scheme == "http");
            if (url is not null)
            {
                context.Urls.Add(new ResourceUrlAnnotation
                {
                    Url = new Uri(new Uri(url.Url), normalizedPath).AbsoluteUri,
                    DisplayText = displayText,
                    Endpoint = url.Endpoint,
                });
            }
        });
    }

    /// <summary>
    /// Configures Bifrost OpenTelemetry meter and activity source hints on the resource and, when the AppHost runs locally,
    /// the experimental OTLP diagnostic variables.
    /// </summary>
    /// <remarks>
    /// The <c>OTEL_DOTNET_EXPERIMENTAL_*</c> variables are set only in run mode, so a published deployment never inherits
    /// experimental exporter behavior from the AppHost.
    /// </remarks>
    /// <typeparam name="T">The resource type supporting environment variables.</typeparam>
    /// <param name="builder">The target resource builder.</param>
    /// <returns>The same resource builder for chaining.</returns>
    public static IResourceBuilder<T> WithBifrostTelemetry<T>(this IResourceBuilder<T> builder)
        where T : IResourceWithEnvironment
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder
            .WithEnvironment(TelemetryEnabledVariable, "true")
            .WithEnvironment(MetersVariable, MeterNames)
            .WithEnvironment(ActivitySourcesVariable, ActivitySourceNames);
        if (!builder.ApplicationBuilder.ExecutionContext.IsRunMode)
        {
            return builder;
        }

        return builder
            .WithEnvironment("OTEL_DOTNET_EXPERIMENTAL_OTLP_EMIT_EXCEPTION_LOG_ATTRIBUTES", "true")
            .WithEnvironment("OTEL_DOTNET_EXPERIMENTAL_OTLP_EMIT_EVENT_LOG_ATTRIBUTES", "true")
            .WithEnvironment("OTEL_DOTNET_EXPERIMENTAL_OTLP_RETRY", "in_memory");
    }

    /// <summary>
    /// Registers Aspire Dashboard HTTP commands for triggering a burst/sample probe and refreshing pool and schedule health.
    /// </summary>
    /// <typeparam name="T">The resource type exposing HTTP endpoints.</typeparam>
    /// <param name="builder">The target resource builder.</param>
    /// <param name="basePath">The base path where Bifrost Inspector is mapped.</param>
    /// <param name="endpointName">The HTTP endpoint that serves the Inspector.</param>
    /// <returns>The same resource builder for chaining.</returns>
    public static IResourceBuilder<T> WithBifrostOperatorCommands<T>(
        this IResourceBuilder<T> builder,
        string basePath = "/bifrost",
        string? endpointName = null)
        where T : IResourceWithEndpoints
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(basePath);

        var normalizedBase = NormalizeBasePath(basePath);
        endpointName = string.IsNullOrWhiteSpace(endpointName)
            ? builder.Resource.Annotations.OfType<BifrostInspectorAnnotation>().LastOrDefault()?.EndpointName
            : endpointName.Trim();

        return builder
            .WithHttpCommand(
                path: $"{normalizedBase}/api/commands/burst-probe",
                displayName: "Trigger Bifrost burst probe",
                endpointName: endpointName,
                commandName: BurstProbeCommandName,
                commandOptions: new HttpCommandOptions
                {
                    Method = HttpMethod.Post,
                    Description = "Triggers a sample multi-tenant burst and workflow probe on the Bifrost host.",
                    IconName = "FlashFlow",
                    IconVariant = IconVariant.Regular,
                    IsHighlighted = true,
                })
            .WithHttpCommand(
                path: $"{normalizedBase}/api/commands/refresh-health",
                displayName: "Refresh Bifrost pool & schedule health",
                endpointName: endpointName,
                commandName: RefreshHealthCommandName,
                commandOptions: new HttpCommandOptions
                {
                    Method = HttpMethod.Post,
                    Description = "Refreshes pool concurrency, fairness queue snapshots, and schedule health.",
                    IconName = "ArrowClockwise",
                    IconVariant = IconVariant.Regular,
                });
    }

    private static string NormalizePath(string path)
    {
        var trimmed = path.Trim();
        return trimmed.StartsWith('/') ? trimmed : "/" + trimmed;
    }

    private static string NormalizeBasePath(string basePath)
    {
        var normalized = NormalizePath(basePath).TrimEnd('/');
        return normalized.Length == 0 ? string.Empty : normalized;
    }
}
