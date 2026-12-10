// =============================================================================
// <copyright file="BifrostInstallation.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Dotnet;

namespace Bifrost.Aspire;

/// <summary>The environment variables that <see cref="BifrostInstallationExtensions.AddBifrostInstallation"/> sets on its hosts.</summary>
/// <remarks>A host reads these names without a reference to Aspire. The connection variables carry the name of a connection
/// string, so the host reads <c>ConnectionStrings:{value}</c>.</remarks>
public static class BifrostInstallationVariables
{
    /// <summary>The installation name.</summary>
    public const string Installation = "BIFROST_INSTALLATION";

    /// <summary>The host role: <see cref="CoordinatorRole"/> or <see cref="RunnerRole"/>.</summary>
    public const string Role = "BIFROST_ROLE";

    /// <summary>The connection-string name of the workload database.</summary>
    public const string WorkloadConnection = "BIFROST_WORKLOAD_CONNECTION";

    /// <summary>The connection-string name of the runner ledger database. Only the runner receives it.</summary>
    public const string RunnerConnection = "BIFROST_RUNNER_CONNECTION";

    /// <summary>The service-discovery name of the trusted worker runner. Only the coordinator receives it.</summary>
    public const string WorkerRunner = "BIFROST_WORKER_RUNNER";

    /// <summary>The <see cref="Role"/> value of the coordinator host.</summary>
    public const string CoordinatorRole = "coordinator";

    /// <summary>The <see cref="Role"/> value of the trusted worker runner host.</summary>
    public const string RunnerRole = "runner";
}

/// <summary>The two host projects of a Bifrost installation.</summary>
/// <remarks>The paths are named properties, so a caller cannot swap the two roles by argument order.</remarks>
public sealed record BifrostInstallationProjects
{
    /// <summary>Gets the path of the coordinator project file, relative to the AppHost.</summary>
    public required string CoordinatorProjectPath { get; init; }

    /// <summary>Gets the path of the trusted worker runner project file, relative to the AppHost.</summary>
    public required string RunnerProjectPath { get; init; }
}

/// <summary>Configures <see cref="BifrostInstallationExtensions.AddBifrostInstallation"/>.</summary>
public sealed class BifrostInstallationOptions
{
    /// <summary>Gets or sets whether the workload and runner ledger databases share one PostgreSQL server.</summary>
    /// <remarks>The default, false, starts two servers, so the protected-mode check for a separate ledger cluster passes.</remarks>
    public bool SharePostgresServer { get; set; }

    /// <summary>Gets or sets whether each PostgreSQL server keeps its data in a named volume across AppHost restarts.</summary>
    public bool PersistData { get; set; }

    /// <summary>Gets or sets the path where the coordinator maps the Bifrost Inspector.</summary>
    public string InspectorPath { get; set; } = "/bifrost";
}

/// <summary>The resources of one Bifrost installation in an AppHost.</summary>
public sealed class BifrostInstallation
{
    internal BifrostInstallation(string name, IResourceBuilder<DotnetProjectResource> coordinator, IResourceBuilder<DotnetProjectResource> runner,
        IResourceBuilder<PostgresServerResource> workloadServer, IResourceBuilder<PostgresDatabaseResource> workloadDatabase,
        IResourceBuilder<PostgresServerResource> runnerServer, IResourceBuilder<PostgresDatabaseResource> runnerDatabase)
    {
        this.Name = name;
        this.Coordinator = coordinator;
        this.Runner = runner;
        this.WorkloadServer = workloadServer;
        this.WorkloadDatabase = workloadDatabase;
        this.RunnerServer = runnerServer;
        this.RunnerDatabase = runnerDatabase;
    }

    /// <summary>Gets the installation name.</summary>
    public string Name { get; }

    /// <summary>Gets the coordinator host, which runs the workflow coordinator and the dispatcher.</summary>
    public IResourceBuilder<DotnetProjectResource> Coordinator { get; }

    /// <summary>Gets the trusted worker runner host.</summary>
    public IResourceBuilder<DotnetProjectResource> Runner { get; }

    /// <summary>Gets the PostgreSQL server of the workload database.</summary>
    public IResourceBuilder<PostgresServerResource> WorkloadServer { get; }

    /// <summary>Gets the workload database: workflow state, timers and the supervisor.</summary>
    public IResourceBuilder<PostgresDatabaseResource> WorkloadDatabase { get; }

    /// <summary>Gets the PostgreSQL server of the runner ledger. It is <see cref="WorkloadServer"/> when the servers are shared.</summary>
    public IResourceBuilder<PostgresServerResource> RunnerServer { get; }

    /// <summary>Gets the runner's launch ledger database.</summary>
    public IResourceBuilder<PostgresDatabaseResource> RunnerDatabase { get; }
}

/// <summary>Adds a coordinator, a trusted worker runner and their PostgreSQL databases to an AppHost in one call.</summary>
public static class BifrostInstallationExtensions
{
    /// <summary>Adds a Bifrost installation: a coordinator host, a trusted worker runner host and their two databases.</summary>
    /// <remarks>
    /// The resources are <c>{name}-coordinator</c>, <c>{name}-runner</c>, the databases <c>{name}-workload</c> and
    /// <c>{name}-runner-ledger</c>, and their servers. The coordinator references the workload database and the runner, and
    /// carries the Inspector link, the telemetry hints and the operator commands. A project with no HTTPS endpoint in its launch
    /// profile gets an HTTPS endpoint named <c>https</c>, also when the profile has an HTTP endpoint. The runner references both databases. Both
    /// hosts receive the <see cref="BifrostInstallationVariables"/> and wait for their databases.
    /// </remarks>
    /// <param name="builder">The AppHost builder.</param>
    /// <param name="name">The installation name, used as the prefix of every resource name.</param>
    /// <param name="projects">The coordinator and runner project files.</param>
    /// <param name="configure">Sets the PostgreSQL topology, data persistence and the Inspector path.</param>
    /// <returns>The installation and its resource builders.</returns>
    public static BifrostInstallation AddBifrostInstallation(
        this IDistributedApplicationBuilder builder, string name, BifrostInstallationProjects projects,
        Action<BifrostInstallationOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(projects);
        ArgumentException.ThrowIfNullOrWhiteSpace(projects.CoordinatorProjectPath, nameof(projects));
        ArgumentException.ThrowIfNullOrWhiteSpace(projects.RunnerProjectPath, nameof(projects));
        var options = new BifrostInstallationOptions();
        configure?.Invoke(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.InspectorPath, nameof(configure));

        var workloadServer = Server(builder, $"{name}-postgres", options);
        var runnerServer = options.SharePostgresServer ? workloadServer : Server(builder, $"{name}-runner-postgres", options);
        var workload = workloadServer.AddDatabase($"{name}-workload");
        var ledger = runnerServer.AddDatabase($"{name}-runner-ledger");

        var runner = WithHttps(builder.AddDotnetProject($"{name}-runner", projects.RunnerProjectPath))
            .WithEnvironment(BifrostInstallationVariables.Installation, name)
            .WithEnvironment(BifrostInstallationVariables.Role, BifrostInstallationVariables.RunnerRole)
            .WithEnvironment(BifrostInstallationVariables.WorkloadConnection, workload.Resource.Name)
            .WithEnvironment(BifrostInstallationVariables.RunnerConnection, ledger.Resource.Name)
            .WithReference(workload)
            .WithReference(ledger)
            .WaitFor(workload)
            .WaitFor(ledger)
            .WithBifrostTelemetry();

        var coordinator = WithHttps(builder.AddDotnetProject($"{name}-coordinator", projects.CoordinatorProjectPath))
            .WithEnvironment(BifrostInstallationVariables.Installation, name)
            .WithEnvironment(BifrostInstallationVariables.Role, BifrostInstallationVariables.CoordinatorRole)
            .WithEnvironment(BifrostInstallationVariables.WorkloadConnection, workload.Resource.Name)
            .WithEnvironment(BifrostInstallationVariables.WorkerRunner, runner.Resource.Name)
            .WithReference(workload)
            .WithReference(runner)
            .WaitFor(workload)
            .WithBifrostTelemetry()
            .WithBifrostInspector(options.InspectorPath)
            .WithBifrostOperatorCommands(options.InspectorPath);

        return new BifrostInstallation(name, coordinator, runner, workloadServer, workload, runnerServer, ledger);
    }

    private static IResourceBuilder<DotnetProjectResource> WithHttps(IResourceBuilder<DotnetProjectResource> project) =>
        project.Resource.Annotations.OfType<EndpointAnnotation>().Any(endpoint => endpoint.UriScheme == "https")
            ? project
            : project.WithHttpsEndpoint(name: "https");

    private static IResourceBuilder<PostgresServerResource> Server(
        IDistributedApplicationBuilder builder, string name, BifrostInstallationOptions options)
    {
        var server = builder.AddPostgres(name);
        return options.PersistData ? server.WithDataVolume() : server;
    }
}
