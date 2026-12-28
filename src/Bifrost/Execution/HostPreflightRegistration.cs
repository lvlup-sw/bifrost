// =============================================================================
// <copyright file="HostPreflightRegistration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Bifrost.Execution;

/// <summary>The deployment profile and observed worker availability selected for a host.</summary>
public sealed record HostDeploymentProfile(
    HostProfile Profile, HostWorkerDeployment? WorkerDeployment, HostConfigurationSource Source);

/// <summary>Observes the worker deployment registered for an exact service and graph.</summary>
public interface IHostWorkerDeploymentSource
{
    /// <summary>Returns a worker deployment observation, or null when the deployment is absent.</summary>
    ValueTask<HostWorkerDeployment?> GetDeploymentAsync(string serviceKey, string graphDigest,
        CancellationToken cancellationToken = default);

    /// <summary>Observes a worker deployment capable of serving the requested pinned activation when one is set.</summary>
    ValueTask<HostWorkerDeployment?> GetDeploymentAsync(string serviceKey, string graphDigest, string? activationId,
        CancellationToken cancellationToken = default) => this.GetDeploymentAsync(serviceKey, graphDigest, cancellationToken);
}

/// <summary>Reports the logical resources a backend actually configured for a compiled role.</summary>
/// <remarks>
/// When a source serves a role, preflight compares the role's requirements with the resources the source reports and ignores
/// <see cref="HostRegistration.Resources"/>, so a registration copied from the requirements cannot pass a check it never made.
/// </remarks>
public interface IHostResourceSource
{
    /// <summary>Returns the configured resources for the role, or null when this source does not serve it.</summary>
    /// <param name="activation">The compiled role and the host's registration.</param>
    /// <returns>The configured logical resources, or null.</returns>
    IReadOnlyCollection<LogicalResource>? GetConfiguredResources(HostActivationCheck activation);
}

/// <summary>A starting-phase validator that has access to the host's compiled role registrations.</summary>
public interface IHostRolePreflight : IHostedLifecycleService
{
    /// <summary>Gets whether the validator has at least one compiled role to check.</summary>
    bool HasRoleRegistration { get; }
}

/// <summary>A startup failure with its distinct configuration and readiness results.</summary>
public sealed class HostPreflightException : InvalidOperationException
{
    /// <summary>Creates a failure that exposes the redacted preflight report.</summary>
    public HostPreflightException(HostPreflightReport report)
        : base(Format(report)) => this.Report = report;

    /// <summary>The configuration and readiness report used to stop startup.</summary>
    public HostPreflightReport Report { get; }

    private static string Format(HostPreflightReport report)
    {
        ArgumentNullException.ThrowIfNull(report);
        return "Bifrost host preflight failed. " + string.Join(" ", report.ConfigurationErrors.Concat(report.ReadinessIssues));
    }
}

/// <summary>Runs role and deployment preflight in the host's starting phase.</summary>
public static class HostPreflightRegistration
{
    /// <summary>Configures deployment requirements independently of the host backend.</summary>
    /// <param name="services">The host service collection.</param>
    /// <param name="profile">The minimum guarantees for this deployment.</param>
    /// <param name="workerDeployment">The observed compatible worker deployment and its availability.</param>
    /// <param name="source">Where preflight diagnostics say the profile came from, such as <see cref="HostConfigurationSource.CSharp"/>.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostHostProfile(this IServiceCollection services, HostProfile profile,
        HostWorkerDeployment? workerDeployment = null, HostConfigurationSource? source = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(profile);
        if (services.Any(service => service.ServiceType == typeof(HostDeploymentProfile)))
        {
            throw new InvalidOperationException("A Bifrost host can select only one deployment profile.");
        }

        services.AddSingleton(new HostDeploymentProfile(profile, workerDeployment, source ?? HostConfigurationSource.Unspecified));
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, HostProfileGuard>());
        return services;
    }

    /// <summary>Registers the preflight used by a host with an explicit role registration.</summary>
    /// <param name="services">The host service collection.</param>
    /// <param name="activation">The compiled role and selected backend registration.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostHostPreflight(this IServiceCollection services, HostActivationCheck activation)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(activation);
        services.AddSingleton(activation);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, HostPreflightLifecycle>());
        return services;
    }

    /// <summary>Checks role configuration and then observes any worker deployment required for startup.</summary>
    public static async Task<HostPreflightReport> CheckStartupAsync(IServiceProvider services, HostActivationCheck activation,
        HostDeploymentProfile? deployment, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(activation);
        cancellationToken.ThrowIfCancellationRequested();
        activation = WithConfiguredResources(services, activation);
        var profile = deployment?.Profile ?? HostProfile.Development;
        var configured = HostPreflight.Check(activation, profile with { RequiresWorkerDeployment = false });
        if (!configured.IsConfigurationValid)
        {
            return configured;
        }

        var worker = deployment?.WorkerDeployment;
        var source = deployment?.Source ?? activation.Source;
        if (profile.RequiresWorkerDeployment)
        {
            var (observedWorker, failureReport) = await ObserveWorkerDeploymentAsync(
                services,
                activation,
                worker,
                source,
                cancellationToken);
            if (failureReport is not null)
            {
                return failureReport;
            }

            worker = observedWorker;
        }

        cancellationToken.ThrowIfCancellationRequested();
        return HostPreflight.Check(activation, profile, worker, source);
    }

    private static async Task<(HostWorkerDeployment? Worker, HostPreflightReport? Failure)> ObserveWorkerDeploymentAsync(
        IServiceProvider services,
        HostActivationCheck activation,
        HostWorkerDeployment? configuredWorker,
        HostConfigurationSource source,
        CancellationToken cancellationToken)
    {
        try
        {
            var observers = services.GetServices<IHostWorkerDeploymentSource>().Take(2).ToArray();
            if (observers.Length > 1 || (observers.Length == 1 && configuredWorker is not null))
            {
                HostPreflightReport conflict = new(
                    [new(activation.Role, "BF215", "worker-deployment", "conflicting sources",
                        source.At("/workerDeployment"), "Configure one source of worker deployment readiness.")],
                    []);
                return (null, conflict);
            }

            var worker = observers.Length == 1
                ? await observers[0].GetDeploymentAsync(
                    activation.Requirements.Header.ServiceKey,
                    activation.WorkerGraphDigest ?? activation.GraphDigest,
                    activation.ActivationId,
                    cancellationToken)
                : configuredWorker;
            return (worker, null);
        }
        catch (Exception error) when (error is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            HostPreflightReport unavailable = new(
                [],
                [new(activation.Role, "BF216", "worker-deployment", "observation unavailable",
                    source.At("/workerDeployment"), "The worker deployment readiness observation could not complete.")]);
            return (null, unavailable);
        }
    }

    private static HostActivationCheck WithConfiguredResources(IServiceProvider services, HostActivationCheck activation)
    {
        HashSet<LogicalResource>? configured = null;
        foreach (var source in services.GetServices<IHostResourceSource>())
        {
            if (source.GetConfiguredResources(activation) is { } resources)
            {
                (configured ??= []).UnionWith(resources);
            }
        }

        return configured is null
            ? activation
            : activation with { Registration = activation.Registration with { Resources = [.. configured] } };
    }

    private sealed class HostPreflightLifecycle(IServiceProvider services,
        IEnumerable<HostActivationCheck> activations, IEnumerable<HostDeploymentProfile> profiles) : IHostRolePreflight
    {
        public bool HasRoleRegistration => activations.Any();

        public async Task StartingAsync(CancellationToken cancellationToken)
        {
            var deployment = profiles.SingleOrDefault();
            var reports = new List<HostPreflightReport>();
            foreach (var activation in activations)
            {
                reports.Add(await CheckStartupAsync(services, activation, deployment, cancellationToken));
            }

            if (reports.Any(report => !report.IsReady))
            {
                throw new HostPreflightException(new([.. reports.SelectMany(report => report.ConfigurationErrors)],
                    [.. reports.SelectMany(report => report.ReadinessIssues)]));
            }
        }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class HostProfileGuard(IServiceProvider services, HostDeploymentProfile deployment) : IHostedLifecycleService
    {
        public Task StartingAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if ((deployment.Profile.RequiresDurableContinuation || deployment.Profile.RequiresWorkerDeployment)
                && !services.GetServices<IHostedService>().OfType<IHostRolePreflight>().Any(validator => validator.HasRoleRegistration))
            {
                throw new InvalidOperationException(
                    "Bifrost host preflight failed. The selected profile requires a compiled role preflight registration. " +
                    $"Location {deployment.Source.At("/profile")}.");
            }

            return Task.CompletedTask;
        }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
