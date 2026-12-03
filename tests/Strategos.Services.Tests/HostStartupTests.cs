// =============================================================================
// <copyright file="HostStartupTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Strategos.Builders;
using Strategos.Execution;
using Strategos.Services.Compilation;

namespace Strategos.Services.Tests;

/// <summary>Exercises role preflight through the normal host lifecycle.</summary>
public sealed class HostStartupTests
{
    /// <summary>Fails before any listener starts when the profile requires durable continuation.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task HealthyLocalRoleCannotStartUnderProductionProfile()
    {
        var activation = LocalCoordinator();
        var listener = new Listener();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<IHostedService>(listener);
        builder.Services.AddStrategosHostProfile(HostProfile.Production);
        builder.Services.AddStrategosHostPreflight(activation);
        using var host = builder.Build();

        var failure = await Assert.ThrowsAsync<HostPreflightException>(() => host.StartAsync());
        await Assert.That(failure!.Report.ConfigurationErrors.Any(error => error.Requirement == "durable-continuation"))
            .IsTrue();
        await Assert.That(failure.Report.IsConfigurationValid).IsFalse();
        await Assert.That(listener.Started).IsFalse();
    }

    /// <summary>Starts a healthy local role under the development profile.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task HealthyLocalRoleStartsUnderDevelopmentProfile()
    {
        var listener = new Listener();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<IHostedService>(listener);
        builder.Services.AddStrategosHostProfile(HostProfile.Development);
        builder.Services.AddStrategosHostPreflight(LocalCoordinator());
        using var host = builder.Build();

        await host.StartAsync();
        await Assert.That(listener.Started).IsTrue();
        await host.StopAsync();
    }

    private static HostActivationCheck LocalCoordinator()
    {
        var builder = Service.Create("order-export");
        OrderExportDeclaration.Define(builder);
        var compiled = ServiceCompiler.Compile(builder.Build()).Service!;
        var requirements = RoleArtifacts.Requirements(compiled.Coordinator);
        var registration = new HostRegistration(HostExecutionMode.Local,
            requirements.Bindings,
            requirements.SchemaIds,
            requirements.Header.RequiredCapabilities,
            requirements.Resources);
        return new HostActivationCheck(requirements, registration, ServiceRole.Coordinator, compiled.Digest,
            HostConfigurationSource.Json);
    }

    private sealed class Listener : IHostedService
    {
        public bool Started { get; private set; }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            this.Started = true;
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
