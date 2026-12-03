// =============================================================================
// <copyright file="HostActivationPreflightTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;

using Strategos.Builders;
using Strategos.Services.Compilation;

namespace Strategos.Services.Tests;

/// <summary>Exercises the deployment profile and readiness diagnostics used by CI and hosts.</summary>
public sealed class HostActivationPreflightTests
{
    /// <summary>Rejects healthy local execution only when the selected profile requires durability.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task ProductionMinimumsAreIndependentOfTheSelectedBackend()
    {
        var local = Deployment(HostExecutionMode.Local, HostConfigurationSource.CSharp());
        var worker = new HostWorkerDeployment(local.Requirements.Header.ServiceKey, local.GraphDigest, 1);
        await Assert.That(HostPreflight.Check(local, HostProfile.Development).IsReady).IsTrue();
        var production = HostPreflight.Check(local, HostProfile.Production, worker);
        var failure = production.ConfigurationErrors.Single();
        await Assert.That(failure.Code).IsEqualTo("BF207");
        await Assert.That(failure.Requirement).IsEqualTo("durable-continuation");
        await Assert.That(failure.Observed).IsEqualTo("local backend");
        await Assert.That(failure.Location).StartsWith("HostActivationPreflightTests.cs:");
        await Assert.That(production.IsReady).IsFalse();
    }

    /// <summary>Separates an absent deployment from zero replicas and a ready replica.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task DistinguishesIncompatibleConfigurationFromADeploymentAtZeroReplicas()
    {
        var activation = Deployment(HostExecutionMode.Durable, HostConfigurationSource.Json);
        var missing = HostPreflight.Check(activation, HostProfile.Production);
        await Assert.That(missing.IsConfigurationValid).IsFalse();
        await Assert.That(missing.ConfigurationErrors.Single().Location).IsEqualTo("/workerDeployment");
        await Assert.That(missing.ReadinessIssues.Length).IsEqualTo(0);

        var deploymentJson = JsonSerializer.Serialize(new HostWorkerDeployment(
            activation.Requirements.Header.ServiceKey, activation.GraphDigest, 0), JsonSerializerOptions.Web);
        var zero = JsonSerializer.Deserialize<HostWorkerDeployment>(deploymentJson, JsonSerializerOptions.Web)!;
        var report = HostPreflight.Check(activation, HostProfile.Production, zero);
        await Assert.That(report.IsConfigurationValid).IsTrue();
        await Assert.That(report.IsReady).IsFalse();
        await Assert.That(report.ReadinessIssues.Single().Location).IsEqualTo("/workerDeployment/availableReplicas");
        await Assert.That(HostPreflight.Check(activation, HostProfile.Production, zero with { AvailableReplicas = 1 }).IsReady).IsTrue();
        var incompatible = HostPreflight.Check(activation, HostProfile.Production, zero with { ServiceKey = "unrelated" });
        await Assert.That(incompatible.IsConfigurationValid).IsFalse();
        await Assert.That(incompatible.ReadinessIssues.Length).IsEqualTo(0);
    }

    /// <summary>Locates mismatched registrations and graph digests without reporting supplied values.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task LocatesInvalidDeploymentValuesWithoutPrintingThem()
    {
        var activation = Deployment(HostExecutionMode.Durable, HostConfigurationSource.Json);
        const string placeholder = "postgres://private:fake-secret@host/";
        var invalid = activation with
        {
            GraphDigest = placeholder,
            Registration = activation.Registration with
            {
                Bindings = activation.Registration.Bindings.SetItem(0,
                    activation.Registration.Bindings[0] with { OutputSchema = placeholder }),
            },
        };
        var report = HostPreflight.Check(invalid, HostProfile.Development);
        var paths = report.ConfigurationErrors.Select(diagnostic => diagnostic.Location).ToArray();
        await Assert.That(paths).IsEquivalentTo(["/graphDigest", "/registration/bindings/0"]);
        await Assert.That(report.ConfigurationErrors.Select(diagnostic => diagnostic.Role).Distinct().Single()).IsEqualTo(ServiceRole.Worker);
        await Assert.That(string.Join("\n", report.ConfigurationErrors)).DoesNotContain(placeholder);
    }

    private static HostActivationCheck Deployment(HostExecutionMode mode, HostConfigurationSource source)
    {
        var builder = Service.Create("order-export");
        OrderExportDeclaration.Define(builder);
        var compiled = ServiceCompiler.Compile(builder.Build()).Service!;
        var requirements = RoleArtifacts.Requirements(compiled.Worker);
        return new(requirements, new HostRegistration(mode, requirements.Bindings, requirements.SchemaIds,
            requirements.Header.RequiredCapabilities, requirements.Resources), ServiceRole.Worker, compiled.Digest, source);
    }
}
