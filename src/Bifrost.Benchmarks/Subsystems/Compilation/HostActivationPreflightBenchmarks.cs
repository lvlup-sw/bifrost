// =============================================================================
// <copyright file="HostActivationPreflightBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;

using BenchmarkDotNet.Attributes;

using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Benchmarks.Subsystems.Compilation;

/// <summary>
/// Measures production host activation preflight (both realistic unaligned registration-order
/// and pre-aligned configurations) and executable manifest verification across service roles.
/// </summary>
[MemoryDiagnoser]
public class HostActivationPreflightBenchmarks
{
    private const string DigestSeed = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    private HostActivationCheck _unalignedActivationCheck = null!;
    private HostActivationCheck _alignedActivationCheck = null!;
    private HostWorkerDeployment _workerDeployment = null!;
    private ActivationManifest _activationManifest = null!;

    /// <summary>
    /// Gets or sets the deployed service role under preflight verification.
    /// </summary>
    [Params(ServiceRole.Coordinator, ServiceRole.Dispatcher, ServiceRole.Worker)]
    public ServiceRole Role { get; set; }

    /// <summary>
    /// Compiles the Large service graph and prepares realistic unaligned host registrations,
    /// aligned host registrations, worker readiness, and executable manifests.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        var (graph, modules) = ServiceCompilationBenchmarks.CreateServiceGraph("Large");
        var compilation = ServiceCompiler.Compile(graph, modules);
        if (!compilation.IsSuccess || compilation.Service is null)
        {
            throw new InvalidOperationException("Failed to compile Large service graph for HostPreflight benchmark.");
        }

        var compiled = compilation.Service;
        var coordinatorRequirements = RoleArtifacts.Requirements(compiled.Coordinator);
        using var settingsDoc = JsonDocument.Parse("""{"region":"us-east-1","maxConcurrency":64}""");
        _activationManifest = ActivationManifest.Create(
            compiled.Coordinator,
            compiled.Worker,
            DigestSeed,
            coordinatorRequirements.Bindings.Select(binding => new ActivationComponent(binding.Id, DigestSeed)),
            coordinatorRequirements.SchemaIds.Select(schema => new ActivationComponent(schema, DigestSeed)),
            compiled.Worker.Jobs.Select(job => new ActivatedJobExecutable(
                job.Key,
                job.Handler.Id,
                DigestSeed,
                DigestSeed,
                DigestSeed,
                DigestSeed)),
            settingsDoc.RootElement);

        var requirements = Role switch
        {
            ServiceRole.Coordinator => coordinatorRequirements,
            ServiceRole.Dispatcher => RoleArtifacts.Requirements(compiled.Dispatcher),
            ServiceRole.Worker => RoleArtifacts.Requirements(compiled.Worker),
            _ => throw new ArgumentOutOfRangeException(nameof(Role)),
        };

        var unalignedRegistration = CreateRealisticUnalignedRegistration(requirements);
        var alignedRegistration = new HostRegistration(
            HostExecutionMode.Durable,
            requirements.Bindings,
            requirements.SchemaIds,
            requirements.Header.RequiredCapabilities,
            requirements.Resources);

        _unalignedActivationCheck = new HostActivationCheck(
            requirements,
            unalignedRegistration,
            Role,
            compiled.Digest,
            HostConfigurationSource.Json,
            RoleSchemaVersion: requirements.Header.RoleSchemaVersion,
            RequiredMode: HostExecutionMode.Durable)
        {
            ActivationId = _activationManifest.Identity,
        };

        _alignedActivationCheck = new HostActivationCheck(
            requirements,
            alignedRegistration,
            Role,
            compiled.Digest,
            HostConfigurationSource.Json,
            RoleSchemaVersion: requirements.Header.RoleSchemaVersion,
            RequiredMode: HostExecutionMode.Durable)
        {
            ActivationId = _activationManifest.Identity,
        };

        _workerDeployment = new HostWorkerDeployment(compiled.Graph.ServiceKey, compiled.Digest, AvailableReplicas: 4)
        {
            ActivationId = _activationManifest.Identity,
        };

        if (!HostPreflight.Check(_unalignedActivationCheck, HostProfile.Production, _workerDeployment).IsReady
            || !HostPreflight.Check(_alignedActivationCheck, HostProfile.Production, _workerDeployment).IsReady)
        {
            throw new InvalidOperationException($"HostPreflight fixture for {Role} was not ready.");
        }

        if (HostPreflight.CheckExecutable(_unalignedActivationCheck, _activationManifest) is not null)
        {
            throw new InvalidOperationException($"CheckExecutable fixture for {Role} returned a diagnostic.");
        }
    }

    /// <summary>
    /// Validates role requirements against realistic unaligned host registrations (registration-order
    /// shuffled/interleaved bindings, schemas, capabilities, and resources plus extra host registrations).
    /// </summary>
    /// <returns>The preflight readiness report.</returns>
    [Benchmark(Baseline = true)]
    public HostPreflightReport CheckProductionPreflight() =>
        HostPreflight.Check(_unalignedActivationCheck, HostProfile.Production, _workerDeployment);

    /// <summary>
    /// Validates role requirements when host registrations match pre-sorted role requirement arrays.
    /// </summary>
    /// <returns>The preflight readiness report.</returns>
    [Benchmark]
    public HostPreflightReport CheckProductionPreflightAligned() =>
        HostPreflight.Check(_alignedActivationCheck, HostProfile.Production, _workerDeployment);

    /// <summary>
    /// Validates the immutable executable activation manifest against the role activation contract.
    /// </summary>
    /// <returns>Null when the executable manifest matches the activation contract.</returns>
    [Benchmark]
    public HostPreflightDiagnostic? CheckExecutableManifest() =>
        HostPreflight.CheckExecutable(_unalignedActivationCheck, _activationManifest);

    private static HostRegistration CreateRealisticUnalignedRegistration(RoleRequirements requirements)
    {
        var bindings = InterleaveReverse(requirements.Bindings)
            .Add(new BindingReference("host.extra.telemetry.hook", ["urn:host:event:v1"], "urn:host:telemetry:v1"));

        var schemas = InterleaveReverse(requirements.SchemaIds)
            .Add("urn:host:telemetry:v1")
            .Add("urn:host:event:v1")
            .Add("urn:host:audit:v1");

        var capabilities = InterleaveReverse(requirements.Header.RequiredCapabilities)
            .Add("host.observability.otlp")
            .Add("host.healthchecks");

        var resources = InterleaveReverse(requirements.Resources)
            .Add(new LogicalResource(LogicalResourceKind.Pool, "host-maintenance-pool"))
            .Add(new LogicalResource(LogicalResourceKind.Dependency, "host-telemetry-sink"));

        return new HostRegistration(
            HostExecutionMode.Durable,
            bindings,
            schemas,
            capabilities,
            resources);
    }

    private static ImmutableArray<T> InterleaveReverse<T>(ImmutableArray<T> items)
    {
        if (items.IsDefaultOrEmpty)
        {
            return [];
        }

        var builder = ImmutableArray.CreateBuilder<T>(items.Length + 4);
        for (var i = items.Length - 1; i >= 0; i -= 2)
        {
            builder.Add(items[i]);
        }

        for (var i = items.Length - 2; i >= 0; i -= 2)
        {
            builder.Add(items[i]);
        }

        return builder.ToImmutable();
    }
}
