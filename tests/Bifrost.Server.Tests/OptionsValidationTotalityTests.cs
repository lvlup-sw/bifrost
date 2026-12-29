// =============================================================================
// <copyright file="OptionsValidationTotalityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Npgsql;
using TUnit.Core;

namespace Bifrost.Server.Tests;

/// <summary>
/// Verifies closed run-domain discriminators and <see cref="IValidateOptions{TOptions}"/> totality on <see cref="BifrostServerOptions"/> (DR-25, DR-29).
/// </summary>
public sealed class OptionsValidationTotalityTests
{
    [Test]
    public async Task RunArtifactOrigin_RoundTripsPublishedProgramsAndWorkerDeployments()
    {
        var program = RunArtifactOrigin.Parse("program:billing-v4");
        var worker = RunArtifactOrigin.Parse("deploy-123");

        var programSummary = program.Match(
            static w => "worker:" + w.DeploymentId,
            static p => p.StorageDeploymentId);
        var workerSummary = worker.Match(
            static w => "worker:" + w.DeploymentId,
            static p => p.StorageDeploymentId);

        await Assert.That(programSummary).IsEqualTo("program:billing-v4");
        await Assert.That(workerSummary).IsEqualTo("worker:deploy-123");
    }

    [Test]
    public async Task RunScopeKind_ExhaustivelyClassifiesRootSubworkflowAndForkArm()
    {
        var root = RunScopeKind.Parse("order-42");
        var sub = RunScopeKind.Parse("sub:parent-1:step-a");
        var arm = RunScopeKind.Parse("arm:parent-1:branch-0");

        static string Describe(RunScopeKind kind) => kind.Match(
            static r => "root:" + r.ScopeKey,
            static s => "sub:" + s.ScopeKey,
            static a => "arm:" + a.ScopeKey);

        await Assert.That(Describe(root)).IsEqualTo("root:order-42");
        await Assert.That(Describe(sub)).IsEqualTo("sub:sub:parent-1:step-a");
        await Assert.That(Describe(arm)).IsEqualTo("arm:arm:parent-1:branch-0");
    }

    [Test]
    public async Task BifrostServerOptionsValidator_RejectsInvalidSigningKeyRingConfigurations()
    {
        var probe = new BifrostServerOptions();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
        {
            probe.LeaseSigningKey = new byte[4];
            return Task.CompletedTask;
        });

        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=127.0.0.1;Port=5432;Database=bifrost_opt_probe;Username=postgres;Password=postgres");
        var services = new ServiceCollection();
        services.AddBifrostServer(dataSource, options =>
        {
            options.AllowEphemeralSigningKey = false;
            options.LeaseSigningKey = new byte[32];
            options.HandlerTransportSigningKeyId = "kid-without-secret";
        });

        await using var provider = services.BuildServiceProvider();
        var validator = provider.GetRequiredService<IValidateOptions<BifrostServerOptions>>();
        var options = provider.GetRequiredService<BifrostServerOptions>();

        var result = validator.Validate(Microsoft.Extensions.Options.Options.DefaultName, options);
        await Assert.That(result.Failed).IsTrue();
    }

    /// <summary>
    /// Verifies that <see cref="HttpRemoteContinuationBindings.RegisterJsonPointerHint"/> validates RFC 6901 tilde escapes across all pointer segments.
    /// </summary>
    [Test]
    public async Task RegisterJsonPointerHint_MultiSegmentInvalidEscape_ThrowsFormatException()
    {
        using var httpClient = new System.Net.Http.HttpClient();
        await using var bindings = new HttpRemoteContinuationBindings(httpClient, new FixedEndpointResolver());

        bindings.RegisterJsonPointerHint("tenant-a", "dep-1", "bind-ok", "/customer/a~1b~0c");

        await Assert.That(() => bindings.RegisterJsonPointerHint("tenant-a", "dep-1", "bind-bad-seg2", "/valid/~2bad"))
            .Throws<FormatException>();
        await Assert.That(() => bindings.RegisterJsonPointerHint("tenant-a", "dep-1", "bind-trailing-tilde", "/valid/seg~"))
            .Throws<FormatException>();
    }

    private sealed class FixedEndpointResolver : IServerHandlerEndpointResolver
    {
        private static readonly Uri Endpoint = new("https://127.0.0.1:8443");

        public Uri ResolveEndpoint(string tenant, string? deploymentId, string? jobKey = null) => Endpoint;
    }
}
