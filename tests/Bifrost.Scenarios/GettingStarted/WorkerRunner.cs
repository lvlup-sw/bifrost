// The getting-started scenarios for the worker runner packages: the trusted runner host, the local Docker backend and the
// conformance kit. src/Bifrost.WorkerRunner.Hosting/README.md, src/Bifrost.WorkerRunner.Docker/README.md and
// src/Bifrost.WorkerRunner.Testing/README.md quote the snippets below.
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Bifrost.WorkerRunner.Docker;
using Bifrost.WorkerRunner.Hosting;
using Bifrost.WorkerRunner.Testing;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Scenarios.GettingStarted;

internal static class WorkerRunnerHost
{
    internal static async Task<WebApplication> BuildAsync(WebApplicationBuilder builder, string manifestPath,
        string approvedManifestSha256, NpgsqlDataSource workloadDataSource, NpgsqlDataSource runnerDataSource)
    {
        #region worker-runner-host
        var deployments = await PinnedWorkerIsolationDeployments.LoadAsync(manifestPath, approvedManifestSha256);
        builder.Services.AddSingleton<IWorkerIsolationDeployments>(deployments);
        builder.Services.AddScoped(services => new TrustedWorkerRunner(
            workloadDataSource,
            services.GetRequiredService<VisitAndResultStore>(),
            services.GetRequiredService<PostgresAllocator>(),
            runnerDataSource,
            services.GetRequiredService<IWorkerIsolationDeployments>(),
            services.GetRequiredService<IWorkerIsolationBackend>(),
            services.GetService<RecoveryRuntimeSession>()));

        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostTrustedWorkerRunner("trusted-worker-dispatcher");
        #endregion
        return app;
    }

    internal static void AddDocker(WebApplicationBuilder builder, string dataRoot)
    {
        #region worker-runner-docker
        builder.Services.AddBifrostDockerWorkerIsolation(options =>
        {
            options.StateDirectory = Path.Combine(dataRoot, "runner-state");
            options.ArtifactDirectory = Path.Combine(dataRoot, "artifacts");
        });
        #endregion
    }
}

internal sealed class MyBackendTarget : WorkerIsolationConformanceTarget
{
    private const string Image = "conformance-worker@sha256:0000000000000000000000000000000000000000000000000000000000000000";

    private readonly string dataRoot = Path.Combine(Path.GetTempPath(), "bifrost-conformance", Guid.NewGuid().ToString("N"));

    public override IWorkerIsolationBackend CreateBackend() => new DockerWorkerIsolationBackend(new DockerWorkerIsolationOptions
    {
        StateDirectory = Path.Combine(this.dataRoot, "state"),
        ArtifactDirectory = Path.Combine(this.dataRoot, "artifacts"),
    });

    public override WorkerIsolationDeployment Deployment(WorkerConformanceBehavior behavior, IsolatedWorkerRequest request) =>
        new(request.Executable.ArtifactDigest, Image, "65534:65534");
}

/// <summary>Shows a conformance suite for a backend. It is abstract, so it runs only in a project that derives from it.</summary>
internal abstract class MyBackendConformanceTests
{
    #region worker-runner-conformance
    public static IEnumerable<string> CaseNames() => WorkerIsolationConformance.Cases.Select(entry => entry.Name);

    [Test]
    [MethodDataSource(nameof(CaseNames))]
    public async Task Case_Passes(string name) =>
        await WorkerIsolationConformance.Find(name).RunAsync(new MyBackendTarget());
    #endregion
}
