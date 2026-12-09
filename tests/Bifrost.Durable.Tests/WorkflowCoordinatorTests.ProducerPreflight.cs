using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments("policy")]
    [Arguments("schema")]
    [Arguments("missing-input")]
    [Arguments("duplicate-input")]
    [Arguments("graph")]
    [Arguments("valid")]
    public async Task StandaloneIngressValidatesBeforeStart(string setup)
    {
        var compiled = Compile();
        var job = compiled.Worker.Jobs.Single();
        var catalog = compiled.JobsFor(ServiceRole.Worker);
        var key = new JobKeyV1(catalog.Header.ServiceKey, job.Key.Name, job.Key.Version);
        var bindings = new FixtureBindings(compiled.Coordinator);
        var manifest = ActivationManifest.Create(compiled.Coordinator, compiled.Worker, bindings.ArtifactDigest,
            bindings.Bindings, bindings.Readers,
            [new ActivatedJobExecutable(job.Key, job.Handler.Id, Digest("worker"), Digest("handler"), Digest("input"), Digest(Schema))],
            System.Text.Json.JsonSerializer.SerializeToElement(new { }));
        var services = new ServiceCollection();
        services.AddSingleton(new WorkflowActivationCatalog(new WorkflowActivation(manifest, compiled.Coordinator, bindings)));
        services.AddSingleton(new DurableDispatchRoutes([compiled.Dispatcher], [new(compiled.Digest, job.Key, "pool", new() { Pool = 1, PerTenant = 1 })]));
        if (setup != "policy")
        {
            services.AddScoped<IJobStartPolicy, ProducerPolicy>();
        }

        if (setup != "missing-input")
        {
            var input = RemoteJobInput.Create(key, setup == "schema" ? "different" : job.InputSchema, FixtureFairnessJson.Default.Int32);
            services.AddSingleton(input);
            if (setup == "duplicate-input")
            {
                services.AddSingleton(input);
            }
        }

        services.AddDurableJobStarts(setup == "graph" ? catalog with { Header = catalog.Header with { GraphDigest = Digest("other") } } : catalog);
        await using var provider = services.BuildServiceProvider();
        var startup = provider.GetServices<IHostedService>().OfType<IHostedLifecycleService>().Single();
        if (setup == "valid")
        {
            await startup.StartingAsync(default);
        }
        else if (setup == "duplicate-input")
        {
            await Assert.ThrowsAsync<ArgumentException>(() => startup.StartingAsync(default));
        }
        else
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() => startup.StartingAsync(default));
        }
    }
}
