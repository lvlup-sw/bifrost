using System.Text.Json;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Wolverine;

internal static class SharedEcho
{
    internal static async Task VerifyAsync(string database, CancellationToken ct)
    {
        var compiled = Echo.CompiledService;
        var job = Echo.Jobs.EchoV1;
        var contract = compiled.Worker.Jobs.Single();
        var bindings = new EmptyBindings();
        var executable = new ActivatedJobExecutable(contract.Key, contract.Handler.Id, EmptyBindings.Digest,
            EmptyBindings.Digest, EmptyBindings.Digest, EmptyBindings.Digest);
        var activation = ActivationManifest.Create(compiled.Coordinator, compiled.Worker, bindings.ArtifactDigest,
            [], [], [executable], JsonSerializer.SerializeToElement(new { }));

        var isolated = Host.CreateApplicationBuilder();
        isolated.Logging.ClearProviders();
        isolated.Services.AddScoped<EchoHandler>();
        isolated.Services.AddBifrostDurableWorker(compiled.Worker, activation, [executable], SampleJson.Default.Options)
            .Bind(job, (services, input, _, cancel) => services.GetRequiredService<EchoHandler>().HandleAsync(input, cancel));
        using var worker = isolated.Build();
        await worker.StartAsync(ct);
        var provider = new TestProvider(worker.Services.GetRequiredService<DurableWorkerHandlers>());
        var requirements = RoleArtifacts.Requirements(compiled.Dispatcher);
        var role = new HostActivationCheck(requirements, new HostRegistration(HostExecutionMode.Durable, requirements.Bindings,
            requirements.SchemaIds, requirements.Header.RequiredCapabilities, requirements.Resources), ServiceRole.Dispatcher,
            compiled.Digest, HostConfigurationSource.CSharp("SharedEcho.cs", 1));
        string partition = "e" + Guid.NewGuid().ToString("N");
        using var host = Host.CreateDefaultBuilder().ConfigureLogging(log => log.ClearProviders()).UseWolverine(options =>
        {
            options.UseBifrostDurableWorkflow(database, new DurableWorkflowSchemas { Documents = partition + "doc", Messages = partition + "msg", Queues = partition + "queue" }, role);
            options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "tenant-a", ActorId = "producer" });
            options.Services.AddSingleton<IJobStartPolicy, SamplePolicy>();
            options.Services.AddBifrost(compiled, SampleJson.Default.Options)
                .UseDurableExecution(new(new WorkflowActivation(activation, compiled.Coordinator, bindings)),
                    new([compiled.Dispatcher], [new(compiled.Digest, contract.Key, partition, new() { Pool = 2, PerTenant = 2 })]))
                .BindInput(job);
            options.Services.AddSingleton<IDurableResultReader, EchoResultReader>();
            options.Services.AddSingleton(new SupervisorLimits { Budget = partition, CpuSlots = 1, ProviderPermits = 1, SpendLimit = 10, LaunchSpend = 1, WaitSlots = 1, ExternalWait = TimeSpan.FromSeconds(30), HeartbeatLease = TimeSpan.FromSeconds(5), ExecutionTimeout = TimeSpan.FromSeconds(30) });
            options.Services.AddSingleton<IIsolatedWorkerLauncher>(provider);
            options.Services.AddSingleton<IWorkerArtifactVerifier>(provider);
            options.Services.AddSingleton<IWorkerEffectReconciler>(provider);
            options.UseBifrostWorkflowSupervisor(new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(60), MaxOwned = 2, ScanBatch = 8 });
        }).Build();
        provider.Verify = async (claim, launch, token) =>
        {
            await using var scope = host.Services.CreateAsyncScope();
            return await scope.ServiceProvider.GetRequiredService<AttemptSupervisor>().VerifyLaunchAuthorityAsync(claim, launch, token);
        };
        await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
        await host.StartAsync(ct);
        await using var producer = host.Services.CreateAsyncScope();
        var client = producer.ServiceProvider.GetRequiredService<IJobClient>();
        var started = (JobStartResult<string>.Accepted)await client.StartJobAsync(job, new EchoRequest("hello"), "shared-echo", ct);
        var work = started.Receipt;
        while ((await client.GetStatusAsync(job.Ticket(work), ct))?.State != JobStateV1.Succeeded)
        {
            await Task.Delay(40, ct);
        }
        if (await client.GetResultAsync(job.Ticket(work), ct) is not { Outcome: OutcomeKindV1.Succeeded, Value: "hello" } ||
            await client.StartJobAsync(job, new EchoRequest("changed"), "shared-echo", ct) is not JobStartResult<string>.Rejected { Reason: JobStartFailure.Conflict })
        {
            throw new InvalidOperationException("The shared local/durable declaration must preserve its typed result and delivery identity.");
        }
        await host.StopAsync(ct);
        await worker.StopAsync(ct);
        Console.WriteLine("PASS shared generated Echo contract, handler and application policy on PostgreSQL.");
    }

    private sealed class EchoResultReader : IDurableResultReader
    {
        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            schema == Echo.Jobs.EchoV1.ResultSchema && readerDigest == EmptyBindings.Digest && result.ValueKind == JsonValueKind.String;
    }
}
