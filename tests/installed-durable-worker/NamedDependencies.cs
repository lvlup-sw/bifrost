using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services;
using Strategos.Services.Compilation;
using Wolverine;

[Service("dependency-proof")]
public static partial class DependencyJobs
{
    public static void Define(ServiceBuilder service)
    {
        var pool = service.Pool("work");
        var number = new Schema<int>("number");
        service.Job("retained", 1, number, number).In(pool).Handler("retained.execute").RequiresDependency("renderer");
        service.Job("claim", 1, number, number).In(pool).Handler("claim.execute").RequiresDependency("lookup");
        service.Job("burst", 1, number, number).In(pool).Handler("burst.execute").RequiresDependency("meter");
    }
}

internal static class NamedDependencies
{
    internal static async Task VerifyAsync(string database, CancellationToken ct)
    {
        var compiled = DependencyJobs.CompiledService;
        var retained = DependencyJobs.Jobs.RetainedV1;
        var claimOnly = DependencyJobs.Jobs.ClaimV1;
        var burst = DependencyJobs.Jobs.BurstV1;
        var bindings = new EmptyBindings();
        var executables = compiled.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id,
            EmptyBindings.Digest, EmptyBindings.Digest, EmptyBindings.Digest, EmptyBindings.Digest)).ToArray();
        var activation = ActivationManifest.Create(compiled.Coordinator, compiled.Worker, bindings.ArtifactDigest,
            [], [], executables, JsonSerializer.SerializeToElement(new { }));
        var seen = new ConcurrentDictionary<int, long>();
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async ValueTask<int> Execute(IServiceProvider services, int input, JobAttemptContext attempt, CancellationToken token)
        {
            if (!seen.TryAdd(input, Stopwatch.GetTimestamp()) || attempt.WorkId == Guid.Empty)
            {
                throw new InvalidOperationException("The worker started a duplicate or unidentified job.");
            }

            if (input is 1 or 3)
            {
                await resume.Task.WaitAsync(token);
            }

            return input;
        }

        var isolated = Host.CreateApplicationBuilder();
        isolated.Logging.ClearProviders();
        isolated.Services.AddBifrostDurableWorker(compiled.Worker, activation, executables, WorkerJson.Default.Options)
            .Bind(retained, Execute).Bind(claimOnly, Execute).Bind(burst, Execute);
        using var worker = isolated.Build();
        await worker.StartAsync(ct);
        var provider = new TestProvider(worker.Services.GetRequiredService<DurableWorkerHandlers>(), TimeSpan.FromMilliseconds(450));
        var requirements = RoleArtifacts.Requirements(compiled.Dispatcher);
        var role = new HostActivationCheck(requirements, new HostRegistration(HostExecutionMode.Durable, requirements.Bindings,
            requirements.SchemaIds, requirements.Header.RequiredCapabilities, requirements.Resources), ServiceRole.Dispatcher,
            compiled.Digest, HostConfigurationSource.CSharp("NamedDependencies.cs", 1));
        var partition = "q" + Guid.NewGuid().ToString("N");
        var routes = compiled.Dispatcher.Jobs.Select(job => new DurableJobRoute(compiled.Digest, job.Key, partition, new(16, 16))
        {
            DependencyQuota = job.Dependency == "meter" ? new(4, 2, 0.25m) : new(1, 32, 32),
            ReleaseDependencyWhileParked = job.Dependency == "lookup",
        }).ToArray();
        IHost Dispatcher(DurableJobRoute[] configured)
        {
            var host = Host.CreateDefaultBuilder().ConfigureLogging(log => log.ClearProviders()).UseWolverine(options =>
            {
                options.UseStrategosDurableWorkflow(database, partition + "doc", partition + "msg", partition + "queue", role);
                options.Services.AddScoped(_ => new RemoteJobPrincipal("tenant", "producer"));
                options.Services.AddSingleton<IJobStartPolicy, Grant>();
                options.Services.AddBifrost(compiled, WorkerJson.Default.Options)
                    .UseDurableExecution(new(new WorkflowActivation(activation, compiled.Coordinator, bindings)),
                        new([compiled.Dispatcher], configured))
                    .BindInput(retained).BindInput(claimOnly).BindInput(burst);
                options.Services.AddSingleton<IDurableResultReader>(bindings);
                options.Services.AddSingleton(new SupervisorLimits(partition, 8, 8, 32, 1, 8, TimeSpan.FromSeconds(30),
                    TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(30)));
                options.Services.AddSingleton<IIsolatedWorkerLauncher>(provider);
                options.Services.AddSingleton<IWorkerArtifactVerifier>(provider);
                options.Services.AddSingleton<IWorkerEffectReconciler>(provider);
                options.UseStrategosWorkflowSupervisor(new(TimeSpan.FromMilliseconds(50), 8, 16));
            }).Build();
            provider.Verify = async (claim, launch, token) =>
            {
                await using var scope = host.Services.CreateAsyncScope();
                return await scope.ServiceProvider.GetRequiredService<AttemptSupervisor>().VerifyLaunchAuthorityAsync(claim, launch, token);
            };
            return host;
        }

        async Task StartedAsync(int value)
        {
            while (!seen.ContainsKey(value))
            {
                await Task.Delay(40, ct);
            }
        }

        var submitted = new List<(JobHandle<int, int> Job, Guid Work, int Input)>();
        async Task SubmitAsync(IJobClient client, JobHandle<int, int> job, int value)
        {
            var result = (JobStartResult.Accepted)await client.StartJobAsync(job, value, "input-" + value, ct);
            submitted.Add((job, Guid.Parse(result.Receipt.WorkId), value));
        }

        using (var original = Dispatcher(routes))
        {
            await original.Services.MigrateStrategosWorkflowStorageAsync(ct);
            await original.StartAsync(ct);
            await using var scope = original.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IJobClient>();
            await SubmitAsync(client, retained, 1);
            await StartedAsync(1);
            await SubmitAsync(client, retained, 2);
            await SubmitAsync(client, claimOnly, 3);
            await StartedAsync(3);
            await SubmitAsync(client, claimOnly, 4);
            await StartedAsync(4);
            if (seen.ContainsKey(2))
            {
                throw new InvalidOperationException("Parked retained dependency admitted its contender.");
            }

            await SubmitAsync(client, burst, 5);
            await SubmitAsync(client, burst, 6);
            await StartedAsync(5);
            await StartedAsync(6);
            await original.StopAsync(ct);
        }

        var conflicting = routes.Select(route => route.Job.Name == "burst"
            ? route with { DependencyQuota = new(4, 3, 0.25m) } : route).ToArray();
        using (var mismatched = Dispatcher(conflicting))
        {
            try
            {
                await mismatched.StartAsync(ct);
                throw new InvalidOperationException("Conflicting persisted refill policy was accepted.");
            }
            catch (InvalidOperationException error) when (error.Message.Contains("different pinned limits", StringComparison.Ordinal))
            {
            }
        }

        using var replacement = Dispatcher(routes);
        await replacement.StartAsync(ct);
        await using var next = replacement.Services.CreateAsyncScope();
        var recovered = next.ServiceProvider.GetRequiredService<IJobClient>();
        await SubmitAsync(recovered, burst, 7);
        await StartedAsync(7);
        if (Stopwatch.GetElapsedTime(Math.Min(seen[5], seen[6]), seen[7]) < TimeSpan.FromSeconds(3.6) || seen.ContainsKey(2))
        {
            throw new InvalidOperationException("Restart replenished the dependency burst or released a retained permit.");
        }

        resume.TrySetResult();
        foreach (var (job, id, input) in submitted)
        {
            while ((await recovered.GetStatusAsync(job, id, ct))?.State != JobStateV1.Succeeded)
            {
                await Task.Delay(40, ct);
            }

            if ((await recovered.GetResultAsync(job, id, ct))?.Value != input)
            {
                throw new InvalidOperationException("A named dependency job lost its result.");
            }
        }
        await replacement.StopAsync(ct);
        await worker.StopAsync(ct);
        Console.WriteLine("PASS named dependency independence, claim-only parking, retained permit, burst and database-time refill across host restart.");
    }
}
