using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Wolverine;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private sealed class RunGrants : IWorkflowRunAccess
    {
        public ValueTask<bool> AuthorizeAsync(RemoteJobPrincipal principal, WorkflowRunIdentity run,
            WorkflowRunOperation operation, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == run.Tenant && principal.ActorId == "author");
    }

    private static WorkflowDeployment Deployment(CompiledService service, params string[] grants) => new()
    {
        Bindings = new FixtureBindings(service.Coordinator),
        Workers = [.. service.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id,
            Digest("worker"), Digest("handler"), Digest("input"), Digest(Schema)))],
        Settings = JsonSerializer.SerializeToElement(new { }),
        Capabilities = [.. grants],
    };

    private static JobHandle<int, int> HostJob(CompiledService compiled) =>
        new(new(compiled.Worker.Header.ServiceKey, "execute", 1), Schema, Schema);

    [Test]
    public async Task ApplicationHostStartsAllRolesAndPreservesCallerOwnedDataSource()
    {
        var service = Compile(terminalFirst: true);
        var deployment = Deployment(service);
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = Guid.NewGuid().ToString("N");
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        await using var source = new NpgsqlDataSourceBuilder(connectionString).ApplyBifrostDefaults().Build();
        var routes = new DurableDispatchRoutes([service.Dispatcher],
            [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(service.Digest, job.Key, prefix, new() { Pool = 2, PerTenant = 1 }))]);
        var schemas = new DurableWorkflowSchemas { Documents = prefix + "doc", Messages = prefix + "msg", Queues = prefix + "queue" };
        try
        {
            using (var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                options.Services.AddSingleton<IDurableWorkflowStartPolicy>(new ProducerPolicy());
                options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
                options.Services.AddSingleton<IDurableResultReader>((FixtureBindings)deployment.Bindings);
                options.Services.AddSingleton<IWorkerEffectReconciler>(new SupervisorRunner());
                options.Services.AddWorkflowHistory();
                options.Services.AddBifrost(service, FixtureFairnessJson.Default.Options)
                    .UsePostgres(options, source, schemas)
                    .AddAllRoles<RunGrants>(deployment, routes, NewSupervisorLimits(), new() { Interval = TimeSpan.FromMilliseconds(50), MaxOwned = 1, ScanBatch = 2 })
                    .Bind(HostJob(service), static (_, input, _, _) => ValueTask.FromResult(input));
            }).Build())
            {
                await host.Services.MigrateBifrostWorkflowStorageAsync();
                await host.StartAsync();
                await using var first = host.Services.CreateAsyncScope();
                await using var second = host.Services.CreateAsyncScope();
                var client = first.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                var other = second.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                await Assert.That(ReferenceEquals(client, other)).IsFalse();
                var admitted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 42, "delivery");
                var run = await other.GetRunAsync(RunHandle(service), admitted.Run.Id);
                await Assert.That((await run!.GetSnapshotAsync()).State).IsEqualTo(42);
                var updates = await run.ReadHistoryAsync().ToListAsync();
                await Assert.That(updates.First().Kind).IsEqualTo("WorkflowStarted");
                using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
                await Assert.That(await run.WaitForCompletionAsync(timeout.Token)).IsEqualTo(new WorkflowCompletion<int>.Succeeded(42));
                await host.StopAsync();
            }

            await using var connection = await source.OpenConnectionAsync();
            await Assert.That(connection.State).IsEqualTo(System.Data.ConnectionState.Open);
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix);
        }
    }

    [Test]
    public async Task ApplicationHostConnectionStringOverloadAppliesDefaultsAndForwardsOptions()
    {
        var service = Compile(terminalFirst: true);
        var deployment = Deployment(service);
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = Guid.NewGuid().ToString("N");
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var routes = new DurableDispatchRoutes([service.Dispatcher],
            [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(service.Digest, job.Key, prefix, new() { Pool = 2, PerTenant = 1 }))]);
        var schemas = new DurableWorkflowSchemas { Documents = prefix + "doc", Messages = prefix + "msg", Queues = prefix + "queue" };
        try
        {
            using var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                options.Services.AddSingleton<IDurableWorkflowStartPolicy>(new ProducerPolicy());
                options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
                options.Services.AddSingleton<IDurableResultReader>((FixtureBindings)deployment.Bindings);
                options.Services.AddSingleton<IWorkerEffectReconciler>(new SupervisorRunner());
                options.Services.AddBifrost(service, FixtureFairnessJson.Default.Options)
                    .UsePostgres(options, connectionString, schemas)
                    .AddAllRoles<RunGrants>(
                        deployment,
                        routes,
                        NewSupervisorLimits(),
                        new() { Interval = TimeSpan.FromMilliseconds(50), MaxOwned = 1, ScanBatch = 2 },
                        configure: workflowOptions => workflowOptions.EnableRemotePoolNotify = true)
                    .Bind(HostJob(service), static (_, input, _, _) => ValueTask.FromResult(input));
            }).Build();
            await Assert.That(host.Services.GetRequiredService<DurableWorkflowOptions>().EnableRemotePoolNotify).IsTrue();
            await host.Services.MigrateBifrostWorkflowStorageAsync();
            await host.StartAsync();
            await using var scope = host.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var admitted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 7, "delivery");
            using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
            await Assert.That(await admitted.Run.WaitForCompletionAsync(timeout.Token)).IsEqualTo(new WorkflowCompletion<int>.Succeeded(7));
            await host.StopAsync();
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix);
        }
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ApplicationHostSeparateWorkerRequiresTypedHandlers(bool bind)
    {
        var service = Compile(terminalFirst: true);
        var deployment = Deployment(service);
        var manifest = deployment.Compile(service, FixtureFairnessJson.Default.Options).Activation.Manifest;
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        var workers = builder.Services.AddBifrostDurableWorker(service.Worker, manifest, deployment.Workers, FixtureFairnessJson.Default);
        if (bind)
        {
            workers.Bind(HostJob(service), static (_, input, _, _) => ValueTask.FromResult(input));
        }

        using var host = builder.Build();
        if (bind)
        {
            await host.StartAsync();
            await Assert.That(host.Services.GetRequiredService<DurableWorkerHandlers>()).IsNotNull();
            await Assert.That(host.Services.GetService<NpgsqlDataSource>()).IsNull();
            await host.StopAsync();
        }
        else
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() => host.StartAsync());
        }
    }

    [Test]
    public async Task ApplicationHostRejectsUnknownGrantsAndMissingReaders()
    {
        var service = Compile();
        var options = new WolverineOptions();
        await using var source = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        var builder = options.Services.AddBifrost(service, FixtureFairnessJson.Default)
            .UsePostgres(options, source, new DurableWorkflowSchemas { Documents = "docs", Messages = "msgs", Queues = "queues" });
        var routes = new DurableDispatchRoutes([service.Dispatcher],
            [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(service.Digest, job.Key, Pool, new() { Pool = 2, PerTenant = 1 }))]);
        await Assert.ThrowsAsync<InvalidOperationException>(() => Task.FromResult(
            builder.AddAllRoles<RunGrants>(Deployment(service, "unsafe"), routes, NewSupervisorLimits(), new() { Interval = TimeSpan.FromMilliseconds(50), MaxOwned = 1, ScanBatch = 2 })));
        var missing = new DurableDispatchRoutes([], []);
        await Assert.ThrowsAsync<InvalidOperationException>(() => Task.FromResult(
            builder.AddAllRoles<RunGrants>(Deployment(service), missing, NewSupervisorLimits(), new() { Interval = TimeSpan.FromMilliseconds(50), MaxOwned = 1, ScanBatch = 2 })));
        var signals = CompileConsecutiveSignalWorkflow();
        await Assert.ThrowsAsync<InvalidOperationException>(() => Task.FromResult(Deployment(signals).Compile(signals, FixtureFairnessJson.Default.Options)));
    }

    /// <summary>
    /// Verifies that <c>AddAllRoles</c> defaults <see cref="DurableWorkflowOptions.UseWorkflowKernel"/> to <see langword="true"/>,
    /// executes qualifying sequential workflows through <c>bifrost_server.workflow_run</c> without writing Marten run documents,
    /// and supports <see cref="IWorkflowRunClient"/> resolution, snapshot reads, completion, and cancellation on kernel runs (#533).
    /// </summary>
    [Test]
    public async Task ApplicationHostRunsTypedClientOnWorkflowKernelByDefault()
    {
        var service = CompileThreeStepWorkflow();
        var deployment = Deployment(service);
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = Guid.NewGuid().ToString("N");
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        await using var source = new NpgsqlDataSourceBuilder(connectionString).ApplyBifrostDefaults().Build();
        var routes = new DurableDispatchRoutes([service.Dispatcher],
            [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(service.Digest, job.Key, prefix, new() { Pool = 4, PerTenant = 2 })
            {
                Pending = new() { Pool = 16, PerTenant = 8 },
            })]);
        var schemas = new DurableWorkflowSchemas { Documents = prefix + "doc", Messages = prefix + "msg", Queues = prefix + "queue" };
        var cancelStepStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseCancelStep = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            using var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                options.Services.AddSingleton<IDurableWorkflowStartPolicy, KernelTestAllowAllStartPolicy>();
                options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
                options.Services.AddSingleton<IDurableResultReader>((FixtureBindings)deployment.Bindings);
                options.Services.AddSingleton<IWorkerEffectReconciler>(new SupervisorRunner());
                options.Services.AddBifrost(service, FixtureFairnessJson.Default.Options)
                    .UsePostgres(options, source, schemas)
                    .AddAllRoles<RunGrants>(deployment, routes, NewSupervisorLimits(), new() { Interval = TimeSpan.FromMilliseconds(50), MaxOwned = 2, ScanBatch = 4 })
                    .Bind(HostJob(service), async (_, input, _, ct) =>
                    {
                        if (input == 99)
                        {
                            cancelStepStarted.TrySetResult();
                            await releaseCancelStep.Task.WaitAsync(ct);
                        }

                        return input;
                    });
            }).Build();

            await host.Services.MigrateBifrostWorkflowStorageAsync();
            await host.StartAsync();
            using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
            await using var first = host.Services.CreateAsyncScope();
            await using var second = host.Services.CreateAsyncScope();
            var client = first.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var other = second.ServiceProvider.GetRequiredService<IWorkflowRunClient>();

            var admitted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 42, "kernel-delivery", timeout.Token);
            var run = await other.GetRunAsync(RunHandle(service), admitted.Run.Id, timeout.Token);
            await Assert.That(run).IsNotNull();
            await Assert.That(await run!.WaitForCompletionAsync(timeout.Token)).IsEqualTo(new WorkflowCompletion<int>.Succeeded(42));
            await Assert.That((await run.GetSnapshotAsync(timeout.Token)).State).IsEqualTo(42);

            await using (var conn = await source.OpenConnectionAsync(timeout.Token))
            {
                await using var kernelCountCmd = new NpgsqlCommand(
                    "SELECT count(*)::integer FROM bifrost_server.workflow_run WHERE tenant = $1 AND status = 'Succeeded'",
                    conn);
                kernelCountCmd.Parameters.AddWithValue(tenant);
                await Assert.That(Convert.ToInt32(await kernelCountCmd.ExecuteScalarAsync(timeout.Token))).IsEqualTo(1);

                await using var martenCountCmd = new NpgsqlCommand(
                    $"SELECT count(*)::integer FROM {schemas.Documents}.mt_doc_workflowrundocument",
                    conn);
                await Assert.That(Convert.ToInt32(await martenCountCmd.ExecuteScalarAsync(timeout.Token))).IsEqualTo(0);
            }

            var toCancel = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 99, "kernel-cancel-delivery", timeout.Token);
            await cancelStepStarted.Task.WaitAsync(timeout.Token);
            var cancelHandle = await other.GetRunAsync(RunHandle(service), toCancel.Run.Id, timeout.Token);
            await Assert.That(cancelHandle).IsNotNull();
            try
            {
                var cancelResult = await cancelHandle!.RequestCancellationAsync(timeout.Token);
                await Assert.That(cancelResult is WorkflowCancellationResult<int>.Completed).IsTrue();
            }
            finally
            {
                releaseCancelStep.TrySetResult();
            }

            await using (var conn = await source.OpenConnectionAsync(timeout.Token))
            {
                await using var statusCmd = new NpgsqlCommand(
                    "SELECT count(*)::integer FROM bifrost_server.workflow_run WHERE tenant = $1 AND status = 'Cancelled'",
                    conn);
                statusCmd.Parameters.AddWithValue(tenant);
                await Assert.That(Convert.ToInt32(await statusCmd.ExecuteScalarAsync(timeout.Token))).IsEqualTo(1);
            }

            await host.StopAsync();
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix);
        }
    }
}
