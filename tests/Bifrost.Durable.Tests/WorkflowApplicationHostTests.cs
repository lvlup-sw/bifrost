using System.Text.Json;

using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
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
    [Arguments("", 128)]
    [Arguments(";Maximum Pool Size=8", 8)]
    [Arguments(";MaxPoolSize=100", 100)]
    [Arguments(";Maximum Pool Size=200", 200)]
    [Arguments(";Pooling=false", 100)]
    public async Task ApplicationHostSizesOnlyUnconfiguredPools(string settings, int expected)
    {
        string sized = DurableWorkflowRegistration.SizeConnectionPool("Host=localhost" + settings, 128);
        await Assert.That(new NpgsqlConnectionStringBuilder(sized).MaxPoolSize).IsEqualTo(expected);
    }

    [Test]
    public async Task ApplicationHostTypedRunCanReopenReplayAndCancel()
    {
        var service = CompileThreeStepWorkflow();
        var deployment = Deployment(service);
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = Guid.NewGuid().ToString("N");
        var schemas = new DurableWorkflowSchemas { Documents = prefix + "doc", Messages = prefix + "msg", Queues = prefix + "queue" };
        var routes = new DurableDispatchRoutes([service.Dispatcher],
            [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(service.Digest, job.Key, prefix, new() { Pool = 2, PerTenant = 1 }))]);
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(45)));
        var ct = timeout.Token;
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        string actor = "author";
        try
        {
            using var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                options.Services.AddSingleton<IDurableWorkflowStartPolicy>(new KernelTestAllowAllStartPolicy());
                ProcessServices(tenant, actor, options);
                options.Services.AddSingleton<IDurableResultReader>((FixtureBindings)deployment.Bindings);
                options.Services.AddSingleton<IWorkerEffectReconciler>(new SupervisorRunner());
                ProcessAddAllRoles(service, deployment, schemas, routes, started, release, options);
            }).Build();
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);
            await using var first = host.Services.CreateAsyncScope();
            var client = first.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var handle = RunHandle(service);
            var admitted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 5, "first", ct);
            await Assert.That(await admitted.Run.WaitForCompletionAsync(ct)).IsEqualTo(new WorkflowCompletion<int>.Succeeded(35));
            await using var second = host.Services.CreateAsyncScope();
            var other = second.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var reopened = await other.GetRunAsync(handle, admitted.Run.Id, ct);
            await Assert.That((await (reopened ?? throw new InvalidOperationException("Expected non-null value.")).GetSnapshotAsync(ct)).State).IsEqualTo(35);
            var replay = (WorkflowStartResult<int>.Accepted)await other.StartAsync(handle, 5, "first", ct);
            await Assert.That(replay.Replayed).IsTrue();
            await Assert.That(replay.Run.Id).IsEqualTo(admitted.Run.Id);
            await Assert.That(replay.Receipt).IsEqualTo(admitted.Receipt);
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(DurableWorkflowRegistration.DataSource(host.Services), ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                var staged = await second.ServiceProvider.GetRequiredService<DurableWorkflowClient>()
                    .StageStartAsync(handle, 5, "first", tx, ct);
                await Assert.That(((StagedWorkflowStart<int>.Accepted)staged).Id).IsEqualTo(admitted.Run.Id);
                await tx.RollbackAsync(ct);
            }

            await Assert.That(await other.StartAsync(handle, 8, "first", ct)).IsTypeOf<WorkflowStartResult<int>.Rejected>();
            await Assert.That(await other.GetRunAsync(handle, new WorkflowRunId(admitted.Run.Id.Value[..^1] + "X"), ct)).IsNull();
            actor = "denied";
            await using var denied = host.Services.CreateAsyncScope();
            await Assert.That(await denied.ServiceProvider.GetRequiredService<IWorkflowRunClient>()
                .GetRunAsync(handle, admitted.Run.Id, ct)).IsNull();
            actor = "author";
            var pending = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 99, "cancel", ct);
            await started.Task.WaitAsync(ct);
            var cancellation = await pending.Run.RequestCancellationAsync(ct);
            release.TrySetResult();
            await Assert.That(cancellation).IsTypeOf<WorkflowCancellationResult<int>.Completed>();
            await Assert.That(await pending.Run.WaitForCompletionAsync(ct)).IsTypeOf<WorkflowCompletion<int>.Cancelled>();

            await host.StopAsync(ct);
        }
        finally
        {
            release.TrySetResult();
            await DropCarrierSchemasAsync(prefix);
        }

        static void ProcessServices(string tenant, string actor, WolverineOptions options)
        {
            options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = actor });
        }

        static void ProcessAddAllRoles(
            CompiledService service,
            WorkflowDeployment deployment,
            DurableWorkflowSchemas schemas,
            DurableDispatchRoutes routes,
            TaskCompletionSource? started,
            TaskCompletionSource? release,
            WolverineOptions options)
        {
            options.Services.AddBifrost(service, FixtureFairnessJson.Default.Options)
                .UsePostgres(options, Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."), schemas)
                .AddAllRoles<RunGrants>(deployment, routes, NewSupervisorLimits(),
                    new() { Interval = TimeSpan.FromMilliseconds(10), MaxOwned = 128, ScanBatch = 128 })
                .Bind(HostJob(service), async (_, input, _, token) =>
                {
                    if (input == 99)
                    {
                        started.TrySetResult();
                        await release.Task.WaitAsync(token);
                    }

                    return input + 10;
                });
        }
    }

    [Test]
    public async Task ApplicationHostStartsAllRolesAndPreservesCallerOwnedDataSource()
    {
        var service = Compile(terminalFirst: true);
        var deployment = Deployment(service);
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = Guid.NewGuid().ToString("N");
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        var routes = new DurableDispatchRoutes([service.Dispatcher],
            [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(service.Digest, job.Key, prefix, new() { Pool = 2, PerTenant = 1 }))]);
        var schemas = new DurableWorkflowSchemas { Documents = prefix + "doc", Messages = prefix + "msg", Queues = prefix + "queue" };
        try
        {
            using (var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                ProcessServices(service, deployment, tenant, source, routes, schemas, options);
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
                await Assert.That((await (run ?? throw new InvalidOperationException("Expected non-null value.")).GetSnapshotAsync()).State).IsEqualTo(42);
                var updates = await run.ReadHistoryAsync().ToListAsync();
                await Assert.That(updates.First().Kind).IsEqualTo("WorkflowStarted");
                using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
                await Assert.That(await run.WaitForCompletionAsync(timeout.Token)).IsEqualTo(new WorkflowCompletion<int>.Succeeded(42));
                await host.StopAsync();
            }

            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
            var connection = connectionScope.Connection;
            await Assert.That(connection.State).IsEqualTo(System.Data.ConnectionState.Open);
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix);
        }

        static void ProcessServices(
            CompiledService service,
            WorkflowDeployment deployment,
            string tenant,
            NpgsqlDataSource source,
            DurableDispatchRoutes routes,
            DurableWorkflowSchemas schemas,
            WolverineOptions options)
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
        }
    }

    [Test]
    public async Task ApplicationHostConnectionStringOverloadAppliesDefaultsAndForwardsOptions()
    {
        var service = Compile(terminalFirst: true);
        var deployment = Deployment(service);
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = Guid.NewGuid().ToString("N");
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        var routes = new DurableDispatchRoutes([service.Dispatcher],
            [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(service.Digest, job.Key, prefix, new() { Pool = 2, PerTenant = 1 }))]);
        var schemas = new DurableWorkflowSchemas { Documents = prefix + "doc", Messages = prefix + "msg", Queues = prefix + "queue" };
        try
        {
            using var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                ProcessServices(service, deployment, tenant, connectionString, routes, schemas, options);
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

        static void ProcessServices(
            CompiledService service,
            WorkflowDeployment deployment,
            string tenant,
            string connectionString,
            DurableDispatchRoutes routes,
            DurableWorkflowSchemas schemas,
            WolverineOptions options)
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
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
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
    /// Verifies that <c>AddAllRoles</c> executes sequential workflows through <c>bifrost_server.workflow_run</c> without writing Marten run documents,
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
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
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
                ProcessServices(tenant, options);
                options.Services.AddSingleton<IDurableResultReader>((FixtureBindings)deployment.Bindings);
                options.Services.AddSingleton<IWorkerEffectReconciler>(new SupervisorRunner());
                ProcessAddAllRoles(service, deployment, source, routes, schemas, cancelStepStarted, releaseCancelStep, options);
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

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(source, timeout.Token))
            {
                var conn = connScope.Connection;
                await using var kernelCountCmd = new NpgsqlCommand(
                    "SELECT count(*)::integer FROM bifrost_server.workflow_run WHERE tenant = $1 AND status = 'Succeeded'",
                    conn);
                PgParamBuilder.For(kernelCountCmd.Parameters).Text(tenant);
                await Assert.That(Convert.ToInt32(await kernelCountCmd.ExecuteScalarAsync(timeout.Token))).IsEqualTo(1);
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

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(source, timeout.Token))
            {
                var conn = connScope.Connection;
                await using var statusCmd = new NpgsqlCommand(
                    "SELECT count(*)::integer FROM bifrost_server.workflow_run WHERE tenant = $1 AND status = 'Cancelled'",
                    conn);
                PgParamBuilder.For(statusCmd.Parameters).Text(tenant);
                await Assert.That(Convert.ToInt32(await statusCmd.ExecuteScalarAsync(timeout.Token))).IsEqualTo(1);
            }

            await host.StopAsync();
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix);
        }

        static void ProcessServices(string tenant, WolverineOptions options)
        {
            options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
        }

        static void ProcessAddAllRoles(
            CompiledService service,
            WorkflowDeployment deployment,
            NpgsqlDataSource source,
            DurableDispatchRoutes routes,
            DurableWorkflowSchemas schemas,
            TaskCompletionSource? cancelStepStarted,
            TaskCompletionSource? releaseCancelStep,
            WolverineOptions options)
        {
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
        }
    }

    [Test]
    public async Task ApplicationHostWithWorkflowKernelRoutesQualifyingWorkflowsAndFallsBackCompensationWorkflows()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        var service = CompileMixedKernelAndCompensationService();
        var fusedHandle = new WorkflowHandle<int>(service.Coordinator.Header.ServiceKey, "fused", 1, Schema);
        var compensatedHandle = new WorkflowHandle<int>(service.Coordinator.Header.ServiceKey, "compensated", 1, Schema);
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = Guid.NewGuid().ToString("N");
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        var routes = new DurableDispatchRoutes([service.Dispatcher],
            [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(service.Digest, job.Key, prefix, new() { Pool = 4, PerTenant = 4 }))]);
        var schemas = new DurableWorkflowSchemas { Documents = prefix + "doc", Messages = prefix + "msg", Queues = prefix + "queue" };

        IHost BuildMixedHost(WorkflowDeployment activeDeployment, CompiledService? retainedService = null, WorkflowDeployment? retainedDeployment = null) =>
            Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                options.Services.AddSingleton<IDurableWorkflowStartPolicy>(new ScopePerDeliveryPolicy());
                options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
                options.Services.AddSingleton<IDurableResultReader>((FixtureBindings)activeDeployment.Bindings);
                options.Services.AddSingleton<IWorkerEffectReconciler>(new SupervisorRunner());
                options.Services.AddWorkflowHistory();
                var pg = options.Services.AddBifrost(service, FixtureFairnessJson.Default.Options)
                    .UsePostgres(options, connectionString, schemas);
                if (retainedService is not null && retainedDeployment is not null)
                {
                    pg.AddRetainedActivation(retainedService, retainedDeployment);
                }

                pg.AddAllRoles<RunGrants>(
                        activeDeployment,
                        routes,
                        NewSupervisorLimits(),
                        new() { Interval = TimeSpan.FromMilliseconds(25), MaxOwned = 4, ScanBatch = 8 })
                    .Bind(HostJob(service), static (_, input, _, _) => ValueTask.FromResult(input + 10));
            }).Build();

        var initialDeployment = Deployment(service);
        WorkflowRunId fusedId;
        WorkflowStartReceipt fusedReceipt;
        WorkflowRunId compensatedId;
        WorkflowStartReceipt compensatedReceipt;

        try
        {
            using (var host = BuildMixedHost(initialDeployment))
            {
                await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
                await host.StartAsync(ct);

                await using var scope = host.Services.CreateAsyncScope();
                var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();

                var fusedAdmitted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(fusedHandle, 5, "fused-1", ct);
                await Assert.That(fusedAdmitted.Replayed).IsFalse();
                fusedId = fusedAdmitted.Run.Id;
                fusedReceipt = fusedAdmitted.Receipt;

                var fusedCompletion = await fusedAdmitted.Run.WaitForCompletionAsync(ct);
                await Assert.That(fusedCompletion).IsEqualTo(new WorkflowCompletion<int>.Succeeded(35));
                await Assert.That((await fusedAdmitted.Run.GetSnapshotAsync(ct)).State).IsEqualTo(35);

                var fusedUpdates = await fusedAdmitted.Run.ReadHistoryAsync(cancellationToken: ct).ToListAsync(ct);
                await ProcessSelectAsync(fusedUpdates);

                var compensatedAdmitted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(compensatedHandle, 5, "comp-1", ct);
                await Assert.That(compensatedAdmitted.Replayed).IsFalse();
                compensatedId = compensatedAdmitted.Run.Id;
                compensatedReceipt = compensatedAdmitted.Receipt;

                var compensatedCompletion = await compensatedAdmitted.Run.WaitForCompletionAsync(ct);
                await Assert.That(compensatedCompletion).IsEqualTo(new WorkflowCompletion<int>.Succeeded(25));

                var compensatedUpdates = await compensatedAdmitted.Run.ReadHistoryAsync(cancellationToken: ct).ToListAsync(ct);
                await Assert.That(compensatedUpdates.First().Kind).IsEqualTo("WorkflowStarted");

                await ProcessWorkflowConnectionScopeAsync(ct, tenant, connectionString, schemas);

                await host.StopAsync(ct);
            }

            var replacementDeployment = new WorkflowDeployment
            {
                Bindings = new FixtureBindings(service.Coordinator, Digest("replacement-coordinator")),
                Workers = initialDeployment.Workers,
                Settings = JsonSerializer.SerializeToElement(new { version = 2 }),
                Capabilities = [],
            };
            using (var replacementHost = BuildMixedHost(replacementDeployment, service, initialDeployment))
            {
                await replacementHost.StartAsync(ct);
                await using var freshScope = replacementHost.Services.CreateAsyncScope();
                var freshClient = freshScope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();

                var reconnectedFused = await freshClient.GetRunAsync(fusedHandle, fusedId, ct);
                await Assert.That(reconnectedFused).IsNotNull();
                await Assert.That(await reconnectedFused!.WaitForCompletionAsync(ct)).IsEqualTo(new WorkflowCompletion<int>.Succeeded(35));
                var watchedFused = await reconnectedFused.WatchAsync(pageSize: 2, cancellationToken: ct).ToListAsync(ct);
                await Assert.That(watchedFused.Count).IsEqualTo(5);
                await Assert.That(watchedFused[^1].Kind).IsEqualTo("WorkflowSucceeded");

                var fusedReplay = (WorkflowStartResult<int>.Accepted)await freshClient.StartAsync(fusedHandle, 5, "fused-1", ct);
                await Assert.That(fusedReplay.Replayed).IsTrue();
                await Assert.That(fusedReplay.Run.Id).IsEqualTo(fusedId);
                await Assert.That(fusedReplay.Receipt).IsEqualTo(fusedReceipt);

                var fusedConflict = (WorkflowStartResult<int>.Rejected)await freshClient.StartAsync(fusedHandle, 999, "fused-1", ct);
                await Assert.That(fusedConflict.Reason).IsEqualTo(JobStartFailure.Conflict);

                var reconnectedCompensated = await freshClient.GetRunAsync(compensatedHandle, compensatedId, ct);
                await Assert.That(reconnectedCompensated).IsNotNull();
                await Assert.That(await reconnectedCompensated!.WaitForCompletionAsync(ct)).IsEqualTo(new WorkflowCompletion<int>.Succeeded(25));

                var compReplay = (WorkflowStartResult<int>.Accepted)await freshClient.StartAsync(compensatedHandle, 5, "comp-1", ct);
                await Assert.That(compReplay.Replayed).IsTrue();
                await Assert.That(compReplay.Run.Id).IsEqualTo(compensatedId);
                await Assert.That(compReplay.Receipt).IsEqualTo(compensatedReceipt);

                var compConflict = (WorkflowStartResult<int>.Rejected)await freshClient.StartAsync(compensatedHandle, 999, "comp-1", ct);
                await Assert.That(compConflict.Reason).IsEqualTo(JobStartFailure.Conflict);

                await replacementHost.StopAsync(ct);
            }
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix);
        }

        static async ValueTask ProcessSelectAsync(List<WorkflowUpdate> fusedUpdates)
        {
            await Assert.That(fusedUpdates.Select(u => (u.Cursor.Sequence, u.Kind, u.Node)).SequenceEqual([
                (1L, "WorkflowStarted", "fused"),
                (2L, "StepDispatched", "first"),
                (3L, "StepDispatched", "second"),
                (4L, "StepDispatched", "third"),
                (5L, "WorkflowSucceeded", "fused"),
            ])).IsTrue();
        }

        static async ValueTask ProcessWorkflowConnectionScopeAsync(
            CancellationToken ct,
            string tenant,
            string connectionString,
            DurableWorkflowSchemas schemas)
        {
            await using (var checkConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString, ct))
            {
                var checkConn = checkConnScope.Connection;
                await using var fusedKernelCmd = new NpgsqlCommand(
                    "SELECT count(*) FROM bifrost_server.workflow_run WHERE service_schema = $1 AND tenant = $2 AND workflow_name = 'fused'",
                    checkConn);
                PgParamBuilder.For(fusedKernelCmd.Parameters)
                    .Text(schemas.Documents)
                    .Text(tenant);
                await Assert.That((long)((await fusedKernelCmd.ExecuteScalarAsync(ct)) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(1L);

                await using var compKernelCmd = new NpgsqlCommand(
                    "SELECT count(*) FROM bifrost_server.workflow_run WHERE service_schema = $1 AND tenant = $2 AND workflow_name = 'compensated'",
                    checkConn);
                PgParamBuilder.For(compKernelCmd.Parameters)
                    .Text(schemas.Documents)
                    .Text(tenant);
                await Assert.That((long)((await compKernelCmd.ExecuteScalarAsync(ct)) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(1L);
            }
        }
    }

    private static CompiledService CompileMixedKernelAndCompensationService()
    {
        var definition = Service.Create("durable-mixed");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var job = definition.Job("execute", 1, number, number).In(pool);
        job.Handler("durable.execute");

        definition.Workflow("fused", 1, number)
            .Dispatch("first", job, dispatch => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "second"))
            .Dispatch("second", job, dispatch => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "third"))
            .Dispatch("third", job, dispatch => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "done"))
            .End("done");

        definition.Workflow("compensated", 1, number)
            .Dispatch(
                "first",
                job,
                dispatch => dispatch
                    .Request("durable.request", Project)
                    .Deadline("durable.deadline", Deadline)
                    .OnSuccess("durable.reduce", Reduce, "second"),
                policy => policy.Compensate("reverse-write", "durable.compensate", Compensate))
            .Dispatch("second", job, dispatch => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "done"))
            .End("done");

        var compiler = ServiceCompiler.Compile(definition.Build());
        return compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));
    }

    private sealed class ScopePerDeliveryPolicy(Func<string, string?>? scopeSelector = null) : IDurableWorkflowStartPolicy
    {
        public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(
            RemoteJobPrincipal principal,
            string service,
            VersionedKey workflow,
            string stateSchema,
            JsonElement initialState,
            string deliveryKey,
            CancellationToken cancellationToken)
        {
            string? scope = scopeSelector is not null ? scopeSelector(deliveryKey) : $"scope-{workflow.Name}-{deliveryKey}";
            return ValueTask.FromResult(new DurableWorkflowStartGrant(
                JobStartAccess.Allowed,
                JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddHours(1)),
                scope,
                1));
        }
    }
}
