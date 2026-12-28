// =============================================================================
// <copyright file="PureSqlWorkflowHostTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// Proves that <c>LevelUp.Bifrost.Durable</c> hosts and executes multi-step workflows, caller-owned
    /// PostgreSQL transactions, admission replay, and run cancellation on a pure-SQL <see cref="IHost"/>
    /// with zero Wolverine runtime and zero Marten dependencies across both kernel and record paths.
    /// </summary>
    [Test]
    public async Task PureSqlApplicationHostExecutesWorkflowsAndCallerTransactionsWithoutWolverine()
    {
        var service = CompileThreeStepWorkflow();
        var deployment = Deployment(service);
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = Guid.NewGuid().ToString("N");
        var schemas = new DurableWorkflowSchemas { Documents = prefix + "doc", Messages = prefix + "msg", Queues = prefix + "queue" };
        var routes = new DurableDispatchRoutes(
            [service.Dispatcher],
            [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(service.Digest, job.Key, prefix, new() { Pool = 2, PerTenant = 1 }))]);
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(45)));
        var ct = timeout.Token;
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        string actor = "author";

        try
        {
            using var host = Host.CreateDefaultBuilder()
                .ConfigureLogging(logging => logging.ClearProviders())
                .ConfigureServices(services =>
                {
                    services.AddSingleton<IDurableWorkflowStartPolicy>(new KernelTestAllowAllStartPolicy());
                    ProcessServices(tenant, actor, services);
                    services.AddSingleton<IDurableResultReader>((FixtureBindings)deployment.Bindings);
                    services.AddSingleton<IWorkerEffectReconciler>(new SupervisorRunner());
                    ProcessAddAllRoles(service, deployment, schemas, routes, database, started, release, services);
                })
                .Build();

            await Assert.That(host.Services.GetService<IWolverineRuntime>()).IsNull();
            var outbox = host.Services.GetRequiredService<IDurableTransactionOutbox>();
            await Assert.That(outbox.GetType()).IsEqualTo(typeof(PostgresDurableMessageTransport));

            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);
            var transport = host.Services.GetRequiredService<PostgresDurableMessageTransport>();
            await Assert.That(transport.IsRunning).IsTrue();

            await using var first = host.Services.CreateAsyncScope();
            var client = first.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var handle = RunHandle(service);
            var admitted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 5, "pure-sql-first", ct);
            await Assert.That(await admitted.Run.WaitForCompletionAsync(ct))
                .IsEqualTo(new WorkflowCompletion<int>.Succeeded(35));

            await using var second = host.Services.CreateAsyncScope();
            var other = second.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var reopened = await other.GetRunAsync(handle, admitted.Run.Id, ct);
            await Assert.That((await reopened!.GetSnapshotAsync(ct)).State).IsEqualTo(35);

            var replay = (WorkflowStartResult<int>.Accepted)await other.StartAsync(handle, 5, "pure-sql-first", ct);
            await Assert.That(replay.Replayed).IsTrue();
            await Assert.That(replay.Run.Id).IsEqualTo(admitted.Run.Id);

            WorkflowRunId committedTxRunId;
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(DurableWorkflowRegistration.DataSource(host.Services), ct))
            {
                var conn = connScope.Connection;
                await ProcessConnAsync(ct, handle, second, other, conn);

                await using (var commitTx = await conn.BeginTransactionAsync(ct))
                {
                    var stagedOk = (StagedWorkflowStart<int>.Accepted)await second.ServiceProvider
                        .GetRequiredService<DurableWorkflowClient>()
                        .StageStartAsync(handle, 12, "pure-sql-tx-ok", commitTx, ct);
                    committedTxRunId = stagedOk.Id;
                    await FencedCommit.CommitOnceAsync(commitTx, ct);
                    await stagedOk.AfterCommitAsync();
                }
            }

            var txRun = (await other.GetRunAsync(handle, committedTxRunId, ct))!;
            await Assert.That(await txRun.WaitForCompletionAsync(ct))
                .IsEqualTo(new WorkflowCompletion<int>.Succeeded(42));

            var toCancel = (WorkflowStartResult<int>.Accepted)await other.StartAsync(handle, 99, "pure-sql-cancel", ct);
            await started.Task.WaitAsync(ct);
            var cancellation = await toCancel.Run.RequestCancellationAsync(ct);
            release.TrySetResult();
            await Assert.That(cancellation).IsTypeOf<WorkflowCancellationResult<int>.Completed>();
            await Assert.That(await toCancel.Run.WaitForCompletionAsync(ct)).IsTypeOf<WorkflowCompletion<int>.Cancelled>();

            await host.StopAsync(ct);
            await Assert.That(transport.IsRunning).IsFalse();
        }
        finally
        {
            release.TrySetResult();
        }

        static void ProcessServices(string tenant, string actor, IServiceCollection services)
        {
            services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = actor });
        }

        static void ProcessAddAllRoles(
            Services.Compilation.CompiledService service,
            WorkflowDeployment deployment,
            DurableWorkflowSchemas schemas,
            DurableDispatchRoutes routes,
            WorkflowTransactionTests.OwnedDatabase database,
            TaskCompletionSource? started,
            TaskCompletionSource? release,
            IServiceCollection services)
        {
            services.AddBifrost(service, FixtureFairnessJson.Default.Options)
                .UsePostgres(database.ConnectionString, schemas)
                .AddAllRoles<RunGrants>(
                    deployment,
                    routes,
                    NewSupervisorLimits(),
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

        static async ValueTask ProcessConnAsync(
            CancellationToken ct,
            WorkflowHandle<int> handle,
            AsyncServiceScope second,
            IWorkflowRunClient other,
            NpgsqlConnection conn)
        {
            await using (var rollbackTx = await conn.BeginTransactionAsync(ct))
            {
                var stagedRb = (StagedWorkflowStart<int>.Accepted)await second.ServiceProvider
                    .GetRequiredService<DurableWorkflowClient>()
                    .StageStartAsync(handle, 12, "pure-sql-tx-rb", rollbackTx, ct);
                await rollbackTx.RollbackAsync(ct);
                await Assert.That(await other.GetRunAsync(handle, stagedRb.Id, ct)).IsNull();
            }
        }
    }

    private sealed class ForwardingOutbox(PostgresDurableMessageTransport inner) : IDurableTransactionOutbox
    {
        public ValueTask<IDurableOutboxSession> EnlistAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken = default) =>
            inner.EnlistAsync(transaction, cancellationToken);
    }
}
