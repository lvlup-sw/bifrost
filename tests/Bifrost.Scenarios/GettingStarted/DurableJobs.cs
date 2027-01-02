// The getting-started scenario for LevelUp.Bifrost.Durable: one trusted host that coordinates, dispatches and runs the
// documents job over PostgreSQL. It compiles here; tests/Bifrost.Durable.Tests runs the same registration against a
// database. src/Bifrost.Durable/README.md quotes the snippet below.
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Wolverine;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.Hosting;
using Npgsql;
using Wolverine;

namespace Bifrost.Scenarios.GettingStarted;

internal static class DurableJobs
{
    internal static void Register(
        HostApplicationBuilder builder,
        ActivationManifest activation,
        JsonSerializerOptions json,
        string connectionString,
        HostActivationCheck coordinator,
        HostActivationCheck dispatcher,
        HostActivationCheck worker)
    {
        #region durable-in-process-worker
        var schemas = new DurableWorkflowSchemas { Documents = "documents", Messages = "messages", Queues = "queues" };
        builder.Services.AddBifrostDurableWorker(Documents.CompiledService.Worker, activation, activation.Workers, json)
            .For(Documents.Jobs.RenderV1).Use<PdfRenderer>();
        builder.Services.AddBifrostInProcessWorker();
        builder.Services.AddBifrostDurableWorkflow(connectionString, schemas, coordinator, dispatcher, worker);
        builder.Services.AddBifrostWorkflowSupervisor();
        #endregion
    }

    // A dispatcher with a registered trusted runner can place the two jobs without splitting the activation.
    internal static void RegisterMixed(HostApplicationBuilder builder, CompiledService service, ActivationManifest activation,
        string tenant, JsonSerializerContext serializers, Action<DurableWorkerHandlerBuilder> bindStatus, SupervisorPollingPolicy polling)
    {
        #region durable-mixed-placement
        builder.Services.AddBifrostWorkerPlacements(service, activation,
            [
                WorkerPlacement.Trusted(new("status", 1)),
                WorkerPlacement.Isolated(new("ocr", 1), new() { Tenant = tenant, WorkerIdentity = "restricted-ocr" }),
            ],
            serializers, bindStatus, polling);
        #endregion
    }

    // Register after the workflow, with the deployment's private controller adapter.
    internal static void SuspendWhenIdle<TController>(HostApplicationBuilder builder)
        where TController : class, IWorkflowHostController =>
        builder.Services.AddBifrostOnDemandHosting<TController>(options =>
        {
            options.IdleTimeout = TimeSpan.FromSeconds(30);
            options.KeepWarmFor = TimeSpan.FromSeconds(5);
        });

    // The application writes its delivery receipt in the same open transaction.
    internal static async Task<DurableSignalDeliveryResult> DeliverAsync<T>(
        DurableWorkflowClient client, WorkflowRunIdentity run, WorkflowSignal signal,
        T payload, NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        var (result, commit) = await client.SendSignalAsync(run, signal, payload, transaction, cancellationToken);
        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        await commit.AfterCommitAsync();
        return result;
    }

    internal static void RegisterWithWolverine(
        HostApplicationBuilder builder,
        string connectionString,
        HostActivationCheck coordinator,
        HostActivationCheck dispatcher,
        HostActivationCheck worker)
    {
        #region durable-wolverine-host
        builder.UseWolverine(options =>
        {
            var schemas = new DurableWorkflowSchemas
            {
                Documents = "app_docs",
                Messages = "app_messages",
                Queues = "app_queues",
            };

            options.UseBifrostDurableWorkflow(connectionString, schemas, coordinator, dispatcher, worker);
            options.AddBifrostWolverineMessaging();
            options.UseBifrostWorkflowSupervisor();
        });
        #endregion
    }
}
