// The getting-started scenario for LevelUp.Bifrost.Durable: one trusted host that coordinates, dispatches and runs the
// documents job over PostgreSQL. It compiles here; tests/Bifrost.Durable.Tests runs the same registration against a
// database. src/Bifrost.Durable/README.md quotes the snippet below.
using System.Text.Json;
using Bifrost.Durable.Wolverine;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.Hosting;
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
        builder.Services.AddBifrostDurableWorker(Documents.CompiledService.Worker, activation, activation.Workers, json)
            .For(Documents.Jobs.RenderV1).Use<PdfRenderer>();
        builder.Services.AddBifrostInProcessWorker();
        builder.UseWolverine(options =>
        {
            var schemas = new DurableWorkflowSchemas { Documents = "documents", Messages = "messages", Queues = "queues" };
            options.UseBifrostDurableWorkflow(connectionString, schemas, coordinator, dispatcher, worker);
            options.UseBifrostWorkflowSupervisor();
        });
        #endregion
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
