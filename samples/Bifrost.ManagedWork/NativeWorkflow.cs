using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Bifrost.ManagedWork;

internal static class NativeWorkflow
{
    private static readonly WorkflowHandle<IndexState> Index = new("managed-work", "index", 1, "document.state");

    internal static async Task RunAsync(CompiledService service, DurableWork input, string command, string sqlite, string database, FaultInjection fault)
    {
        var connection = Environment.GetEnvironmentVariable("BIFROST_MANAGED_WORK_POSTGRES")
            ?? throw new InvalidOperationException("Set BIFROST_MANAGED_WORK_POSTGRES to the sample PostgreSQL database.");
        var store = "mw" + Convert.ToHexStringLower(SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(Path.GetFullPath(database))))[..16];
        var json = new JsonSerializerOptions(JsonSerializerDefaults.Web) { Converters = { new PortableInstantConverter() } };
        var digest = Convert.ToHexStringLower(SHA256.HashData(await File.ReadAllBytesAsync(typeof(NativeWorkflow).Assembly.Location)));
        var deployment = new WorkflowDeployment
        {
            Bindings = new ManagedWorkCatalogContinuationBindings(json).Activate(service.Coordinator, digest),
            Workers = [.. service.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, digest, digest, digest, digest))],
            Settings = JsonSerializer.SerializeToElement(new { }),
            Capabilities = service.Coordinator.Header.RequiredCapabilities,
        };
        var routes = new DurableDispatchRoutes([DurableDispatchRoutes.ManifestOf(service)],
            [new DurableJobRoute(service.Digest, service.Dispatcher.Jobs.Single().Key, store, new()
            {
                Pool = 2, PerTenant = 1, FairnessKey = new() { Pending = 1, Concurrency = 1 },
            })],
            [DurableFairnessBinding.Create(service.Digest, ManagedWorkCatalog.Documents.Key, service.Graph.Pools.Single().FairnessKey!.Id,
                ManagedWorkCatalog.IndexDocument.ToTypedJob().Input, (JsonTypeInfo<DurableWork>)JsonSerializerOptions.Web.GetTypeInfo(typeof(DurableWork)),
                ManagedWorkCatalog.TenantKey)]);
        var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var limits = new SupervisorLimits
        {
            Budget = store, CpuSlots = 2, ProviderPermits = 2, SpendLimit = 2, LaunchSpend = 1, WaitSlots = 1,
            ExternalWait = TimeSpan.FromMinutes(1), HeartbeatLease = TimeSpan.FromSeconds(5), ExecutionTimeout = TimeSpan.FromMinutes(1),
        };
        using var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.SetMinimumLevel(LogLevel.Warning))
            .ConfigureServices(services =>
            {
                services.AddDbContext<SampleStore>(options => options.UseSqlite(sqlite));
                services.AddWorkflowHistory();
                services.AddSingleton(fault);
                services.AddSingleton(OfflineAgent.Create());
                services.AddScoped<StoreEffect>();
                services.AddScoped(_ => new RemoteJobPrincipal { TenantId = input.Tenant, ActorId = "indexer" });
                services.AddSingleton<IDurableWorkflowStartPolicy, Access>();
                services.AddSingleton<IDurableResultReader>(new ResultReader(digest));
                services.AddSingleton<IWorkerEffectReconciler, EffectPolicy>();
                services.AddBifrost(service, json)
                    .UsePostgres(connection, new DurableWorkflowSchemas { Documents = store + "_docs", Messages = store + "_messages", Queues = store + "_queues" })
                    .AddAllRoles<Access>(deployment, routes, limits, new() { Interval = TimeSpan.FromMilliseconds(100), MaxOwned = 2, ScanBatch = 2 })
                    .Bind(ManagedWorkCatalog.Jobs.IndexDocumentV1, async (provider, work, context, token) =>
                    {
                        await admitted.Task.WaitAsync(token);
                        if (work != input || context.Tenant != work.Tenant || context.Operation.Value != work.OperationId)
                        {
                            throw new InvalidOperationException("The claim does not match the submitted document.");
                        }

                        Console.WriteLine($"admitted {work.OperationId} {context.AttemptId:N} effect {context.EffectId:N}");
                        fault.CutAt("before");
                        var result = await provider.GetRequiredService<StoreEffect>().HandleAsync(work, token);
                        fault.CutAt("after");
                        return result;
                    });
            }).Build();

        await host.Services.MigrateBifrostWorkflowStorageAsync();
        await host.StartAsync();
        try
        {
            await using var scope = host.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var locator = database + ".run";
            WorkflowRun<IndexState> run;
            if (command == "submit")
            {
                var initial = new IndexState(input, DateTimeOffset.FromUnixTimeMilliseconds(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()).AddMinutes(10));
                var start = await client.StartAsync(Index, initial, input.OperationId);
                run = start is WorkflowStartResult<IndexState>.Accepted accepted
                    ? accepted.Run : throw new InvalidOperationException($"Start failed: {start}");
                await File.WriteAllTextAsync(locator, run.Id.Value);
            }
            else
            {
                var id = new WorkflowRunId(await File.ReadAllTextAsync(locator));
                run = await client.GetRunAsync(Index, id) ?? throw new InvalidOperationException("Cannot reopen the admitted run.");
            }

            admitted.SetResult();
            var completion = await run.WaitForCompletionAsync();
            if (completion is not WorkflowCompletion<IndexState>.Succeeded || completion.State.Work != input ||
                completion.State.Completed != input.OperationId || completion.State.Review is not null)
            {
                throw new InvalidOperationException($"Unexpected workflow outcome: {completion}");
            }

            var history = new List<string>();
            await foreach (var update in run.WatchAsync())
            {
                if (update.Kind is "WorkflowStarted" or "StepDispatched" or "WorkflowSucceeded")
                {
                    history.Add(update.Kind);
                }
            }

            if (!history.SequenceEqual(["WorkflowStarted", "StepDispatched", "WorkflowSucceeded"]))
            {
                throw new InvalidOperationException($"Unexpected workflow history: {string.Join(", ", history)}");
            }

            Console.WriteLine($"completed {input.OperationId} with one dispatch and one terminal success");
        }
        finally
        {
            await host.StopAsync();
        }
    }

    private sealed class Access : IWorkflowRunAccess, IDurableWorkflowStartPolicy
    {
        public ValueTask<bool> AuthorizeAsync(RemoteJobPrincipal principal, WorkflowRunIdentity run,
            WorkflowRunOperation operation, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == run.Tenant && principal.ActorId == "indexer");

        public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(RemoteJobPrincipal principal, string service,
            VersionedKey workflow, string stateSchema, JsonElement initialState, string deliveryKey, CancellationToken cancellationToken)
        {
            if (service != Index.Service || workflow != new VersionedKey(Index.Workflow, Index.Version) || stateSchema != Index.StateSchema ||
                principal.ActorId != "indexer" || initialState.GetProperty("work").GetProperty("tenant").GetString() != principal.TenantId ||
                initialState.GetProperty("work").GetProperty("operationId").GetString() != deliveryKey)
            {
                return ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Forbidden));
            }

            return ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Allowed,
                initialState.GetProperty("deadline").Clone(), Scope: null, Generation: 1));
        }
    }

    private sealed class ResultReader(string digest) : IDurableResultReader
    {
        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            schema == "document.result" && readerDigest == digest && result.ValueKind == JsonValueKind.String;
    }

    private sealed class EffectPolicy : IWorkerEffectReconciler
    {
        public ValueTask<WorkerEffectDecision> ReconcileAsync(WorkflowTransactionContext context, SupervisedClaim claim,
            IsolatedWorkerRequest request, CancellationToken cancellationToken) =>
            ValueTask.FromResult(WorkerEffectDecision.Unknown);
    }
}
