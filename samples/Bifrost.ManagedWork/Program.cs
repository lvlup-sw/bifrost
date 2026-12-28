using Bifrost.ManagedWork;

using DurableTask.Core.History;

using Microsoft.Agents.AI;
using Microsoft.Agents.AI.DurableTask;
using Microsoft.Data.Sqlite;
using Microsoft.DurableTask;
using Microsoft.DurableTask.Client;
using Microsoft.DurableTask.Client.AzureManaged;
using Microsoft.DurableTask.Worker;
using Microsoft.DurableTask.Worker.AzureManaged;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Wolverine;
using Wolverine.EntityFrameworkCore;
using Wolverine.Sqlite;

if (args is ["verify-replay", .. var replayArgs])
{
    return await ReplayVerification.RunAsync(replayArgs);
}

if (args is not [("agent" or "wolverine") and var runtime, ("worker" or "submit" or "status" or "history") and var command,
        var database, var operationId, ..])
{
    Console.Error.WriteLine("Usage: <agent|wolverine> <worker|submit|status|history> <db-file> <operation-id> [none|before|after|rollback]");
    return 2;
}

var fault = new FaultInjection(args.Length == 5 ? args[4] : "none");
var input = new DurableWork(operationId, ManagedWorkBridge.Tenant, $"Document for {operationId}");
var connection = new SqliteConnectionStringBuilder { DataSource = database }.ToString();
await SampleStore.InitializeAsync(connection);

var compiled = ManagedWorkCatalog.CompiledService;
var job = ManagedWorkCatalog.IndexDocument.ToTypedJob();

IServiceScopeFactory? scopes = null;
var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
    .Bind(job, ManagedWorkCatalog.IndexDocument.HandlerKey, async (_, work, cancellationToken) =>
    {
        var factory = scopes ?? throw new InvalidOperationException("The durable work host has not been built.");
        await using var scope = factory.CreateAsyncScope();
        return await scope.ServiceProvider.GetRequiredService<StoreEffect>().HandleAsync(work, cancellationToken);
    }).Build();

var host = Host.CreateDefaultBuilder()
    .ConfigureLogging(logging => logging.SetMinimumLevel(LogLevel.Warning))
    .ConfigureServices(services =>
    {
        services.AddDbContext<SampleStore>(options => options.UseSqlite(connection));
        services.AddSingleton(fault);
        services.AddSingleton(job);
        services.AddSingleton<ManagedWorkBridge>();
        services.AddSingleton(OfflineAgent.Create());
        services.AddScoped<StoreEffect>();
        services.AddBifrostHostProfile(HostProfile.Development);
        services.AddBifrostKeyedLocalExecution(compiled, worker, new Dictionary<string, LocalPoolLimits>
        {
            [ManagedWorkCatalog.Documents.Key] = new() { Pending = 16, PendingPerTenant = 16, Concurrency = 2, FairnessKey = new() { Pending = 8, Concurrency = 1 } },
        }, [LocalFairnessBinding.Create(ManagedWorkCatalog.Documents.Key, ManagedWorkCatalog.DocumentTenant, job.Input, ManagedWorkCatalog.TenantKey)]);
    })
    .ConfigureProviders(runtime, command, connection)
    .Build();
await using var owner = (IAsyncDisposable)host;
scopes = host.Services.GetRequiredService<IServiceScopeFactory>();

await host.StartAsync();

if (command == "worker")
{
    Console.WriteLine("worker ready");
    await host.WaitForShutdownAsync();
    return 0;
}

if (runtime == "agent")
{
    await RunAgentCommandAsync(host, command, operationId, input);
}
else if (command == "submit")
{
    await using var scope = host.Services.CreateAsyncScope();
    var outbox = scope.ServiceProvider.GetRequiredService<IDbContextOutbox<SampleStore>>();
    outbox.DbContext.Documents.Add(new Document(input.OperationId, input.Text));
    if (fault.Point == "rollback")
    {
        outbox.DbContext.Documents.Add(new Document("rollback-blocker", input.Text));
        await outbox.DbContext.Database.ExecuteSqlRawAsync(
            "INSERT INTO Documents (OperationId, Text) VALUES ('rollback-blocker', 'existing') ON CONFLICT DO NOTHING");
    }

    await outbox.SendAsync(input);
    await FlushOutboxAsync(host, outbox, fault);
}
else
{
    throw new ArgumentException("The status and history commands are available only for the agent runtime.");
}

await host.StopAsync();
return 0;

static async Task RunAgentCommandAsync(IHost host, string command, string operationId, DurableWork input)
{
    var client = host.Services.GetRequiredService<DurableTaskClient>();
    if (command == "submit")
    {
        await client.ScheduleNewOrchestrationInstanceAsync(nameof(AgentOrchestration), input,
            new StartOrchestrationOptions(InstanceId: operationId));
    }
    else if (command == "history")
    {
        var history = await client.GetOrchestrationHistoryAsync(operationId);
        var scheduled = history.OfType<TaskScheduledEvent>().Count(entry => entry.Name == nameof(AgentActivity));
        var completed = history.OfType<TaskCompletedEvent>().Count();
        Console.WriteLine($"activities scheduled {scheduled} completed {completed}");
    }
    else
    {
        var state = await client.GetInstanceAsync(operationId, getInputsAndOutputs: true);
        if (state?.RuntimeStatus == OrchestrationRuntimeStatus.Completed)
            Console.WriteLine($"completed {state.ReadOutputAs<string>()}");
        else
            Console.WriteLine($"status {state?.RuntimeStatus}");
    }
}

static async Task FlushOutboxAsync(IHost host, IDbContextOutbox<SampleStore> outbox, FaultInjection fault)
{
    try
    {
        await outbox.SaveChangesAndFlushMessagesAsync();
        if (fault.Point == "rollback") throw new InvalidOperationException("The rollback control unexpectedly committed.");
        if (fault.Point is "before" or "after") await host.WaitForShutdownAsync();
    }
    catch (DbUpdateException) when (fault.Point == "rollback")
    {
        Console.WriteLine("transaction rolled back");
    }
}

internal static class ProviderRegistration
{
    internal static IHostBuilder ConfigureProviders(this IHostBuilder builder, string runtime, string command, string connection)
    {
        if (runtime == "wolverine")
        {
            return builder.UseWolverine(options =>
            {
                options.UseRuntimeCompilation();
                options.Discovery.DisableConventionalDiscovery();
                options.Discovery.IncludeType(typeof(WolverineWorkHandler));
                options.PersistMessagesWithSqlite(connection);
                options.UseEntityFrameworkCoreTransactions();
                options.Policies.UseDurableLocalQueues();
                options.Durability.Mode = DurabilityMode.Solo;
                options.Durability.ScheduledJobPollingTime = TimeSpan.FromSeconds(1);
                options.PublishMessage<DurableWork>().ToLocalQueue("bifrost");
            });
        }

        var scheduler = Environment.GetEnvironmentVariable("DURABLE_TASK_SCHEDULER_CONNECTION_STRING")
            ?? "Endpoint=http://localhost:8080;TaskHub=default;Authentication=None";
        return builder.ConfigureServices(services =>
        {
            if (command == "worker")
            {
                services.ConfigureDurableAgents(
                    options => options.AddAIAgent(OfflineAgent.Create()),
                    workerBuilder: worker =>
                    {
                        ProcessWorker(scheduler, worker);
                    },
                    clientBuilder: client => client.UseDurableTaskScheduler(scheduler));
            }
            else
            {
                services.AddDurableTaskClient(client => client.UseDurableTaskScheduler(scheduler));
            }
        });

        static void ProcessWorker(string scheduler, IDurableTaskWorkerBuilder worker)
        {
            worker.UseDurableTaskScheduler(scheduler);
            worker.AddTasks(tasks =>
            {
                tasks.AddOrchestrator<AgentOrchestration>();
                tasks.AddActivity<AgentActivity>();
            });
        }
    }
}
