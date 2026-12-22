using Bifrost.ManagedWork;

using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Bifrost.Execution;
using Bifrost.Services.Compilation;

using Wolverine;
using Wolverine.EntityFrameworkCore;
using Wolverine.Sqlite;

if (args is ["verify-replay", .. var replayArgs])
{
    return await ReplayVerification.RunAsync(replayArgs);
}

if (args is not [("native" or "wolverine") and var runtime, ("worker" or "submit") and var command,
        var database, var operationId, ..])
{
    Console.Error.WriteLine("Usage: <native|wolverine> <worker|submit> <db-file> <operation-id> [none|before|after|rollback]");
    return 2;
}

var point = args.Length == 4 ? "none" : args[4];
if (args.Length > 5 || point is not ("none" or "before" or "after" or "rollback") ||
    (point == "rollback" && (runtime != "wolverine" || command != "submit")))
{
    return 2;
}

var fault = new FaultInjection(point);
var input = new DurableWork(operationId, ManagedWorkCatalog.Tenant, $"Document for {operationId}");
var connection = new SqliteConnectionStringBuilder { DataSource = database }.ToString();
await SampleStore.InitializeAsync(connection);

var compilation = ServiceCompiler.CompileJson(ManagedWorkCatalogPortableExpressions.Document);
var compiled = compilation.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compilation.Diagnostics));
if (runtime == "native")
{
    await NativeWorkflow.RunAsync(compiled, input, command, connection, database, fault);
    return 0;
}

var job = ManagedWorkCatalog.IndexDocument.ToTypedJob();

IServiceScopeFactory? scopes = null;
var worker = new WorkerBindings(compiled.Worker, compiled.Worker.Header.GraphDigest)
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
        services.AddSingleton<OutboxDispatch>();
        services.AddSingleton(OfflineAgent.Create());
        services.AddScoped<StoreEffect>();
        services.AddBifrostHostProfile(HostProfile.Development);
        services.AddBifrostKeyedLocalExecution(compiled, worker, new Dictionary<string, LocalPoolLimits>
        {
            [ManagedWorkCatalog.Documents.Key] = new() { Pending = 16, PendingPerTenant = 16, Concurrency = 2, FairnessKey = new() { Pending = 8, Concurrency = 1 } },
        }, [LocalFairnessBinding.Create(ManagedWorkCatalog.Documents.Key, compiled.Graph.Pools.Single().FairnessKey!.Id, job.Input, ManagedWorkCatalog.TenantKey)]);
    })
    .UseWolverine(options =>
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
    })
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

await using (var scope = host.Services.CreateAsyncScope())
{
    var outbox = scope.ServiceProvider.GetRequiredService<IDbContextOutbox<SampleStore>>();
    outbox.DbContext.Documents.Add(new Document(input.OperationId, input.Text));
    if (fault.Point == "rollback")
    {
        outbox.DbContext.Documents.Add(new Document("rollback-blocker", input.Text));
        await outbox.DbContext.Database.ExecuteSqlRawAsync(
            "INSERT INTO Documents (OperationId, Text) VALUES ('rollback-blocker', 'existing') ON CONFLICT DO NOTHING");
    }

    await outbox.SendAsync(input);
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

await host.StopAsync();
return 0;
