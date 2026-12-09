using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Bifrost.EntityFrameworkCore;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

const string connectionString = "Data Source=bifrost-ef-index;Mode=Memory;Cache=Shared";
await using var keepAlive = new SqliteConnection(connectionString);
await keepAlive.OpenAsync();

var compiled = IndexCatalog.CompiledService;
var job = IndexCatalog.Index.ToTypedJob();

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddDbContext<AppDbContext>(options => options.UseSqlite(connectionString));
builder.Services.AddScoped<EfIndexHandler>();

IServiceScopeFactory? scopes = null;
var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
    .Bind(job, IndexCatalog.Index.HandlerKey, async (context, work, cancellationToken) =>
    {
        var factory = scopes ?? throw new InvalidOperationException("The index host has not been built.");
        await using var scope = factory.CreateAsyncScope();
        return await scope.ServiceProvider.GetRequiredService<EfIndexHandler>()
            .HandleAsync(context.Tenant, work, cancellationToken);
    }).Build();

builder.Services.AddBifrostHostProfile(HostProfile.Development);
builder.Services.AddBifrostKeyedLocalExecution(compiled, worker, new Dictionary<string, LocalPoolLimits>
{
    [IndexCatalog.Documents.Key] = new() { Pending = 32, PendingPerTenant = 32, Concurrency = 2, FairnessKey = new() { Pending = 4, Concurrency = 1 } },
}, fairness: [LocalFairnessBinding.Create(IndexCatalog.Documents.Key, IndexCatalog.DocumentId, job.Input, IndexCatalog.DocumentKey)]);

var host = builder.Build();
await using var hostOwner = (IAsyncDisposable)host;
scopes = host.Services.GetRequiredService<IServiceScopeFactory>();
await host.StartAsync();
try
{
    var seed = new Document[]
    {
        new() { TenantId = "contoso", Title = "Release notes", Body = "Keyed dispatch ships in this release" },
        new() { TenantId = "contoso", Title = "Runbook", Body = "Drain the orchestrator before a deploy" },
        new() { TenantId = "fabrikam", Title = "Welcome", Body = "Hello and welcome" },
        new() { TenantId = "fabrikam", Title = "Policy", Body = "Admission is not durability" },
        new() { TenantId = "fabrikam", Title = "FAQ", Body = "Ask the durable owner to keep work across restarts" },
    };
    await using (var scope = scopes.CreateAsyncScope())
    {
        var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
        await db.Database.EnsureCreatedAsync();
        db.Documents.AddRange(seed);
        await db.SaveChangesAsync();
    }

    var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
    var accepted = await IndexSweep.SubmitAsync(scopes, dispatcher, job);
    if (accepted.Count != seed.Length)
    {
        Console.Error.WriteLine("The local queue did not accept every unindexed document.");
        return 1;
    }

    var repeated = IndexSweep.Dispatch(dispatcher, job, accepted[0].Work);
    if (repeated.Ticket is null)
    {
        Console.Error.WriteLine($"The repeated operation did not enter the local queue ({repeated.Outcome}).");
        return 1;
    }

    var contextIds = new HashSet<Guid>();
    var attemptTimeout = TimeSpan.FromSeconds(30);
    bool allApplied = true;
    foreach (var submission in accepted)
    {
        var result = await submission.Ticket.Completion.WaitAsync(attemptTimeout);
        allApplied &= result.Applied;
        contextIds.Add(result.ContextId);
    }

    var replay = await repeated.Ticket.Completion.WaitAsync(attemptTimeout);
    contextIds.Add(replay.ContextId);
    var followUp = await IndexSweep.SubmitAsync(scopes, dispatcher, job);
    await using var verification = scopes.CreateAsyncScope();
    var completed = verification.ServiceProvider.GetRequiredService<AppDbContext>();
    var documents = await completed.Documents.OrderBy(item => item.Id).ToListAsync();
    foreach (var document in documents)
    {
        Console.WriteLine($"document {document.Id} {document.TenantId}/{document.Title}: " +
            $"{document.WordCount} words, indexed {document.IndexRuns} time(s)");
    }

    int operations = await completed.IndexOperations.CountAsync();
    Console.WriteLine($"committed operations: {operations}");
    Console.WriteLine($"distinct scoped contexts: {contextIds.Count}");
    bool passed = allApplied && !replay.Applied && followUp.Count == 0 && operations == seed.Length &&
        contextIds.Count == seed.Length + 1 && documents.Count == seed.Length &&
        documents.All(document => document.WordCount == EfIndexHandler.CountWords(document.Body) && document.IndexRuns == 1);
    Console.WriteLine(passed ? "PASS" : "FAIL");
    return passed ? 0 : 1;
}
finally
{
    await host.StopAsync();
}
