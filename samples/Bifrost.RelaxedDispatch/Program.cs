using System.Globalization;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Bifrost.Execution;
using Bifrost.RelaxedDispatch;
using Bifrost.Services.Routes;
using Bifrost.Services;
using Bifrost.Services.Compilation;

int? stripeOverride = null;
if (args.Length == 1 && int.TryParse(args[0], NumberStyles.None, CultureInfo.InvariantCulture, out int stripes) &&
    stripes is >= 1 and <= 1024 && (stripes & (stripes - 1)) == 0)
{
    stripeOverride = stripes;
}
else if (args.Length != 0)
{
    Console.Error.WriteLine("Optional stripe count must be a power of two from 1 through 1024.");
    return 2;
}

var compiled = DispatchCatalog.CompiledService;
var job = DispatchCatalog.Process.ToTypedJob();

var boost = TimeSpan.FromSeconds(10);
var keyLimits = new LocalFairnessKeyLimits { Pending = 4, Concurrency = 1 };
var diagnostics = new[]
{
    Diagnostic(DispatchCatalog.FifoBaseline, new() { Pending = 8, PendingPerTenant = 4, Concurrency = 2 }),
    Diagnostic(DispatchCatalog.ExactPriority, new() { Pending = 8, PendingPerTenant = 4, Concurrency = 2, InteractiveBoost = boost }),
    Diagnostic(DispatchCatalog.KeyedProbe, new() { Pending = 8, PendingPerTenant = 4, Concurrency = 2, FairnessKey = keyLimits }),
    Diagnostic(DispatchCatalog.KeyedPriorityProbe, new() { Pending = 8, PendingPerTenant = 4, Concurrency = 2, InteractiveBoost = boost, FairnessKey = keyLimits }),
};
var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var timeout = TimeSpan.FromSeconds(5);
var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
    .Bind(job, DispatchCatalog.Process.HandlerKey, async (_, input, cancellationToken) =>
    {
        if (input == "running")
        {
            entered.TrySetResult();
            await release.Task.WaitAsync(timeout, cancellationToken);
        }

        return input;
    });
foreach (var diagnostic in diagnostics)
{
    worker.Bind(diagnostic.Job, diagnostic.Handler, static (_, input, _) => ValueTask.FromResult(input));
}

var limits = diagnostics.ToDictionary(diagnostic => diagnostic.Pool, diagnostic => diagnostic.Limits, StringComparer.Ordinal);
limits[DispatchCatalog.Requests.Key] = new() { Pending = 8, PendingPerTenant = 1, Concurrency = 2, InteractiveBoost = boost, RelaxedStripeCount = stripeOverride };

var builder = Host.CreateApplicationBuilder();
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddBifrostHostProfile(HostProfile.Development);
builder.Services.AddBifrostKeyedLocalExecution(compiled, worker.Build(), limits,
[
    LocalFairnessBinding.Create(DispatchCatalog.Keyed.Key, DispatchCatalog.KeyedRoute, job.Input, DispatchCatalog.ReadKey),
    LocalFairnessBinding.Create(DispatchCatalog.KeyedPriority.Key, DispatchCatalog.KeyedPriorityRoute, job.Input, DispatchCatalog.ReadPriorityKey),
]);
var host = builder.Build();
await using var owner = (IAsyncDisposable)host;
await host.StartAsync();
var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
var stopping = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;
try
{
    var topology = dispatcher.GetRelaxedTopology(DispatchCatalog.Requests.Key)
        ?? throw new InvalidOperationException("The host did not bind relaxed priority.");
    Console.WriteLine("policy=PriorityRelaxed");
    Console.WriteLine($"version={RelaxedDispatchTopology.AlgorithmVersion}");
    Console.WriteLine($"sizing={(topology.ExplicitSizing ? "Explicit" : "Automatic")}");
    Console.WriteLine($"input={topology.SizingInput}");
    Console.WriteLine($"stripes={topology.StripeCount}");

    foreach (var diagnostic in diagnostics)
    {
        var echo = await CompleteAsync(Dispatch(diagnostic.Job, "demo-tenant", "demo-route"));
        if (echo != "demo-route" || dispatcher.GetRelaxedTopology(diagnostic.Pool) is not null)
        {
            throw new InvalidOperationException($"The host did not bind the ordinary pool '{diagnostic.Pool}'.");
        }

        PrintBinding(diagnostic.Pool, diagnostic.Limits);
    }

    var first = Dispatch(job, "tenant-a", "running");
    await entered.Task.WaitAsync(timeout);
    var queued = Dispatch(job, "tenant-a", "pending");
    var full = Dispatch(job, "tenant-a", "overflow");
    var independent = await CompleteAsync(Dispatch(job, "tenant-b", "independent"));
    if (full.Outcome != LocalAdmissionOutcome.TenantFull || independent != "independent" || queued.Ticket?.Completion.IsCompleted != false)
    {
        throw new InvalidOperationException("The relaxed pool did not preserve tenant eligibility.");
    }

    release.TrySetResult();
    await CompleteAsync(first);
    await CompleteAsync(queued);
    Console.WriteLine("PASS");
    return 0;
}
finally
{
    release.TrySetResult();
    await host.StopAsync();
}

static (string Pool, string Handler, TypedJob<string, string> Job, LocalPoolLimits Limits) Diagnostic(
    Job<string, string> declaration, LocalPoolLimits limits) =>
    (declaration.Pool.Key, declaration.HandlerKey, declaration.ToTypedJob(), limits);

void PrintBinding(string pool, LocalPoolLimits configured)
{
    var contract = compiled.Dispatcher.Pools.Single(candidate => candidate.Key == pool);
    Console.WriteLine(FormattableString.Invariant(
        $"binding={contract.Key} ordering={contract.Ordering} pending={configured.Pending} tenantPending={configured.PendingPerTenant} concurrency={configured.Concurrency} tenantConcurrency={contract.PerTenantConcurrency} interactiveBoostSeconds={configured.InteractiveBoost.TotalSeconds} keyConcurrency={configured.FairnessKey?.Concurrency} keyPending={configured.FairnessKey?.Pending}"));
}

LocalAdmission<string> Dispatch(TypedJob<string, string> target, string tenant, string input)
{
    var invocation = Guid.NewGuid();
    return dispatcher.TryDispatch(target, new(tenant, invocation, new(invocation.ToString("N")),
        DateTimeOffset.UtcNow.AddMinutes(1), input), stopping);
}

async Task<string> CompleteAsync(LocalAdmission<string> admission)
{
    var ticket = admission.Ticket
        ?? throw new InvalidOperationException($"The sample work was not admitted: {admission.Outcome}.");
    return await ticket.Completion.WaitAsync(timeout, stopping);
}
