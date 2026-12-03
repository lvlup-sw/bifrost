using System.Globalization;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Strategos.Builders;
using Strategos.Execution;
using Strategos.Services;
using Strategos.Services.Compilation;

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

var definition = Service.Create("relaxed-dispatch");
var schema = new Schema<string>("sample.request");
var pool = definition.Pool("requests").OrderBy(PoolOrdering.TenantRotationRelaxedPriority).PerTenantConcurrency(1);
var job = TypedJob<string, string>.From(definition.Job("process", 1, schema, schema).In(pool).Handler("sample.process"));
var fifo = definition.Pool("fifo-baseline").OrderBy(PoolOrdering.TenantRotation);
var exact = definition.Pool("exact-priority").OrderBy(PoolOrdering.TenantRotation);
var keyed = definition.Pool("keyed").OrderBy(PoolOrdering.TenantRotation).PerTenantConcurrency(2)
    .FairnessKey("sample.keyed-route", schema, ReadKey);
var keyedPriority = definition.Pool("keyed-priority").OrderBy(PoolOrdering.TenantRotation).PerTenantConcurrency(2)
    .FairnessKey("sample.keyed-priority-route", schema, ReadKey);

var boost = TimeSpan.FromSeconds(10);
var keyLimits = new LocalFairnessKeyLimits(4, 1);
var diagnostics = new[]
{
    DeclareDiagnostic(fifo, new(8, 4, 2, TimeSpan.Zero)),
    DeclareDiagnostic(exact, new(8, 4, 2, boost)),
    DeclareDiagnostic(keyed, new(8, 4, 2, TimeSpan.Zero) { FairnessKey = keyLimits }),
    DeclareDiagnostic(keyedPriority, new(8, 4, 2, boost) { FairnessKey = keyLimits }),
};
var compiled = ServiceCompiler.Compile(definition.Build()).Service
    ?? throw new InvalidOperationException("The dispatch policy sample did not compile.");

var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var timeout = TimeSpan.FromSeconds(5);
var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
    .Bind(job, "sample.process", async (_, input, cancellationToken) =>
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
limits[pool.Key] = new(8, 1, 2, boost) { RelaxedStripeCount = stripeOverride };

var builder = Host.CreateApplicationBuilder();
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddStrategosHostProfile(HostProfile.Development);
builder.Services.AddStrategosKeyedLocalExecution(compiled, worker.Build(), limits,
[
    LocalFairnessBinding.Create(keyed.Key, "sample.keyed-route", schema, ReadKey),
    LocalFairnessBinding.Create(keyedPriority.Key, "sample.keyed-priority-route", schema, ReadKey),
]);
var host = builder.Build();
await using var owner = (IAsyncDisposable)host;
await host.StartAsync();
var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
var stopping = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;
try
{
    var topology = dispatcher.GetRelaxedTopology(pool.Key)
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

        var contract = compiled.Dispatcher.Pools.Single(candidate => candidate.Key == diagnostic.Pool);
        var configured = diagnostic.Limits;
        Console.WriteLine(FormattableString.Invariant(
            $"binding={contract.Key} ordering={contract.Ordering} pending={configured.Pending} tenantPending={configured.PendingPerTenant} concurrency={configured.Concurrency} tenantConcurrency={contract.PerTenantConcurrency} interactiveBoostSeconds={configured.InteractiveBoost.TotalSeconds} keyConcurrency={configured.FairnessKey?.Concurrency} keyPending={configured.FairnessKey?.Pending}"));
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

(string Pool, string Handler, TypedJob<string, string> Job, LocalPoolLimits Limits) DeclareDiagnostic(
    PoolBuilder diagnosticPool, LocalPoolLimits limits)
{
    var handler = $"sample.{diagnosticPool.Key}";
    var diagnosticJob = TypedJob<string, string>.From(
        definition.Job(diagnosticPool.Key, 1, schema, schema).In(diagnosticPool).Handler(handler));
    return (diagnosticPool.Key, handler, diagnosticJob, limits);
}

static string ReadKey(string input) => input;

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
