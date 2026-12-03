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
var compiled = ServiceCompiler.Compile(definition.Build()).Service
    ?? throw new InvalidOperationException("The relaxed priority pool did not compile.");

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
    }).Build();
var builder = Host.CreateApplicationBuilder();
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddStrategosHostProfile(HostProfile.Development);
builder.Services.AddStrategosLocalExecution(compiled, worker, new Dictionary<string, LocalPoolLimits>
{
    [pool.Key] = new(8, 1, 2, TimeSpan.FromSeconds(10)) { RelaxedStripeCount = stripeOverride },
});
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

    var first = Dispatch("tenant-a", "running");
    await entered.Task.WaitAsync(timeout);
    var queued = Dispatch("tenant-a", "pending");
    var full = Dispatch("tenant-a", "overflow");
    var independent = await CompleteAsync(Dispatch("tenant-b", "independent"));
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

LocalAdmission<string> Dispatch(string tenant, string input)
{
    var invocation = Guid.NewGuid();
    return dispatcher.TryDispatch(job, new(tenant, invocation, new(invocation.ToString("N")),
        DateTimeOffset.UtcNow.AddMinutes(1), input), stopping);
}

async Task<string> CompleteAsync(LocalAdmission<string> admission)
{
    var ticket = admission.Ticket
        ?? throw new InvalidOperationException($"The sample work was not admitted: {admission.Outcome}.");
    return await ticket.Completion.WaitAsync(timeout, stopping);
}
