using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

await CheckCatalogAsync();

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "tenant-a", ActorId = "producer" });
builder.Services.AddSingleton<IJobStartPolicy, SamplePolicy>();
builder.Services.AddScoped<EchoHandler>();
builder.Services.AddBifrost(Echo.CompiledService, SampleJson.Default.Options)
    .UseLocalExecution()
    .Bind(Echo.Jobs.EchoV1, (services, request, _, ct) =>
        services.GetRequiredService<EchoHandler>().HandleAsync(request, ct));
using var host = builder.Build();
await host.StartAsync();

await using var scope = host.Services.CreateAsyncScope();
var jobs = scope.ServiceProvider.GetRequiredService<IJobClient>();
var portable = ServiceCompiler.CompileJson(Echo.CompiledService.PortableJson).Service!.JobsFor(ServiceRole.Worker);
var exact = portable.ResolveJob(new("echo", 1), new Schema<EchoRequest>("echo.input.v1"), new Schema<string>("echo.output.v1"));
if (exact != Echo.Jobs.EchoV1)
{
    throw new InvalidOperationException("Portable and generated job handles diverged.");
}
var starts = await Task.WhenAll(Enumerable.Range(0, 8).Select(_ =>
    jobs.StartJobAsync(exact, new EchoRequest("hello"), "delivery-1").AsTask()));
var first = starts.OfType<JobStartResult<string>.Accepted>().Single(result => !result.Replayed).Receipt;
if (starts.Any(result => result is not JobStartResult<string>.Accepted accepted || accepted.Receipt != first))
{
    throw new InvalidOperationException("Concurrent deliveries must return one receipt.");
}

var replay = await jobs.RecoverAsync(exact, "delivery-1");
var changed = await jobs.StartJobAsync(exact, new EchoRequest("different"), "delivery-1");
var wrong = await jobs.StartJobAsync(exact with { InputSchema = "wrong.v1" }, new EchoRequest("hello"), "other");
if (replay != new JobStartResult<string>.Accepted(exact.Ticket(first), first, true) ||
    changed is not JobStartResult<string>.Rejected { Reason: JobStartFailure.Conflict } ||
    wrong is not JobStartResult<string>.Rejected { Reason: JobStartFailure.InvalidRequest })
{
    throw new InvalidOperationException("Recovery, conflicting input or schema validation returned the wrong decision.");
}

using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
while ((await jobs.GetStatusAsync(exact.Ticket(first), timeout.Token))?.State != JobStateV1.Succeeded)
{
    await Task.Delay(10, timeout.Token);
}

if (await jobs.GetResultAsync(exact.Ticket(first), timeout.Token) is not { Outcome: OutcomeKindV1.Succeeded, Value: "hello" })
{
    throw new InvalidOperationException("The scoped producer did not return the typed output of the registered handler.");
}

await host.StopAsync();
Console.WriteLine("Root-only producer passed start, concurrent replay, recovery, conflict, schema checks, status, result and worker catalog preflight.");


static async Task CheckCatalogAsync()
{
    var builder = Host.CreateApplicationBuilder();
    builder.Services.AddSingleton<IJobStartPolicy, SamplePolicy>();
    builder.Services.AddBifrost(Echo.CompiledService, SampleJson.Default.Options).UseLocalExecution();
    using var missing = builder.Build();
    try
    {
        await missing.StartAsync();
        throw new Exception("An incomplete worker catalog started.");
    }
    catch (InvalidOperationException failure) when (failure.Message.Contains("echo@1", StringComparison.Ordinal))
    {
    }

    var services = new ServiceCollection();
    var catalog = services.AddBifrost(Echo.CompiledService, SampleJson.Default.Options).UseLocalExecution();
    var echo = Echo.Jobs.EchoV1;
    catalog.Bind(echo, (_, input, _, _) => ValueTask.FromResult(input.Text));
    try
    {
        catalog.Bind(echo, (_, input, _, _) => ValueTask.FromResult(input.Text));
        throw new Exception("Duplicate worker registration succeeded.");
    }
    catch (InvalidOperationException failure) when (failure.Message.Contains("already has a handler", StringComparison.Ordinal))
    {
    }

    try
    {
        catalog.Bind(echo with { ResultSchema = "stale.output.v0" }, (_, input, _, _) => ValueTask.FromResult(input.Text));
        throw new Exception("A mismatched result schema was bound.");
    }
    catch (ArgumentException failure) when (failure.ParamName == "job")
    {
    }
}
