using System.Text.Json.Serialization;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Strategos.Execution;
using Strategos.Services;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddScoped(_ => new RemoteJobPrincipal("tenant-a", "producer"));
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
var exact = Echo.Jobs.EchoV1;
var starts = await Task.WhenAll(Enumerable.Range(0, 8).Select(_ =>
    jobs.StartJobAsync(exact, new EchoRequest("hello"), "delivery-1").AsTask()));
var first = starts.OfType<JobStartResult.Accepted>().Single(result => !result.Replayed).Receipt;
if (starts.Any(result => result is not JobStartResult.Accepted accepted || accepted.Receipt != first))
{
    throw new InvalidOperationException("Concurrent deliveries must return one receipt.");
}

var replay = await jobs.RecoverAsync(exact, "delivery-1");
var changed = await jobs.StartJobAsync(exact, new EchoRequest("different"), "delivery-1");
var wrong = await jobs.StartJobAsync(exact with { InputSchema = "wrong.v1" }, new EchoRequest("hello"), "other");
if (replay != new JobStartResult.Accepted(first, true) ||
    changed is not JobStartResult.Rejected { Reason: JobStartFailure.Conflict } ||
    wrong is not JobStartResult.Rejected { Reason: JobStartFailure.InvalidRequest })
{
    throw new InvalidOperationException("Recovery, conflicting input or schema validation returned the wrong decision.");
}

using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
while ((await jobs.GetStatusAsync(exact, Guid.Parse(first.WorkId), timeout.Token))?.State != JobStateV1.Succeeded)
{
    await Task.Delay(10, timeout.Token);
}

if (await jobs.GetResultAsync(exact, Guid.Parse(first.WorkId), timeout.Token) is not { Outcome: OutcomeKindV1.Succeeded, Value: "hello" })
{
    throw new InvalidOperationException("The scoped producer did not return the typed output of the registered handler.");
}

await host.StopAsync();
Console.WriteLine("Standalone start, concurrent replay, recovery, conflict, input schema and status passed.");

[Service("fresh-service")]
internal static partial class Echo
{
    public static void Define(ServiceBuilder service)
    {
        var pool = service.Pool("echoes").PerTenantConcurrency(1);
        service.Job("echo", 1, new Schema<EchoRequest>("echo.input.v1"), new Schema<string>("echo.output.v1"))
            .In(pool).Handler("echo.run").Recovery(JobRecovery.Idempotent);
    }
}

internal sealed record EchoRequest(string Text);

internal sealed class EchoHandler
{
    internal ValueTask<string> HandleAsync(EchoRequest request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(request.Text);
    }
}

internal sealed class SamplePolicy : IJobStartPolicy
{
    public ValueTask<JobStartAccess> AuthorizeAsync(RemoteJobPrincipal principal, JobKeyV1 job, JobStartOperation operation,
        CancellationToken cancellationToken) => ValueTask.FromResult(
        principal == new RemoteJobPrincipal("tenant-a", "producer") && job == Echo.Jobs.EchoV1.Key
            ? JobStartAccess.Allowed : JobStartAccess.Concealed);
}

[JsonSerializable(typeof(EchoRequest))]
[JsonSerializable(typeof(string))]
internal partial class SampleJson : JsonSerializerContext;
