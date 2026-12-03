using System.Net.Http.Headers;

using Bifrost.Contracts;

using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Strategos.Wolverine;

if (args is not (["run", _, _] or ["enqueue" or "approve-invoice", _, _, _] or ["enqueue" or "approve-invoice", _, _, _, "--foreground"])
    || !Uri.TryCreate(args[2].TrimEnd('/') + "/", UriKind.Absolute, out var service)
    || service.Scheme is not ("http" or "https"))
{
    Console.Error.WriteLine("Usage: run <db-file> <service-url>");
    Console.Error.WriteLine("       enqueue <db-file> <service-url> <issued-request-file> [--foreground]");
    Console.Error.WriteLine("       approve-invoice <db-file> <service-url> <issued-request-file> [--foreground]");
    return 2;
}

var request = args[0] != "run"
    ? WireJson.Deserialize<JobRequestV1>(await File.ReadAllBytesAsync(args[3]))
    : null;
var connection = new SqliteConnectionStringBuilder { DataSource = args[1] }.ToString();
using var http = new HttpClient(new SocketsHttpHandler { AllowAutoRedirect = false })
{
    BaseAddress = service,
    Timeout = TimeSpan.FromSeconds(20),
};
if (Environment.GetEnvironmentVariable("BIFROST_SAMPLE_BEARER_TOKEN") is { Length: > 0 } token)
{
    http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
}

var host = await SqliteOutboxProducer.BuildAsync(connection, http, CancellationToken.None);
await using var owner = (IAsyncDisposable)host;
await host.StartAsync();
try
{
    if (request is not null)
    {
        var stopping = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;
        if (args[0] == "approve-invoice")
        {
            await ApprovedInvoiceProducer.EnqueueAsync(host.Services, request, stopping);
        }
        else
        {
            await SqliteOutboxProducer.EnqueueAsync(host.Services, request, stopping);
        }

        Console.WriteLine($"Queued visit {request.InvocationId}");
    }

    if (request is null || args.Length == 5)
    {
        await host.WaitForShutdownAsync();
    }
}
finally
{
    if (!host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopped.IsCancellationRequested)
    {
        await host.StopAsync();
    }
}

return 0;
