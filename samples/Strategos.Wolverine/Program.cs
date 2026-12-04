using System.Net.Http.Headers;

using Bifrost.Contracts;

using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Strategos.Wolverine;

if (args is not (["run", _, _] or ["enqueue" or "approve-invoice", _, _, _] or ["enqueue" or "approve-invoice", _, _, _, "--foreground"]
        or ["originate", _, _, _, _] or ["originate", _, _, _, _, "--foreground"])
    || !Uri.TryCreate(args[2].TrimEnd('/') + "/", UriKind.Absolute, out var service)
    || service.Scheme is not ("http" or "https"))
{
    Console.Error.WriteLine("Usage: run <db-file> <service-url>");
    Console.Error.WriteLine("       enqueue <db-file> <service-url> <issued-request-file> [--foreground]");
    Console.Error.WriteLine("       originate <db-file> <service-url> <start-path> <application-request-file> [--foreground]");
    Console.Error.WriteLine("       approve-invoice <db-file> <service-url> <issued-request-file> [--foreground]");
    return 2;
}

var command = args[0];
var foreground = command == "originate" ? args.Length == 6 : args.Length == 5;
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
    if (command != "run")
    {
        var stopping = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;
        var request = command == "originate"
            ? await WorkflowJobProducer.IssueAsync(http, args[3], await File.ReadAllBytesAsync(args[4], stopping), stopping)
            : WireJson.Deserialize<JobRequestV1>(await File.ReadAllBytesAsync(args[3], stopping));

        if (command == "approve-invoice")
        {
            await ApprovedInvoiceProducer.EnqueueAsync(host.Services, request, stopping);
        }
        else
        {
            await SqliteOutboxProducer.EnqueueAsync(host.Services, request, stopping);
        }

        Console.WriteLine($"Queued visit {request.InvocationId}");
    }

    if (command == "run" || foreground)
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
