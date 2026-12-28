using System.Net.Http.Headers;

using Bifrost.Contracts;

using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Bifrost.Wolverine;

if (args is not (["run", _, _] or ["enqueue" or "approve-invoice", _, _, _] or ["enqueue" or "approve-invoice", _, _, _, "--foreground"]
        or ["adopt-rerun", _, _, _, _] or ["adopt-rerun", _, _, _, _, "--foreground"]
        or ["originate", _, _, _, _] or ["originate", _, _, _, _, "--foreground"])
    || !Uri.TryCreate(args[2].TrimEnd('/') + "/", UriKind.Absolute, out var service)
    || service.Scheme is not ("http" or "https"))
{
    Console.Error.WriteLine("Usage: run <db-file> <service-url>");
    Console.Error.WriteLine("       enqueue <db-file> <service-url> <issued-request-file> [--foreground]");
    Console.Error.WriteLine("       originate <db-file> <service-url> <start-path> <application-request-file> [--foreground]");
    Console.Error.WriteLine("       approve-invoice <db-file> <service-url> <issued-request-file> [--foreground]");
    Console.Error.WriteLine("       adopt-rerun <db-file> <service-url> <invoice-invocation-id> <child-work-id> [--foreground]");
    return 2;
}

var command = args[0];
var foreground = args.Length > 4 && args[^1] == "--foreground";
Guid invoiceInvocation = default;
Guid childWork = default;
if (command == "adopt-rerun" && (!Guid.TryParse(args[3], out invoiceInvocation) || invoiceInvocation == Guid.Empty ||
    !Guid.TryParse(args[4], out childWork) || childWork == Guid.Empty))
{
    Console.Error.WriteLine("Adoption requires the original invoice invocation ID and the issued child work ID.");
    return 2;
}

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
    var stopping = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;
    if (command == "run")
    {
        await ApprovedInvoiceProducer.ResumeAdoptedChecksAsync(host.Services, stopping);
    }
    else if (command == "adopt-rerun")
    {
        await ApprovedInvoiceProducer.AdoptRerunAsync(host.Services, invoiceInvocation, childWork, stopping);
        Console.WriteLine($"Tracking replacement work {childWork:N}");
    }
    else
    {
        await QueueVisitAsync(stopping);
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

async Task QueueVisitAsync(CancellationToken stopping)
{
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
