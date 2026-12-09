// The getting-started scenario for LevelUp.Bifrost.AspNetCore and LevelUp.Bifrost.Client: expose the documents job over
// HTTP and start it from another process. The two package READMEs quote the snippets below.
using System.Net;
using Bifrost.AspNetCore;
using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Execution;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Scenarios.GettingStarted;

// begin-snippet: http-policy
public sealed class TenantJobPolicy : IJobStartPolicy
{
    public ValueTask<JobStartAccess> AuthorizeAsync(RemoteJobPrincipal caller, JobKeyV1 job, JobStartOperation operation,
        CancellationToken cancellationToken) =>
        ValueTask.FromResult(caller.TenantId == "tenant-a" ? JobStartAccess.Allowed : JobStartAccess.Concealed);
}

// end-snippet

internal static class RemoteJobs
{
    internal static WebApplication BuildHost(IRenderer renderer, Action<WebApplicationBuilder> authenticate)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.WebHost.ConfigureKestrel(server => server.Listen(IPAddress.Loopback, 0));
        builder.Services.AddSingleton(renderer);
        authenticate(builder);
        // begin-snippet: http-host
        builder.Services.AddBifrostJobHttp();
        builder.Services.AddSingleton<IJobStartPolicy, TenantJobPolicy>();
        builder.Services.AddBifrost(Documents.CompiledService, AppJson.Default)
            .UseLocalExecution()
            .For(Documents.Jobs.RenderV1).Use<PdfRenderer>();

        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostJobHttp();
        // end-snippet
        return app;
    }

    internal static async Task<JobObservation<Pdf>?> SubmitAsync(HttpClient http, CancellationToken cancellationToken)
    {
        // begin-snippet: http-client
        var jobs = new BifrostClient(http).Jobs(AppJson.Default);
        var start = await jobs.StartJobAsync(Documents.Jobs.RenderV1, new RenderRequest("invoice-42"), "invoice-42", cancellationToken);
        if (start is not JobStartResult.Accepted { Receipt: var receipt })
        {
            return null; // Rejected: NotFound when the policy conceals the job from this caller.
        }

        var ticket = Documents.Jobs.RenderV1.Ticket(receipt);
        var status = await jobs.GetStatusAsync(ticket, cancellationToken);
        // end-snippet
        while (status?.State is not JobStateV1.Succeeded)
        {
            await Task.Delay(10, cancellationToken);
            status = await jobs.GetStatusAsync(ticket, cancellationToken);
        }

        return await jobs.GetResultAsync(ticket, cancellationToken);
    }
}
