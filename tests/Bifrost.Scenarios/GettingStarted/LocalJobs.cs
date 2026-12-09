// The getting-started scenario for LevelUp.Bifrost: declare a job, bind its handler, start it in process and read its result.
// README.md and eng/packaging/Bifrost/README.md quote the snippets below (MarkdownSnippets markers).
using System.Text.Json.Serialization;
using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Bifrost.Scenarios.GettingStarted;

// begin-snippet: local-declare
[Service("documents")]
public static partial class Documents
{
    public static Pool Renders { get; } = new("renders");

    public static Job<RenderRequest, Pdf> Render { get; } = new("render", 1) { Pool = Renders };
}

public sealed class PdfRenderer(IRenderer renderer) : IJobHandler<RenderRequest, Pdf>
{
    public ValueTask<Pdf> HandleAsync(RenderRequest request, JobAttemptContext context, CancellationToken cancellationToken) =>
        renderer.RenderAsync(request, cancellationToken);
}

// end-snippet

public sealed record RenderRequest(string DocumentId);

public sealed record Pdf(string DocumentId, int Pages);

public interface IRenderer
{
    ValueTask<Pdf> RenderAsync(RenderRequest request, CancellationToken cancellationToken);
}

[JsonSerializable(typeof(RenderRequest))]
[JsonSerializable(typeof(Pdf))]
internal sealed partial class AppJson : JsonSerializerContext;

internal static class LocalJobs
{
    internal static IHost Build(IRenderer renderer)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(renderer);
        // begin-snippet: local-register
        builder.Services.AddBifrost(Documents.CompiledService, AppJson.Default)
            .UseLocalExecution()
            .For(Documents.Jobs.RenderV1).Use<PdfRenderer>();
        // end-snippet
        return builder.Build();
    }

    internal static async Task<JobObservation<Pdf>?> SubmitAsync(IServiceProvider services, CancellationToken cancellationToken)
    {
        await using var scope = services.CreateAsyncScope();
        // begin-snippet: local-submit
        var jobs = scope.ServiceProvider.GetRequiredService<IJobClient>();
        var start = await jobs.StartJobAsync(Documents.Jobs.RenderV1, new RenderRequest("invoice-42"), "invoice-42", cancellationToken);
        if (start is not JobStartResult.Accepted { Receipt: var receipt })
        {
            return null; // Rejected: the start result says why, such as a full pool.
        }

        var ticket = Documents.Jobs.RenderV1.Ticket(receipt);
        var status = await jobs.GetStatusAsync(ticket, cancellationToken);
        // end-snippet
        while (status?.State is not JobStateV1.Succeeded)
        {
            await Task.Delay(10, cancellationToken);
            status = await jobs.GetStatusAsync(ticket, cancellationToken);
        }

        // begin-snippet: local-result
        var result = await jobs.GetResultAsync(ticket, cancellationToken);
        // end-snippet
        return result;
    }
}
