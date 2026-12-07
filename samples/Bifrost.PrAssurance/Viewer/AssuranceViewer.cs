using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Marten;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Strategos.Durable.Workflow;
using Strategos.Execution.Continuation;
using Strategos.Services;
using Strategos.Services.Compilation;
using JasperFx;

namespace Strategos.PrAssurance;

internal sealed class AssuranceViewer(string tenant, long installation, string repository, string password)
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private readonly string repository = AssuranceAuthority.RepositoryName(repository);
    private readonly byte[] credentials = CredentialHash(password);

    internal async Task RunAsync(string database, CompiledService service, int port)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(server => server.Listen(IPAddress.Loopback, port));
        await using var app = builder.Build();
        using var store = DocumentStore.For(options =>
        {
            options.Connection(database);
            options.DatabaseSchemaName = AssuranceHostDefinition.Documents.Schema;
            options.AutoCreateSchemaObjects = AutoCreate.None;
            AssuranceHostDefinition.Documents.Apply(options);
        });
        var reader = new WorkflowHistoryReader(store);

        app.Use(async (context, next) =>
        {
            context.Response.Headers.CacheControl = "no-store";
            context.Response.Headers.ContentSecurityPolicy = "default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'";
            context.Response.Headers.XContentTypeOptions = "nosniff";
            if (context.Request.Headers.Authorization.ToString() is { } header &&
                CryptographicOperations.FixedTimeEquals(this.credentials, SHA256.HashData(Encoding.UTF8.GetBytes(header))))
            {
                await next(context);
                return;
            }

            context.Response.StatusCode = StatusCodes.Status401Unauthorized;
            context.Response.Headers.WWWAuthenticate = "Basic realm=\"PR Assurance\", charset=\"UTF-8\"";
        });

        app.MapGet("/", () => Results.Redirect("/workflows"));
        app.MapGet("/workflows", () => Asset("index.html", "text/html"));
        app.MapGet("/viewer.js", () => Asset("viewer.js", "text/javascript"));
        app.MapGet("/viewer.css", () => Asset("viewer.css", "text/css"));
        app.MapGet("/workflows/open", (int pull, long generation, string workflow) =>
            Valid(pull, generation, workflow) ? Results.Redirect(FormattableString.Invariant($"/workflows/{pull}/{generation}/{workflow}")) : Results.BadRequest());

        var runs = app.MapGroup("/workflows/{pull:int}/{generation:long}/{workflow}");
        runs.MapGet("", async (int pull, long generation, string workflow, CancellationToken ct) =>
            await ReadAsync(pull, generation, workflow, 0, ct) is null ? Results.NotFound() : Asset("run.html", "text/html"));
        runs.MapGet("/history", async (int pull, long generation, string workflow, long? after, CancellationToken ct) =>
        {
            if (after < 0)
            {
                return Results.BadRequest();
            }

            var page = await ReadAsync(pull, generation, workflow, after ?? 0, ct);
            return page is null ? Results.NotFound() : Results.Json(page, Json);
        });
        runs.MapGet("/graph", async (int pull, long generation, string workflow, CancellationToken ct) =>
        {
            var page = await ReadAsync(pull, generation, workflow, 0, ct);
            if (page is null)
            {
                return Results.NotFound();
            }

            if (page.Run.GraphDigest != service.Digest)
            {
                return Results.Conflict();
            }

            var graph = service.Transitions.Single(table => table.Key == page.Run.Workflow);
            return Results.Json(new
            {
                workflow, generation, pull, repository = this.repository, digest = page.Run.GraphDigest, graph.Entry,
                Nodes = graph.Nodes.Values.OrderBy(node => node.Key, StringComparer.Ordinal).Select(node => new
                {
                    node.Key, Kind = node.Kind.ToString(), Edges = node.Edges.Where(edge => edge.Target is not null).Select(edge => new { edge.Target, edge.Label }),
                }),
            }, Json);
        });
        runs.MapGet("/events", async (HttpContext context, int pull, long generation, string workflow, CancellationToken ct) =>
        {
            using var stopping = CancellationTokenSource.CreateLinkedTokenSource(ct, app.Lifetime.ApplicationStopping);
            ct = stopping.Token;
            long after = 0;
            if (context.Request.Headers.TryGetValue("Last-Event-ID", out var id) &&
                !long.TryParse(id, NumberStyles.None, CultureInfo.InvariantCulture, out after))
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }

            var page = await ReadAsync(pull, generation, workflow, after, ct);
            if (page is null)
            {
                context.Response.StatusCode = StatusCodes.Status404NotFound;
                return;
            }

            context.Response.ContentType = "text/event-stream";
            await context.Response.StartAsync(ct);
            while (page is not null)
            {
                foreach (var entry in page.Entries)
                {
                    await context.Response.WriteAsync(FormattableString.Invariant($"id: {entry.Sequence}\nevent: visit\ndata: {JsonSerializer.Serialize(entry, Json)}\n\n"), ct);
                    after = entry.Sequence;
                }

                await context.Response.WriteAsync($"event: cursor\ndata: {JsonSerializer.Serialize(page.NextNode, Json)}\n\n", ct);
                await context.Response.Body.FlushAsync(ct);
                if (!page.HasMore)
                {
                    await Task.Delay(TimeSpan.FromSeconds(1), ct);
                }

                page = await ReadAsync(pull, generation, workflow, after, ct);
            }
        });

        await app.StartAsync();
        Console.WriteLine($"Workflow history listening at {app.Urls.Single()}");
        await app.WaitForShutdownAsync();

        bool Valid(int pull, long generation, string workflow) =>
            pull > 0 && generation > 0 && service.Transitions.Any(table => table.Key.Version == 1 && table.Key.Name == workflow);

        async Task<WorkflowHistoryPage?> ReadAsync(int pull, long generation, string workflow, long after, CancellationToken ct)
        {
            if (!Valid(pull, generation, workflow))
            {
                return null;
            }

            var scope = ReviewSnapshot.ScopeFor(tenant, installation, this.repository, pull);
            var identity = new WorkflowRunIdentity(tenant, scope, generation, new VersionedKey(workflow, 1), service.Digest);
            return await reader.ReadAsync(tenant, scope, WorkflowRunDocument.Key(identity), after, 100, ct);
        }
    }

    private static byte[] CredentialHash(string password)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(password);
        var encoded = Convert.ToBase64String(Encoding.UTF8.GetBytes("viewer:" + password));
        return SHA256.HashData(Encoding.ASCII.GetBytes("Basic " + encoded));
    }

    private static IResult Asset(string name, string type)
    {
        var assembly = typeof(AssuranceViewer).Assembly;
        return Results.Stream(assembly.GetManifestResourceStream("Strategos.PrAssurance.Viewer." + name)!, type + "; charset=utf-8");
    }
}
