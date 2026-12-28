using System.Security.Cryptography;
using System.Text;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;
using Bifrost.Server;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    // Keep the public endpoint stable. Tear down the origin before forwarding every response.
    [Test]
    public async Task PackagedTaskLogFollowsCursorAcrossOriginRestart()
    {
        RequireTool();
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var writer = new TaskLogJournal(source, "deployment", "tenant", text => text);
        await writer.InstallAsync();
        var task = new TaskLogIdentity(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), "branch", "fetch", 1, "worker");
        var bytes = new StringBuilder();
        for (int i = 0; i < 65; i++)
        {
            var line = new string('字', 1600) + i + "📥\n";
            bytes.Append(line);
            await Assert.That(await writer.AppendAsync(task, i, line, i == 64)).IsTrue();
        }

        var key = RandomNumberGenerator.GetBytes(32);
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        await using var proxy = builder.Build();
        using var http = new HttpClient();
        int pages = 0;
        proxy.MapPost("/bifrost/v1/operations/logs", async (Microsoft.AspNetCore.Http.HttpContext context) =>
        {
            byte[] body;
            await using (var origin = await OperationsHostAsync(new OperationsStore(source, "deployment", key), "tenant"))
            {
                using var request = new HttpRequestMessage(HttpMethod.Post, origin.Urls.Single() + context.Request.Path);
                request.Headers.TryAddWithoutValidation("Authorization", context.Request.Headers.Authorization.ToString());
                request.Content = new StreamContent(context.Request.Body);
                request.Content.Headers.ContentType = new("application/json");
                using var response = await http.SendAsync(request, context.RequestAborted);
                response.EnsureSuccessStatusCode();
                body = await response.Content.ReadAsByteArrayAsync(context.RequestAborted);
            }

            Interlocked.Increment(ref pages);
            context.Response.ContentType = "application/json";
            await context.Response.Body.WriteAsync(body, context.RequestAborted);
        });
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(proxy);
        var result = await ToolAsync(true, "task-log", proxy.Urls.Single(), task.LaunchId.ToString("D"));
        await Assert.That(result.Exit).IsZero();
        await Assert.That(pages).IsEqualTo(5);
        await Assert.That(result.Text == bytes.ToString()).IsTrue();
    }
}
