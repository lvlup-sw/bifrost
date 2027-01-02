using System.Collections.Concurrent;
using System.Net;

using Bifrost.Postgres;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Durable.Tests;

// A separate database survives a sender process dying between provider commit and HTTP response.
internal sealed class EffectReceiver : IAsyncDisposable
{
    private readonly WebApplication app;
    private readonly WorkflowTransactionTests.OwnedDatabase database;
    private readonly NpgsqlDataSource source;
    private readonly ConcurrentQueue<Guid> requests = new();
    private readonly TaskCompletionSource before = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource committed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource reply = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private EffectReceiver(WorkflowTransactionTests.OwnedDatabase database)
    {
        this.database = database;
        this.source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(server => server.Listen(IPAddress.Loopback, 0));
        this.app = builder.Build();
        this.app.MapPost("/{key:guid}", this.ReceiveAsync);
    }

    internal Uri Address => new(this.app.Urls.Single());
    internal Task BeforeAcceptance => this.before.Task;
    internal Task Committed => this.committed.Task;
    internal Guid[] Requests => this.requests.ToArray();

    internal static async Task<EffectReceiver> StartAsync(CancellationToken token)
    {
        var receiver = new EffectReceiver(await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token));
        try
        {
            await using var setup = receiver.source.CreateCommand("CREATE TABLE writes(id uuid PRIMARY KEY)");
            await setup.ExecuteNonQueryAsync(token);
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(receiver.app, token);
            return receiver;
        }
        catch
        {
            await receiver.DisposeAsync();
            throw;
        }
    }

    internal async Task<byte[]?> LookupAsync(string tenant, Guid key, CancellationToken token)
    {
        await using var query = this.source.CreateCommand("SELECT EXISTS(SELECT FROM writes WHERE id=$1)");
        PgParamBuilder.For(query.Parameters).Uuid(key);
        return await query.ExecuteScalarAsync(token) is true
            ? System.Text.Encoding.UTF8.GetBytes("accepted:" + key.ToString("N")) : null;
    }

    internal async Task<long> CountAsync(CancellationToken token)
    {
        await using var query = this.source.CreateCommand("SELECT count(*) FROM writes");
        return (long)(await query.ExecuteScalarAsync(token))!;
    }

    internal async Task<string> SendAsync(Guid key, CancellationToken token, string action = "keyed")
    {
        using var http = new HttpClient { BaseAddress = this.Address };
        using var response = await http.PostAsync(new Uri($"/{key:D}?action={action}", UriKind.Relative), null, token);
        if (action == "reject")
        {
            await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
        }
        else
        {
            response.EnsureSuccessStatusCode();
        }

        return await response.Content.ReadAsStringAsync(token);
    }

    internal async Task<byte[]> SendLargeAsync(Guid key, CancellationToken token)
    {
        using var http = new HttpClient { BaseAddress = this.Address };
        using var response = await http.PostAsync(new Uri($"/{key:D}?action=large", UriKind.Relative), null, token);
        response.EnsureSuccessStatusCode();
        return await response.Content.ReadAsByteArrayAsync(token);
    }

    public async ValueTask DisposeAsync()
    {
        this.reply.TrySetResult();
        await this.app.DisposeAsync();
        await this.source.DisposeAsync();
        await this.database.DisposeAsync();
    }

    private async Task<IResult> ReceiveAsync(Guid key, string action, HttpResponse response, CancellationToken token)
    {
        this.requests.Enqueue(key);
        if (action == "before")
        {
            this.before.TrySetResult();
            await this.reply.Task.WaitAsync(token);
            return Results.Conflict();
        }

        if (action == "reject") return Results.Conflict();
        if (action == "throttle")
        {
            response.Headers.RetryAfter = "1";
            return Results.StatusCode(StatusCodes.Status429TooManyRequests);
        }

        await using var insert = this.source.CreateCommand("INSERT INTO writes VALUES ($1) ON CONFLICT DO NOTHING");
        PgParamBuilder.For(insert.Parameters).Uuid(action is "unkeyed" or "unprotected" ? Guid.NewGuid() : key);
        await insert.ExecuteNonQueryAsync(token);
        this.committed.TrySetResult();
        if (action == "large") return Results.Bytes(System.Security.Cryptography.RandomNumberGenerator.GetBytes(4 * 1024 * 1024));
        if (action is "hold" or "unkeyed") await this.reply.Task.WaitAsync(token);
        return Results.Text("accepted:" + key.ToString("N"));
    }
}
