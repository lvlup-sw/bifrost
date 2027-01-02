using System.Net;
using System.Net.Http.Json;
using Bifrost.Postgres;
using Bifrost.Server;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
public sealed class ServerStartupTests
{
    [Test]
    public async Task DeferredStartupRejectsForeignStoreBeforeMigration()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddBifrostServer(db.ConnectionString, options =>
        {
            options.UseInsecureDevelopmentDefaults();
            options.DeferredStartupSystemIdentifier = "1";
        });
        await using var app = builder.Build();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app, token);
        var runtime = app.Services.GetRequiredService<ServerWorkflowRuntime>();
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => runtime.InitializeAsync(token));
        await Assert.That(error!.Message).Contains("identity mismatch");
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
        using var check = await http.GetAsync(new Uri("/bifrost/v1/health/ready", UriKind.Relative), token);
        await Assert.That(check.StatusCode).IsEqualTo(HttpStatusCode.ServiceUnavailable);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await using var query = source.CreateCommand("SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'bifrost_%'");
        await Assert.That((long)((await query.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(0L);
        await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(app);
    }

    [Test]
    [Property("Consumer", "96")]
    public async Task HttpStartsWithoutJobStorage()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN"), token);
        var admin = adminScope.Connection;
        await using var identity = new NpgsqlCommand("SELECT system_identifier::text FROM pg_control_system()", admin);
        var expected = (string)((await identity.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."));
        var settings = new NpgsqlConnectionStringBuilder(db.ConnectionString) { Pooling = true, MaxPoolSize = 12 };
        var name = PgIdentifier.Quote(settings.Database ?? throw new InvalidOperationException("Expected non-null value."));
        await using var offline = new NpgsqlCommand($"ALTER DATABASE {name} ALLOW_CONNECTIONS false", admin);
        await using var online = new NpgsqlCommand($"ALTER DATABASE {name} ALLOW_CONNECTIONS true", admin);
        await offline.ExecuteNonQueryAsync(token);
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddBifrostServer(settings.ConnectionString, options =>
        {
            options.UseInsecureDevelopmentDefaults();
            options.DefaultPoolCapacity = 2;
            options.DeferredStartupSystemIdentifier = expected;
        });
        await using var app = builder.Build();
        app.MapBifrostServer();
        using var startup = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app, startup.Token);
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
        http.DefaultRequestHeaders.Add("X-Bifrost-Tenant", "startup");
        using var live = await http.GetAsync(new Uri("/bifrost/v1/health/live", UriKind.Relative), startup.Token);
        await Assert.That(live.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(await ReadyAsync(startup.Token)).IsEqualTo(HttpStatusCode.ServiceUnavailable);
        await Assert.That(await WriteAsync(startup.Token)).IsEqualTo(HttpStatusCode.ServiceUnavailable);
        await online.ExecuteNonQueryAsync(token);
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async ct => await ReadyAsync(ct) != HttpStatusCode.ServiceUnavailable,
            TimeSpan.FromMinutes(1),
            token);
        await Assert.That(await ReadyAsync(token)).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(await WriteAsync(token)).IsEqualTo(HttpStatusCode.Accepted);
        await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(app);

        async Task<HttpStatusCode> ReadyAsync(CancellationToken ct)
        {
            using var response = await http.GetAsync(new Uri("/bifrost/v1/health/ready", UriKind.Relative), ct);
            return response.StatusCode;
        }

        async Task<HttpStatusCode> WriteAsync(CancellationToken ct)
        {
            using var response = await http.PostAsJsonAsync(new Uri("/bifrost/v1/jobs:start", UriKind.Relative),
                new { jobName = "startup-job", jobVersion = 1, operationKey = "first", input = 7 }, ct);
            return response.StatusCode;
        }
    }
}
