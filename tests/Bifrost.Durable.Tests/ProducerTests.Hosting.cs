using System.Security.Claims;

using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Postgres;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    [Test]
    [Property("Consumer", "392")]
    public async Task TenantStoreIsPinned()
    {
        await using var red = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var blue = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var first = BifrostNpgsqlDataSourceDefaults.CreatePooled(red.ConnectionString);
        await using var second = BifrostNpgsqlDataSourceDefaults.CreatePooled(blue.ConnectionString);
        await CreateStoreAsync(first);
        await CreateStoreAsync(second);
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddProducerModule<Orders>(ownsOutbox: true);
        builder.Services.AddProducerModule<Module>(ownsOutbox: false);
        builder.Services.AddProducerTenant("red", first);
        builder.Services.AddProducerTenant("blue", second);
        await using var host = builder.Build();
        var id = Guid.NewGuid();
        host.MapPost("/submit/{tenant}", async (string tenant, ProducerDirectory stores) =>
        {
            var user = new ClaimsPrincipal(new ClaimsIdentity([new Claim("tenant", tenant)], "fixture"));
            var store = stores.Resolve(user);
            return await store.ExecuteAsync(tenant, id, AddRecordAsync);
        });
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(host);
        using var http = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        await Task.WhenAll(new[] { "red", "blue" }.Select(async tenant =>
        {
            using var result = await http.PostAsync(new Uri("/submit/" + tenant, UriKind.Relative), null);
            result.EnsureSuccessStatusCode();
            await Assert.That(await result.Content.ReadAsStringAsync()).IsEqualTo("true");
        }));
        var stores = host.Services.GetRequiredService<ProducerDirectory>();
        var authorized = stores.Resolve(new ClaimsPrincipal(new ClaimsIdentity([new Claim("tenant", "red")], "fixture")));
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => authorized.ExecuteAsync("blue", Guid.NewGuid(), AddRecordAsync));
        await Assert.That(() => stores.Resolve(new ClaimsPrincipal(new ClaimsIdentity([new Claim("tenant", "unknown")], "fixture"))))
            .Throws<UnauthorizedAccessException>();
        await Assert.That(() => stores.Resolve(new ClaimsPrincipal(new ClaimsIdentity([new Claim("tenant", "red")]))))
            .Throws<UnauthorizedAccessException>();
        await Assert.That(await CountsAsync(first)).IsEqualTo("1/1/1");
        await Assert.That(await CountsAsync(second)).IsEqualTo("1/1/1");
        await Assert.That(await DeliveryIdAsync(first)).IsNotEqualTo(await DeliveryIdAsync(second));
        await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(host);
    }

    private static async Task ValidateOwnersAsync(NpgsqlDataSource source)
    {
        foreach (var both in new[] { false, true })
        {
            var builder = Host.CreateApplicationBuilder();
            builder.Services.AddProducerModule<Orders>(ownsOutbox: both);
            builder.Services.AddProducerModule<Module>(ownsOutbox: both);
            builder.Services.AddProducerTenant("red", source);
            using var host = builder.Build();
            await Assert.ThrowsAsync<InvalidOperationException>(() => host.StartAsync());
        }
    }
}
