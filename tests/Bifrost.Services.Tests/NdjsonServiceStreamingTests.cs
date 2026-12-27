// =============================================================================
// <copyright file="NdjsonServiceStreamingTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Net.Http.Headers;
using System.Security.Claims;
using System.Text.Encodings.Web;
using System.Text.Json.Serialization;
using Bifrost.AspNetCore;
using Bifrost.Builders;
using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Bifrost.Services.Tests;

public sealed partial class NdjsonServiceStreamingTests
{
    [Test]
    public async Task LocalCompiledService_StreamsPoolAndScopeQueriesOverNdjsonAndPreservesJsonDefaults()
    {
        var definition = Service.Create("orders-ndjson");
        var schema = new Schema<ServiceOrderInput>("orders.input.v1");
        var job = definition.Job("export", 1, schema, schema).In(definition.Pool("shared")).Handler("orders.export");
        var compiled = ServiceCompiler.Compile(definition.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var typed = TypedJob<ServiceOrderInput, ServiceOrderInput>.From(job);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(typed, "orders.export", (_, value, _) => ValueTask.FromResult(value)).Build();

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("fixture")
            .AddScheme<AuthenticationSchemeOptions, ServiceAuthHandler>("fixture", _ => { });
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddBifrostLocalExecution(compiled, worker, new Dictionary<string, LocalPoolLimits>
        {
            ["shared"] = new() { Pending = 20, PendingPerTenant = 10, Concurrency = 1, TerminalHistoryCapacity = 8 },
        });
        builder.Services.AddSingleton<ILocalWorkManagementAccess, ServiceWorkAccess>();
        builder.Services.AddBifrostJobHttp()
            .AddBifrostHttpJob(compiled.Dispatcher, job.Key, NdjsonServiceJsonContext.Default.ServiceOrderInput, (_, _) => true)
            .AddBifrostLocalWorkManagement<ServiceWorkAccess>()
            .UseBifrostPoolWorkSearch()
            .UseBifrostScopedWorkSearch();

        await using var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostJobHttp();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);

        var local = app.Services.GetRequiredService<LocalDispatcher>();
        local.SetPoolConcurrencyTarget("shared", 0);

        using var http = new HttpClient(new SocketsHttpHandler(), disposeHandler: true)
        {
            BaseAddress = new Uri(app.Urls.Single().TrimEnd('/') + "/"),
        };
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "tenant-a");

        var client = new BifrostClient(http);
        var jobKey = new JobKeyV1("orders-ndjson", "export", 1);
        var now = DateTimeOffset.UtcNow;
        var poolQuery = new JobPoolSearchV1(1, jobKey, "tenant-a", "shared", now.AddMinutes(-5), now.AddMinutes(5), 10);
        var scopeQuery = new JobScopeSearchV1(1, jobKey, "tenant-a", "batch-42", 4, now.AddMinutes(-5), now.AddMinutes(5), 10);

        await Assert.That(await CollectAsync(client.StreamPoolAsync(poolQuery))).IsEmpty();
        await Assert.That(await CollectAsync(client.StreamScopeAsync(scopeQuery))).IsEmpty();

        var firstId = (local.TryDispatchRetained(
            typed,
            new LocalDispatchRequest<ServiceOrderInput>(
                "tenant-a",
                Guid.NewGuid(),
                new("op-1"),
                now.AddMinutes(20),
                new("b1"),
                Class: PoolWorkClass.Default)
            {
                Scope = "batch-42",
                Generation = 4,
            },
            NdjsonServiceJsonContext.Default.ServiceOrderInput).Ticket ?? throw new InvalidOperationException("Expected non-null value.")).WorkId;

        var single = await CollectAsync(client.StreamPoolAsync(poolQuery));
        await Assert.That(single.Count).IsEqualTo(1);
        await Assert.That(single[0].Receipt.WorkId).IsEqualTo(firstId.ToString("N"));

        var secondId = (local.TryDispatchRetained(
            typed,
            new LocalDispatchRequest<ServiceOrderInput>(
                "tenant-a",
                Guid.NewGuid(),
                new("op-2"),
                now.AddMinutes(20),
                new("b2"),
                Class: PoolWorkClass.Interactive)
            {
                Scope = "batch-42",
                Generation = 4,
            },
            NdjsonServiceJsonContext.Default.ServiceOrderInput).Ticket ?? throw new InvalidOperationException("Expected non-null value.")).WorkId;

        var multiPoolNdjson = await CollectAsync(client.StreamPoolAsync(poolQuery));
        var multiPoolJson = (await client.SearchPoolAsync(poolQuery)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(multiPoolNdjson.Count).IsEqualTo(2);
        await Assert.That(multiPoolNdjson).IsEquivalentTo(multiPoolJson.Items);

        var multiScopeNdjson = await CollectAsync(client.StreamScopeAsync(scopeQuery));
        var multiScopeJson = (await client.SearchScopeAsync(scopeQuery)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(multiScopeNdjson.Count).IsEqualTo(2);
        await Assert.That(multiScopeNdjson).IsEquivalentTo(multiScopeJson.Items);

        var interactiveOnly = await CollectAsync(client.StreamPoolByClassAsync(poolQuery, WorkflowWorkClass.Interactive));
        await Assert.That(interactiveOnly.Single().Receipt.WorkId).IsEqualTo(secondId.ToString("N"));
    }

    private static async Task<List<T>> CollectAsync<T>(IAsyncEnumerable<T> source)
    {
        var items = new List<T>();
        await foreach (var item in source)
        {
            items.Add(item);
        }

        return items;
    }

    private sealed class ServiceWorkAccess : ILocalWorkManagementAccess
    {
        public bool Allows(
            RemoteJobPrincipal principal,
            JobKeyV1 job,
            string pool,
            LocalManagementOperation operation,
            string? scope,
            LocalWorkSnapshot? work) => true;
    }

    private sealed class ServiceAuthHandler(
        IOptionsMonitor<AuthenticationSchemeOptions> options,
        ILoggerFactory logger,
        UrlEncoder encoder)
        : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            if (this.Request.Headers.Authorization.ToString() != "Bearer tenant-a")
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            var claims = new Claim[]
            {
                new(JobHttpClaimsResolver.TenantClaim, "tenant-a"),
                new(ClaimTypes.NameIdentifier, "producer"),
            };
            var principal = new ClaimsPrincipal(new ClaimsIdentity(claims, this.Scheme.Name));
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(principal, this.Scheme.Name)));
        }
    }
}

internal sealed record ServiceOrderInput(string Batch);

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(ServiceOrderInput))]
internal sealed partial class NdjsonServiceJsonContext : JsonSerializerContext;
