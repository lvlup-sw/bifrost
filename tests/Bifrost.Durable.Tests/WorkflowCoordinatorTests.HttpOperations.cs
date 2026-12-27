using System.Collections.Concurrent;
using System.Net;
using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Contracts.Generated;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Server;
using Bifrost.Server.Sdk;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments("replay")]
    [Arguments("wrong-activation")]
    [Arguments("unknown-send")]
    [Arguments("lost-reservation")]
    [Arguments("lost-dispatch")]
    [Arguments("lost-completion")]
    public async Task OperationHttpWorkerRequiresSignedGrantAndReplaysAcrossStreams(string scenario)
    {
        var database = await ManagedRecoveryFixture.CreateDatabaseAsync(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."), effects: true);
        try
        {
            await RunHttpOperationAsync(scenario, new Npgsql.NpgsqlConnectionStringBuilder(database) { Pooling = true }.ConnectionString);
        }
        finally
        {
            await ManagedRecoveryFixture.DropDatabaseAsync(database);
        }
    }

    private static async Task RunHttpOperationAsync(string scenario, string connection)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var token = timeout.Token;
        var shared = RandomNumberGenerator.GetBytes(32);
        var compiled = Compile(terminalFirst: true, supervisedRetry: true, operations: ["supplier"]);
        var quota = new DurableDependencyQuota { MaximumConcurrent = 1, Burst = 1, StartsPerSecond = 0.001m };
        var activation = string.Empty;
        var sends = new ConcurrentQueue<string>();
        var executions = 0;
        WebApplication? callbacks = null;
        const string policy = EffectFreeReentryPlan.Policy;
        await using var fixture = await Fixture.StartAsync(connectionString: connection, service: compiled, effects: true, effectPlan: new EffectFreeReentryPlan(),
            supervisedLimits: NewSupervisorLimits(), configureRoute: route => MeteredRoute(compiled, route, quota),
            configureProducer: services =>
            {
                services.AddSingleton(_ => TestValue.Required(callbacks).Services.GetRequiredService<HttpStepExecutor>());
                services.AddSingleton(new BifrostServerOptions { HandlerTransportSigningKey = shared });
            },
            remoteOperations: (workers, handle, id) =>
            {
                activation = id;
                workers.AddMeteredHttpHandler(handle, policy, FixtureFairnessJson.Default.Int32);
            });
        var api = HttpOperationHost();
        api.Services.AddSingleton(fixture.Documents);
        api.Services.AddScoped(_ => fixture.Supervisor);
        api.Services.AddBifrostServer(connection, options =>
        {
            options.UseInsecureDevelopmentDefaults();
            options.DefaultPool = "http-" + Guid.NewGuid().ToString("N");
            options.DefaultPoolCapacity = 2;
            options.HandlerTransportSigningKey = shared;
        });
        await using var server = api.Build();
        callbacks = server;
        var drop = scenario switch
        {
            "lost-reservation" => 1,
            "lost-dispatch" => 2,
            "lost-completion" => 3,
            _ => 0,
        };
        var replies = 0;
        server.Use(async (context, next) =>
        {
            if (drop > 0 && context.Request.Path.Value?.EndsWith("/operations:advance", StringComparison.Ordinal) == true
                && Interlocked.Increment(ref replies) == drop)
            {
                var body = context.Response.Body;
                await using var lost = new MemoryStream();
                context.Response.Body = lost;
                await next(context);
                context.Abort();
                context.Response.Body = body;
                return;
            }

            await next(context);
        });
        server.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(server, token);
        var sdk = HttpOperationHost();
        HandlerAttemptContext? captured = null;
        using var signed = new HttpClient(new BifrostTransportSigningHandler(new SocketsHttpHandler(), shared));
        using var unsigned = new HttpClient();
        async Task<HttpStatusCode> ProbeAsync(HttpClient client, HandlerAttemptContext context, string tenant, string resource)
        {
            var request = new OperationCallbackRequestV1
            {
                Tenant = tenant, WorkId = context.WorkId, EffectScope = context.EffectScope, LeaseToken = context.LeaseToken,
                InvocationId = context.InvocationId, StepKey = "probe", SchemaId = Schema, Transition = "acquire", Dependency = resource,
            };
            using var message = new HttpRequestMessage(HttpMethod.Post, new Uri(new Uri(server.Urls.Single()), "/bifrost/v1/operations:advance"))
            {
                Version = HttpVersion.Version20, VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                Content = new ByteArrayContent(JsonSerializer.SerializeToUtf8Bytes(request, ContractsJson.Options)),
            };
            using var response = await client.SendAsync(message, token);
            return response.StatusCode;
        }

        sdk.Services.AddBifrostHandlerSdk(options =>
        {
            options.DeploymentName = "metered";
            options.ServerBaseUri = new Uri(server.Urls.Single());
            options.TransportSigningKey = shared;
        }, registry => registry.AddMeteredJobHandler<int, int>("execute", 1, new()
        {
            OperationPolicy = policy, ActivationId = scenario == "wrong-activation" ? "stale" : activation,
            InputSchemaId = Schema, ResultSchemaId = Schema,
        }, async (context, input, ct) =>
            {
                var attempt = Interlocked.Increment(ref executions);
                if (scenario == "replay" && attempt == 1)
                {
                    captured = context;
                    await Assert.That(await ProbeAsync(unsigned, context, context.Tenant, "supplier")).IsEqualTo(HttpStatusCode.Unauthorized);
                    await Assert.That(await ProbeAsync(signed, context, "another", "supplier")).IsEqualTo(HttpStatusCode.Forbidden);
                    await Assert.That(await ProbeAsync(signed, context, context.Tenant, "other")).IsEqualTo(HttpStatusCode.Forbidden);
                }

                ValueTask<int> Send(string step) => context.RunAsync(step, new HandlerOperationDependency("supplier"),
                    FixtureFairnessJson.Default.Int32, _ =>
                    {
                        sends.Enqueue(step);
                        if (scenario == "unknown-send") throw new IOException("Provider reply lost.");
                        return ValueTask.FromResult(input + 1);
                    }, Schema, ct);
                var first = await Send("first");
                await Assert.ThrowsAsync<InvalidOperationException>(async () => await context.RunAsync("first",
                    FixtureFairnessJson.Default.Int32, _ =>
                    {
                        sends.Enqueue("invalid-ordinary");
                        return ValueTask.FromResult(1);
                    }, Schema, ct));
                return attempt == 1 ? await Send("blocked") : first;
            }));
        await using var worker = sdk.Build();
        worker.MapBifrostHandlerSdk();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(worker, token);
        server.Services.GetRequiredService<ServerHandlerEndpointRegistry>()
            .RegisterDeployment("tenant-test", activation, new Uri(worker.Urls.Single()));

        var claim = await StartSupervisedAsync(fixture);
        var result = await ObserveOperationAsync(fixture.Supervisor, claim, token);
        if (scenario == "wrong-activation")
        {
            await Assert.That(executions).IsZero();
            await Assert.That(sends.Count).IsZero();
            await Assert.That(result.Disposition).IsNotEqualTo(SupervisorDisposition.Waiting);
            return;
        }

        if (drop > 0)
        {
            await Assert.That(executions).IsEqualTo(drop == 2 ? 1 : 2);
            await Assert.That(replies).IsEqualTo(drop == 2 ? 2 : drop + 1);
            var operation = (await SqlSupervisorAndBatchStore.ListOperationsAsync(fixture.Documents, claim.WorkId, token)).Single();
            await Assert.That(operation.Holding).IsEqualTo(drop == 2);
            await Assert.That(operation.Ordinal).IsEqualTo(1);
            await Assert.That(sends.Count).IsEqualTo(drop == 3 ? 1 : 0);
            if (drop == 1)
            {
                await Assert.That(operation.Phase).IsEqualTo(OperationPhase.Waiting);
                await Assert.That(operation.Reason).IsEqualTo("operation-rate");
                await Assert.That(result.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
                return;
            }

            if (drop == 3)
            {
                await Assert.That(operation.Phase).IsEqualTo(OperationPhase.Completed);
                await Assert.That(result.Disposition).IsEqualTo(SupervisorDisposition.Committed);
                await Assert.That(((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome.Kind)
                    .IsEqualTo(AllocationOutcomeKind.Succeeded);
                return;
            }
        }
        else
        {
            await Assert.That(sends.ToArray()).IsEquivalentTo(["first"]);
        }

        if (scenario is "unknown-send" or "lost-dispatch")
        {
            await Assert.That(TestValue.Required(await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)).Outcome.Kind)
                .IsEqualTo(AllocationOutcomeKind.ReviewRequired);
            var held = await fixture.Services.GetBifrostOperationAsync(claim.Address, result.LaunchId ?? throw new InvalidOperationException("Expected non-null value."), "first", token);
            await Assert.That((held ?? throw new InvalidOperationException("Expected non-null value.")).Holding).IsTrue();
            return;
        }

        await Assert.That(result.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        await Assert.That(await ProbeAsync(signed, TestValue.Required(captured), "tenant-test", "supplier")).IsEqualTo(HttpStatusCode.Conflict);
        var wait = await fixture.Services.GetBifrostOperationAsync(claim.Address, TestValue.Required(result.LaunchId), "blocked", token);
        await Assert.That((wait ?? throw new InvalidOperationException("Expected non-null value.")).Reason).IsEqualTo("operation-rate");
        var replacement = await ReclaimDeferredAsync(fixture, fixture.Supervisor, claim, result.LaunchId.Value);
        var replay = await ObserveOperationAsync(fixture.Supervisor, replacement, token);
        await Assert.That(replay.Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That(TestValue.Required(await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)).Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.Succeeded);
        await Assert.That(executions).IsEqualTo(2);
        await Assert.That(sends.Count).IsEqualTo(1);
    }

    private static WebApplicationBuilder HttpOperationHost()
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(server => server.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2));
        return builder;
    }
}
