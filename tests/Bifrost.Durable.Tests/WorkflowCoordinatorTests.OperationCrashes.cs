using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Server;
using Bifrost.Server.Sdk;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private const string ChildOperationHost = "BIFROST_TEST_OPERATION_WORKER";

    [Test]
    public async Task OperationProcessDeathFencesUncertainSendsAndPreservesCommittedMemos()
    {
        if (Environment.GetEnvironmentVariable(ChildOperationHost) is { } settings)
        {
            await RunWorkerProcessAsync(JsonSerializer.Deserialize<OperationHostSettings>(settings) ?? throw new InvalidOperationException("Expected non-null value."));
            return;
        }

        var database = await ManagedRecoveryFixture.CreateDatabaseAsync(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."), effects: true);
        try
        {
            foreach (string cut in new[] { "acquire", "provider", "complete" })
                await KillRemoteOperationWorkerAsync(cut, new Npgsql.NpgsqlConnectionStringBuilder(database) { Pooling = true }.ConnectionString);
        }
        finally
        {
            await ManagedRecoveryFixture.DropDatabaseAsync(database);
        }
    }

    private sealed record OperationHostSettings(Uri Server, string Activation, byte[] Shared);

    private static async Task RunWorkerProcessAsync(OperationHostSettings settings)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(80)));
        using var http = new HttpClient
        {
            BaseAddress = settings.Server, DefaultRequestVersion = HttpVersion.Version20, DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        var sdk = HttpOperationHost();
        sdk.Services.AddBifrostHandlerSdk(options =>
        {
            options.DeploymentName = "metered";
            options.ServerBaseUri = settings.Server;
            options.TransportSigningKey = settings.Shared;
        }, registry => registry.AddMeteredJobHandler<int, int>("execute", 1, new()
        {
            OperationPolicy = EffectFreeReentryPlan.Policy, ActivationId = settings.Activation,
            InputSchemaId = Schema, ResultSchemaId = Schema,
        }, (context, input, token) => context.RunAsync("first", new HandlerOperationDependency("supplier"),
                FixtureFairnessJson.Default.Int32, async ct =>
                {
                    using var response = await http.PostAsync("provider/" + context.EffectScope, null, ct);
                    response.EnsureSuccessStatusCode();
                    return input + 1;
                }, Schema, token)));
        await using var worker = sdk.Build();
        worker.MapBifrostHandlerSdk();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(worker, timeout.Token);
        using var ready = await http.PostAsync("ready/" + new Uri(worker.Urls.Single()).Port, null, timeout.Token);
        ready.EnsureSuccessStatusCode();
        await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(timeout.Token);
    }

    private static async Task KillRemoteOperationWorkerAsync(string cut, string connection)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(70)));
        var token = timeout.Token;
        var shared = RandomNumberGenerator.GetBytes(32);
        var compiled = Compile(terminalFirst: true, supervisedRetry: true, operations: ["supplier"]);
        var quota = new DurableDependencyQuota { MaximumConcurrent = 1, Burst = 2, StartsPerSecond = 0.001m };
        var activation = string.Empty;
        WebApplication? callbacks = null;
        await using var fixture = await Fixture.StartAsync(connectionString: connection, service: compiled, effects: true,
            effectPlan: new EffectFreeReentryPlan(), supervisedLimits: NewSupervisorLimits(),
            configureRoute: route => MeteredRoute(compiled, route, quota), configureProducer: services =>
            {
                services.AddSingleton(_ => TestValue.Required(callbacks).Services.GetRequiredService<HttpStepExecutor>());
                services.AddSingleton(new BifrostServerOptions { HandlerTransportSigningKey = shared });
            },
            remoteOperations: (workers, handle, id) =>
            {
                activation = id;
                workers.AddMeteredHttpHandler(handle, EffectFreeReentryPlan.Policy, FixtureFairnessJson.Default.Int32);
            });
        var api = HttpOperationHost();
        api.Services.AddSingleton(fixture.Documents);
        api.Services.AddScoped(_ => fixture.Supervisor);
        api.Services.AddBifrostServer(connection, options =>
        {
            options.UseInsecureDevelopmentDefaults();
            options.DefaultPool = "crash-" + Guid.NewGuid().ToString("N");
            options.DefaultPoolCapacity = 2;
            options.HandlerTransportSigningKey = shared;
        });
        await using var server = api.Build();
        callbacks = server;
        var registry = server.Services.GetRequiredService<ServerHandlerEndpointRegistry>();
        var sends = new ConcurrentQueue<string>();
        var arrivals = System.Threading.Channels.Channel.CreateBounded<Uri>(2);
        Process? first = null;
        Uri? replacement = null;
        int kills = 0;
        int callbacksSeen = 0;

        void KillWorker()
        {
            if (Interlocked.Increment(ref kills) != 1) throw new InvalidOperationException("Duplicate kill.");
            registry.RegisterDeployment("tenant-test", activation, TestValue.Required(replacement));
            TestValue.Required(first).Kill(entireProcessTree: true);
        }

        server.Use(async (context, next) =>
        {
            if (context.Request.Path.Value?.EndsWith("/operations:advance", StringComparison.Ordinal) == true &&
                Interlocked.Increment(ref callbacksSeen) == (cut == "acquire" ? 1 : cut == "complete" ? 3 : -1))
            {
                var original = context.Response.Body;
                await using var withheld = new MemoryStream();
                context.Response.Body = withheld;
                await next(context);
                if (context.Response.StatusCode == StatusCodes.Status200OK) KillWorker();
                context.Response.Body = original;
                context.Abort();
                return;
            }

            await next(context);
        });
        server.MapPost("/ready/{port:int}", (int port) => arrivals.Writer.TryWrite(new Uri($"http://127.0.0.1:{port}")));
        server.MapPost("/provider/{effect}", (string effect) =>
        {
            sends.Enqueue(effect);
            if (cut == "provider" && sends.Count == 1) KillWorker();
            return Results.Ok();
        });
        server.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(server, token);
        var start = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        start.ArgumentList.Add(typeof(WorkflowCoordinatorTests).Assembly.Location);
        start.ArgumentList.Add("--treenode-filter");
        start.ArgumentList.Add("/*/*/WorkflowCoordinatorTests/" + nameof(OperationProcessDeathFencesUncertainSendsAndPreservesCommittedMemos));
        start.Environment[ChildOperationHost] = JsonSerializer.Serialize(new OperationHostSettings(new Uri(server.Urls.Single()), activation, shared));
        var children = new List<Process>();
        try
        {
            (first, var endpoint) = await StartWorkerAsync();
            (_, replacement) = await StartWorkerAsync();
            registry.RegisterDeployment("tenant-test", activation, endpoint);
            var claim = await StartSupervisedAsync(fixture);
            var result = await ObserveOperationAsync(fixture.Supervisor, claim, token);
            await Assert.That(kills).IsEqualTo(1);
            await first.WaitForExitAsync(token);
            await Assert.That(first.ExitCode).IsNotEqualTo(0);
            await Assert.That(result.Disposition).IsEqualTo(SupervisorDisposition.Committed);
            var operation = (await SqlSupervisorAndBatchStore.ListOperationsAsync(fixture.Documents, claim.WorkId, token)).Single();
            await Assert.That(sends.ToArray()).IsEquivalentTo([operation.EffectId.ToString("N")]);
            await Assert.That(operation.Ordinal).IsEqualTo(cut == "acquire" ? 2 : 1);
            await Assert.That(operation.Holding).IsEqualTo(cut == "provider");
            var outcome = ((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome.Kind;
            await Assert.That(outcome).IsEqualTo(cut == "provider" ? AllocationOutcomeKind.ReviewRequired : AllocationOutcomeKind.Succeeded);
            if (cut == "provider")
            {
                await fixture.Services.ReconcileBifrostOperationAsync(claim.Address, operation.LaunchId, "first", operation.Grant,
                    "provider-log", Json(3), token);
                var status = await fixture.Services.GetBifrostOperationAsync(claim.Address, operation.LaunchId, "first", token);
                await Assert.That((status ?? throw new InvalidOperationException("Expected non-null value.")).Holding).IsFalse();
            }
        }
        finally
        {
            foreach (var child in children)
            {
                ProcessChild(child);
                await child.WaitForExitAsync();
                child.Dispose();
            }
        }

        async Task<(Process Child, Uri Endpoint)> StartWorkerAsync()
        {
            var child = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
            children.Add(child);
            var output = child.StandardOutput.ReadToEndAsync();
            var errors = child.StandardError.ReadToEndAsync();
            var registered = arrivals.Reader.ReadAsync(token).AsTask();
            if (await Task.WhenAny(registered, child.WaitForExitAsync(token)) != registered)
            {
                token.ThrowIfCancellationRequested();
                throw new InvalidOperationException($"Worker exited before registration. {await output} {await errors}");
            }

            return (child, await registered);
        }

        static void ProcessChild(Process child)
        {
            if (!child.HasExited) child.Kill(entireProcessTree: true);
        }
    }
}
