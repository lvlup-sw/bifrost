// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.Fetch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Text.Json;
using Bifrost.Builders;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Server.Tests;

public sealed partial class ServerDeploymentRegistryTests
{
    [Test]
    public async Task StandaloneAndBatchFetchJobsUseTheRegisteredRequestAndResultSchemas()
    {
        const string tenant = "tenant-cases";
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await ServerWorkflowRuntime.InitializeStorageAsync(source);
        await using var worker = await NodeProcess.StartWorkerAsync(new { Fetch = true });
        var binding = new FetchHandlerBinding { Address = worker.Url, Tenant = tenant, DeploymentName = "fetch-tests", Jobs = await ReadFetchContractsAsync() };
        void Configure(BifrostServerOptions options)
        {
            options.FetchHandler = binding;
            options.HandlerTransportSigningKey = Enumerable.Repeat((byte)34, 32).ToArray();
            options.HandlerTransportSigningKeyId = "current";
            options.AllowedHandlerAddresses.Add(worker.Url.GetLeftPart(UriPartial.Authority));
            options.StepLeaseDuration = TimeSpan.FromMinutes(2);
        }

        ServerDeploymentStatus deployment;
        await using (var first = await StartClientHostAsync(db.ConnectionString, Configure))
        {
            var registry = first.App.Services.GetRequiredService<ServerDeploymentRegistry>();
            deployment = await registry.RegisterDeploymentAsync(tenant, new() { BaseUri = worker.Url });
        }

        await using var server = await StartClientHostAsync(db.ConnectionString, Configure);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var unknown = Echo(4) with { DeploymentId = deployment.DeploymentId, JobVersion = 2 };
        await Assert.That(async () => await runtime.StartJobAsync(tenant, unknown, ct)).Throws<DeploymentConflictException>();
        var missing = Echo(5) with { DeploymentId = "unregistered" };
        await Assert.That(async () => await runtime.StartJobAsync(tenant, missing, ct)).Throws<DeploymentConflictException>();
        await Assert.That(async () => await runtime.StartJobBatchAsync(tenant, [Echo(6), missing], ct)).Throws<DeploymentConflictException>();
        await Assert.That(async () => await runtime.StartJobBatchAsync(tenant, [Echo(1), unknown], ct))
            .Throws<DeploymentConflictException>();
        await using (var check = source.CreateCommand(
            """
            SELECT (SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = $1)
                 + (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE tenant = $1)
            """))
        {
            PgParamBuilder.For(check.Parameters).Text(tenant);
            await Assert.That((long)(await check.ExecuteScalarAsync(ct) ?? throw new InvalidOperationException("Missing admission count."))).IsEqualTo(0L);
        }

        var single = await runtime.StartJobAsync(tenant, Echo(1), ct);
        var ids = await runtime.StartJobBatchAsync(tenant, [Echo(2) with { DeploymentId = deployment.DeploymentId }, Echo(3)], ct);
        await Assert.That(ids.Count).IsEqualTo(2);
        await CheckAsync(single.InvocationId, 1);
        await CheckAsync(ids[0], 2);
        await CheckAsync(ids[1], 3);

        static ServerJobStartRequest Echo(int id) => new() { JobName = "echo", OperationKey = $"echo-{id}", Input = new { id } };

        async Task CheckAsync(Guid id, int expected)
        {
            var receipt = await WaitForFetchJobAsync(runtime, tenant, id, ct);
            await Assert.That(receipt.Status).IsEqualTo("Succeeded");
            await Assert.That(((JsonElement)(receipt.Result ?? throw new InvalidOperationException("Missing echoed input."))).GetProperty("id").GetInt32()).IsEqualTo(expected);
        }
    }

    private static async Task<ServerJobStatusReceipt> WaitForFetchJobAsync(
        ServerWorkflowRuntime runtime, string tenant, Guid id, CancellationToken cancellationToken)
    {
        ServerJobStatusReceipt? receipt = null;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                receipt = await runtime.GetJobStatusAsync(tenant, id, token);
                return receipt?.Status is not (null or "Pending" or "Running");
            },
            TimeSpan.FromSeconds(30),
            cancellationToken);
        return receipt ?? throw new InvalidOperationException("Missing terminal job receipt.");
    }

    /// <summary>
    /// A queue pause commits real standalone admissions before the first host stops. The replacement
    /// must refuse a quarantined pin, and a missing registration must not erase the stored binding.
    /// </summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RecoveredStandaloneFetchJobsNeverFallBackAfterLosingTheirBinding(bool missingRegistration)
    {
        const string tenant = "tenant-cases";
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await ServerWorkflowRuntime.InitializeStorageAsync(source);
        await using var worker = await NodeProcess.StartWorkerAsync(new { Fetch = true });
        var binding = new FetchHandlerBinding { Address = worker.Url, Tenant = tenant, DeploymentName = "fetch-tests", Jobs = await ReadFetchContractsAsync() };
        Guid single;
        Guid batched;
        string deployment;
        await using (var first = await StartClientHostAsync(db.ConnectionString, options =>
        {
            options.DefaultPoolCapacity = 1;
            options.FetchHandler = binding;
            options.HandlerTransportSigningKey = Enumerable.Repeat((byte)34, 32).ToArray();
            options.HandlerTransportSigningKeyId = "current";
            options.AllowedHandlerAddresses.Add(worker.Url.GetLeftPart(UriPartial.Authority));
        }))
        {
            var registry = first.App.Services.GetRequiredService<ServerDeploymentRegistry>();
            deployment = (await registry.RegisterDeploymentAsync(tenant, new() { BaseUri = worker.Url })).DeploymentId;
            await using var occupy = source.CreateCommand("""
                INSERT INTO bifrost_allocation.open_work (pool,tenant,work_id,invocation_id)
                VALUES ('default','occupant',gen_random_uuid(),gen_random_uuid())
                """);
            await occupy.ExecuteNonQueryAsync();
            var submitting = first.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            single = (await submitting.StartJobAsync(tenant, Echo("one"))).InvocationId;
            batched = (await submitting.StartJobBatchAsync(tenant, [Echo("two") with { DeploymentId = deployment }])).Single();
            await Assert.That((await submitting.GetJobStatusAsync(tenant, single))?.Status).IsEqualTo("Pending");
            await Assert.That((await submitting.GetJobStatusAsync(tenant, batched))?.Status).IsEqualTo("Pending");
        }

        if (missingRegistration)
        {
            await using var remove = source.CreateCommand("DELETE FROM bifrost_server.deployment WHERE tenant=$1 AND deployment_id=$2");
            PgParamBuilder.For(remove.Parameters)
                .Text(tenant)
                .Text(deployment);
            await Assert.That(await remove.ExecuteNonQueryAsync()).IsEqualTo(1);
        }

        int fallbacks = 0;
        await using var replacement = await StartClientHostAsync(db.ConnectionString, options =>
        {
            options.DefaultPoolCapacity = 1;
            options.DefaultHandlerBaseUri = new Uri("http://127.0.0.1:9/");
            options.AllowedHandlerAddresses.Add("http://127.0.0.1:9");
            options.HandlerHttpMessageHandlerFactory = () => new RecordingFallback(() => Interlocked.Increment(ref fallbacks));
        });
        var runtime = replacement.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;
        if (!missingRegistration)
        {
            var invalid = Echo("quarantined") with { DeploymentId = deployment };
            await Assert.That(async () => await runtime.StartJobAsync(tenant, invalid, ct)).Throws<DeploymentConflictException>();
            await Assert.That(async () => await runtime.StartJobBatchAsync(tenant, [Echo("three"), invalid], ct)).Throws<DeploymentConflictException>();
            await using var check = source.CreateCommand("""
                SELECT count(*) FROM (
                    SELECT invocation_id FROM bifrost_allocation.intent WHERE tenant=$1
                    UNION
                    SELECT invocation_id FROM bifrost_allocation.workflow_pending WHERE tenant=$1
                ) AS admissions
                """);
            PgParamBuilder.For(check.Parameters).Text(tenant);
            await Assert.That((long)(await check.ExecuteScalarAsync(ct) ?? throw new InvalidOperationException("Missing admission count."))).IsEqualTo(2L);
        }

        await using var release = source.CreateCommand("DELETE FROM bifrost_allocation.open_work WHERE pool='default' AND tenant='occupant'");
        await Assert.That(await release.ExecuteNonQueryAsync(ct)).IsEqualTo(1);
        foreach (var id in new[] { single, batched })
        {
            var receipt = await WaitForFetchJobAsync(runtime, tenant, id, ct);
            await Assert.That(receipt.Status).IsEqualTo("ReviewRequired");
            await Assert.That(receipt.Reason).IsEqualTo(missingRegistration ? "JobRouteContractMismatch" : "JobRouteDeploymentQuarantined");
        }

        await Assert.That(Volatile.Read(ref fallbacks)).IsEqualTo(0);
        static ServerJobStartRequest Echo(string key) => new() { JobName = "echo", OperationKey = key, Input = new { id = 1 } };
    }

    private sealed class RecordingFallback(Action record) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            record();
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.NotFound) { RequestMessage = request });
        }
    }

    private static async Task<HandlerJobContractV1[]> ReadFetchContractsAsync()
    {
        using var cases = JsonDocument.Parse(await File.ReadAllTextAsync(
            Path.Combine(SdkDirectory(), "test", "fixtures", "worker-protocol", "cases.json")));
        return cases.RootElement.GetProperty("contracts").Deserialize<HandlerJobContractV1[]>(WireOptions)
            ?? throw new InvalidOperationException("Missing Fetch job contracts.");
    }

    // Complete the chain before a sweeper could recover the first workflow slot.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task PublishedProgramPreservesItsPinnedResultSchemaAcrossFetchDispatches(bool onDemand)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await ServerWorkflowRuntime.InitializeStorageAsync(source);
        var contract = PortableContract();
        await using var worker = await NodeProcess.StartWorkerAsync(new { Fetch = true, Tenant = PortableTenant, Contract = contract });
        await using var server = await StartClientHostAsync(db.ConnectionString, options =>
        {
            options.FetchHandler = new FetchHandlerBinding { Address = worker.Url, Tenant = PortableTenant, DeploymentName = "fetch-tests", Jobs = [contract] };
            options.HandlerTransportSigningKey = Enumerable.Repeat((byte)34, 32).ToArray();
            options.HandlerTransportSigningKeyId = "current";
            options.AllowedHandlerAddresses.Add(worker.Url.GetLeftPart(UriPartial.Authority));
            options.StepLeaseDuration = TimeSpan.FromMinutes(2);
        }, services =>
        {
            if (onDemand) services.AddBifrostOnDemandHosting<KeepAwake>();
        });
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new() { BaseUri = worker.Url });
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(ChainFlow()));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("chain-flow", "fetch-chain", count: 0));
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var completed = await runtime.AttachWorkflowAsync(PortableTenant, "chain-flow", 1, "fetch-chain", timeout.Token);
        await Assert.That(completed!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(StateCount(completed)).IsEqualTo(3);
        await Assert.That(runtime.RemoteBindingBatchCount).IsEqualTo(0L);
    }

    private sealed class KeepAwake : IWorkflowHostController
    {
        public ValueTask<string?> GetSuspensionTicketAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<string?>(null);

        public ValueTask<bool> TryCommitSuspensionAsync(string ticket, TimeSpan? wakeAfter, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("The controller did not issue a ticket.");
    }

    [Test]
    public async Task EmbeddedAndServerShareSignedSingleAttemptFetchDispatch()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await NodeProcess.StartWorkerAsync(new { Fetch = true });
        var contracts = await ReadFetchContractsAsync();
        const string tenant = "tenant-cases";
        var binding = new FetchHandlerBinding { Address = worker.Url, Tenant = tenant, DeploymentName = "fetch-tests", Jobs = contracts };
        var manifest = new HandlerDiscoveryManifestV1
        {
            DeploymentName = "fetch-tests",
            ProtocolVersion = "1.0",
            SupportedProtocolVersions = ["1.0"],
            Capabilities = ["portable-jobs.v1", "fetch-step.v1"],
            JobContracts = contracts,
            Jobs = contracts.Select(c => c.JobName + "@1").ToArray(),
            Bindings = [],
            ServiceDefinitionsJson = [],
            Upcasters = [],
        };
        FetchHandlerBinding.Validate(binding, tenant, worker.Url, manifest);
        foreach (var changed in new[]
        {
            manifest with { Capabilities = ["portable-jobs.v1"] },
            manifest with { Capabilities = ["portable-jobs.v1", "fetch-step.v1", "reusable-step-session.v1"] },
            manifest with { Capabilities = ["portable-jobs.v1", "fetch-step.v1", "attempt-callbacks.v1"] },
            manifest with { DeploymentName = "other" },
            manifest with { JobContracts = [contracts[0] with { ResultSchemaDigest = new string('a', 64) }, .. contracts.Skip(1)] },
        })
        {
            await Assert.That(() => FetchHandlerBinding.Validate(binding, tenant, worker.Url, changed))
                .Throws<DeploymentPreflightException>();
        }

        await Assert.That(() => FetchHandlerBinding.Validate(null, tenant, worker.Url, manifest))
            .Throws<DeploymentPreflightException>();

        foreach (bool embedded in new[] { false, true })
        {
            var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
            builder.Logging.ClearProviders();
            builder.WebHost.ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, 0));
            if (embedded)
            {
                builder.Services.AddBifrostWorkflowPostgresql(db.ConnectionString,
                    new DurableWorkflowSchemas { Documents = "fetch_test", Messages = "fetch_messages", Queues = "fetch_queues" });
                builder.Services.AddSingleton(FetchRoutes(contracts));
                builder.Services.AddBifrostFetchHandlers(binding, Configure);
            }
            else
            {
                builder.Services.AddBifrostServer(db.ConnectionString, Configure);
            }

            await using var app = builder.Build();
            if (!embedded) app.MapBifrostServer();
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
            try
            {
                await ProcessEmbeddedAsync(worker, embedded, app);
            }
            finally
            {
                await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(app);
            }
        }

        void Configure(BifrostServerOptions options)
        {
            options.UseInsecureDevelopmentDefaults();
            options.DefaultHandlerBaseUri = worker.Url;
            options.FetchHandler = binding;
            options.HandlerTransportSigningKey = Enumerable.Repeat((byte)34, 32).ToArray();
            options.HandlerTransportSigningKeyId = "current";
            options.AllowedHandlerAddresses.Add(worker.Url.GetLeftPart(UriPartial.Authority));
        }

        static async ValueTask ProcessEmbeddedAsync(NodeProcess worker, bool embedded, WebApplication app)
        {
            if (embedded)
            {
                await Assert.That(app.Services.GetService<ServerWorkflowRuntime>()).IsNull();
            }
            else
            {
                var registry = app.Services.GetRequiredService<ServerDeploymentRegistry>();
                var deployed = await registry.RegisterDeploymentAsync(tenant, new() { BaseUri = worker.Url });
                await Assert.That(deployed.Tenant).IsEqualTo(tenant);
                await Assert.That(async () => await registry.RegisterDeploymentAsync("other", new() { BaseUri = worker.Url }))
                    .Throws<DeploymentPreflightException>();
            }

            var executor = app.Services.GetRequiredService<IStepExecutor>();
            string digest = new('d', 64);
            var request = new StepExecutionRequest
            {
                Address = new(tenant, "attempt", 1, Guid.CreateVersion7()),
                WorkId = Guid.CreateVersion7(),
                LeaseId = Guid.CreateVersion7(),
                AttemptId = Guid.CreateVersion7(),
                EffectId = Guid.CreateVersion7(),
                ActivationId = "fetch-tests",
                GraphDigest = digest,
                Executable = new ActivatedJobExecutable(new VersionedKey("echo", 1), "echo", digest, digest, digest, digest),
                OperationKey = "same",
                InputSchema = "echo.request",
                InputUtf8 = """{"id":42}"""u8.ToArray(),
                ResultSchema = "echo.result",
                ExecutionDeadline = DateTimeOffset.UtcNow.AddMinutes(1),
            };
            var first = await executor.ExecuteAsync(request);
            await Assert.That(first.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
            var result = first.Result ?? throw new InvalidOperationException("Missing Fetch result.");
            await Assert.That(result.Value.GetProperty("id").GetInt32()).IsEqualTo(42);
            var duplicate = await executor.ExecuteAsync(request);
            await Assert.That(duplicate.Outcome.Kind).IsNotEqualTo(AllocationOutcomeKind.Succeeded);
            var reclaimed = await executor.ExecuteAsync(request with { LeaseId = Guid.CreateVersion7(), AttemptId = Guid.CreateVersion7() });
            await Assert.That(reclaimed.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
            await Assert.That(async () => await executor.ExecuteAsync(request with { InputSchema = "wrong" }))
                .Throws<DeploymentPreflightException>();
            await Assert.That(async () => await executor.ExecuteAsync(request with { ResultSchema = "wrong" }))
                .Throws<DeploymentPreflightException>();
        }
    }

    [Test]
    public async Task EmbeddedFetchRejectsAnUnsupportedPlacementBeforeContactingTheWorker()
    {
        var address = new Uri("https://private.invalid");
        var job = new HandlerJobContractV1
        {
            JobName = "read", JobVersion = 1, RequestSchemaId = "read.request", ResultSchemaId = "read.result",
            RequestSchemaDigest = new string('a', 64), ResultSchemaDigest = new string('b', 64),
        };
        var binding = new FetchHandlerBinding { Address = address, Tenant = "orders", DeploymentName = "read", Jobs = [job] };
        var callbacks = new FetchHandlerBinding { Address = address, Tenant = "orders", DeploymentName = "read", Jobs = [job], Callbacks = true };
        await Assert.That(() => new FetchHandlerBinding { Address = new Uri(address, "/path"), Tenant = "orders", DeploymentName = "read", Jobs = [job] }).Throws<ArgumentException>();
        await Assert.That(() => new FetchHandlerBinding { Address = address, Tenant = "orders", DeploymentName = "read", Jobs = [] }).Throws<ArgumentException>();
        await Assert.That(() => new FetchHandlerBinding { Address = address, Tenant = "orders", DeploymentName = "read", Jobs = [job, job] }).Throws<ArgumentException>();
        await Assert.That(() => new ServiceCollection().AddBifrostFetchHandlers(callbacks, _ => { }))
            .Throws<DeploymentPreflightException>();
        var sibling = job with { JobName = "write" };
        foreach (var routes in new[]
        {
            FetchRoutes([sibling]),
            FetchRoutes([job with { RequestSchemaId = "wrong" }]),
            FetchRoutes([job], recovery: JobRecovery.Reconcile),
            FetchRoutes([job], reserve: "read"),
            FetchRoutes([job, sibling], reserve: "write"),
        })
        {
            await using var provider = new ServiceCollection().AddSingleton(routes).BuildServiceProvider();
            await Assert.That(async () => await BifrostServerRegistration.CheckEmbeddedFetchAsync(provider, binding))
                .Throws<DeploymentPreflightException>();
        }

        await using var valid = new ServiceCollection().AddSingleton(FetchRoutes([job, sibling])).BuildServiceProvider();
        await BifrostServerRegistration.CheckEmbeddedFetchAsync(valid, binding);
    }

    private static DurableDispatchRoutes FetchRoutes(
        HandlerJobContractV1[] contracts, string? reserve = null, JobRecovery recovery = JobRecovery.Idempotent)
    {
        var definition = Service.Create("embedded-fetch");
        var pool = definition.Pool("shared");
        foreach (var job in contracts)
        {
            definition.Job(job.JobName, job.JobVersion, new Schema<string>(job.RequestSchemaId), new Schema<string>(job.ResultSchemaId))
                .In(pool).Handler($"test.{job.JobName}").Recovery(recovery);
        }

        var service = ServiceCompiler.Compile(definition.Build()).Service
            ?? throw new InvalidOperationException("The Fetch dispatcher fixture must compile.");
        return new DurableDispatchRoutes([service.Dispatcher], service.Dispatcher.Jobs.Select(job =>
            new DurableJobRoute(service.Digest, job.Key, "physical", new() { Pool = 4, PerTenant = 2 })
            {
                LaunchSpend = job.Key.Name == reserve ? 1 : null,
            }));
    }
}
