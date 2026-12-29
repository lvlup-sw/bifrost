// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.JobContracts.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Server.Sdk;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>Route by job contract (DR-11, task 5.4).</summary>
public sealed partial class ServerDeploymentRegistryTests
{
    private const string ChargeJob = "charge";
    private const string ShipJob = "ship";

    /// <summary>
    /// A run of the coordinator deployment dispatches "charge", which it serves, and then "ship", which only a worker
    /// that states the same contract serves. Each step goes to the deployment that serves its job.
    /// </summary>
    [Test]
    public async Task TwoDeploymentsServeTheTwoStepsOfOneRun()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        string serviceJson = BuildRoutedServiceJson();
        int chargeOnCoordinator = 0;
        int shipOnShipper = 0;

        await using var coordinator = await StartSdkWorkerAsync("routed-coordinator", registry => registry
            .AddPortableServiceJson(serviceJson)
            .AddJobContract(Contract(ChargeJob, "charge"))
            .AddJobContract(Contract(ShipJob, "ship"))
            .AddRawJobHandler(ChargeJob, 1, (_, input, _) =>
            {
                Interlocked.Increment(ref chargeOnCoordinator);
                return ValueTask.FromResult(input);
            })
            .AddWorkflowEvaluator("routed-flow", 1, "orders.state", 1, RoutedFlowEvaluator("charge")));
        await using var shipper = await StartSdkWorkerAsync("routed-shipper", registry => registry
            .AddJobContract(Contract(ShipJob, "ship"))
            .AddRawJobHandler(ShipJob, 1, (_, input, _) =>
            {
                Interlocked.Increment(ref shipOnShipper);
                return ValueTask.FromResult(input);
            }));

        await using var server = await StartServerHostAsync(db.ConnectionString);
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await registry.RegisterDeploymentAsync("tenant-route", new ServerRegisterDeploymentRequest { DeploymentId = "dep-coordinator", BaseUri = coordinator.BaseUri });
        await registry.RegisterDeploymentAsync("tenant-route", new ServerRegisterDeploymentRequest { DeploymentId = "dep-shipper", BaseUri = shipper.BaseUri });

        var started = await runtime.StartWorkflowAsync("tenant-route", new ServerWorkflowStartRequest
        {
            WorkflowName = "routed-flow",
            WorkflowVersion = 1,
            Scope = "two-deployments",
            InitialState = OrderState("start"),
        });
        await Assert.That(started.DeploymentId).IsEqualTo("dep-coordinator");

        using var attachCts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var settled = await runtime.AttachWorkflowAsync("tenant-route", "routed-flow", 1, "two-deployments", attachCts.Token);
        await Assert.That(settled).IsNotNull();
        await Assert.That(settled!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(settled.DeploymentId).IsEqualTo("dep-coordinator");
        await Assert.That(Volatile.Read(ref chargeOnCoordinator)).IsEqualTo(1);
        await Assert.That(Volatile.Read(ref shipOnShipper)).IsEqualTo(1);
    }

    /// <summary>
    /// A job key has one contract in a tenant. A worker that states another digest for it is refused at registration,
    /// and a worker that states the same digests is accepted.
    /// </summary>
    [Test]
    public async Task AJobContractDigestMismatchFailsRegistration()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        string serviceJson = BuildRoutedServiceJson();
        await using var coordinator = await StartSdkWorkerAsync("digest-coordinator", registry => registry
            .AddPortableServiceJson(serviceJson)
            .AddJobContract(Contract(ShipJob, "ship"))
            .AddWorkflowEvaluator("routed-flow", 1, "orders.state", 1, RoutedFlowEvaluator("charge")));
        await using var mismatched = await StartSdkWorkerAsync("digest-mismatched", registry => registry
            .AddPortableServiceJson(serviceJson)
            .AddJobContract(Contract(ShipJob, "ship-v2-shape"))
            .AddRawJobHandler(ShipJob, 1, (_, input, _) => ValueTask.FromResult(input)));
        await using var matching = await StartSdkWorkerAsync("digest-matching", registry => registry
            .AddJobContract(Contract(ShipJob, "ship"))
            .AddRawJobHandler(ShipJob, 1, (_, input, _) => ValueTask.FromResult(input)));

        await using var server = await StartServerHostAsync(db.ConnectionString);
        using var client = CreateHttp2Client(server.BaseUri, "tenant-digest");
        using var coordinatorResponse = await client.PostAsync("/bifrost/v1/deployments", JsonContent(new ServerRegisterDeploymentRequest { DeploymentId = "dep-coordinator", BaseUri = coordinator.BaseUri }));
        await Assert.That(coordinatorResponse.StatusCode).IsEqualTo(HttpStatusCode.Created);

        using var mismatchResponse = await client.PostAsync("/bifrost/v1/deployments", JsonContent(new ServerRegisterDeploymentRequest { DeploymentId = "dep-mismatched", BaseUri = mismatched.BaseUri }));
        await Assert.That(mismatchResponse.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        string mismatchError = await mismatchResponse.Content.ReadAsStringAsync();
        await Assert.That(mismatchError).Contains("does not match the contract of deployment 'dep-coordinator'");

        using var matchResponse = await client.PostAsync("/bifrost/v1/deployments", JsonContent(new ServerRegisterDeploymentRequest { DeploymentId = "dep-matching", BaseUri = matching.BaseUri }));
        await Assert.That(matchResponse.StatusCode).IsEqualTo(HttpStatusCode.Created);
        using var listResponse = await client.GetAsync("/bifrost/v1/deployments");
        var listed = await listResponse.Content.ReadFromJsonAsync<List<ServerDeploymentStatus>>(WireOptions);
        await Assert.That(listed!.Select(static status => status.DeploymentId).Order(StringComparer.Ordinal))
            .IsEquivalentTo(["dep-coordinator", "dep-matching"]);
    }

    /// <summary>
    /// When the only worker of a job states no contract, the step of a run that pins a contract is refused and the run
    /// goes to review. Neither that worker nor the default handler address receives a call.
    /// </summary>
    [Test]
    public async Task AStepWithoutAMatchingDeploymentNeverUsesTheDefaultAddress()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        string serviceJson = BuildRoutedServiceJson();
        int shipOnDefault = 0;
        int shipOnUncontracted = 0;

        await using var coordinator = await StartSdkWorkerAsync("default-coordinator", registry => registry
            .AddPortableServiceJson(serviceJson)
            .AddJobContract(Contract(ChargeJob, "charge"))
            .AddJobContract(Contract(ShipJob, "ship"))
            .AddRawJobHandler(ChargeJob, 1, (_, input, _) => ValueTask.FromResult(input))
            .AddWorkflowEvaluator("routed-flow", 1, "orders.state", 1, RoutedFlowEvaluator("charge")));
        await using var uncontracted = await StartSdkWorkerAsync("default-uncontracted", registry => registry
            .AddPortableServiceJson(serviceJson)
            .AddRawJobHandler(ShipJob, 1, (_, input, _) =>
            {
                Interlocked.Increment(ref shipOnUncontracted);
                return ValueTask.FromResult(input);
            }));
        await using var defaultWorker = await StartSdkWorkerAsync("default-address", registry => registry
            .AddRawJobHandler(ShipJob, 1, (_, input, _) =>
            {
                Interlocked.Increment(ref shipOnDefault);
                return ValueTask.FromResult(input);
            }));

        await using var server = await StartServerHostWithDefaultAddressAsync(db.ConnectionString, defaultWorker.BaseUri);
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await registry.RegisterDeploymentAsync("tenant-default", new ServerRegisterDeploymentRequest { DeploymentId = "dep-coordinator", BaseUri = coordinator.BaseUri });
        await registry.RegisterDeploymentAsync("tenant-default", new ServerRegisterDeploymentRequest { DeploymentId = "dep-uncontracted", BaseUri = uncontracted.BaseUri });

        _ = await runtime.StartWorkflowAsync("tenant-default", new ServerWorkflowStartRequest
        {
            WorkflowName = "routed-flow",
            WorkflowVersion = 1,
            Scope = "no-match",
            DeploymentId = "dep-coordinator",
            InitialState = OrderState("start"),
        });

        using var attachCts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var settled = await runtime.AttachWorkflowAsync("tenant-default", "routed-flow", 1, "no-match", attachCts.Token);
        await Assert.That(settled).IsNotNull();
        await Assert.That(settled!.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        await Assert.That(settled.CurrentNode).IsEqualTo(ShipJob);
        await Assert.That(Volatile.Read(ref shipOnDefault)).IsEqualTo(0);
        await Assert.That(Volatile.Read(ref shipOnUncontracted)).IsEqualTo(0);

        await registry.RegisterDeploymentAsync("tenant-default-only", new ServerRegisterDeploymentRequest { DeploymentId = "dep-coordinator", BaseUri = coordinator.BaseUri });
        _ = await runtime.StartWorkflowAsync("tenant-default-only", new ServerWorkflowStartRequest
        {
            WorkflowName = "routed-flow",
            WorkflowVersion = 1,
            Scope = "no-deployment",
            InitialState = OrderState("start"),
        });
        var unserved = await runtime.AttachWorkflowAsync("tenant-default-only", "routed-flow", 1, "no-deployment", attachCts.Token);
        await Assert.That(unserved!.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        await Assert.That(Volatile.Read(ref shipOnDefault)).IsEqualTo(0);

        var refusal = await registry.RouteStepAsync("tenant-default", "dep-coordinator", ShipJob, 1, CancellationToken.None);
        await Assert.That(DescribeRoute(refusal)).IsEqualTo("refused:ContractMismatch");
        var noDeployment = await registry.RouteStepAsync("tenant-default-only", "dep-coordinator", ShipJob, 1, CancellationToken.None);
        await Assert.That(DescribeRoute(noDeployment)).IsEqualTo("refused:NoDeployment");
        var unknownJob = await registry.RouteStepAsync("tenant-default", "dep-coordinator", "unknown", 1, CancellationToken.None);
        await Assert.That(DescribeRoute(unknownJob)).IsEqualTo("routed:dep-coordinator:own");
    }

    /// <summary>
    /// A run waits for an approval, and after it the run dispatches "ship", which only the drained shipper serves. The
    /// shipper has no run and no leased step, but it is not safe to retire until another worker serves "ship" with
    /// the pinned contract.
    /// </summary>
    [Test]
    public async Task AWorkerForAJobAfterAPendingApprovalIsNotSafeToRetire()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        string serviceJson = BuildRoutedServiceJson();
        await using var coordinator = await StartSdkWorkerAsync("retire-coordinator", registry => registry
            .AddPortableServiceJson(serviceJson)
            .AddJobContract(Contract(ChargeJob, "charge"))
            .AddJobContract(Contract(ShipJob, "ship"))
            .AddRawJobHandler(ChargeJob, 1, (_, input, _) => ValueTask.FromResult(input))
            .AddWorkflowEvaluator("gated-flow", 1, "orders.state", 1, RoutedFlowEvaluator("approve")));
        await using var shipper = await StartSdkWorkerAsync("retire-shipper", registry => registry
            .AddJobContract(Contract(ShipJob, "ship"))
            .AddRawJobHandler(ShipJob, 1, (_, input, _) => ValueTask.FromResult(input)));
        await using var replacement = await StartSdkWorkerAsync("retire-replacement", registry => registry
            .AddJobContract(Contract(ShipJob, "ship"))
            .AddRawJobHandler(ShipJob, 1, (_, input, _) => ValueTask.FromResult(input)));

        await using var server = await StartServerHostAsync(db.ConnectionString);
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await registry.RegisterDeploymentAsync("tenant-retire", new ServerRegisterDeploymentRequest { DeploymentId = "dep-coordinator", BaseUri = coordinator.BaseUri });
        await registry.RegisterDeploymentAsync("tenant-retire", new ServerRegisterDeploymentRequest { DeploymentId = "dep-shipper", BaseUri = shipper.BaseUri });

        var waiting = await runtime.StartWorkflowAsync("tenant-retire", new ServerWorkflowStartRequest
        {
            WorkflowName = "gated-flow",
            WorkflowVersion = 1,
            Scope = "pending-approval",
            InitialState = OrderState("start"),
        });
        await Assert.That(waiting.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(waiting.CurrentNode).IsEqualTo("approve");

        var drained = await registry.MarkDrainingAsync("tenant-retire", "dep-shipper");
        await Assert.That(drained!.Draining).IsTrue();
        await Assert.That(drained.ActiveWorkflowRuns).IsEqualTo(0L);
        await Assert.That(drained.ActiveLeasedSteps).IsEqualTo(0L);
        await Assert.That(drained.IsSafeToRetire).IsFalse();

        await registry.RegisterDeploymentAsync("tenant-retire", new ServerRegisterDeploymentRequest { DeploymentId = "dep-replacement", BaseUri = replacement.BaseUri });
        var replaced = await registry.GetDeploymentStatusAsync("tenant-retire", "dep-shipper");
        await Assert.That(replaced!.IsSafeToRetire).IsTrue();

        var route = await registry.RouteStepAsync("tenant-retire", "dep-coordinator", ShipJob, 1, CancellationToken.None);
        await Assert.That(DescribeRoute(route)).IsEqualTo("routed:dep-replacement:other");
    }

    /// <summary>
    /// On a warm replica, 2,048 starts that each resolve the workflow, route the step of the run and look up a job
    /// that no deployment serves read the catalog at most twice: the miss is cached until the tenant changes.
    /// </summary>
    [Test]
    public async Task TwoThousandFortyEightWarmStartsMakeAtMostTwoCatalogQueries()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        string serviceJson = BuildRoutedServiceJson();
        await using var coordinator = await StartSdkWorkerAsync("warm-coordinator", registry => registry
            .AddPortableServiceJson(serviceJson)
            .AddJobContract(Contract(ShipJob, "ship"))
            .AddWorkflowEvaluator("routed-flow", 1, "orders.state", 1, RoutedFlowEvaluator("charge")));
        await using var shipper = await StartSdkWorkerAsync("warm-shipper", registry => registry
            .AddJobContract(Contract(ShipJob, "ship"))
            .AddRawJobHandler(ShipJob, 1, (_, input, _) => ValueTask.FromResult(input)));

        await using var writer = await StartServerHostAsync(db.ConnectionString);
        await using var reader = await StartServerHostAsync(db.ConnectionString);
        var writerRegistry = writer.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        var readerRegistry = reader.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await writerRegistry.RegisterDeploymentAsync("tenant-warm", new ServerRegisterDeploymentRequest { DeploymentId = "dep-coordinator", BaseUri = coordinator.BaseUri });
        await writerRegistry.RegisterDeploymentAsync("tenant-warm", new ServerRegisterDeploymentRequest { DeploymentId = "dep-shipper", BaseUri = shipper.BaseUri });

        var warm = await readerRegistry.TryResolveWorkflowForNewStartAsync("tenant-warm", "routed-flow", 1, null, CancellationToken.None);
        await Assert.That(warm.Found).IsTrue();

        long before = readerRegistry.DatabaseSyncQueryCount;
        int routedToShipper = 0;
        int unknownMisses = 0;
        for (int i = 0; i < 2_048; i++)
        {
            var resolved = await readerRegistry.TryResolveWorkflowForNewStartAsync("tenant-warm", "routed-flow", 1, null, CancellationToken.None);
            var route = await readerRegistry.RouteStepAsync("tenant-warm", resolved.DeploymentId, ShipJob, 1, CancellationToken.None);
            string? unknown = await readerRegistry.TryResolveJobDeploymentForNewStartAsync("tenant-warm", "unknown-job", 1, null, CancellationToken.None);
            routedToShipper += DescribeRoute(route) == "routed:dep-shipper:other" ? 1 : 0;
            unknownMisses += unknown is null ? 1 : 0;
        }

        await Assert.That(routedToShipper).IsEqualTo(2_048);
        await Assert.That(unknownMisses).IsEqualTo(2_048);
        await Assert.That(readerRegistry.DatabaseSyncQueryCount - before).IsLessThanOrEqualTo(2L);
    }

    /// <summary>
    /// A stored deployment that does not compile is quarantined and reported, and the server starts. The other
    /// deployment of the same tenant still serves starts, and a step of a run pinned to the quarantined one is refused.
    /// </summary>
    [Test]
    public async Task ADeploymentThatDoesNotCompileIsQuarantinedAndTheServerStarts()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        string serviceJson = BuildRoutedServiceJson();
        await using var coordinator = await StartSdkWorkerAsync("quarantine-coordinator", registry => registry
            .AddPortableServiceJson(serviceJson)
            .AddWorkflowEvaluator("routed-flow", 1, "orders.state", 1, RoutedFlowEvaluator("charge")));

        await using (var first = await StartServerHostAsync(db.ConnectionString))
        {
            await first.App.Services.GetRequiredService<ServerDeploymentRegistry>().RegisterDeploymentAsync(
                "tenant-quarantine",
                new ServerRegisterDeploymentRequest { DeploymentId = "dep-good", BaseUri = coordinator.BaseUri });
        }

        var broken = new HandlerDiscoveryManifestV1
        {
            ProtocolVersion = "1.0",
            SupportedProtocolVersions = ["1.0"],
            DeploymentName = "broken",
            ServiceDefinitionsJson = ["{\"serviceKey\":\"broken\",\"formatVersion\":1,\"workflows\":[{\"key\":{\"name\":\"x\",\"version\":1}}]}"],
            Jobs = [],
            Bindings = [],
            Upcasters = [],
        };
        await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
        {
            var conn = connScope.Connection;
            await using var insert = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.deployment (tenant, deployment_id, deployment_name, base_uri, protocol_version, graph_digest, manifest, state_schema_versions)
                VALUES ('tenant-quarantine', 'dep-broken', 'broken', 'http://127.0.0.1:9/', '1.0', $1, $2::jsonb, '{}'::jsonb)
                """,
                conn);
            PgParamBuilder.For(insert.Parameters)
                .Text(new string('b', 64))
                .Text(JsonSerializer.Serialize(broken, WireOptions));
            await insert.ExecuteNonQueryAsync();
        }

        await using var second = await StartServerHostAsync(db.ConnectionString);
        var registry = second.App.Services.GetRequiredService<ServerDeploymentRegistry>();

        var status = await registry.GetDeploymentStatusAsync("tenant-quarantine", "dep-broken");
        await Assert.That(status).IsNotNull();
        await Assert.That(registry.QuarantineReason("tenant-quarantine", "dep-broken")).IsNotNull();
        await Assert.That(registry.QuarantineReason("tenant-quarantine", "dep-good")).IsNull();

        var resolved = await registry.TryResolveWorkflowForNewStartAsync("tenant-quarantine", "routed-flow", 1, null, CancellationToken.None);
        await Assert.That(resolved.Found).IsTrue();
        await Assert.That(resolved.DeploymentId).IsEqualTo("dep-good");

        var refused = await registry.RouteStepAsync("tenant-quarantine", "dep-broken", ShipJob, 1, CancellationToken.None);
        await Assert.That(DescribeRoute(refused)).IsEqualTo("refused:DeploymentQuarantined");
    }

    private static string RequireDatabase() =>
        Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is { Length: > 0 } conn
            ? conn
            : throw new InvalidOperationException("BIFROST_ALLOCATION_TEST_CONN is not set. Run eval \"$(scripts/ci/test-services.sh)\" first: a database case that does not run is a failure.");

    private static string DescribeRoute(JobRoute route) => route.Match(
        static (deploymentId, runDeployment) => $"routed:{deploymentId}:{(runDeployment ? "own" : "other")}",
        static () => "unregistered",
        static refusal => $"refused:{refusal}");

    private static HandlerJobContractV1 Contract(string jobName, string shapeSeed) => new()
    {
        JobName = jobName,
        JobVersion = 1,
        RequestSchemaId = jobName + ".request",
        RequestSchemaDigest = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(shapeSeed + "/request"))),
        ResultSchemaId = jobName + ".result",
        ResultSchemaDigest = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(shapeSeed + "/result"))),
    };

    private static StateEnvelopeV1 OrderState(string stage) =>
        MakeEnvelope("orders.state", 1, JsonSerializer.SerializeToElement(new { stage }, WireOptions));

    /// <summary>
    /// The continuations of the coordinator: a start goes to <paramref name="entry"/> ("charge" dispatches at once,
    /// "approve" waits), "charge" is followed by "ship", and "ship" finishes the run.
    /// </summary>
    private static Func<BindingEvaluateItemV1, CancellationToken, ValueTask<BindingEvaluateResultV1>> RoutedFlowEvaluator(string entry) =>
        (item, _) =>
        {
            int revision = item.ExpectedRunRevision ?? 0;
            SpeculativeContinuationV1? next = item.EvaluateKind switch
            {
                BindingEvaluateKindV1.WorkflowStart when entry == ChargeJob => DispatchTo(revision, ChargeJob),
                BindingEvaluateKindV1.WorkflowStart => new SpeculativeContinuationV1
                {
                    ExpectedRunRevision = revision,
                    NextState = OrderState("waiting"),
                    NextNode = "approve",
                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                },
                BindingEvaluateKindV1.StepContinuation when item.CurrentNode == ChargeJob => DispatchTo(revision, ShipJob),
                BindingEvaluateKindV1.StepContinuation when item.CurrentNode == ShipJob => new SpeculativeContinuationV1
                {
                    ExpectedRunRevision = revision,
                    NextState = OrderState("shipped"),
                    NextNode = null,
                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                },
                _ => null,
            };

            return ValueTask.FromResult(new BindingEvaluateResultV1
            {
                ItemId = item.ItemId,
                Succeeded = next is not null,
                Continuation = next,
            });
        };

    private static SpeculativeContinuationV1 DispatchTo(int revision, string job) => new()
    {
        ExpectedRunRevision = revision,
        NextState = OrderState(job),
        NextNode = job,
        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
        NextDispatch = new StagedDispatchIntentV1
        {
            JobName = job,
            JobVersion = 1,
            Request = new { job },
            RequestSchemaId = job + ".request",
            OperationKey = "op-" + job + "-" + Guid.NewGuid().ToString("N"),
            DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
        },
    };

    /// <summary>
    /// The graph of the coordinator: "routed-flow" dispatches "charge" and then "ship", and "gated-flow" waits for an
    /// approval first. Both jobs are named in the graph, so a run's reachable jobs come from its position.
    /// </summary>
    private static string BuildRoutedServiceJson()
    {
        static JobDefinition Job(string name) => new(
            new VersionedKey(name, 1),
            "default",
            name + ".request",
            name + ".result",
            JobRecovery.Idempotent,
            null,
            null,
            new BindingReference("orders." + name, [name + ".request"], name + ".result"));

        static NodeDefinition Dispatch(string job, string next) => new(
            job,
            NodeKind.Dispatch,
            [
                new EdgeDefinition(EdgeKind.Success, "success", next, new BindingReference("orders.apply-" + job, ["orders.state", job + ".result"], "orders.state")),
                new EdgeDefinition(EdgeKind.Failure, "failure"),
                new EdgeDefinition(EdgeKind.Cancelled, "cancelled"),
                new EdgeDefinition(EdgeKind.Superseded, "superseded"),
                new EdgeDefinition(EdgeKind.ReviewRequired, "review-required"),
            ],
            Dispatch: new DispatchDefinition(
                new VersionedKey(job, 1),
                new BindingReference("orders.request-" + job, ["orders.state"], job + ".request"),
                new BindingReference("orders.operation-" + job, ["orders.state"], PlatformSchemas.OperationKey),
                new BindingReference("orders.deadline-" + job, ["orders.state"], PlatformSchemas.Instant)));

        var compilation = ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "orders-routed",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 16, 16, 1, 16)],
            Jobs: [Job(ChargeJob), Job(ShipJob)],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("routed-flow", 1),
                    "orders.state",
                    ChargeJob,
                    [Dispatch(ChargeJob, ShipJob), Dispatch(ShipJob, "done"), new NodeDefinition("done", NodeKind.End, [])]),
                new WorkflowDefinition(
                    new VersionedKey("gated-flow", 1),
                    "orders.state",
                    "approve",
                    [
                        new NodeDefinition(
                            "approve",
                            NodeKind.Approval,
                            [
                                new EdgeDefinition(EdgeKind.Approved, "approved", ChargeJob),
                                new EdgeDefinition(EdgeKind.Rejected, "rejected", "done"),
                            ],
                            ApprovalGrant: "orders.approve"),
                        Dispatch(ChargeJob, ShipJob),
                        Dispatch(ShipJob, "done"),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        });
        return compilation.IsSuccess && compilation.Service is { } service
            ? service.PortableJson
            : throw new InvalidOperationException("The routed service did not compile: " + string.Join("; ", compilation.Diagnostics.Select(static d => $"{d.Code} {d.Path} {d.Message}")));
    }

    private static async Task<RunningApp> StartServerHostWithDefaultAddressAsync(string connectionString, Uri defaultAddress)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultPoolCapacity = 32;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
            opts.DefaultHandlerBaseUri = defaultAddress;
        });
        var app = builder.Build();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }
}
