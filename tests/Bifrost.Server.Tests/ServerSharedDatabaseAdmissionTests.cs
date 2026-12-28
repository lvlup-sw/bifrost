// =============================================================================
// <copyright file="ServerSharedDatabaseAdmissionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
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

[Bifrost.Conventions.LockWaitTimingControl]
public sealed class ServerSharedDatabaseAdmissionTests
{
    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
    };

    [Test]
    public async Task ClientMinorNAdmitsAtomicallyInDomainTransactionAgainstServerMinorNPlus1AndIncompatibleMajorFailsFast()
    {
        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        string serviceJson = BuildPortableServiceJson("order-fulfillment");

        int jobExecutions = 0;
        int workflowStepExecutions = 0;
        var jobCompletedTcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var worker = await StartSdkWorkerAsync("shared-db-worker", registry =>
        {
            registry
                .AddPortableServiceJson(serviceJson)
                .AddWorkflowEvaluator("order-fulfillment", 1, "orders.state", 1, (item, _) =>
                {
                    if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                    {
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = 0,
                                NextState = item.CurrentState ?? throw new InvalidOperationException("Expected non-null value."),
                                NextNode = "fulfill-step",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                NextDispatch = new StagedDispatchIntentV1
                                {
                                    JobName = "fulfill-order-job",
                                    JobVersion = 1,
                                    Request = new { source = "shared-db-tx" },
                                    RequestSchemaId = "orders.fulfill.req",
                                    OperationKey = "fulfill-op-1",
                                    DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                                },
                            },
                        });
                    }

                    return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                })
                .AddRawJobHandler("audit-ledger-job", 1, (_, rawInput, _) =>
                {
                    Interlocked.Increment(ref jobExecutions);
                    string orderId = rawInput.GetProperty("orderId").GetString()!;
                    jobCompletedTcs.TrySetResult(orderId);
                    return ValueTask.FromResult(JsonSerializer.SerializeToElement(new { audited = orderId }, WireOptions));
                })
                .AddRawJobHandler("fulfill-order-job", 1, (ctx, _, _) =>
                {
                    Interlocked.Increment(ref workflowStepExecutions);
                    var fulfilledState = MakeEnvelope(
                        "orders.state",
                        1,
                        JsonSerializer.SerializeToElement(new { fulfilled = true }, WireOptions));
                    ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = (ctx.ContinuationContext ?? throw new InvalidOperationException("Expected non-null value.")).ExpectedRunRevision,
                        NextState = fulfilledState,
                        NextNode = null,
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                    });
                    return ValueTask.FromResult(JsonSerializer.SerializeToElement(new { status = "shipped" }, WireOptions));
                });
        });

        await using var server = await StartServerHostAsync(db.ConnectionString);
        using var http = CreateHttp2Client(server.BaseUri, "tenant-shared-db");

        var reg = await http.PostAsync(
            "/bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = "dep-shared-db-v1",
                BaseUri = worker.BaseUri,
            }));
        await Assert.That(reg.StatusCode).IsEqualTo(HttpStatusCode.Created);

        await using var domainConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
        var domainConn = domainConnScope.Connection;
        await using (var domainDdl = new NpgsqlCommand(
            """
            CREATE SCHEMA IF NOT EXISTS app_domain;
            CREATE TABLE IF NOT EXISTS app_domain.orders (
                order_id text PRIMARY KEY,
                amount_cents integer NOT NULL
            );
            """,
            domainConn))
        {
            await domainDdl.ExecuteNonQueryAsync();
        }

        var clientV1Minor0 = new BifrostServerSharedDatabaseAdmission(
            defaultPool: "default",
            clientVersion: new RemoteAdmissionContractVersion(1, 0));

        await using (var rollbackTx = await domainConn.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            await SetServerContractVersionAsync(rollbackTx, 1, 1);
            await ExecuteNonQueryAsync(
                rollbackTx,
                "INSERT INTO app_domain.orders (order_id, amount_cents) VALUES ('ord-rollback', 9900)");

            var rolledBackJob = await clientV1Minor0.AdmitJobAsync(
                rollbackTx,
                "tenant-shared-db",
                new ServerJobStartRequest
                {
                    JobName = "audit-ledger-job",
                    JobVersion = 1,
                    OperationKey = "op-rollback-job",
                    Input = new { orderId = "ord-rollback" },
                });
            await Assert.That(rolledBackJob.Status).IsEqualTo(IntentStatus.Recorded);
            await Assert.That(rolledBackJob.ServerVersion).IsEqualTo(new RemoteAdmissionContractVersion(1, 1));

            var rolledBackWf = await clientV1Minor0.AdmitWorkflowStartAsync(
                rollbackTx,
                "tenant-shared-db",
                new ServerWorkflowStartRequest
                {
                    WorkflowName = "order-fulfillment",
                    WorkflowVersion = 1,
                    Scope = "order-rollback",
                    InitialState = MakeEnvelope("orders.state", 1, JsonSerializer.SerializeToElement(new { orderId = "ord-rollback" }, WireOptions)),
                });
            await Assert.That(rolledBackWf.Status).IsEqualTo(IntentStatus.Recorded);

            await rollbackTx.RollbackAsync();
        }

        await using (var repeatableReadTx = await domainConn.BeginTransactionAsync(IsolationLevel.RepeatableRead))
        {
            var repeatableReadJob = await clientV1Minor0.AdmitJobAsync(
                repeatableReadTx,
                "tenant-shared-db",
                new ServerJobStartRequest
                {
                    JobName = "audit-ledger-job",
                    JobVersion = 1,
                    OperationKey = "op-repeatable-read-job",
                    Input = new { orderId = "ord-repeatable-read" },
                });
            await Assert.That(repeatableReadJob.Status).IsEqualTo(IntentStatus.Recorded);
            await repeatableReadTx.RollbackAsync();
        }

        await Task.Delay(150);
        await Assert.That(jobExecutions).IsEqualTo(0);
        await Assert.That(workflowStepExecutions).IsEqualTo(0);

        await using (var countCmd = new NpgsqlCommand("SELECT count(*) FROM app_domain.orders WHERE order_id = 'ord-rollback'", domainConn))
        {
            long count = (long)((await countCmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(count).IsEqualTo(0L);
        }

        await using (var intentCmd = new NpgsqlCommand(
            "SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = 'tenant-shared-db' AND operation_key IN ('op-rollback-job', 'op-repeatable-read-job')",
            domainConn))
        {
            long staged = (long)((await intentCmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(staged).IsEqualTo(0L);
        }

        Guid admittedJobInvocationId;
        await using (var commitTx = await domainConn.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            await SetServerContractVersionAsync(commitTx, 1, 1);
            await ExecuteNonQueryAsync(
                commitTx,
                "INSERT INTO app_domain.orders (order_id, amount_cents) VALUES ('ord-commit-1', 42500)");

            var jobReceipt = await clientV1Minor0.AdmitJobAsync(
                commitTx,
                "tenant-shared-db",
                new ServerJobStartRequest
                {
                    JobName = "audit-ledger-job",
                    JobVersion = 1,
                    OperationKey = "op-commit-job-1",
                    Input = new { orderId = "ord-commit-1" },
                });
            await Assert.That(jobReceipt.Status).IsEqualTo(IntentStatus.Recorded);
            await Assert.That(jobReceipt.ServerVersion).IsEqualTo(new RemoteAdmissionContractVersion(1, 1));
            admittedJobInvocationId = jobReceipt.InvocationId;

            var duplicateReceipt = await clientV1Minor0.AdmitJobAsync(
                commitTx,
                "tenant-shared-db",
                new ServerJobStartRequest
                {
                    JobName = "audit-ledger-job",
                    JobVersion = 1,
                    OperationKey = "op-commit-job-1",
                    Input = new { orderId = "ord-commit-1" },
                });
            await Assert.That(duplicateReceipt.Status).IsEqualTo(IntentStatus.Duplicate);
            await Assert.That(duplicateReceipt.InvocationId).IsEqualTo(admittedJobInvocationId);

            var conflictReceipt = await clientV1Minor0.AdmitJobAsync(
                commitTx,
                "tenant-shared-db",
                new ServerJobStartRequest
                {
                    JobName = "audit-ledger-job",
                    JobVersion = 1,
                    OperationKey = "op-commit-job-1",
                    Input = new { orderId = "ord-tampered-different" },
                });
            await Assert.That(conflictReceipt.Status).IsEqualTo(IntentStatus.Conflict);

            var wfReceipt = await clientV1Minor0.AdmitWorkflowStartAsync(
                commitTx,
                "tenant-shared-db",
                new ServerWorkflowStartRequest
                {
                    WorkflowName = "order-fulfillment",
                    WorkflowVersion = 1,
                    Scope = "order-commit-1",
                    InitialState = MakeEnvelope("orders.state", 1, JsonSerializer.SerializeToElement(new { orderId = "ord-commit-1" }, WireOptions)),
                });
            await Assert.That(wfReceipt.Status).IsEqualTo(IntentStatus.Recorded);
            await Assert.That(wfReceipt.ServerVersion).IsEqualTo(new RemoteAdmissionContractVersion(1, 1));

            await SetServerContractVersionAsync(commitTx, 1, 0);
            await FencedCommit.CommitOnceAsync(commitTx);
        }

        string auditedOrder = await jobCompletedTcs.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(auditedOrder).IsEqualTo("ord-commit-1");

        ServerWorkflowSnapshot? settledWorkflow = null;
        for (int i = 0; i < 100; i++)
        {
            using var q = await http.GetAsync("/bifrost/v1/workflows/order-fulfillment/1:query?scope=order-commit-1");
            if (q.StatusCode == HttpStatusCode.OK)
            {
                settledWorkflow = await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
                    await q.Content.ReadAsStreamAsync(),
                    WireOptions);
                if (settledWorkflow?.Status == ServerWorkflowRunStatus.Succeeded)
                {
                    break;
                }
            }

            await Task.Delay(25);
        }

        await Assert.That(settledWorkflow).IsNotNull();
        await Assert.That(settledWorkflow!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(jobExecutions).IsEqualTo(1);
        await Assert.That(workflowStepExecutions).IsEqualTo(1);

        var clientMajor2 = new BifrostServerSharedDatabaseAdmission(
            defaultPool: "default",
            clientVersion: new RemoteAdmissionContractVersion(2, 0));
        await using (var badMajorTx = await domainConn.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var ex = await Assert.ThrowsAsync<IncompatibleRemoteAdmissionContractException>(async () =>
            {
                _ = await clientMajor2.AdmitJobAsync(
                    badMajorTx,
                    "tenant-shared-db",
                    new ServerJobStartRequest
                    {
                        JobName = "audit-ledger-job",
                        JobVersion = 1,
                        OperationKey = "op-bad-major",
                        Input = new { orderId = "ord-bad-major" },
                    });
            });
            await Assert.That(ex!.ClientVersion).IsEqualTo(new RemoteAdmissionContractVersion(2, 0));
            await Assert.That(ex.ServerVersion).IsEqualTo(new RemoteAdmissionContractVersion(1, 0));
            await badMajorTx.RollbackAsync();
        }

        await using (var serverMajor2Tx = await domainConn.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            await SetServerContractVersionAsync(serverMajor2Tx, 2, 0);
            var ex = await Assert.ThrowsAsync<IncompatibleRemoteAdmissionContractException>(async () =>
            {
                _ = await clientV1Minor0.AdmitJobAsync(
                    serverMajor2Tx,
                    "tenant-shared-db",
                    new ServerJobStartRequest
                    {
                        JobName = "audit-ledger-job",
                        JobVersion = 1,
                        OperationKey = "op-server-major-2",
                        Input = new { orderId = "ord-server-major-2" },
                    });
            });
            await Assert.That(ex!.ClientVersion).IsEqualTo(new RemoteAdmissionContractVersion(1, 0));
            await Assert.That(ex.ServerVersion).IsEqualTo(new RemoteAdmissionContractVersion(2, 0));
            await serverMajor2Tx.RollbackAsync();
        }
    }

    /// <summary>
    /// Verifies that concurrent <c>admit_remote_v1</c> transactions against a pool with <c>workflow_capacity = 1</c>
    /// serialize on the pool advisory lock so the second transaction blocks until the first commits and then returns
    /// <see cref="IntentStatus.PendingOverloaded"/> instead of oversubscribing <c>workflow_pending</c>.
    /// </summary>
    [Test]
    public async Task ConcurrentRemoteAdmissionsSerializeCapacityCheckAndRespectPendingCap()
    {
        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await ServerWorkflowRuntime.InitializeStorageAsync(
            dataSource,
            CancellationToken.None,
            defaultPool: "cap-one-pool",
            pendingCapacity: 1,
            tenantPendingCapacity: 1);

        var admission = new BifrostServerSharedDatabaseAdmission(defaultPool: "cap-one-pool");
        await using var conn1Scope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var conn1 = conn1Scope.Connection;
        await using var conn2Scope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var conn2 = conn2Scope.Connection;

        await using var tx1 = await conn1.BeginTransactionAsync(IsolationLevel.ReadCommitted);
        var first = await admission.AdmitJobAsync(
            tx1,
            "tenant-cap",
            new ServerJobStartRequest
            {
                JobName = "cap-job",
                JobVersion = 1,
                OperationKey = "op-cap-1",
                Input = new { seq = 1 },
            });
        await Assert.That(first.Status).IsEqualTo(IntentStatus.Recorded);

        await using var tx2 = await conn2.BeginTransactionAsync(IsolationLevel.ReadCommitted);
        Task<RemoteAdmissionReceipt> secondTask = admission.AdmitJobAsync(
            tx2,
            "tenant-cap",
            new ServerJobStartRequest
            {
                JobName = "cap-job",
                JobVersion = 1,
                OperationKey = "op-cap-2",
                Input = new { seq = 2 },
            }).AsTask();

        try
        {
            await WaitForBlockedBackendAsync(dataSource, conn2.ProcessID);
            await Assert.That(secondTask.IsCompleted).IsFalse();
        }
        finally
        {
            await FencedCommit.CommitOnceAsync(tx1);
        }

        RemoteAdmissionReceipt second = await secondTask.WaitAsync(TimeSpan.FromSeconds(10));
        await FencedCommit.CommitOnceAsync(tx2);

        await Assert.That(second.Status).IsEqualTo(IntentStatus.PendingOverloaded);

        await using var checkCmd = dataSource.CreateCommand(
            "SELECT count(*)::integer FROM bifrost_allocation.workflow_pending WHERE pool = 'cap-one-pool'");
        int pendingCount = Convert.ToInt32(await checkCmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
        await Assert.That(pendingCount).IsEqualTo(1);
    }

    [Test]
    public async Task ConcurrentRepeatableReadRemoteAdmissionsCannotExceedPendingCap()
    {
        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await ServerWorkflowRuntime.InitializeStorageAsync(
            dataSource,
            CancellationToken.None,
            defaultPool: "cap-rr-pool",
            pendingCapacity: 1,
            tenantPendingCapacity: 1);

        var admission = new BifrostServerSharedDatabaseAdmission(defaultPool: "cap-rr-pool");
        await using var conn1Scope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var conn1 = conn1Scope.Connection;
        await using var conn2Scope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var conn2 = conn2Scope.Connection;

        await using var tx1 = await conn1.BeginTransactionAsync(IsolationLevel.RepeatableRead);
        var first = await admission.AdmitJobAsync(
            tx1,
            "tenant-cap-rr",
            new ServerJobStartRequest
            {
                JobName = "cap-job",
                JobVersion = 1,
                OperationKey = "op-cap-rr-1",
                Input = new { seq = 1 },
            });
        await Assert.That(first.Status).IsEqualTo(IntentStatus.Recorded);

        await using var tx2 = await conn2.BeginTransactionAsync(IsolationLevel.RepeatableRead);
        Task<RemoteAdmissionReceipt> secondTask = admission.AdmitJobAsync(
            tx2,
            "tenant-cap-rr",
            new ServerJobStartRequest
            {
                JobName = "cap-job",
                JobVersion = 1,
                OperationKey = "op-cap-rr-2",
                Input = new { seq = 2 },
            }).AsTask();

        try
        {
            await WaitForBlockedBackendAsync(dataSource, conn2.ProcessID);
            await Assert.That(secondTask.IsCompleted).IsFalse();
        }
        finally
        {
            await FencedCommit.CommitOnceAsync(tx1);
        }

        PostgresException? serializationError = null;
        try
        {
            _ = await secondTask.WaitAsync(TimeSpan.FromSeconds(10));
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.SerializationFailure)
        {
            serializationError = ex;
        }

        await Assert.That(serializationError).IsNotNull();
        await tx2.RollbackAsync();

        await using var checkCmd = dataSource.CreateCommand(
            "SELECT count(*)::integer FROM bifrost_allocation.workflow_pending WHERE pool = 'cap-rr-pool'");
        int pendingCount = Convert.ToInt32(await checkCmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
        await Assert.That(pendingCount).IsEqualTo(1);
    }

    private static async Task WaitForBlockedBackendAsync(NpgsqlDataSource dataSource, int pid)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (!deadline.IsCancellationRequested)
        {
            await using var cmd = dataSource.CreateCommand(
                "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted)");
            PgParamBuilder.For(cmd.Parameters).Int(pid);
            if (await cmd.ExecuteScalarAsync(deadline.Token) is true)
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(10), deadline.Token);
        }

        throw new TimeoutException($"Backend {pid} did not block on a PostgreSQL lock within the timeout.");
    }

    /// <summary>
    /// Simulates an installed admission contract of another version inside <paramref name="transaction"/>.
    /// The function replacement is transactional, so a rollback restores the installed 1.0 contract.
    /// </summary>
    private static Task SetServerContractVersionAsync(NpgsqlTransaction transaction, int major, int minor) =>
        ExecuteNonQueryAsync(
            transaction,
            string.Create(
                System.Globalization.CultureInfo.InvariantCulture,
                $"""
                CREATE OR REPLACE FUNCTION bifrost_allocation.remote_admission_contract_v1(
                    OUT major_version integer,
                    OUT minor_version integer)
                LANGUAGE sql STABLE AS $$ SELECT {major}, {minor} $$
                """));
    private static async Task ExecuteNonQueryAsync(NpgsqlTransaction tx, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, tx.Connection, tx);
        await cmd.ExecuteNonQueryAsync();
    }

    private static string BuildPortableServiceJson(string workflowName)
    {
        var compiled = ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: workflowName + "-svc",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 16, 16, 1, 16)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey(workflowName, 1),
                    "orders.state",
                    "fulfill-step",
                    [
                        new NodeDefinition(
                            "fulfill-step",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "done")],
                            Function: new BindingReference("orders.fulfill", ["orders.state"], "orders.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        }).Service ?? throw new InvalidOperationException("Expected non-null value.");
        return compiled.PortableJson;
    }

    private static StateEnvelopeV1 MakeEnvelope(string schemaId, int schemaVersion, JsonElement payload) =>
        new()
        {
            SchemaId = schemaId,
            SchemaVersion = schemaVersion,
            Digest = ServerStepStore.ComputePrefixedSha256(payload),
            Encoding = "inline",
            MaxInlineBytes = 262_144,
            Payload = payload,
        };

    private static ByteArrayContent JsonContent<T>(T value)
    {
        byte[] utf8 = JsonSerializer.SerializeToUtf8Bytes(value, WireOptions);
        var content = new ByteArrayContent(utf8);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        return content;
    }

    private static HttpClient CreateHttp2Client(Uri baseUri, string tenant)
    {
        var handler = new SocketsHttpHandler
        {
            EnableMultipleHttp2Connections = true,
        };
        var client = new HttpClient(handler, disposeHandler: true)
        {
            BaseAddress = baseUri,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        client.DefaultRequestHeaders.Add("X-Bifrost-Tenant", tenant);
        return client;
    }

    private static async Task<HostedEndpoint> StartSdkWorkerAsync(
        string deploymentName,
        Action<BifrostHandlerRegistry> configure)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddBifrostHandlerSdk(
            opts => opts.DeploymentName = deploymentName,
            configure);

        var app = builder.Build();
        app.MapBifrostHandlerSdk();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        Uri address = new(app.Urls.Single());
        return new HostedEndpoint(app, address);
    }

    private static async Task<HostedEndpoint> StartServerHostAsync(string connectionString)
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
            opts.DefaultPoolCapacity = 16;
        });

        var app = builder.Build();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        Uri address = new(app.Urls.Single());
        return new HostedEndpoint(app, address);
    }

    private sealed class HostedEndpoint(WebApplication app, Uri baseUri) : IAsyncDisposable
    {
        public WebApplication App => app;

        public Uri BaseUri => baseUri;

        public async ValueTask DisposeAsync()
        {
            await app.StopAsync();
            await app.DisposeAsync();
        }
    }

    private sealed class PrivateDatabase : IAsyncDisposable
    {
        private readonly string adminConnectionString;
        private readonly string dbName;

        private PrivateDatabase(string adminConnectionString, string dbName, string connectionString)
        {
            this.adminConnectionString = adminConnectionString;
            this.dbName = dbName;
            this.ConnectionString = connectionString;
        }

        public string ConnectionString { get; }

        public static async Task<PrivateDatabase> CreateAsync(string baseConnectionString)
        {
            var adminBuilder = new NpgsqlConnectionStringBuilder(baseConnectionString)
            {
                Database = "postgres",
                Pooling = false,
            };
            string dbName = "bifrost_adm_" + Guid.NewGuid().ToString("N")[..12];
            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(adminBuilder.ConnectionString))
            {
                var conn = connScope.Connection;
                await using var cmd = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName), conn);
                await cmd.ExecuteNonQueryAsync();
            }

            var testBuilder = new NpgsqlConnectionStringBuilder(baseConnectionString)
            {
                Database = dbName,
            };
            return new PrivateDatabase(adminBuilder.ConnectionString, dbName, testBuilder.ConnectionString);
        }

        public async ValueTask DisposeAsync()
        {
            WorkflowConnectionScope.ClearPool(this.ConnectionString);

            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.adminConnectionString);
            var conn = connScope.Connection;
            await using var cmd = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.dbName)} WITH (FORCE)", conn);
            await cmd.ExecuteNonQueryAsync();
        }
    }
}
