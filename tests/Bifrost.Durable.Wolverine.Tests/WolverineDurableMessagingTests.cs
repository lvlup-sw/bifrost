// =============================================================================
// <copyright file="WolverineDurableMessagingTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Data;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Schema;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Wolverine;
using Wolverine.Postgresql;

namespace Bifrost.Durable.Wolverine.Tests;

public sealed record ExtractedTerminalEvent(
    Guid EmissionId,
    string Scope,
    long Revision,
    string End,
    int FinalValue) : IWorkflowTerminalMessage;

public sealed class ExtractedTerminalInboxCollector
{
    public ConcurrentBag<ExtractedTerminalEvent> Received { get; } = [];

    public TaskCompletionSource<ExtractedTerminalEvent> FirstCommitted { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public Envelope? FirstEnvelope { get; set; }
}

public static class ExtractedTerminalEventHandler
{
    public static async Task Handle(
        ExtractedTerminalEvent message,
        Envelope envelope,
        WorkflowTransactions transactions,
        ExtractedTerminalInboxCollector collector,
        CancellationToken ct)
    {
        bool recorded = await transactions.ExecuteAsync(ExecutionTransaction.Resume, message.EmissionId, envelope, async (context, token) =>
        {
            var verified = await WorkflowEmissionReceipt.ReadCurrentAsync(context, message.EmissionId, envelope.Body, token);
            return verified is not null;
        }, ct);

        if (!recorded)
        {
            return;
        }

        collector.FirstEnvelope ??= envelope;
        collector.Received.Add(message);
        collector.FirstCommitted.TrySetResult(message);
    }
}

public sealed class WolverineDurableMessagingTests
{
    public sealed record BufferedProbe;

    private const string ConnectionVariable = "BIFROST_ALLOCATION_TEST_CONN";
    private const string IntSchema = "test.int.v1";
    private const string TerminalEventSchema = "test.extracted-terminal.v1";

    [Test]
    public async Task ScheduledAdmissionMaintenanceFollowsTheBoundedSupervisorInterval()
    {
        static TimeSpan Interval(int milliseconds) => TimeSpan.FromMilliseconds(milliseconds);
        var standard = Interval(100);
        await Assert.That(WolverineWorkflowRegistration.ScheduledAdmissionInterval(null)).IsEqualTo(standard);
        await Assert.That(WolverineWorkflowRegistration.ScheduledAdmissionInterval(Interval(10))).IsEqualTo(standard);
        await Assert.That(WolverineWorkflowRegistration.ScheduledAdmissionInterval(Interval(230))).IsEqualTo(Interval(230));
        await Assert.That(WolverineWorkflowRegistration.ScheduledAdmissionInterval(Interval(1000))).IsEqualTo(Interval(500));
    }

    [Test]
    public async Task VisitAndResultStoreAndPostgresTransportPersistAndDeduplicateInSql()
    {
        if (Environment.GetEnvironmentVariable(ConnectionVariable) is not { Length: > 0 } connStr)
        {
            Skip.Test($"Set {ConnectionVariable} to run PostgreSQL integration tests.");
            return;
        }

        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connStr);
        await EnsureAllocatorMigratedAsync(dataSource);

        string serviceSchema = "drs_" + Guid.NewGuid().ToString("N")[..16];
        try
        {
            await HandleDigestAsync(dataSource, serviceSchema);
        }
        finally
        {
            await CleanupServiceSchemaRowsAsync(dataSource, serviceSchema);
        }

        static async ValueTask HandleDigestAsync(NpgsqlDataSource dataSource, string serviceSchema)
        {
            var store = new VisitAndResultStore(dataSource, serviceSchema);
            var run = new WorkflowRunIdentity("tenant-a", "scope-1", 1, new VersionedKey("flow", 1), Digest("graph"))
            {
                ActivationId = "act-1",
            };
            var intent = new DispatchIntent(
                run,
                "work-node",
                Guid.CreateVersion7(),
                Guid.CreateVersion7(),
                new VersionedKey("job", 1),
                IntSchema,
                IntSchema,
                "op-1",
                DateTimeOffset.UtcNow.AddMinutes(5),
                [.. Encoding.UTF8.GetBytes("42")]);
            var route = new DurableJobRoute(run.GraphDigest, intent.Job, "pool-a", new AllocationLimits { Pool = 4, PerTenant = 2 });
            Guid workId = Guid.CreateVersion7();
            var visitDoc = new WorkflowVisitDocument(
                intent.InvocationId,
                new DispatchVisit(intent, DispatchPhase.AwaitingOutcome) { WorkId = workId },
                route);
            var resultDoc = WorkflowResultDocument.ForResult(
                WorkflowResultDocument.Key(workId, 1),
                intent.Address,
                "act-1",
                IntSchema,
                CanonicalJsonDigest.ComputeHex(JsonSerializer.SerializeToElement(84)),
                JsonSerializer.SerializeToElement(84));

            await using (var session = store.LightweightSession())
            {
                session.Insert(visitDoc);
                session.Store(resultDoc);
                var inFlight = await session.LoadAsync<WorkflowVisitDocument>(visitDoc.Id);
                await Assert.That(inFlight).IsNotNull();
                await session.SaveChangesAsync();
            }

            await using (var query = store.QuerySession())
            {
                var loadedVisit = await query.LoadAsync<WorkflowVisitDocument>(visitDoc.Id);
                await Assert.That(loadedVisit).IsNotNull();
                await Assert.That(loadedVisit!.Visit.WorkId).IsEqualTo(workId);
                var byWork = await query.FindVisitByWorkIdAsync(workId);
                await Assert.That(byWork?.Id).IsEqualTo(visitDoc.Id);
                var byOp = await query.FindVisitByScopeOperationAsync("tenant-a", "scope-1", "op-1");
                await Assert.That(byOp?.Id).IsEqualTo(visitDoc.Id);

                var loadedResult = await query.LoadAsync<WorkflowResultDocument>(resultDoc.Id);
                await Assert.That(loadedResult).IsNotNull();
                await Assert.That(loadedResult!.ReadValue().GetInt32()).IsEqualTo(84);
            }

            await using (var duplicate = store.LightweightSession())
            {
                duplicate.Insert(visitDoc);
                duplicate.Delete<WorkflowVisitDocument>(visitDoc.Id);
                var error = await Assert.ThrowsAsync<PostgresException>(() => duplicate.SaveChangesAsync());
                await Assert.That(error?.SqlState).IsEqualTo(PostgresErrorCodes.UniqueViolation);
            }

            await using (var replace = store.LightweightSession())
            {
                await Assert.That(await replace.LoadAsync<WorkflowVisitDocument>(visitDoc.Id)).IsNotNull();
                replace.Delete<WorkflowVisitDocument>(visitDoc.Id);
                replace.Insert(visitDoc);
                await replace.SaveChangesAsync();
            }

            var dispatched = new ConcurrentQueue<string>();
            using var transport = new PostgresDurableMessageTransport(
                dataSource,
                serviceSchema,
                NullLogger<PostgresDurableMessageTransport>.Instance,
                customDispatcher: async (_, kind, payload, env, ct) =>
                {
                    await using var cScope = await WorkflowConnectionScope.OpenAsync(dataSource, ct);
                    var c = cScope.Connection;
                    await using var t = await c.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);
                    using var verifyTransport = new PostgresDurableMessageTransport(
                        dataSource,
                        serviceSchema,
                        NullLogger<PostgresDurableMessageTransport>.Instance);
                    await verifyTransport.MarkHandledAsync(c, t, env, DateTimeOffset.UtcNow.AddMinutes(5), ct);
                    dispatched.Enqueue($"{kind}:{payload.Length}");
                    await FencedCommit.CommitOnceAsync(t, ct);
                });

            await using (var c1Scope = await WorkflowConnectionScope.OpenAsync(dataSource))
            {
                await ProcessC1Async(intent, dispatched, transport, c1Scope);
            }

            static async ValueTask ProcessC1Async(
                DispatchIntent intent,
                ConcurrentQueue<string> dispatched,
                PostgresDurableMessageTransport transport,
                WorkflowConnectionScope c1Scope)
            {
                var c1 = c1Scope.Connection;
                await using (var rbTx = await c1.BeginTransactionAsync(IsolationLevel.ReadCommitted))
                {
                    var rbOutbox = await transport.EnlistAsync(rbTx);
                    await rbOutbox.SendAsync(new DurableAdmissionMessage(intent.Address));
                    await rbTx.RollbackAsync();
                }

                await Assert.That(await transport.DrainOnceAsync()).IsEqualTo(0);

                await using (var okTx = await c1.BeginTransactionAsync(IsolationLevel.ReadCommitted))
                {
                    var okOutbox = await transport.EnlistAsync(okTx);
                    await okOutbox.SendAsync(new DurableAdmissionMessage(intent.Address));
                    await FencedCommit.CommitOnceAsync(okTx);
                }

                await Assert.That(await transport.DrainOnceAsync()).IsEqualTo(1);
                await Assert.That(dispatched.Count).IsEqualTo(1);

                Guid dupId = Guid.CreateVersion7();
                var dupEnv = new DurableMessageEnvelope(dupId, new Uri("postgresql://bifrost/test"), ReadOnlyMemory<byte>.Empty, PersistedInInbox: true);
                await using (var hTx1 = await c1.BeginTransactionAsync(IsolationLevel.ReadCommitted))
                {
                    await transport.MarkHandledAsync(c1, hTx1, dupEnv, DateTimeOffset.UtcNow.AddMinutes(5));
                    await FencedCommit.CommitOnceAsync(hTx1);
                }

                await using (var hTx2 = await c1.BeginTransactionAsync(IsolationLevel.ReadCommitted))
                {
                    await Assert.ThrowsAsync<DuplicateDurableMessageException>(() =>
                        transport.MarkHandledAsync(c1, hTx2, dupEnv, DateTimeOffset.UtcNow.AddMinutes(5)));
                    await hTx2.RollbackAsync();
                }
            }
        }
    }

    [Test]
    public async Task ExtractedWolverinePackageDeliversKernelTerminalEmissionsAndDeduplicatesInbox()
    {
        if (Environment.GetEnvironmentVariable(ConnectionVariable) is not { Length: > 0 } connStr)
        {
            Skip.Test($"Set {ConnectionVariable} to run PostgreSQL integration tests.");
            return;
        }

        var builder = Service.Create("wolverine-pkg-proof");
        var number = new Schema<int>(IntSchema);
        var terminalSchema = new Schema<ExtractedTerminalEvent>(TerminalEventSchema);
        var pool = builder.Pool("main");
        var job = builder.Job("compute", 1, number, number).In(pool).Handler("compute.handler");
        builder.Workflow("emit-flow", 1, number)
            .Dispatch("step-1", job, d => d
                .Request("req.id", ProjectInput)
                .Deadline("req.dl", ProjectDeadline)
                .OnSuccess("req.red", ReduceOutput, "done"))
            .End("done", "emit.event", terminalSchema, 1, ProjectEvent);
        var compiled = ServiceCompiler.Compile(builder.Build()).Service
            ?? throw new InvalidOperationException("Expected compiled service.");

        string prefix = "wlvpkg" + Guid.NewGuid().ToString("N")[..14];
        var schemas = new DurableWorkflowSchemas
        {
            Documents = prefix + "doc",
            Messages = prefix + "msg",
            Queues = prefix + "q",
        };
        var collector = new ExtractedTerminalInboxCollector();
        var bindings = new TestBindings(compiled);
        var compiledJob = compiled.Worker.Jobs[0];
        var manifest = ActivationManifest.Create(
            compiled.Coordinator,
            compiled.Worker,
            bindings.ArtifactDigest,
            bindings.Bindings,
            bindings.Readers,
            [new ActivatedJobExecutable(compiledJob.Key, compiledJob.Handler.Id, Digest("w"), Digest("h"), Digest("i"), Digest(IntSchema))],
            JsonSerializer.SerializeToElement(new { }));
        var catalog = new WorkflowActivationCatalog(new WorkflowActivation(manifest, compiled.Coordinator, bindings));
        var routes = new DurableDispatchRoutes(
            [compiled.Dispatcher],
            [
                new DurableJobRoute(compiled.Digest, compiledJob.Key, "pool_" + prefix, new AllocationLimits { Pool = 4, PerTenant = 4 })
                {
                    Pending = new WorkflowPendingLimits { Pool = 32, PerTenant = 16 },
                },
            ]);

        try
        {
            using var host = Host.CreateDefaultBuilder()
                .ConfigureLogging(l => l.ClearProviders())
                .UseWolverine(opts =>
                {
                    opts.Durability.Mode = DurabilityMode.Solo;
                    opts.Durability.MessageIdentity = MessageIdentity.IdAndDestination;
                    ProcessOpts(opts);
                    opts.Services.AddSingleton(catalog);
                    opts.Services.AddSingleton(routes);
                    opts.Services.AddSingleton<IDurableResultReader>(bindings);
                    opts.Services.AddSingleton(new SupervisorLimits
                    {
                        Budget = "wlv-" + prefix,
                        CpuSlots = 4,
                        ProviderPermits = 4,
                        SpendLimit = 100,
                        LaunchSpend = 1,
                        WaitSlots = 4,
                        ExternalWait = TimeSpan.FromSeconds(15),
                        HeartbeatLease = TimeSpan.FromSeconds(10),
                        ExecutionTimeout = TimeSpan.FromSeconds(10),
                    });
                    opts.Services.AddSingleton(collector);
                    opts.Services.AddWorkflowTerminalMessage(
                        TerminalEventSchema,
                        1,
                        Digest(TerminalEventSchema),
                        (JsonTypeInfo<ExtractedTerminalEvent>)JsonSerializerOptions.Web.GetTypeInfo(typeof(ExtractedTerminalEvent)));

                    var workerHandle = new JobHandle<int, int>(new("wolverine-pkg-proof", "compute", 1), IntSchema, IntSchema);
                    ProcessAddBifrostDurableWorker(compiled, manifest, opts, workerHandle);
                    opts.Services.AddBifrostInProcessWorker();

                    HostActivationCheck[] checks =
                    [
                        MakeCheck(RoleArtifacts.Requirements(compiled.Coordinator)),
                        MakeCheck(RoleArtifacts.Requirements(compiled.Dispatcher)),
                        MakeCheck(RoleArtifacts.Requirements(compiled.Worker)),
                    ];
                    opts.UseBifrostDurableWorkflow(
                        connStr,
                        schemas,
                        checks);
                    opts.UseBifrostStepExecution();
                    opts.AddBifrostWolverineMessaging();

                    opts.PublishMessage<BufferedProbe>().ToLocalQueue("buffered-probe");
                    opts.PublishMessage<ExtractedTerminalEvent>().ToPostgresqlQueue("extracted_events").UseDurableOutbox();
                    opts.Discovery.IncludeType(typeof(ExtractedTerminalEventHandler));
                    opts.ListenToPostgresqlQueue("extracted_events").UseDurableInbox();
                })
                .Build();

            await Assert.That(host.Services.GetRequiredService<ITerminalOutboxEmitter>())
                .IsTypeOf<WolverineTerminalOutboxEmitter>();
            await Assert.That(host.Services.GetRequiredService<IDurableInboxTransaction>())
                .IsTypeOf<WolverineDurableInboxTransaction>();
            await Assert.That(host.Services.GetRequiredService<IDurableTransactionOutbox>())
                .IsTypeOf<WolverineTransactionOutbox>();

            await host.Services.MigrateBifrostWorkflowStorageAsync();
            await host.StartAsync();
            await Assert.That(host.Services.GetRequiredService<PostgresDurableMessageTransport>().IsRunning).IsFalse();

            await using (var scope = host.Services.CreateAsyncScope())
            {
                var coordinator = scope.ServiceProvider.GetRequiredService<DurableCoordinator>();
                var run = new WorkflowRunIdentity("tenant-" + prefix, "run-1", 1, new VersionedKey("emit-flow", 1), compiled.Digest)
                {
                    ActivationId = manifest.Identity,
                };
                using var factsDoc = JsonDocument.Parse(JsonSerializer.Serialize(DateTimeOffset.UtcNow.AddHours(1)));
                var inputs = WorkflowActivationInputs.Capture(DateTimeOffset.UtcNow, factsDoc.RootElement);
                await coordinator.StartAsync(run, JsonSerializer.SerializeToElement(14), inputs);
            }

            var received = await collector.FirstCommitted.Task.WaitAsync(TimeSpan.FromSeconds(15));
            await Assert.That(collector.Received.Count).IsEqualTo(1);
            await Assert.That(received.Scope).IsEqualTo("run-1");
            await Assert.That(received.FinalValue).IsEqualTo(42);
            await Assert.That(received.End).IsEqualTo("done");
            await Assert.That(collector.FirstEnvelope).IsNotNull();
            var original = collector.FirstEnvelope ?? throw new InvalidOperationException("The first delivery did not record its envelope.");
            await Assert.That(original.DeduplicationId).IsEqualTo(received.EmissionId.ToString("N"));
            await using (var relayState = BifrostNpgsqlDataSourceDefaults.CreatePooled(connStr))
            {
                await using var stateCommand = relayState.CreateCommand(
                    "SELECT relay_state FROM bifrost_server.workflow_emission_receipt WHERE service_schema = $1 AND emission_id = $2");
                PgParamBuilder.For(stateCommand.Parameters)
                    .Text(schemas.Documents)
                    .Uuid(received.EmissionId);
                await Assert.That(await stateCommand.ExecuteScalarAsync()).IsEqualTo((object)(short)1);
            }

            var inbox = host.Services.GetRequiredService<IDurableInboxTransaction>();
            var portable = new DurableMessageEnvelope(
                received.EmissionId, new Uri("postgresql://bifrost/test"), ReadOnlyMemory<byte>.Empty, PersistedInInbox: true);
            await Assert.That(inbox.IsValidIncoming(portable)).IsFalse();

            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connStr))
            {
                await VerifyInboxAndOutboxAsync(schemas, original, host, received, inbox, connScope);
            }

            await using (var dupScope = host.Services.CreateAsyncScope())
            {
                await AssertDuplicateDeliveryRejectedAsync(original, collector, received, dupScope);
            }

            await Assert.That(collector.Received.Count).IsEqualTo(1);

            await host.StopAsync();
        }
        finally
        {
            await DropSchemasAsync(connStr, schemas);
        }

        static void ProcessOpts(WolverineOptions opts)
        {
            opts.UseSystemTextJsonForSerialization(stj =>
            {
                stj.PropertyNamingPolicy = JsonNamingPolicy.CamelCase;
                stj.DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.Never;
            });
        }

        static void ProcessAddBifrostDurableWorker(
            CompiledService compiled,
            ActivationManifest manifest,
            WolverineOptions opts,
            JobHandle<int, int> workerHandle)
        {
            opts.Services.AddBifrostDurableWorker(compiled.Worker, manifest, manifest.Workers, JsonSerializerOptions.Web)
                .Bind(workerHandle, static (IServiceProvider _, int input, JobAttemptContext _, CancellationToken _) => ValueTask.FromResult(input * 3));
        }

        static async ValueTask VerifyInboxAndOutboxAsync(
            DurableWorkflowSchemas schemas,
            Envelope original,
            IHost host,
            ExtractedTerminalEvent received,
            IDurableInboxTransaction inbox,
            WorkflowConnectionScope connScope)
        {
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync();
            await using var duplicate = new NpgsqlCommand(
                $"""
                UPDATE {PgIdentifier.Quote(schemas.Messages)}.wolverine_incoming_envelopes
                SET received_at = 'local://other-listener' WHERE id = $1
                """,
                conn,
                tx);
            PgParamBuilder.For(duplicate.Parameters).Uuid(original.Id);
            await Assert.That(await duplicate.ExecuteNonQueryAsync()).IsEqualTo(1);
            duplicate.CommandText = $"""
                INSERT INTO {PgIdentifier.Quote(schemas.Messages)}.wolverine_incoming_envelopes
                SELECT (jsonb_populate_record(i, jsonb_build_object('received_at', $2::text, 'status', 'Incoming'))).*
                FROM {PgIdentifier.Quote(schemas.Messages)}.wolverine_incoming_envelopes i WHERE id = $1
                """;
            PgParamBuilder.For(duplicate.Parameters).Text((original.Destination ?? throw new InvalidOperationException("Expected non-null value.")).ToString());
            await Assert.That(await duplicate.ExecuteNonQueryAsync()).IsEqualTo(1);
            var delivery = new DurableMessageEnvelope(original.Id, original.Destination, NativeEnvelope: original);
            await inbox.MarkHandledAsync(conn, tx, delivery, DateTimeOffset.UtcNow.AddMinutes(5));
            await Assert.ThrowsAsync<DuplicateDurableMessageException>(() =>
                inbox.MarkHandledAsync(conn, tx, delivery, DateTimeOffset.UtcNow.AddMinutes(5)));

            var outbox = host.Services.GetRequiredService<IDurableTransactionOutbox>();
            using var cancelled = new CancellationTokenSource();
            await cancelled.CancelAsync();
            await Assert.ThrowsAsync<OperationCanceledException>(() => outbox.EnlistAsync(tx, cancelled.Token).AsTask());
            var session = await outbox.EnlistAsync(tx);
            await Assert.ThrowsAsync<OperationCanceledException>(() =>
                session.SendAsync(received, cancellationToken: cancelled.Token).AsTask());
            await Assert.ThrowsAsync<OperationCanceledException>(() => session.FlushOutgoingMessagesAsync(cancelled.Token));
            await Assert.ThrowsAsync<InvalidOperationException>(() => session.SendAsync(new BufferedProbe()).AsTask());
            await tx.RollbackAsync();
        }

        static async ValueTask AssertDuplicateDeliveryRejectedAsync(
            Envelope original,
            ExtractedTerminalInboxCollector collector,
            ExtractedTerminalEvent received,
            AsyncServiceScope dupScope)
        {
            var dupTransactions = dupScope.ServiceProvider.GetRequiredService<WorkflowTransactions>();
            await Assert.ThrowsAsync<DuplicateDurableMessageException>(() =>
                ExtractedTerminalEventHandler.Handle(
                    received,
                    original,
                    dupTransactions,
                    collector,
                    CancellationToken.None));
        }
    }

    private static int ProjectInput(int state) => state;

    private static DateTimeOffset ProjectDeadline(int unused)
    {
        _ = unused;
        return DateTimeOffset.UnixEpoch;
    }

    private static int ReduceOutput(int state, int result)
    {
        _ = state;
        return result;
    }

    private static ExtractedTerminalEvent ProjectEvent(int state, CompletionReceipt receipt) =>
        new(receipt.EmissionId, receipt.Scope, receipt.Revision, receipt.End, state);

    private static HostActivationCheck MakeCheck(RoleRequirements req) =>
        new(
            req,
            new HostRegistration(HostExecutionMode.Durable, req.Bindings, req.SchemaIds, req.Header.RequiredCapabilities, req.Resources),
            req.Header.Role,
            req.Header.GraphDigest,
            HostConfigurationSource.CSharp("WolverineDurableMessagingTests.cs", 1),
            req.Header.RoleSchemaVersion);

    private static string Digest(string value) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(value)));

    private static async Task EnsureAllocatorMigratedAsync(NpgsqlDataSource dataSource)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted);
        await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx);
        await FencedCommit.CommitOnceAsync(tx);
    }

    private static async Task CleanupServiceSchemaRowsAsync(NpgsqlDataSource dataSource, string serviceSchema)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var conn = connScope.Connection;
        foreach (var table in new[]
        {
            PgIdentifier.Qualify("bifrost_allocation", "visit_record"),
            PgIdentifier.Qualify("bifrost_allocation", "work_result"),
            PgIdentifier.Qualify("bifrost_allocation", "internal_message"),
            PgIdentifier.Qualify("bifrost_allocation", "handled_message"),
        })
        {
            await using var cmd = new NpgsqlCommand($"DELETE FROM {table} WHERE service_schema = $1", conn);
            PgParamBuilder.For(cmd.Parameters).Text(serviceSchema);
            await cmd.ExecuteNonQueryAsync();
        }
    }

    private static async Task DropSchemasAsync(string connStr, DurableWorkflowSchemas schemas)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connStr);
        var conn = connScope.Connection;
        foreach (string s in new[] { schemas.Documents, schemas.Messages, schemas.Queues })
        {
            await using var cmd = new NpgsqlCommand($"DROP SCHEMA IF EXISTS {PgIdentifier.Quote(s)} CASCADE", conn);
            await cmd.ExecuteNonQueryAsync();
        }

        foreach (var table in new[]
        {
            PgIdentifier.Qualify("bifrost_allocation", "visit_record"),
            PgIdentifier.Qualify("bifrost_allocation", "work_result"),
            PgIdentifier.Qualify("bifrost_allocation", "internal_message"),
            PgIdentifier.Qualify("bifrost_allocation", "handled_message"),
            PgIdentifier.Qualify("bifrost_allocation", "supervisor_budget"),
            PgIdentifier.Qualify("bifrost_allocation", "supervisor_launch"),
        })
        {
            await using var reg = new NpgsqlCommand("SELECT to_regclass($1) IS NOT NULL", conn);
            PgParamBuilder.For(reg.Parameters).Text(table.Sql);
            if (await reg.ExecuteScalarAsync() is not true)
            {
                continue;
            }

            await using var del = new NpgsqlCommand($"DELETE FROM {table} WHERE service_schema = $1", conn);
            PgParamBuilder.For(del.Parameters).Text(schemas.Documents);
            await del.ExecuteNonQueryAsync();
        }
    }

    private sealed class TestBindings(CompiledService service) : IActivatedContinuationBindings, IDurableResultReader
    {
        public string ArtifactDigest { get; } = Digest("test-coordinator");

        public ImmutableArray<ActivationComponent> Bindings { get; } =
            [.. RoleArtifacts.Requirements(service.Coordinator).Bindings.Select(b => new ActivationComponent(b.Id, Digest(b.Id)))];

        public ImmutableArray<ActivationComponent> Readers { get; } =
            [.. RoleArtifacts.Requirements(service.Coordinator).SchemaIds.Select(s => new ActivationComponent(s, Digest(s)))];

        public JsonElement Invoke(BindingReference binding, ReadOnlySpan<JsonElement> args, WorkflowActivationContext context) =>
            binding.Id switch
            {
                "req.id" => args[0],
                "req.dl" => context.Facts,
                "req.red" => args[1],
                "emit.event" => JsonSerializer.SerializeToElement(
                    ProjectEvent(args[0].GetInt32(), args[1].Deserialize<CompletionReceipt>(JsonSerializerOptions.Web) ?? throw new InvalidOperationException("Expected non-null value.")),
                    JsonSerializerOptions.Web),
                _ => throw new InvalidOperationException($"Unexpected binding '{binding.Id}'."),
            };

        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            schema == IntSchema && readerDigest == Digest(IntSchema) && result.TryGetInt32(out _);
    }
}
