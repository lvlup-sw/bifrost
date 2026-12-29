using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Wolverine;
using Wolverine.Postgresql;
using System.Text.Json.Serialization.Metadata;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private const string ChildFixture = "BIFROST_TERMINAL_CRASH_CHILD";
    private static readonly HashSet<string> PatchGrants = [TerminalEmissionProbe.Grant];

    // Each process uses the same persisted cursor, activation and decision. No cooperating transactions survive a kill.
    [Test]
    public async Task TerminalEmissionRecoversAcrossCoordinatorAndCaseProcessDeath()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None);
        var connection = database.ConnectionString;
        var schema = "e" + Guid.NewGuid().ToString("N");
        var digest = Digest("approved candidate bytes");
        var candidate = JsonSerializer.SerializeToElement(digest);
        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "maintainer", true, PatchGrants);
        WorkflowRunDocument open;
        await using (var producer = await StartEmissionFixtureAsync(schema, connection: connection))
        {
            var run = producer.NewRun() with { Workflow = new("repair-finding", 7) };
            await producer.Coordinator.StartAsync(run, candidate, Inputs(DateTimeOffset.UtcNow));
            open = (await producer.ReadRunAsync(run))!;
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => producer.Coordinator.DecideApprovalAsync(
                open.Run, open.CursorId!.Value, decision with { Grants = new HashSet<string>() }));
            producer.Fault.Cut(ExecutionTransaction.Resume);
            await Assert.ThrowsAsync<FixtureFault>(() => producer.Coordinator.DecideApprovalAsync(open.Run, open.CursorId!.Value, decision));
            await Assert.That((await producer.ReadRunAsync(run))!.Revision).IsEqualTo(1L);
        }

        var crash = new CrashRequest(schema, open.Run, open.CursorId!.Value, decision.Id,
            TerminalEmissionProbe.EmissionId(open with { Revision = 2 }, TerminalEmissionProbe.PatchEnd), "");
        foreach (var cut in new[] { "BeforeCommit", "AfterCommit" })
        {
            await CrashAtAsync(crash with { Cut = cut }, connection);
            bool committed = cut == "AfterCommit";
            await Assert.That(await CountEmissionReceiptsAsync()).IsEqualTo(committed ? 1L : 0L);
            await Assert.That(await CountEmissionReceiptsAsync(relayed: false)).IsEqualTo(committed ? 1L : 0L);
            await Assert.That(await CountKernelApprovalAsync()).IsEqualTo(committed ? 1L : 0L);
            await Assert.That(await CountKernelRunAsync()).IsEqualTo(committed ? 1L : 0L);
            await Assert.That(await OutgoingAsync(new ProbePatchAuthorized(default, open.Run, 0, "", default, default, "", "", "")))
                .IsEqualTo(0L);
        }

        await CrashAtAsync(crash with { Cut = "case-commit" }, connection);
        await Assert.That(await CountEmissionReceiptsAsync(relayed: true)).IsEqualTo(1L);
        await Assert.That(await CountProbeAsync(nameof(ProbePublicationIntent))).IsEqualTo(1L);
        await Assert.That(await CountProbeAsync(nameof(ProbeCase))).IsEqualTo(1L);
        await Assert.That(await CountProbeAsync(nameof(ProbePublisherDelivery))).IsEqualTo(0L);
        await Assert.That(await OutgoingAsync(new ProbePublishPatch(crash.Emission))).IsEqualTo(1L);

        await using var restored = await database.CloneAsync();
        connection = restored.ConnectionString;
        await using var restarted = await StartEmissionFixtureAsync(schema, consume: true, connection: connection);
        var winner = await restarted.Coordinator.DecideApprovalAsync(open.Run, crash.Cursor, decision);
        await Assert.That(winner.Receipt!.DecisionId).IsEqualTo(crash.Decision);
        var receipt = (await SqlDeliveryAndEmissionStore.LoadEmissionAsync(restarted.Documents, crash.Emission))!;
        var message = JsonSerializer.Deserialize<ProbePatchAuthorized>(receipt.Payload, JsonSerializerOptions.Web)!;
        await Assert.That(message).IsEqualTo(new ProbePatchAuthorized(crash.Emission, open.Run, 2, TerminalEmissionProbe.PatchEnd,
            crash.Cursor, crash.Decision, decision.Actor, TerminalEmissionProbe.Grant, digest));
        await Assert.That(receipt.PayloadDigest).IsEqualTo(Digest(receipt.Payload));
        using var scope = restarted.OpenEffectScope();
        var bus = scope.ServiceProvider.GetRequiredService<IMessageBus>();
        await Assert.ThrowsAsync<InvalidDataException>(() => TerminalProbeCaseHandler.ConsumeAsync(
            message with { Candidate = Digest("different candidate") }, null, scope.ServiceProvider.GetRequiredService<WorkflowTransactions>(), default));
        await bus.SendAsync(message);
        await bus.SendAsync(message);
        var messageType = new Envelope(message).MessageType!;
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async _ =>
                await CountEnvelopesAsync(messageType, incoming: true) >= 3 &&
                await CountProbeAsync(nameof(ProbePublisherDelivery)) > 0,
            TestTiming.Deadline(TimeSpan.FromSeconds(60)),
            timeout.Token);

        await Assert.That(await CountEmissionReceiptsAsync()).IsEqualTo(1L);
        await Assert.That(await CountProbeAsync(nameof(ProbePublicationIntent))).IsEqualTo(1L);
        await Assert.That(await CountProbeAsync(nameof(ProbePublisherDelivery))).IsEqualTo(1L);
        await using (var probeConnScope = await WorkflowConnectionScope.OpenAsync(restarted.Database))
        {
            var probeConn = probeConnScope.Connection;
            var intent = await TerminalProbeStore.LoadAsync<ProbePublicationIntent>(probeConn, null, restarted.Documents.SchemaName, crash.Emission, default);
            await Assert.That(intent!.Candidate).IsEqualTo(digest);
        }

        var relayed = (await TerminalProbeStore.ListAsync<ProbeCaseDelivery>(restarted.Database, restarted.Documents.SchemaName, default))
            .Where(delivery => delivery.DeduplicationId is not null).ToArray();
        await Assert.That(relayed.Length).IsGreaterThanOrEqualTo(1);
        await Assert.That(relayed.Select(delivery => delivery.DeduplicationId!).Distinct()).IsEquivalentTo([crash.Emission.ToString("N")]);
        await Assert.That(relayed.Select(delivery => delivery.EmissionId).Distinct()).IsEquivalentTo([crash.Emission]);

        Task<long> OutgoingAsync(object payload) => CountEnvelopesAsync(new Envelope(payload).MessageType!, incoming: false);

        async Task<long> CountEmissionReceiptsAsync(bool? relayed = null)
        {
            await using var inspect = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            const string CountReceipts = "SELECT count(*) FROM bifrost_server.workflow_emission_receipt WHERE service_schema = $1";
            await using var command = inspect.CreateCommand(relayed switch
            {
                true => CountReceipts + " AND relay_state = 1",
                false => CountReceipts + " AND relay_state = 0 AND relay_attempts = 0",
                null => CountReceipts,
            });
            PgParamBuilder.For(command.Parameters).Text(schema + "doc");
            return (long)(await command.ExecuteScalarAsync())!;
        }

        async Task<long> CountKernelApprovalAsync()
        {
            await using var inspect = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            await using var command = inspect.CreateCommand(
                "SELECT count(*) FROM bifrost_server.workflow_approval WHERE tenant = $1 AND scope = $2 AND decision_id IS NOT NULL");
            PgParamBuilder.For(command.Parameters)
                .Text(open.Run.Tenant)
                .Text(open.Run.Scope);
            return (long)(await command.ExecuteScalarAsync())!;
        }

        async Task<long> CountKernelRunAsync()
        {
            await using var inspect = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            await using var command = inspect.CreateCommand(
                "SELECT count(*) FROM bifrost_server.workflow_run WHERE service_schema = $1 AND revision = 2");
            PgParamBuilder.For(command.Parameters).Text(schema + "doc");
            return (long)(await command.ExecuteScalarAsync())!;
        }

        async Task<long> CountProbeAsync(string kind)
        {
            await using var inspect = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            await using var command = inspect.CreateCommand(
                $"""SELECT count(*) FROM {PgIdentifier.Quote(schema + "doc")}.terminal_probe_record WHERE kind = $1""");
            PgParamBuilder.For(command.Parameters).Text(kind);
            return (long)(await command.ExecuteScalarAsync())!;
        }

        async Task<long> CountEnvelopesAsync(string messageType, bool incoming)
        {
            await using var inspect = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var messages = PgIdentifier.Quote(schema + "msg");
            await using var command = inspect.CreateCommand(incoming
                ? $"SELECT count(*) FROM {messages}.wolverine_incoming_envelopes WHERE status = 'Handled' AND message_type = $1"
                : $"SELECT count(*) FROM {messages}.wolverine_outgoing_envelopes WHERE message_type = $1");
            PgParamBuilder.For(command.Parameters).Text(messageType);
            return (long)(await command.ExecuteScalarAsync())!;
        }
    }

    [Test]
    public async Task FormatTwoCoordinatorDrainsAFormatOneApprovalOnItsPinnedActivation()
    {
        var graph = CompileEmissionProbe(null, false).Graph;
        var plain = graph with
        {
            FormatVersion = 1,
            RoleContracts = [],
            Workflows = [.. graph.Workflows.Select(flow => flow with { Nodes = [.. flow.Nodes.Select(node => node with { Emit = null })] })],
        };
        var schema = "e" + Guid.NewGuid().ToString("N");
        WorkflowActivation retained;
        WorkflowRunDocument parked;
        await using (var original = await Fixture.StartAsync(service: ServiceCompiler.Compile(plain).Service ?? throw new InvalidOperationException("Expected non-null value."), providerSchema: schema))
        {
            using var scope = original.OpenEffectScope();
            retained = scope.ServiceProvider.GetRequiredService<WorkflowActivationCatalog>().Current;
            var run = original.NewRun() with { Workflow = new("repair-finding", 7) };
            await original.Coordinator.StartAsync(run, JsonSerializer.SerializeToElement(Digest("old candidate")), Inputs(DateTimeOffset.UtcNow));
            parked = (await original.ReadRunAsync(run)) ?? throw new InvalidOperationException("Expected non-null value.");
        }

        await using var upgraded = await StartEmissionFixtureAsync(schema, retained: retained);
        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "maintainer", true, PatchGrants);
        var result = await upgraded.Coordinator.DecideApprovalAsync(parked.Run, parked.CursorId ?? throw new InvalidOperationException("Expected non-null value."), decision);
        var finished = (await upgraded.ReadRunAsync(parked.Run)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That((result.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).DecisionId).IsEqualTo(decision.Id);
        await Assert.That(finished.Run.ActivationId).IsEqualTo(retained.Manifest.Identity);
        await Assert.That(finished.NextNode).IsNull();
        await Assert.That(finished.Revision).IsEqualTo(2L);
        await Assert.That(await SqlDeliveryAndEmissionStore.CountEmissionsAsync(upgraded.Documents)).IsEqualTo(0);
    }

    /// <summary>
    /// The decision commits with its receipt, and no emitter code runs in that transaction (DR-8). The relay then finds that
    /// the transport serializer differs from the pinned codec: it sends no envelope, and the receipt stays a relay duty.
    /// </summary>
    [Test]
    public async Task ATransportCodecMismatchSendsNoEnvelopeAndKeepsTheReceiptUnsent()
    {
        var schema = "e" + Guid.NewGuid().ToString("N");
        await using var fixture = await StartEmissionFixtureAsync(schema, incompatibleCodec: true);
        var run = fixture.NewRun() with { Workflow = new("repair-finding", 7) };
        await fixture.Coordinator.StartAsync(run, JsonSerializer.SerializeToElement(Digest("candidate")), Inputs(DateTimeOffset.UtcNow));
        var open = (await fixture.ReadRunAsync(run))!;
        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "maintainer", true, PatchGrants);
        await fixture.Coordinator.DecideApprovalAsync(open.Run, open.CursorId!.Value, decision);
        using var scope = fixture.OpenEffectScope();
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        await scope.ServiceProvider.GetRequiredService<DurableTerminalMessages>().Relay.DrainAsync(timeout.Token);
        await Assert.That((await ReadApprovalAsync(fixture, open.CursorId!.Value))!.DecisionId).IsEqualTo(decision.Id);
        await Assert.That(await SqlDeliveryAndEmissionStore.CountEmissionsAsync(fixture.Documents)).IsEqualTo(1);
        var pending = await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM bifrost_server.workflow_emission_receipt WHERE service_schema = $1 AND relay_state = 0 AND relay_attempts >= 1",
            schema + "doc");
        await Assert.That((long)pending!).IsEqualTo(1L);
        var outgoing = await fixture.ExecuteEffectFixtureSqlAsync($"SELECT count(*) FROM {schema}msg.wolverine_outgoing_envelopes");
        await Assert.That((long)outgoing!).IsEqualTo(0L);
    }

    [Test]
    [RequiresTerminalCrashDriver]
    [Bifrost.Conventions.LockWaitTimingControl]
    public async Task TerminalEmissionCrashChild()
    {
        var request = JsonSerializer.Deserialize<CrashRequest>(Environment.GetEnvironmentVariable(ChildFixture) ?? throw new InvalidOperationException("Expected non-null value.")) ?? throw new InvalidOperationException("Expected non-null value.");
        bool consumer = request.Cut == "case-commit";
        var checkpoint = new KillProcessAt(request);
        await using var fixture = await StartEmissionFixtureAsync(request.Schema, consumer, checkpoint);
        if (consumer)
        {
            await Task.Delay(TimeSpan.FromSeconds(60));
        }
        else
        {
            using var scope = fixture.OpenEffectScope();
            await scope.ServiceProvider.GetRequiredService<DurableTerminalMessages>().Relay.StopAsync();
            await fixture.Coordinator.DecideApprovalAsync(request.Run, request.Cursor,
                new(request.Decision, "maintainer", true, PatchGrants));
        }

        throw new InvalidOperationException($"The child missed {request.Cut}.");
    }

    private static async Task<Fixture> StartEmissionFixtureAsync(string schema, bool consume = false, ITransactionObserver? observer = null,
        bool route = true, TimeSpan? deadline = null, string? connection = null, bool projection = true, bool spendFirst = false, WorkflowActivation? retained = null, bool incompatibleCodec = false, bool history = false)
    {
        var fixture = await Fixture.StartAsync(connectionString: connection, retained: retained, coordinatorArtifact: TerminalEmissionProbe.ArtifactDigest,
            configureProducer: history ? services => services.AddWorkflowHistory() : null,
            service: CompileEmissionProbe(deadline, spendFirst), providerSchema: schema, transactionObserver: observer,
            configureHost: options =>
            {
                options.Durability.Mode = DurabilityMode.Solo;
                UseTerminalJson(options);
                if (incompatibleCodec)
                {
                    options.UseSystemTextJsonForSerialization(json => json.PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower);
                }

                if (projection)
                {
                    AddTerminalCodec<ProbePatchAuthorized>(options, TerminalEmissionProbe.PatchSchema);
                }

                AddTerminalCodec<ProbeRepairClosed>(options, TerminalEmissionProbe.ClosedSchema);
                if (route)
                {
                    options.PublishMessage<ProbePatchAuthorized>().ToPostgresqlQueue("patch_case").UseDurableOutbox();
                }

                options.PublishMessage<ProbeRepairClosed>().ToPostgresqlQueue("repair_closed").UseDurableOutbox();
                options.PublishMessage<ProbePublishPatch>().ToPostgresqlQueue("publisher").UseDurableOutbox();
                if (!consume)
                {
                    return;
                }

                options.Discovery.IncludeType(typeof(TerminalProbeCaseHandler));
                options.Discovery.IncludeType(typeof(TerminalProbePublisherHandler));
                options.ListenToPostgresqlQueue("patch_case").UseDurableInbox();
                options.ListenToPostgresqlQueue("publisher").UseDurableInbox();
            });
        await using var connScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
        var conn = connScope.Connection;
        await TerminalProbeStore.EnsureTableAsync(conn, null, fixture.Documents.SchemaName, default);
        return fixture;
    }

    private static void AddTerminalCodec<T>(WolverineOptions options, string schema) where T : class, IWorkflowTerminalMessage =>
        options.Services.AddWorkflowTerminalMessage(schema, 1, Digest(schema), (JsonTypeInfo<T>)JsonSerializerOptions.Web.GetTypeInfo(typeof(T)));

    private static void UseTerminalJson(WolverineOptions options) =>
        options.UseSystemTextJsonForSerialization(json =>
        {
            json.PropertyNamingPolicy = JsonNamingPolicy.CamelCase;
            json.DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.Never;
        });

    private static CompiledService CompileEmissionProbe(TimeSpan? deadline, bool spendFirst)
    {
        var service = Service.Create("pr-assurance");
        var number = new Schema<int>(Schema);
        var pool = service.Pool("logical");
        service.Job("execute", 1, number, number).In(pool).Handler("durable.execute");
        var repair = service.Workflow("repair-finding", 7, new Schema<string>("assurance.candidate-digest.v1"));
        if (spendFirst)
        {
            repair.Approval(TerminalEmissionProbe.SpendGate, TerminalEmissionProbe.SpendGrant,
                TerminalEmissionProbe.PatchGate, TerminalEmissionProbe.ClosedEnd);
        }

        repair.Approval(TerminalEmissionProbe.PatchGate, TerminalEmissionProbe.Grant, TerminalEmissionProbe.PatchEnd,
                TerminalEmissionProbe.ClosedEnd, deadline.HasValue ? policy => policy.Timeout(deadline.Value) : null)
            .End(TerminalEmissionProbe.PatchEnd, "probe.authorize", new Schema<ProbePatchAuthorized>(TerminalEmissionProbe.PatchSchema), 1, TerminalEmissionProbe.Authorize)
            .End(TerminalEmissionProbe.ClosedEnd, "probe.close", new Schema<ProbeRepairClosed>(TerminalEmissionProbe.ClosedSchema), 1, TerminalEmissionProbe.Close);
        var result = ServiceCompiler.Compile(service.Build());
        return result.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, result.Diagnostics));
    }

    private sealed record CrashRequest(string Schema, WorkflowRunIdentity Run, Guid Cursor, Guid Decision, Guid Emission, string Cut);

    private static async Task CrashAtAsync(CrashRequest request, string connection)
    {
        var start = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        start.ArgumentList.Add(typeof(WorkflowCoordinatorTests).Assembly.Location);
        start.ArgumentList.Add("--treenode-filter");
        start.ArgumentList.Add("/*/*/WorkflowCoordinatorTests/TerminalEmissionCrashChild");
        start.Environment[ChildFixture] = JsonSerializer.Serialize(request);
        start.Environment[ConnectionVariable] = connection;
        using var child = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
        var output = child.StandardOutput.ReadToEndAsync();
        var errors = child.StandardError.ReadToEndAsync();
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(90)));
        try
        {
            await child.WaitForExitAsync(timeout.Token);
        }
        finally
        {
            if (!child.HasExited)
            {
                child.Kill(entireProcessTree: true);
                await child.WaitForExitAsync();
            }
        }

        string log = await output + await errors;
        if (child.ExitCode == 0 || !log.Contains($"BIFROST-KILL {request.Emission:N} {request.Cut}", StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"Process did not die at {request.Cut} (exit {child.ExitCode}). {log}");
        }
    }

    private sealed class KillProcessAt(CrashRequest request) : ITransactionObserver
    {
        public ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
        {
            bool consumer = request.Cut == "case-commit";
            if (checkpoint.Transaction == ExecutionTransaction.Resume &&
                checkpoint.InvocationId == (consumer ? request.Emission : request.Cursor).ToString("N") &&
                (checkpoint.Write ?? checkpoint.Moment.ToString()) == (consumer ? "AfterCommit" : request.Cut))
            {
                using var diagnostics = Console.OpenStandardError();
                diagnostics.Write(Encoding.UTF8.GetBytes($"BIFROST-KILL {request.Emission:N} {request.Cut}\n"));
                diagnostics.Flush();
                using var self = Process.GetCurrentProcess();
                self.Kill();
                self.WaitForExit();
            }

            return ValueTask.CompletedTask;
        }
    }

    internal sealed class RequiresTerminalCrashDriverAttribute() : SkipAttribute("Runs inside the terminal crash driver.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrEmpty(Environment.GetEnvironmentVariable(ChildFixture)));
    }
}
