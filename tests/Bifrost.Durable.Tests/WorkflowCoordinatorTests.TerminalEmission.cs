using System.Diagnostics;
using System.Text;
using System.Text.Json;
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
        KernelRunSnapshot open;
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
            foreach (var write in new[] { "approval-decision", "terminal-receipt", "checkpoint" })
            {
                await using var source = NpgsqlDataSource.Create(connection);
                await SetTerminalCutAsync(source, write, fail: true);
                try
                {
                    var fault = await Assert.ThrowsAsync<PostgresException>(() => producer.Coordinator.DecideApprovalAsync(open.Run, open.CursorId!.Value, decision));
                    await Assert.That(fault!.MessageText).IsEqualTo(write);
                    await Assert.That((await producer.ReadRunAsync(run))!.Revision).IsEqualTo(1L);
                    await Assert.That(await CountEmissionReceiptsAsync()).IsEqualTo(0L);
                }
                finally
                {
                    await SetTerminalCutAsync(source, write, clear: true);
                }
            }
        }

        var crash = new CrashRequest(schema, open.Run, open.CursorId!.Value, decision.Id,
            TerminalEmissionProbe.EmissionId(open with { Revision = 2 }, TerminalEmissionProbe.PatchEnd), "");
        foreach (var cut in new[] { "approval-decision", "terminal-receipt", "checkpoint", "BeforeCommit", "AfterCommit" })
        {
            await CrashAtAsync(crash with { Cut = cut }, connection);
            bool committed = cut == "AfterCommit";
            await Assert.That(await CountEmissionReceiptsAsync()).IsEqualTo(committed ? 1L : 0L);
            await Assert.That(await CountEmissionReceiptsAsync("relay_state = 0 AND relay_attempts = 0")).IsEqualTo(committed ? 1L : 0L);
            await Assert.That(await CountStoredAsync("approval", "decision_id IS NOT NULL")).IsEqualTo(committed ? 1L : 0L);
            await Assert.That(await CountStoredAsync("run", "revision = 2")).IsEqualTo(committed ? 1L : 0L);
            await Assert.That(await OutgoingAsync(new ProbePatchAuthorized(default, open.Run, 0, "", default, default, "", "", "")))
                .IsEqualTo(0L);
        }

        await CrashAtAsync(crash with { Cut = "case-commit" }, connection);
        await Assert.That(await CountEmissionReceiptsAsync("relay_state = 1")).IsEqualTo(1L);
        await Assert.That(await CountStoredAsync("custom:" + typeof(ProbePublicationIntent).FullName)).IsEqualTo(1L);
        await Assert.That(await CountStoredAsync("custom:" + typeof(ProbeCase).FullName)).IsEqualTo(1L);
        await Assert.That(await CountStoredAsync("custom:" + typeof(ProbePublisherDelivery).FullName)).IsEqualTo(0L);
        await Assert.That(await OutgoingAsync(new ProbePublishPatch(crash.Emission))).IsEqualTo(1L);

        await using var restored = await database.CloneAsync();
        connection = restored.ConnectionString;
        await using var restarted = await StartEmissionFixtureAsync(schema, consume: true, connection: connection);
        var winner = await restarted.Coordinator.DecideApprovalAsync(open.Run, crash.Cursor, decision);
        await Assert.That(winner.Receipt!.DecisionId).IsEqualTo(crash.Decision);
        await using var documents = restarted.Documents.QuerySession();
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
        while (await CountAsync("msg.wolverine_incoming_envelopes", "status = 'Handled' AND message_type = $1", messageType) < 3 ||
               await CountStoredAsync("custom:" + typeof(ProbePublisherDelivery).FullName) == 0)
        {
            await Task.Delay(50, timeout.Token);
        }

        await Assert.That(await CountEmissionReceiptsAsync()).IsEqualTo(1L);
        await Assert.That(await CountStoredAsync("custom:" + typeof(ProbePublicationIntent).FullName)).IsEqualTo(1L);
        await Assert.That(await CountStoredAsync("custom:" + typeof(ProbePublisherDelivery).FullName)).IsEqualTo(1L);
        await Assert.That((await documents.LoadAsync<ProbePublicationIntent>(crash.Emission))!.Candidate).IsEqualTo(digest);
        var relayed = (await documents.Query<ProbeCaseDelivery>().ToListAsync())
            .Where(delivery => delivery.DeduplicationId is not null).ToArray();
        await Assert.That(relayed.Length).IsGreaterThanOrEqualTo(1);
        await Assert.That(relayed.Select(delivery => delivery.DeduplicationId!).Distinct()).IsEquivalentTo([crash.Emission.ToString("N")]);
        await Assert.That(relayed.Select(delivery => delivery.EmissionId).Distinct()).IsEquivalentTo([crash.Emission]);

        Task<long> OutgoingAsync(object payload) => CountAsync("msg.wolverine_outgoing_envelopes", "message_type = $1",
            new Envelope(payload).MessageType!);

        async Task<long> CountEmissionReceiptsAsync(string predicate = "TRUE")
        {
            await using var inspect = NpgsqlDataSource.Create(connection);
            await using var command = inspect.CreateCommand(
                $"SELECT count(*) FROM bifrost_server.workflow_emission_receipt WHERE service_schema = $1 AND ({predicate})");
            command.Parameters.AddWithValue(schema + "doc");
            return (long)(await command.ExecuteScalarAsync())!;
        }

        async Task<long> CountStoredAsync(string kind, string predicate = "TRUE")
        {
            await using var inspect = NpgsqlDataSource.Create(connection);
            string sql = kind switch
            {
                "approval" => $"SELECT count(*) FROM bifrost_server.workflow_approval WHERE service_schema = $1 AND ({predicate})",
                "run" => $"SELECT count(*) FROM bifrost_server.workflow_run WHERE service_schema = $1 AND ({predicate})",
                _ => "SELECT count(*) FROM bifrost_allocation.application_record WHERE service_schema = $1 AND record_kind = $2",
            };
            await using var command = inspect.CreateCommand(sql);
            command.Parameters.AddWithValue(schema + "doc");
            if (kind.StartsWith("custom:", StringComparison.Ordinal))
            {
                command.Parameters.AddWithValue(kind);
            }

            return (long)(await command.ExecuteScalarAsync())!;
        }

        async Task<long> CountAsync(string table, string predicate = "TRUE", params object[] arguments)
        {
            await using var inspect = NpgsqlDataSource.Create(connection);
            await using var command = inspect.CreateCommand($"SELECT count(*) FROM {schema}{table} WHERE {predicate}");
            foreach (var argument in arguments)
            {
                command.Parameters.AddWithValue(argument);
            }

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
        KernelRunSnapshot parked;
        await using (var original = await Fixture.StartAsync(service: ServiceCompiler.Compile(plain).Service!, providerSchema: schema))
        {
            using var scope = original.OpenEffectScope();
            retained = scope.ServiceProvider.GetRequiredService<WorkflowActivationCatalog>().Current;
            var run = original.NewRun() with { Workflow = new("repair-finding", 7) };
            await original.Coordinator.StartAsync(run, JsonSerializer.SerializeToElement(Digest("old candidate")), Inputs(DateTimeOffset.UtcNow));
            parked = (await original.ReadRunAsync(run))!;
        }

        await using var upgraded = await StartEmissionFixtureAsync(schema, retained: retained);
        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "maintainer", true, PatchGrants);
        var result = await upgraded.Coordinator.DecideApprovalAsync(parked.Run, parked.CursorId!.Value, decision);
        var finished = (await upgraded.ReadRunAsync(parked.Run))!;
        await Assert.That(result.Receipt!.DecisionId).IsEqualTo(decision.Id);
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
    public async Task TerminalEmissionCrashChild()
    {
        var request = JsonSerializer.Deserialize<CrashRequest>(Environment.GetEnvironmentVariable(ChildFixture)!)!;
        bool consumer = request.Cut == "case-commit";
        var checkpoint = new KillProcessAt(request);
        await using var fixture = await StartEmissionFixtureAsync(request.Schema, consumer, checkpoint);
        if (consumer)
        {
            await Task.Delay(TimeSpan.FromSeconds(60));
        }
        else
        {
            if (request.Cut is "approval-decision" or "terminal-receipt" or "checkpoint")
            {
                await SetTerminalCutAsync(fixture.Database, request.Cut);
            }

            await fixture.Coordinator.DecideApprovalAsync(request.Run, request.Cursor,
                new(request.Decision, "maintainer", true, PatchGrants));
        }

        throw new InvalidOperationException($"The child missed {request.Cut}.");
    }

    private static Task<Fixture> StartEmissionFixtureAsync(string schema, bool consume = false, ITransactionObserver? observer = null,
        bool route = true, TimeSpan? deadline = null, string? connection = null, bool projection = true, bool spendFirst = false, WorkflowActivation? retained = null, bool incompatibleCodec = false, bool history = false) =>
        Fixture.StartAsync(connectionString: connection, retained: retained, coordinatorArtifact: TerminalEmissionProbe.ArtifactDigest,
            configureProducer: history ? services => services.AddWorkflowHistory() : null,
            service: CompileEmissionProbe(deadline, spendFirst), providerSchema: schema, transactionObserver: observer,
            configureDocuments: store =>
            {
                store.RegisterTestRecord<ProbePublicationIntent>(static x => x.Id.ToString("N"));
                store.RegisterTestRecord<ProbeCase>(static x => x.Id.ToString("N"));
                store.RegisterTestRecord<ProbePublisherDelivery>(static x => x.Id.ToString("N"));
                store.RegisterTestRecord<ProbeCaseDelivery>(static x => x.Id.ToString("N"));
            },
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
                if (consume)
                {
                    options.Discovery.IncludeType(typeof(TerminalProbeCaseHandler));
                    options.Discovery.IncludeType(typeof(TerminalProbePublisherHandler));
                    options.ListenToPostgresqlQueue("patch_case").UseDurableInbox();
                    options.ListenToPostgresqlQueue("publisher").UseDurableInbox();
                }
            });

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

    private static async Task SetTerminalCutAsync(NpgsqlDataSource source, string cut, bool fail = false, bool clear = false)
    {
        var (operation, table) = cut switch
        {
            "approval-decision" => ("UPDATE OF decision_id", "workflow_approval"),
            "terminal-receipt" => ("INSERT", "workflow_emission_receipt"),
            "checkpoint" => ("INSERT", "workflow_checkpoint"),
            _ => throw new ArgumentOutOfRangeException(nameof(cut)),
        };
        string action = fail ? $"RAISE EXCEPTION '{cut}'" : "PERFORM pg_advisory_xact_lock(75611, 147)";
        string sql = clear
            ? $"DROP TRIGGER IF EXISTS terminal_cut ON bifrost_server.{table}; DROP FUNCTION IF EXISTS bifrost_server.stop_at_cut()"
            : $"""
              CREATE FUNCTION bifrost_server.stop_at_cut() RETURNS trigger LANGUAGE plpgsql AS $cut$
              BEGIN
                  {action};
                  RETURN NULL;
              END
              $cut$;
              CREATE TRIGGER terminal_cut AFTER {operation} ON bifrost_server.{table}
                  FOR EACH ROW EXECUTE FUNCTION bifrost_server.stop_at_cut();
              """;
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task CrashAtAsync(CrashRequest request, string connection)
    {
        var start = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        start.ArgumentList.Add(typeof(WorkflowCoordinatorTests).Assembly.Location);
        start.ArgumentList.Add("--treenode-filter");
        start.ArgumentList.Add("/*/*/WorkflowCoordinatorTests/TerminalEmissionCrashChild");
        start.Environment[ChildFixture] = JsonSerializer.Serialize(request);
        start.Environment[ConnectionVariable] = connection;
        bool killed = false;
        bool inside = request.Cut is "approval-decision" or "terminal-receipt" or "checkpoint";
        await using var source = NpgsqlDataSource.Create(connection);
        await using var blocker = await source.OpenConnectionAsync();
        await using var tx = await blocker.BeginTransactionAsync();
        if (inside)
        {
            await using var hold = new NpgsqlCommand("SELECT pg_advisory_xact_lock(75611, 147)", blocker, tx);
            await hold.ExecuteNonQueryAsync();
        }

        using var child = Process.Start(start)!;
        var output = child.StandardOutput.ReadToEndAsync();
        var errors = child.StandardError.ReadToEndAsync();
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(90)));
        try
        {
            if (inside)
            {
                await using var probe = source.CreateCommand(
                    "SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid))");
                probe.Parameters.AddWithValue(blocker.ProcessID);
                while (!child.HasExited)
                {
                    if (await probe.ExecuteScalarAsync(timeout.Token) is int pid)
                    {
                        child.Kill(entireProcessTree: true);
                        killed = true;
                        await using var terminate = source.CreateCommand("SELECT pg_terminate_backend($1, 5000)");
                        terminate.Parameters.AddWithValue(pid);
                        await Assert.That((bool)(await terminate.ExecuteScalarAsync(timeout.Token))!).IsTrue();
                        break;
                    }

                    await Task.Delay(20, timeout.Token);
                }
            }

            await child.WaitForExitAsync(timeout.Token);
        }
        finally
        {
            if (!child.HasExited)
            {
                child.Kill(entireProcessTree: true);
                await child.WaitForExitAsync();
            }

            await tx.RollbackAsync();
            if (inside)
            {
                await SetTerminalCutAsync(source, request.Cut, clear: true);
            }
        }

        string log = await output + await errors;
        if (child.ExitCode == 0 || !(inside ? killed : log.Contains($"BIFROST-KILL {request.Emission:N} {request.Cut}", StringComparison.Ordinal)))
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
