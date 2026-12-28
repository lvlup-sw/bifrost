using System.Collections.Immutable;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task TerminalEmissionReconcilesAnUnansweredPostgresCommit()
    {
        var prefix = "e" + Guid.NewGuid().ToString("N");
        await using var fixture = await StartEmissionFixtureAsync(prefix);
        var run = fixture.NewRun() with { Workflow = new("repair-finding", 7) };
        await fixture.Coordinator.StartAsync(run, JsonSerializer.SerializeToElement(Digest("patch")), Inputs(DateTimeOffset.UtcNow));
        var open = (await fixture.ReadRunAsync(run)) ?? throw new InvalidOperationException("Expected non-null value.");
        var cursor = open.CursorId ?? throw new InvalidOperationException("Expected non-null value.");
        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "maintainer", true, PatchGrants);
        using var scope = fixture.OpenEffectScope();
        var services = scope.ServiceProvider;
        var catalog = services.GetRequiredService<WorkflowActivationCatalog>();

        var database = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable));
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(25)));
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var cut = new DropCommitReply(cursor);
        var relay = cut.RelayAsync(listener, database.Host ?? throw new InvalidOperationException("Expected non-null value."), database.Port, timeout.Token);
        database.Host = IPAddress.Loopback.ToString();
        database.Port = ((IPEndPoint)listener.LocalEndpoint).Port;
        database.Pooling = false;
        await using var proxied = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var transactions = new WorkflowTransactions(proxied, fixture.Documents, new WithoutThePoolKernel(services),
            NullLogger<WorkflowTransactions>.Instance, observer: cut);
        var uncertain = new DurableCoordinator(transactions, services.GetRequiredService<PostgresAllocator>(), catalog,
            services.GetRequiredService<DurableDispatchRoutes>());
        var failure = await Assert.ThrowsAsync<WorkflowCommitUncertainException>(() =>
            uncertain.DecideApprovalAsync(open.Run, cursor, decision, timeout.Token));
        await relay;
        await Assert.That(failure!.InvocationId).IsEqualTo(cursor);

        await Assert.That(TestValue.Required(await fixture.ReadRunAsync(run)).Revision).IsEqualTo(2L);
        await Assert.That(((await ReadApprovalAsync(fixture, cursor)) ?? throw new InvalidOperationException("Expected non-null value.")).DecisionId).IsEqualTo(decision.Id);
        var recovered = await TerminalEmissionProbe.RecoverPatchAsync(services.GetRequiredService<WorkflowTransactions>(), open.Run, cursor,
            decision.Id, timeout.Token);
        await Assert.That(recovered.Candidate).IsEqualTo(Digest("patch"));
        var retry = await fixture.Coordinator.DecideApprovalAsync(open.Run, cursor, decision);
        await Assert.That((retry.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).DecisionId).IsEqualTo(decision.Id);
        var saved = TestValue.Required(await fixture.ReadRunAsync(run));
        await Assert.That(saved.Revision).IsEqualTo(2L);
        var receipt = (await SqlDeliveryAndEmissionStore.ListEmissionsAsync(fixture.Documents)).Single();
        await Assert.That(receipt.Id).IsEqualTo(TerminalEmissionProbe.EmissionId(saved, TerminalEmissionProbe.PatchEnd));
        var completion = receipt.Completion;
        var component = new RecoveryComponentRequirement(completion.Tenant, RecoveryReferenceKind.SchemaReader,
            $"{completion.ActivationId}:coordinatorReaders:{receipt.Schema}", receipt.CodecDigest);
        var schemas = ImmutableHashSet.CreateBuilder<string>();
        await using var snapshotConnectionScope = await WorkflowConnectionScope.OpenAsync(services.GetRequiredService<WorkflowTransactions>().DataSource);
        var snapshotConnection = snapshotConnectionScope.Connection;
        await using var snapshot = await snapshotConnection.BeginTransactionAsync();
        var schema = prefix + "doc";
        await RecoveryPostgresSnapshot.ReadTerminalSchemasAsync(snapshot, schema, [component], schemas, timeout.Token);
        await Assert.That(schemas.Single()).IsEqualTo(receipt.Schema);
        await Assert.ThrowsAsync<RecoveryAssemblyFailure>(() => RecoveryPostgresSnapshot.ReadTerminalSchemasAsync(
            snapshot, schema, [], schemas, timeout.Token));
        await SqlDeliveryAndEmissionStore.StoreEmissionAsync(
            fixture.Documents,
            receipt with { PayloadDigest = Digest("different bytes") },
            timeout.Token);
        await Assert.ThrowsAsync<RecoveryAssemblyFailure>(() => RecoveryPostgresSnapshot.ReadTerminalSchemasAsync(
            snapshot, schema, [component], schemas, timeout.Token));
        await Assert.ThrowsAsync<InvalidDataException>(() => TerminalEmissionProbe.RecoverPatchAsync(
            services.GetRequiredService<WorkflowTransactions>(), open.Run, cursor, decision.Id, timeout.Token));
        await using var malformed = new NpgsqlCommand(
            "UPDATE bifrost_server.workflow_emission_receipt SET payload = jsonb_set(payload, ARRAY['messageVersion'], 'false'::jsonb) WHERE service_schema = $1",
            snapshotConnection,
            snapshot);
        PgParamBuilder.For(malformed.Parameters).Text(schema);
        await malformed.ExecuteNonQueryAsync(timeout.Token);
        await Assert.ThrowsAsync<RecoveryAssemblyFailure>(() => RecoveryPostgresSnapshot.ReadTerminalSchemasAsync(
            snapshot, schema, [component], schemas, timeout.Token));
    }

    private sealed class DropCommitReply(Guid cursor) : ITransactionObserver
    {
        private volatile bool committedCommandPending;
        internal void Arm() => this.committedCommandPending = true;

        public ValueTask ReachAsync(TransactionCheckpoint point, CancellationToken cancellationToken = default)
        {
            if (point == new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.BeforeCommit, cursor.ToString("N")))
            {
                this.committedCommandPending = true;
            }

            return ValueTask.CompletedTask;
        }

        internal async Task RelayAsync(TcpListener listener, string host, int port, CancellationToken ct)
        {
            while (true)
            {
                if (await ProcessListenerAsync(listener, host, port, ct))
                {
                    return;
                }
            }

            async ValueTask<bool> ProcessListenerAsync(TcpListener listener, string host, int port, CancellationToken ct)
            {
                using var downstream = await listener.AcceptTcpClientAsync(ct);
                using var upstream = new Socket(SocketType.Stream, ProtocolType.Tcp);
                await upstream.ConnectAsync(host, port, ct);
                using var server = new NetworkStream(upstream);
                using var client = downstream.GetStream();
                using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
                int startupReady = 0;
                int querySentAfterArm = 0;
                var requests = ForwardClientAsync(client, server, () =>
                {
                    if (!(Volatile.Read(ref startupReady) == 1 && this.committedCommandPending))
                    {
                        return;
                    }

                    Volatile.Write(ref querySentAfterArm, 1);
                }, stop.Token);
                try
                {
                    var bytes = new byte[8192];
                    int count;
                    ReadyForQueryIdleMatcher readyMatcher = default;
                    while ((count = await server.ReadAsync(bytes, ct)) != 0)
                    {
                        bool hasReadyForQueryIdle = readyMatcher.Advance(bytes.AsSpan(0, count));
                        bool awaitingCommit = Volatile.Read(ref querySentAfterArm) == 1 && this.committedCommandPending;
                        if (awaitingCommit && hasReadyForQueryIdle)
                        {
                            return true;
                        }

                        if (awaitingCommit)
                        {
                            continue;
                        }

                        MarkStartupReady(ref startupReady, hasReadyForQueryIdle);

                        await client.WriteAsync(bytes.AsMemory(0, count), ct);
                    }
                }
                finally
                {
                    await stop.CancelAsync();
                    try
                    {
                        await requests;
                    }
                    catch (OperationCanceledException) when (stop.IsCancellationRequested)
                    {
                    }
                    catch (IOException) when (stop.IsCancellationRequested)
                    {
                    }
                }

                return false;

                static void MarkStartupReady(ref int startupReady, bool hasReadyForQueryIdle)
                {
                    if (hasReadyForQueryIdle)
                    {
                        Volatile.Write(ref startupReady, 1);
                    }
                }
            }
        }

        private static async Task ForwardClientAsync(NetworkStream client, NetworkStream server, Action onForward, CancellationToken ct)
        {
            var buffer = new byte[8192];
            int count;
            while ((count = await client.ReadAsync(buffer, ct)) != 0)
            {
                onForward();
                await server.WriteAsync(buffer.AsMemory(0, count), ct);
            }
        }

        private struct ReadyForQueryIdleMatcher
        {
            private static ReadOnlySpan<byte> Marker => [(byte)'Z', 0, 0, 0, 5, (byte)'I'];

            private int matched;

            public bool Advance(ReadOnlySpan<byte> data)
            {
                bool found = false;
                var marker = Marker;
                for (int i = 0; i < data.Length; i++)
                {
                    byte b = data[i];
                    if (b == marker[this.matched])
                    {
                        found |= this.MatchByte(marker.Length);
                    }
                    else
                    {
                        this.matched = b == marker[0] ? 1 : 0;
                    }
                }

                return found;
            }

            private bool MatchByte(int length)
            {
                this.matched++;
                if (this.matched != length)
                {
                    return false;
                }

                this.matched = 0;
                return true;
            }
        }
    }
}
