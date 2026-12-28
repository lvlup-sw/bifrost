// =============================================================================
// <copyright file="TerminalMessageRelayTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Buffers;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;
using Bifrost.Schema;
using Bifrost.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>A terminal message of the relay tests.</summary>
public sealed record RelayProbeMessage(Guid EmissionId, string Text) : IWorkflowTerminalMessage;

/// <summary>
/// PostgreSQL tests of <see cref="TerminalMessageRelay"/>: a crash between the commit of a receipt and its relay, a send
/// whose acknowledgement is lost, and the idle host (task 3.9, DR-8, U-11, U-12).
/// </summary>
public sealed class TerminalMessageRelayTests
{
    private const string ConnectionVariable = "BIFROST_ALLOCATION_TEST_CONN";
    private const string MessageSchema = "test.relay-probe.v1";
    private static readonly Uri Destination = new("probe://relay/terminal");

    /// <summary>
    /// A receipt commits and the host dies before its relay. A fresh host finds it at startup. Its first send loses the
    /// acknowledgement, so a second host sends it again. Both sends have the emission id as their identity. After the settle no host sends it again.
    /// </summary>
    [Test]
    [RecoveryCase("DeliveryPending", CountHost.Embedded)]
    public async Task ACrashBetweenCommitAndRelayGivesOneIdentityWithBothEmitters()
    {
        await using var database = await RelayDatabase.CreateAsync();
        string schema = "relay" + Guid.NewGuid().ToString("N")[..12];
        var receipt = await CommitReceiptAsync(database.DataSource, schema, "first");

        var lostAcknowledgement = new RecordingEmitter { FailAfterSend = true };
        await using var messages = database.Messages(lostAcknowledgement);
        await using (var first = Relay(messages, lostAcknowledgement, database.DataSource, schema, TimeSpan.FromMilliseconds(1)))
        {
            first.StartRecovery();
            await DrainRelayAsync(first);
        }

        await Assert.That(lostAcknowledgement.Sent.Select(sent => sent.Identity).Distinct()).IsEquivalentTo([receipt.Id.ToString("N")]);
        var (unsent, attempts) = await RelayStateAsync(database.DataSource, schema, receipt.Id);
        await Assert.That(unsent).IsEqualTo((short)0);
        await Assert.That(attempts).IsEqualTo(lostAcknowledgement.Sent.Count);

        var emitter = new RecordingEmitter();
        await using var secondCatalog = database.Messages(emitter);
        await using (var second = Relay(secondCatalog, emitter, database.DataSource, schema))
        {
            second.StartRecovery();
            await DrainRelayAsync(second);
        }

        await Assert.That(emitter.Sent.Select(sent => sent.Identity)).IsEquivalentTo([receipt.Id.ToString("N")]);
        await Assert.That(emitter.Sent.Single().Body).IsEquivalentTo(Encoding.UTF8.GetBytes(receipt.Payload));
        await Assert.That(await RelayStateAsync(database.DataSource, schema, receipt.Id)).IsEqualTo(((short)1, attempts + 1));

        var late = new RecordingEmitter();
        await using var thirdCatalog = database.Messages(late);
        await using (var third = Relay(thirdCatalog, late, database.DataSource, schema))
        {
            third.StartRecovery();
            await DrainRelayAsync(third);
        }

        await Assert.That(late.Sent).IsEmpty();
    }

    /// <summary>
    /// A relay with a live claim of another owner sends nothing, and a settle by an owner whose claim another owner holds
    /// is stale. The receipt is sent once, by the owner of the claim.
    /// </summary>
    [Test]
    public async Task ALiveClaimOfAnotherOwnerIsNeverSentTwice()
    {
        await using var database = await RelayDatabase.CreateAsync();
        string schema = "relay" + Guid.NewGuid().ToString("N")[..12];
        var receipt = await CommitReceiptAsync(database.DataSource, schema, "claimed");
        var holder = Guid.NewGuid();
        var claimed = await SqlDeliveryAndEmissionStore.ClaimEmissionRelaysAsync(
            database.DataSource, schema, holder, TimeSpan.FromHours(1), TerminalMessageRelay.BatchLimit, CancellationToken.None);
        await Assert.That(claimed.Select(claim => claim.EmissionId)).IsEquivalentTo([receipt.Id]);

        var emitter = new RecordingEmitter();
        await using var otherCatalog = database.Messages(emitter);
        await using (var other = Relay(otherCatalog, emitter, database.DataSource, schema))
        {
            other.StartRecovery();
            await DrainRelayAsync(other);
            await Assert.That(emitter.Sent).IsEmpty();
            await Assert.That(other.RecoveryArmed).IsTrue();
        }

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database.DataSource);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync();
        var stale = await SqlDeliveryAndEmissionStore.SettleEmissionRelaysAsync(
            transaction, schema, [receipt.Id], Guid.NewGuid(), CancellationToken.None);
        var applied = await SqlDeliveryAndEmissionStore.SettleEmissionRelaysAsync(
            transaction, schema, [receipt.Id], holder, CancellationToken.None);
        await FencedCommit.CommitOnceAsync(transaction);
        await Assert.That(stale).IsEquivalentTo(new short[] { 6 });
        await Assert.That(applied).IsEquivalentTo(new short[] { 1 });
        await Assert.That(await RelayStateAsync(database.DataSource, schema, receipt.Id)).IsEqualTo(((short)1, 1));
    }

    /// <summary>
    /// The relay sends no statement while the host is idle. Its startup pass sends two (the claim and the due read), a
    /// commit with a receipt wakes one pass, and a day on the clock adds nothing. The broken control is a relay with a
    /// periodic sweep, which the same gate must reject.
    /// </summary>
    [Test]
    public async Task TheRelayAddsNoStatementOnAnIdleHost()
    {
        await using var database = await RelayDatabase.CreateAsync();
        var (correct, _) = await MeasureIdleAsync(database, sweep: null);
        await Assert.That(correct).IsEqualTo(0L);
        var (broken, sent) = await MeasureIdleAsync(database, sweep: TimeSpan.FromHours(1));
        await Assert.That(broken).IsGreaterThan(0L);
        await Assert.That(sent).IsEqualTo(1);
    }

    /// <summary>Repeated wakes during a claim release every drainer after the next committed receipt settles.</summary>
    [Test]
    public async Task WakesDuringAnActiveSendRelayTheNextCommitOnce()
    {
        await using var database = await RelayDatabase.CreateAsync();
        string schema = "relay" + Guid.NewGuid().ToString("N")[..12];
        var first = await CommitReceiptAsync(database.DataSource, schema, "active");
        var barrier = new SendBarrier();
        var emitter = new RecordingEmitter { BeforeAcknowledgement = barrier.WaitAsync };
        await using var messages = database.Messages(emitter);
        await using var relay = Relay(messages, emitter, database.DataSource, schema);
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        relay.Wake();
        WorkflowEmissionReceipt second;
        Task drain;
        try
        {
            await barrier.Entered.Task.WaitAsync(timeout.Token);
            second = await CommitReceiptAsync(database.DataSource, schema, "next");
            for (int index = 0; index < 32; index++)
            {
                relay.Wake();
            }

            drain = Task.WhenAll(Enumerable.Range(0, 16).Select(_ => relay.DrainAsync(timeout.Token)));
            await Assert.That(drain.IsCompleted).IsFalse();
        }
        finally
        {
            barrier.Release.TrySetResult();
        }

        await drain.WaitAsync(timeout.Token);
        await relay.StopAsync().WaitAsync(timeout.Token);
        await Assert.That(emitter.Sent.Select(item => item.Identity)).IsEquivalentTo([first.Id.ToString("N"), second.Id.ToString("N")]);
        await Assert.That(await RelayStateAsync(database.DataSource, schema, second.Id)).IsEqualTo(((short)1, 1));
    }

    /// <summary>Shutdown joins an active send and cancels waiters for work left to the next host.</summary>
    [Test]
    public async Task ConcurrentStopsFinishTheCurrentClaimAndReleasePendingDrainers()
    {
        await using var database = await RelayDatabase.CreateAsync();
        string schema = "relay" + Guid.NewGuid().ToString("N")[..12];
        var receipt = await CommitReceiptAsync(database.DataSource, schema, "shutdown");
        var barrier = new SendBarrier();
        var emitter = new RecordingEmitter { BeforeAcknowledgement = barrier.WaitAsync };
        await using var messages = database.Messages(emitter);
        await using var relay = Relay(messages, emitter, database.DataSource, schema);
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        relay.Wake();
        Task drain;
        Task closing;
        try
        {
            await barrier.Entered.Task.WaitAsync(timeout.Token);
            relay.Wake();
            drain = relay.DrainAsync(timeout.Token);
            closing = Task.WhenAll(relay.StopAsync(), relay.StopAsync());
            await Assert.That(closing.IsCompleted).IsFalse();
        }
        finally
        {
            barrier.Release.TrySetResult();
        }

        await closing.WaitAsync(timeout.Token);
        await Assert.That(() => drain.WaitAsync(timeout.Token)).Throws<TaskCanceledException>();
        await Assert.That(timeout.IsCancellationRequested).IsFalse();
        await Assert.That(await RelayStateAsync(database.DataSource, schema, receipt.Id)).IsEqualTo(((short)1, 1));
        long stopped = relay.Statements;
        relay.Wake();
        relay.StartRecovery();
        await Assert.That(relay.Statements).IsEqualTo(stopped);
    }

    /// <summary>A pulse observed before polling is visible across the wait boundary and a stopped worker can restart.</summary>
    [Test]
    public async Task TransportPublishesPulsesBeforeTheWorkerWaitsAndCanRestartAfterStop()
    {
        await using var database = await RelayDatabase.CreateAsync();
        string schema = "relay" + Guid.NewGuid().ToString("N")[..12];
        string key = "internal_msg:" + schema;
        var notifier = PostgresWakeNotifier.Shared(database.DataSource).Notifier;
        using var transport = new PostgresDurableMessageTransport(database.DataSource, schema,
            NullLogger<PostgresDurableMessageTransport>.Instance, customDispatcher: static (_, _, _, _, _) => Task.CompletedTask);
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        long observed = notifier.ReadEpoch(key);
        transport.Pulse();
        await Assert.That(await notifier.WaitForWakeAsync(key, observed, TimeSpan.FromMinutes(1), timeout.Token)).IsTrue();
        await transport.StartAsync(timeout.Token);
        await transport.StartAsync(timeout.Token);
        await Assert.That(transport.IsRunning).IsTrue();
        await Task.WhenAll(transport.StopAsync(timeout.Token), transport.StopAsync(timeout.Token));
        await Assert.That(transport.IsRunning).IsFalse();
        await transport.StartAsync(timeout.Token);
        await Assert.That(transport.IsRunning).IsTrue();
        await transport.StopAsync(timeout.Token);
        await Assert.That(transport.IsRunning).IsFalse();
    }

    private sealed class SendBarrier
    {
        internal TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal Task WaitAsync(CancellationToken cancellationToken)
        {
            this.Entered.TrySetResult();
            return this.Release.Task.WaitAsync(cancellationToken);
        }
    }

    private static async Task<(long IdleStatements, int Sent)> MeasureIdleAsync(RelayDatabase database, TimeSpan? sweep)
    {
        string schema = "relay" + Guid.NewGuid().ToString("N")[..12];
        await using var counter = ExchangeCounter.Open(database.ConnectionString);
        NpgsqlDataSource counted = counter.DataSource;
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var emitter = new RecordingEmitter();
        await using var messages = database.Messages(emitter);
        await using var relay = new TerminalMessageRelay(
            messages, emitter, counted, schema, clock, NullLogger.Instance, sweepInterval: sweep);

        relay.StartRecovery();
        await DrainRelayAsync(relay);
        long afterStartup = counter.Exchanges;
        await Assert.That(afterStartup).IsEqualTo(2L);

        await CommitReceiptAsync(database.DataSource, schema, "woken");
        relay.Wake();
        await DrainRelayAsync(relay);
        await Assert.That(emitter.Sent.Count).IsEqualTo(1);
        long afterWake = counter.Exchanges;

        clock.Advance(TimeSpan.FromDays(1));
        await DrainRelayAsync(relay);
        return (counter.Exchanges - afterWake, emitter.Sent.Count);
    }

    private static async Task DrainRelayAsync(TerminalMessageRelay relay)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        await relay.DrainAsync(timeout.Token);
    }

    private static TerminalMessageRelay Relay(
        DurableTerminalMessages messages, ITerminalOutboxEmitter emitter, NpgsqlDataSource dataSource, string schema, TimeSpan? lease = null) =>
        new(messages, emitter, dataSource, schema, TimeProvider.System, NullLogger.Instance, lease);

    private static async Task<WorkflowEmissionReceipt> CommitReceiptAsync(NpgsqlDataSource dataSource, string schema, string text)
    {
        var id = Guid.NewGuid();
        string payload = JsonSerializer.Serialize(new RelayProbeMessage(id, text), JsonSerializerOptions.Web);
        var completion = new CompletionReceipt(id, Guid.NewGuid(), "tenant", "scope-" + text, 1, new("relay-flow", 1),
            Digest("graph"), "activation", "done", 2, null, null, null, null, null);
        var receipt = new WorkflowEmissionReceipt(id, completion, MessageSchema, 1, Digest(MessageSchema), Digest(payload), payload);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync();
        await SqlDeliveryAndEmissionStore.InsertEmissionAsync(connection, transaction, schema, receipt, CancellationToken.None);
        await FencedCommit.CommitOnceAsync(transaction);
        return receipt;
    }

    private static async Task<(short State, int Attempts)> RelayStateAsync(NpgsqlDataSource dataSource, string schema, Guid id)
    {
        await using var command = dataSource.CreateCommand(
            "SELECT relay_state, relay_attempts FROM bifrost_server.workflow_emission_receipt WHERE service_schema = $1 AND emission_id = $2");
        PgParamBuilder.For(command.Parameters)
            .Text(schema)
            .Uuid(id);
        await using var reader = await command.ExecuteReaderAsync();
        await Assert.That(await reader.ReadAsync()).IsTrue();
        return (reader.GetInt16(0), reader.GetInt32(1));
    }

    private static string Digest(string value) => Utf8Sha256.HexLower(value);

    /// <summary>An emitter that records each send with the identity that it puts on the wire.</summary>
    private sealed class RecordingEmitter : ITerminalOutboxEmitter
    {
        internal ConcurrentQueue<(string Identity, byte[] Body)> SentQueue { get; } = new();

        internal IReadOnlyList<(string Identity, byte[] Body)> Sent => [.. this.SentQueue];

        internal bool FailAfterSend { get; init; }

        internal Func<CancellationToken, Task>? BeforeAcknowledgement { get; init; }

        public Uri ValidateRoute(Type messageType, string schema) => Destination;

        public Task ConfigureTransportAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task StageInContextAsync(WorkflowTransactionContext context, IWorkflowTerminalMessage message, Uri expectedDestination,
            ReadOnlyMemory<byte> expectedBodyUtf8, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public async Task<IOutboxFlushHandle> StageInTransactionAsync(NpgsqlTransaction transaction, IWorkflowTerminalMessage message,
            Uri expectedDestination, ReadOnlyMemory<byte> expectedBodyUtf8, Func<ValueTask>? observeEnvelopeStaged = null,
            CancellationToken cancellationToken = default)
        {
            this.SentQueue.Enqueue((message.EmissionId.ToString("N"), expectedBodyUtf8.ToArray()));
            if (this.BeforeAcknowledgement is { } acknowledge)
            {
                await acknowledge(cancellationToken);
            }

            return this.FailAfterSend
                ? throw new IOException("The acknowledgement of the send was lost.")
                : new NoFlush();
        }

        private sealed class NoFlush : IOutboxFlushHandle
        {
            public Task FlushAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        }
    }

    /// <summary>A private database with the allocator and workflow stores.</summary>
    private sealed class RelayDatabase : IAsyncDisposable
    {
        private readonly ServiceProvider services = new ServiceCollection().BuildServiceProvider();
        private readonly string adminConnection;
        private readonly string name;

        private RelayDatabase(string adminConnection, string name, string connectionString)
        {
            this.adminConnection = adminConnection;
            this.name = name;
            this.ConnectionString = connectionString;
            this.DataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        }

        internal string ConnectionString { get; }

        internal NpgsqlDataSource DataSource { get; }

        internal DurableTerminalMessages Messages(ITerminalOutboxEmitter emitter) =>
            new(
                [new TerminalMessageCodec(MessageSchema, 1, Digest(MessageSchema),
                    (JsonTypeInfo<RelayProbeMessage>)JsonSerializerOptions.Web.GetTypeInfo(typeof(RelayProbeMessage)))],
                emitter,
                this.services);

        internal static async Task<RelayDatabase> CreateAsync()
        {
            string baseConnection = Environment.GetEnvironmentVariable(ConnectionVariable) is { Length: > 0 } value
                ? value
                : throw new InvalidOperationException($"Set {ConnectionVariable}: a database case that does not run is a failure.");
            string name = $"bifrost_relay_{Guid.NewGuid():N}";
            var admin = new NpgsqlConnectionStringBuilder(baseConnection) { Database = "postgres" };
            await using (var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(admin.ConnectionString))
            {
                var connection = connectionScope.Connection;
                await using var create = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(name), connection);
                await create.ExecuteNonQueryAsync();
            }

            var database = new RelayDatabase(admin.ConnectionString, name,
                new NpgsqlConnectionStringBuilder(baseConnection) { Database = name }.ConnectionString);
            try
            {
                await using var migrateScope = await WorkflowConnectionScope.OpenAsync(database.DataSource);
                var migrate = migrateScope.Connection;
                await using (var transaction = await migrate.BeginTransactionAsync(IsolationLevel.ReadCommitted))
                {
                    await new PostgresAllocator().InitializeAsync(transaction, CancellationToken.None);
                    await FencedCommit.CommitOnceAsync(transaction);
                }

                foreach (string store in new[] { "effects", "workflow" })
                {
                    await using var transaction = await migrate.BeginTransactionAsync(IsolationLevel.ReadCommitted);
                    await SchemaMigrator.ApplyAsync(store, SchemaMigrator.CurrentTarget(store), transaction, CancellationToken.None);
                    await FencedCommit.CommitOnceAsync(transaction);
                }

                return database;
            }
            catch
            {
                await database.DisposeAsync();
                throw;
            }
        }

        public async ValueTask DisposeAsync()
        {
            await this.services.DisposeAsync();
            await this.DataSource.DisposeAsync();
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.adminConnection);
            var connection = connectionScope.Connection;
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.name)} WITH (FORCE)", connection);
            await drop.ExecuteNonQueryAsync();
        }
    }
}
