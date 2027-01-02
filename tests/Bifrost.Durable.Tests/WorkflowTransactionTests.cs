using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Testing;
using TUnit.Core;
using Wolverine;
using Wolverine.Postgresql;
using Wolverine.Postgresql.Transport;

namespace Bifrost.Durable.Tests;

[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
public sealed class WorkflowTransactionTests
{
    private const string DocumentSchema = "workflow_tx_documents";
    private const string MessageSchema = "workflow_tx_messages";
    private const string QueueSchema = "workflow_tx_queues";
    private const string IncomingQueue = "workflow_tx_admit";
    private const string NoticeQueue = "workflow_tx_outcome";
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);

    [Test]
    public async Task ReceiptMartenLinkOutboxAndInboxAcknowledgmentShareTheCommit()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var shutdown = timeout.Token;
        await using var database = await OwnedDatabase.CreateAsync(shutdown);
        var harness = new ExecutionHarness(DateTimeOffset.UtcNow);
        var probe = new WorkflowTransactionDeliveryProbe();
        var root = new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(probe);
                services.AddSingleton<ITransactionObserver>(harness);
                services.AddSingleton<TimeProvider>(harness.Clock);
            })
            .UseWolverine(options =>
            {
                options.Durability.Mode = DurabilityMode.Solo;
                options.UseBifrostWorkflowPostgresql(database.ConnectionString, new DurableWorkflowSchemas { Documents = DocumentSchema, Messages = MessageSchema, Queues = QueueSchema });
                options.Discovery.IncludeType(typeof(WorkflowTransactionProbeHandler));
                options.Discovery.IncludeType(typeof(WorkflowTransactionNoticeProbeHandler));
                options.ListenToPostgresqlQueue(IncomingQueue).UseDurableInbox();
                options.ListenToPostgresqlQueue(NoticeQueue).UseDurableInbox();
                options.PublishMessage<WorkflowTransactionAdmission>().ToPostgresqlQueue(IncomingQueue).UseDurableOutbox();
                options.PublishMessage<WorkflowTransactionNotice>().ToPostgresqlQueue(NoticeQueue).UseDurableOutbox();
            })
            .Build();
        await using var host = (IAsyncDisposable)root;

        await root.Services.MigrateBifrostWorkflowStorageAsync(shutdown);
        await root.StartAsync(shutdown);
        try
        {
            await VerifyAdmissionAsync();
        }
        finally
        {
            probe.Release();
            using var stop = new CancellationTokenSource(Timeout);
            await root.StopAsync(stop.Token);
        }

        async Task VerifyAdmissionAsync()
        {
            await using var scope = root.Services.CreateAsyncScope();
            var transactions = scope.ServiceProvider.GetRequiredService<WorkflowTransactions>();
            var allocator = scope.ServiceProvider.GetRequiredService<PostgresAllocator>();
            var documents = scope.ServiceProvider.GetRequiredService<VisitAndResultStore>();
            var request = new AllocationRequest("tenant", "test-scope", 1, Guid.NewGuid(), "pool", "operation", "{}",
                DateTimeOffset.UtcNow.AddMinutes(5));
            var noticeType = new Envelope(new WorkflowTransactionNotice(request.InvocationId, Guid.Empty)).MessageType ?? throw new InvalidOperationException("Expected non-null value.");
            await using var observerConnectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database.ConnectionString, shutdown);
            var observerConnection = observerConnectionScope.Connection;

            WorkflowVisitDocument MakeVisit(Guid? workId) => new(
                request.InvocationId,
                new DispatchVisit(
                    new DispatchIntent(
                        new WorkflowRunIdentity(request.Tenant, request.Scope, request.Generation, new Bifrost.Services.VersionedKey("wf", 1), "digest"),
                        "step",
                        Guid.Empty,
                        request.InvocationId,
                        new Bifrost.Services.VersionedKey("job", 1),
                        "in.v1",
                        "out.v1",
                        request.OperationKey,
                        request.Deadline,
                        [.. "{}"u8]),
                    workId is null ? DispatchPhase.AwaitingAdmission : DispatchPhase.AwaitingOutcome,
                    workId,
                    0,
                    false),
                new DurableJobRoute("digest", new Bifrost.Services.VersionedKey("job", 1), request.Pool, new() { Pool = 1, PerTenant = 1 }));

            var created = await transactions.ExecuteAsync(ExecutionTransaction.Request, request.InvocationId, null,
                async (context, cancellation) =>
                {
                    await allocator.SetGenerationAsync(context.Transaction, request.Tenant, request.Scope, request.Generation, cancellation);
                    var recorded = await allocator.RecordIntentAsync(context.Transaction, request, cancellation);
                    context.Documents.Store(MakeVisit(null));
                    await context.Outbox.PublishAsync(new WorkflowTransactionAdmission(request.InvocationId));
                    return recorded;
                }, shutdown);
            await Assert.That(created).IsEqualTo(IntentStatus.Recorded);

            var arrival = await probe.Arrived.WaitAsync(Timeout, shutdown);
            await Assert.That(arrival.InvocationId).IsEqualTo(request.InvocationId);
            var incoming = arrival.Envelope;
            await Assert.That(incoming.WasPersistedInInbox).IsTrue();
            await Assert.That(await InboxStatusAsync()).IsEqualTo("Incoming");

            foreach (string write in new[] { "receipt", "notice", "documents", "inbox" })
            {
                var checkpoint = new TransactionCheckpoint(ExecutionTransaction.Admit, TransactionMoment.AfterWrite,
                    request.InvocationId.ToString("N"), write);
                await VerifyInterruptedAsync(checkpoint);
            }

            await VerifyInterruptedAsync(new(ExecutionTransaction.Admit, TransactionMoment.BeforeCommit,
                request.InvocationId.ToString("N")));

            var committed = harness.StopAt(new(ExecutionTransaction.Admit, TransactionMoment.AfterCommit, request.InvocationId.ToString("N")));
            var successful = AdmitAsync();
            Guid committedWork;
            try
            {
                await WaitAtAsync(committed, successful, shutdown);
                var receipt = await ScalarAsync<Guid?>(
                    "SELECT work_id FROM bifrost_allocation.intent WHERE tenant = $1 AND invocation_id = $2",
                    request.Tenant, request.InvocationId);
                await Assert.That(receipt).IsNotNull();
                committedWork = receipt!.Value;

                await using var state = documents.QuerySession();
                var linked = await state.LoadAsync<WorkflowVisitDocument>(request.InvocationId, shutdown);
                await Assert.That((linked ?? throw new InvalidOperationException("Expected non-null value.")).Visit.WorkId).IsEqualTo(committedWork);
                await Assert.That(await InboxStatusAsync()).IsEqualTo("Handled");
                await Assert.That(incoming.Status).IsEqualTo(EnvelopeStatus.Handled);
                await Assert.That(await CountNoticesAsync()).IsEqualTo(1);
            }
            finally
            {
                committed.Continue();
            }

            await Assert.That(await successful.WaitAsync(Timeout, shutdown)).IsEqualTo(committedWork);
            var delivered = await probe.Notice.WaitAsync(Timeout, shutdown);
            await Assert.That(delivered).IsEqualTo(new WorkflowTransactionNotice(request.InvocationId, committedWork));

            Task<Guid> AdmitAsync() => transactions.ExecuteAsync(ExecutionTransaction.Admit, request.InvocationId, incoming,
                async (context, cancellation) =>
                {
                    var result = await allocator.AdmitAsync(context.Transaction, request, new() { Pool = 1, PerTenant = 1 }, cancellation);
                    var receipt = result.Receipt ?? throw new InvalidOperationException($"Admit returned {result.Status}.");
                    await context.ObserveWriteAsync("receipt", cancellation);
                    context.Documents.Store(MakeVisit(receipt.WorkId));
                    await context.Outbox.PublishAsync(new WorkflowTransactionNotice(request.InvocationId, receipt.WorkId));
                    await context.ObserveWriteAsync("notice", cancellation);
                    return receipt.WorkId;
                }, shutdown);

            async Task VerifyInterruptedAsync(TransactionCheckpoint checkpoint)
            {
                var fault = harness.StopAt(checkpoint);
                var interrupted = AdmitAsync();
                try
                {
                    await WaitAtAsync(fault, interrupted, shutdown);
                    await AssertUncommittedAsync();
                }
                finally
                {
                    fault.Interrupt();
                }

                var failure = await Assert.ThrowsAsync<CheckpointInterruptedException>(() => interrupted.WaitAsync(Timeout, shutdown));
                await Assert.That(failure!.Checkpoint).IsEqualTo(checkpoint);
                await AssertUncommittedAsync();
            }

            async Task AssertUncommittedAsync()
            {
                var receipt = await ScalarAsync<Guid?>(
                    "SELECT work_id FROM bifrost_allocation.intent WHERE tenant = $1 AND invocation_id = $2",
                    request.Tenant, request.InvocationId);
                await Assert.That(receipt).IsNull();
                await using var visible = documents.QuerySession();
                var persisted = await visible.LoadAsync<WorkflowVisitDocument>(request.InvocationId, shutdown);
                await Assert.That(persisted).IsNotNull();
                await Assert.That(persisted!.Visit.WorkId).IsNull();
                await Assert.That(await CountNoticesAsync()).IsEqualTo(0);
                await Assert.That(probe.Notice.IsCompleted).IsFalse();
                await Assert.That(await InboxStatusAsync()).IsEqualTo("Incoming");
                await Assert.That(incoming.Status).IsEqualTo(EnvelopeStatus.Incoming);
            }

            Task<string?> InboxStatusAsync() => ScalarAsync<string?>(
                $"SELECT status FROM {MessageSchema}.wolverine_incoming_envelopes WHERE id = $1", incoming.Id);

            Task<long> CountNoticesAsync() => ScalarAsync<long>(
                $"SELECT count(*) FROM {MessageSchema}.wolverine_outgoing_envelopes WHERE message_type = $1", noticeType);

            async Task<T> ScalarAsync<T>(string sql, params object[] args)
            {
                await using var command = new NpgsqlCommand(sql, observerConnection);
                foreach (var arg in args)
                {
                    PgParamBuilder.For(command.Parameters).Dynamic(arg);
                }

                var result = await command.ExecuteScalarAsync(shutdown);
                return result is T value ? value : default!;
            }
        }
    }

    private static async Task WaitAtAsync(CheckpointBarrier barrier, Task transaction, CancellationToken cancellationToken)
    {
        var first = await Task.WhenAny(barrier.Reached, transaction).WaitAsync(Timeout, cancellationToken);
        if (!ReferenceEquals(first, transaction))
        {
            return;
        }

        await transaction.WaitAsync(Timeout, cancellationToken);
        throw new InvalidOperationException("The transaction ended before reaching the test checkpoint.");
    }

    internal sealed class OwnedDatabase(string bootstrap, string name) : IAsyncDisposable
    {
        internal string ConnectionString { get; } =
            new NpgsqlConnectionStringBuilder(bootstrap) { Database = name, Pooling = false }.ConnectionString;

        internal static async Task<OwnedDatabase> CreateAsync(CancellationToken cancellationToken)
        {
            var bootstrap = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN")
                ?? throw new InvalidOperationException("Configure a disposable PostgreSQL fixture with CREATEDB permission.");
            return await CreateAsync(bootstrap, null, cancellationToken);
        }

        internal static Task<OwnedDatabase> CreateAsync(string bootstrap, CancellationToken cancellationToken) =>
            CreateAsync(bootstrap, null, cancellationToken);

        internal static async Task<OwnedDatabase> CreateMigratedAsync(CancellationToken cancellationToken)
        {
            var bootstrap = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN")
                ?? throw new InvalidOperationException("Configure a disposable PostgreSQL fixture with CREATEDB permission.");
            var (name, _, admin) = await PostgresTestTemplateDatabase.CreateFromTemplateAsync(
                bootstrap,
                "coordinator-all-stores-v1",
                "bifrost_tx",
                InstallCoreStoresAsync,
                cancellationToken);
            var created = new OwnedDatabase(admin, name);
            PostgresTestTemplateDatabase.MarkSharedStoresMigrated(
                created.ConnectionString,
                "wf:allocator",
                "wf:allocator,workflow",
                "wf:allocator,effects,workflow",
                "wf-effects-store");
            return created;
        }

        internal static async Task InstallCoreStoresAsync(string templateConnection, CancellationToken cancellationToken)
        {
            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(templateConnection, cancellationToken);
            var connection = connScope.Connection;
            await using (var allocatorTx = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken))
            {
                await new PostgresAllocator().InitializeAsync(allocatorTx, cancellationToken);
                await FencedCommit.CommitOnceAsync(allocatorTx, cancellationToken);
            }

            foreach (string store in (string[])["effects", "workflow"])
            {
                await using var storeTx = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
                await Bifrost.Schema.SchemaMigrator.ApplyAsync(store, Bifrost.Schema.SchemaMigrator.CurrentTarget(store), storeTx, cancellationToken);
                await FencedCommit.CommitOnceAsync(storeTx, cancellationToken);
            }
        }

        internal Task<OwnedDatabase> CloneAsync() => CreateAsync(bootstrap, name, CancellationToken.None);

        private static async Task<OwnedDatabase> CreateAsync(string bootstrap, string? template, CancellationToken cancellationToken)
        {
            var name = $"bifrost_tx_{Guid.NewGuid():N}";
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(bootstrap, cancellationToken);
            var connection = connectionScope.Connection;
            await using var command = new NpgsqlCommand(template is null ? Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(name) : Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(name, template), connection);
            await command.ExecuteNonQueryAsync(cancellationToken);
            return new(bootstrap, name);
        }

        public async ValueTask DisposeAsync()
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(bootstrap);
            var connection = connectionScope.Connection;
            await using var command = new NpgsqlCommand($"DROP DATABASE {PgIdentifier.Quote(name)} WITH (FORCE)", connection);
            await command.ExecuteNonQueryAsync();
            PostgresTestTemplateDatabase.RetireDroppedDatabase(this.ConnectionString);
        }
    }
}

public sealed class WorkflowTransactionVisit
{
    public Guid Id { get; set; }

    public Guid? WorkId { get; set; }
}

public sealed record WorkflowTransactionAdmission(Guid InvocationId);

public sealed record WorkflowTransactionNotice(Guid InvocationId, Guid WorkId);

public sealed class WorkflowTransactionDeliveryProbe
{
    private readonly TaskCompletionSource<(Guid InvocationId, Envelope Envelope)> arrived =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource released = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<WorkflowTransactionNotice> notice = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal Task<(Guid InvocationId, Envelope Envelope)> Arrived => this.arrived.Task;

    internal Task<WorkflowTransactionNotice> Notice => this.notice.Task;

    public async Task HoldAsync(Guid invocationId, Envelope envelope, CancellationToken cancellationToken)
    {
        this.arrived.TrySetResult((invocationId, envelope));
        await this.released.Task.WaitAsync(cancellationToken);
    }

    public void Record(WorkflowTransactionNotice message) => this.notice.TrySetResult(message);

    internal void Release() => this.released.TrySetResult();
}

public static class WorkflowTransactionProbeHandler
{
    public static Task Handle(WorkflowTransactionAdmission message, Envelope envelope,
        WorkflowTransactionDeliveryProbe probe, CancellationToken cancellationToken) =>
        probe.HoldAsync(message.InvocationId, envelope, cancellationToken);
}

public static class WorkflowTransactionNoticeProbeHandler
{
    public static void Handle(WorkflowTransactionNotice message, WorkflowTransactionDeliveryProbe probe) =>
        probe.Record(message);
}
