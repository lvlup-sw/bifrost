using System.Data;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

using Npgsql;

using Wolverine;
using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task CallerOwnedCompletion_RollbackThenCommit_RecordsOutcomeNoticeAndHostRecordTogether()
    {
        await using var fixture = await Fixture.StartAsync();
        var leased = await LeaseNewVisitAsync(fixture, 51);
        var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded);
        await using var connection = await fixture.Database.OpenConnectionAsync();
        await CreateHostRecordTableAsync(connection);

        await using (var rolledBack = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var staged = await fixture.Writer.CompleteAsync(rolledBack, leased.Address, leased.WorkId, leased.LeaseId, success,
                new(Schema, Json(52)));
            await Assert.That(staged.Outcome.Status).IsEqualTo(OutcomeStatus.Applied);
            await Assert.That(staged.IsRecorded).IsTrue();
            await InsertHostRecordAsync(rolledBack, leased.WorkId);
            await Assert.That(await fixture.FindOutcomeAsync(leased.Address.Tenant, leased.WorkId, 1)).IsNull();
            await rolledBack.RollbackAsync();
        }

        await Assert.That(connection.State).IsEqualTo(ConnectionState.Open);
        await Assert.That(await fixture.FindOutcomeAsync(leased.Address.Tenant, leased.WorkId, 1)).IsNull();
        await Assert.That(await CountResultDocumentsAsync(fixture)).IsEqualTo(0);
        await Assert.That(await CountOutcomeNoticesAsync(fixture)).IsEqualTo(0L);
        await Assert.That(await CountHostRecordsAsync(connection, leased.WorkId)).IsEqualTo(0L);

        PostgresOutcomeCompletion committed;
        await using (var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            committed = await fixture.Writer.CompleteAsync(transaction, leased.Address, leased.WorkId, leased.LeaseId, success,
                new(Schema, Json(53)));
            await Assert.That(committed.Outcome.Status).IsEqualTo(OutcomeStatus.Applied);
            await InsertHostRecordAsync(transaction, leased.WorkId);
            await transaction.CommitAsync();
            await committed.Commit.AfterCommitAsync();
            await committed.Commit.AfterCommitAsync();
        }

        var receipt = committed.Outcome.Receipt!;
        await Assert.That(await fixture.FindOutcomeAsync(leased.Address.Tenant, leased.WorkId, receipt.Revision)).IsEqualTo(receipt);
        await Assert.That(await CountResultDocumentsAsync(fixture)).IsEqualTo(1);
        await Assert.That(await CountOutcomeNoticesAsync(fixture)).IsEqualTo(1L);
        await Assert.That(await CountHostRecordsAsync(connection, leased.WorkId)).IsEqualTo(1L);
        var resumed = await fixture.Coordinator.ResumeAsync(new(leased.Address, leased.WorkId, receipt.Revision));
        await Assert.That(resumed.Disposition).IsEqualTo(ContinuationDisposition.Selected);
    }

    [Test]
    public async Task CallerOwnedCompletion_UnsupportedTransaction_IsRefusedBeforeAnyWrite()
    {
        await using var fixture = await Fixture.StartAsync();
        var leased = await LeaseNewVisitAsync(fixture, 61);
        var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded);
        await using var connection = await fixture.Database.OpenConnectionAsync();

        await using (var serializable = await connection.BeginTransactionAsync(IsolationLevel.Serializable))
        {
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await fixture.Writer.CompleteAsync(
                serializable, leased.Address, leased.WorkId, leased.LeaseId, success, new(Schema, Json(62))));
            await serializable.RollbackAsync();
        }

        var finished = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
        await finished.CommitAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await fixture.Writer.CompleteAsync(
            finished, leased.Address, leased.WorkId, leased.LeaseId, success, new(Schema, Json(62))));
        await finished.DisposeAsync();

        var foreign = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable)) { Database = "postgres" };
        await using (var other = new NpgsqlConnection(foreign.ConnectionString))
        {
            await other.OpenAsync();
            await using var transaction = await other.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await fixture.Writer.CompleteAsync(
                transaction, leased.Address, leased.WorkId, leased.LeaseId, success, new(Schema, Json(62))));
        }

        await Assert.That(await fixture.FindOutcomeAsync(leased.Address.Tenant, leased.WorkId, 1)).IsNull();
        await Assert.That(await CountOutcomeNoticesAsync(fixture)).IsEqualTo(0L);
        var standalone = await fixture.Writer.CompleteAsync(leased.Address, leased.WorkId, leased.LeaseId, success, new(Schema, Json(62)));
        await Assert.That(standalone.Status).IsEqualTo(OutcomeStatus.Applied);
    }

    [Test]
    public async Task CallerOwnedCompletion_ThrowingCall_UndoesItsOwnWritesToTheSavepoint()
    {
        await using var fixture = await Fixture.StartAsync();
        var leased = await LeaseNewVisitAsync(fixture, 65);
        var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded);
        await using var connection = await fixture.Database.OpenConnectionAsync();
        await CreateHostRecordTableAsync(connection);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
        await InsertHostRecordAsync(transaction, Guid.Empty);

        await Assert.ThrowsAsync<ArgumentException>(async () => await fixture.Writer.CompleteAsync(
            transaction, leased.Address, leased.WorkId, leased.LeaseId, success));
        fixture.Fault.Cut(ExecutionTransaction.Outcome, "workflow-result");
        await Assert.ThrowsAsync<FixtureFault>(async () => await fixture.Writer.CompleteAsync(
            transaction, leased.Address, leased.WorkId, leased.LeaseId, success, new(Schema, Json(66))));
        using (var canceled = new CancellationTokenSource())
        {
            await canceled.CancelAsync();
            await Assert.ThrowsAsync<OperationCanceledException>(async () => await fixture.Writer.CompleteAsync(
                transaction, leased.Address, leased.WorkId, leased.LeaseId, success, new(Schema, Json(66)), canceled.Token));
        }

        await InsertHostRecordAsync(transaction, leased.WorkId);
        await transaction.CommitAsync();
        await Assert.That(await CountHostRecordsAsync(connection, Guid.Empty)).IsEqualTo(1L);
        await Assert.That(await CountHostRecordsAsync(connection, leased.WorkId)).IsEqualTo(1L);
        await Assert.That(await fixture.FindOutcomeAsync(leased.Address.Tenant, leased.WorkId, 1)).IsNull();
        await Assert.That(await CountResultDocumentsAsync(fixture)).IsEqualTo(0);
        await Assert.That(await CountOutcomeNoticesAsync(fixture)).IsEqualTo(0L);
        var completed = await fixture.Writer.CompleteAsync(leased.Address, leased.WorkId, leased.LeaseId, success, new(Schema, Json(67)));
        await Assert.That(completed.Status).IsEqualTo(OutcomeStatus.Applied);
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task CallerOwnedCompletion_RecoveryProtectedHost_IsRefused()
    {
        await using var workload = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var control = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new EffectRevocationAuthority());
        var epoch = await gate.InitializeAsync($"caller-completion-{Guid.NewGuid():N}");
        await using var fixture = await Fixture.StartAsync(recovery: new(gate, epoch));
        var leased = await LeaseNewVisitAsync(fixture, 71);
        await using var scope = fixture.OpenEffectScope();
        var services = scope.ServiceProvider;
        var transactions = new WorkflowTransactions(workload, fixture.Documents,
            services.GetRequiredService<IWolverineRuntime>(), services.GetRequiredService<ILogger<WorkflowTransactions>>(),
            recovery: new(gate, epoch));
        var writer = new DurableOutcomeWriter(transactions, services.GetRequiredService<PostgresAllocator>(),
            services.GetRequiredService<IDurableResultReader>());
        await using var connection = await workload.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await writer.CompleteAsync(transaction, leased.Address,
            leased.WorkId, leased.LeaseId, new(AllocationOutcomeKind.Succeeded), new(Schema, Json(72))));
        await Assert.That(await fixture.FindOutcomeAsync(leased.Address.Tenant, leased.WorkId, 1)).IsNull();
    }

    private sealed record LeasedVisit(DispatchAddress Address, Guid WorkId, Guid LeaseId);

    private static async Task<LeasedVisit> LeaseNewVisitAsync(Fixture fixture, int input, TimeSpan? duration = null)
    {
        var intent = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(input), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        var lease = (await fixture.ClaimAsync(intent.Address.Tenant, receipt.WorkId, duration))!;
        return new(intent.Address, receipt.WorkId, lease.LeaseId);
    }

    private static async Task CreateHostRecordTableAsync(NpgsqlConnection connection)
    {
        await using var create = new NpgsqlCommand("CREATE TEMP TABLE host_completion_record(work_id uuid PRIMARY KEY)", connection);
        await create.ExecuteNonQueryAsync();
    }

    private static async Task InsertHostRecordAsync(NpgsqlTransaction transaction, Guid workId)
    {
        await using var insert = new NpgsqlCommand(
            "INSERT INTO host_completion_record VALUES ($1) ON CONFLICT DO NOTHING", transaction.Connection, transaction);
        insert.Parameters.AddWithValue(workId);
        await insert.ExecuteNonQueryAsync();
    }

    private static async Task<long> CountHostRecordsAsync(NpgsqlConnection connection, Guid workId)
    {
        await using var count = new NpgsqlCommand("SELECT count(*) FROM host_completion_record WHERE work_id = $1", connection);
        count.Parameters.AddWithValue(workId);
        return (long)(await count.ExecuteScalarAsync())!;
    }

    private static async Task<int> CountResultDocumentsAsync(Fixture fixture)
    {
        await using var documents = fixture.Documents.QuerySession();
        return await documents.Query<WorkflowResultDocument>().CountAsync();
    }

    private static async Task<long> CountOutcomeNoticesAsync(Fixture fixture, bool hosted = false)
    {
        string prefix = fixture.Documents.Options.DatabaseSchemaName[..^"doc".Length];
        string type = new Envelope(new DurableOutcomeMessage(new(new("t", "s", 1, Guid.NewGuid()), Guid.NewGuid(), 1))).MessageType!;
        var outgoing = (long)(await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(*) FROM {prefix}msg.wolverine_outgoing_envelopes WHERE message_type = $1", type))!;
        string queue = hosted ? DurableWorkflowRegistration.OutcomeQueue : "outcome";
        var queued = (long)(await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(*) FROM {prefix}queue.wolverine_queue_{queue} WHERE message_type = $1", type))!;
        return outgoing + queued;
    }
}
