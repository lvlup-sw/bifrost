using Bifrost.Postgres;
using Npgsql;
using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Testing;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    public async Task PruningTerminalReceiptNeverAllocatesForTheSameOperationAgain()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        var request = NewRequest() with { Deadline = await DatabaseNowAsync(connection) + TimeSpan.FromSeconds(2) };
        await InTransactionAsync(connection, tx => this.RecordAsync(tx, request));
        var limits = Limits with { ReceiptRetention = TimeSpan.FromMinutes(15) };
        var admitted = await InTransactionAsync(connection, tx => this.allocator.AdmitAsync(tx, request, limits));
        await Assert.That(admitted.Status).IsEqualTo(AdmissionStatus.Accepted);
        var receipt = admitted.Receipt ?? throw new InvalidOperationException("Expected non-null value.");
        await InTransactionAsync(connection, tx => this.allocator.DecideAsync(tx, request.Tenant, receipt.WorkId,
            new(Guid.NewGuid(), 0, "operator", "stop requested", new(AllocationOutcomeKind.Cancelled, Reason: "stop requested"))));

        await ExecuteAsync(connection, null, "SELECT pg_sleep(GREATEST(EXTRACT(EPOCH FROM ($1 - clock_timestamp())), 0))", request.Deadline);
        var retained = await InTransactionAsync(connection, tx => this.allocator.AdmitAsync(tx, request, Limits));
        await Assert.That(retained.Status).IsEqualTo(AdmissionStatus.Duplicate);
        await Assert.That(retained.Receipt).IsEqualTo(receipt);
        var early = await InTransactionAsync(connection, tx => this.allocator.PruneReceiptAsync(tx, request.Tenant, receipt.WorkId));
        await Assert.That(early).IsFalse();

        await Assert.That(await InTransactionAsync(connection,
            tx => this.allocator.PreviewReceiptPruningAsync(tx, request.Tenant, request.Pool, 1))).IsEmpty();
        await ExpireReceiptAsync(connection, request.Tenant, receipt.WorkId);
        await Assert.That(await InTransactionAsync(connection,
            tx => this.allocator.PreviewReceiptPruningAsync(tx, "another-tenant", request.Pool, 1))).IsEmpty();
        await Assert.That(await InTransactionAsync(connection,
            tx => this.allocator.PreviewReceiptPruningAsync(tx, request.Tenant, "another-pool", 1))).IsEmpty();
        await Assert.That(await InTransactionAsync(connection,
            tx => this.allocator.PreviewReceiptPruningAsync(tx, request.Tenant, request.Pool, 1)))
            .IsEquivalentTo(new[] { receipt.WorkId });
        await Assert.That((await InTransactionAsync(connection, tx => this.allocator.AdmitAsync(tx, request, limits))).Receipt)
            .IsEqualTo(receipt);
        var pruned = await InTransactionAsync(connection, tx => this.allocator.PruneReceiptAsync(tx, request.Tenant, receipt.WorkId));
        await Assert.That(pruned).IsTrue();
        await Assert.That(await InTransactionAsync(connection,
            tx => this.allocator.PreviewReceiptPruningAsync(tx, request.Tenant, request.Pool, 1))).IsEmpty();

        var late = await InTransactionAsync(connection, tx => this.allocator.AdmitAsync(tx, request, Limits));
        await Assert.That(late.Status).IsEqualTo(AdmissionStatus.Pruned);
        await Assert.That(late.Receipt).IsNull();
        var changed = await InTransactionAsync(connection,
            tx => this.allocator.AdmitAsync(tx, request with { Payload = "different" }, limits));
        await Assert.That(changed.Status).IsEqualTo(AdmissionStatus.Conflict);
        var otherVisit = await InTransactionAsync(connection,
            tx => this.allocator.RecordIntentAsync(tx, request with { InvocationId = Guid.NewGuid() }));
        await Assert.That(otherVisit).IsEqualTo(IntentStatus.Conflict);
        var lookup = await InTransactionAsync(connection,
            tx => this.allocator.FindReceiptAsync(tx, request.Tenant, request.Scope, request.Pool, request.OperationKey));
        await Assert.That(lookup).IsNull();
        var outcome = await InTransactionAsync(connection,
            tx => this.allocator.FindOutcomeAsync(tx, request.Tenant, receipt.WorkId, 1));
        await Assert.That((outcome ?? throw new InvalidOperationException("Expected non-null value.")).Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Cancelled);
    }

    [Test]
    public async Task SupersedingSeesAnAdmissionCommittedWhileWaitingAndFreesItsCapacity()
    {
        await using var dataSource = await this.StartAsync();
        await using var admissionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var admission = admissionScope.Connection;
        await using var supersessionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var supersession = supersessionScope.Connection;
        await using var auditScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var audit = auditScope.Connection;
        var first = NewRequest();
        var admittedWork = await this.AdmitAsync(admission, first);
        var lease = await InTransactionAsync(admission, tx => this.allocator.ClaimAsync(tx, first.Tenant, admittedWork, TimeSpan.FromMinutes(1)));
        var second = first with { InvocationId = Guid.NewGuid(), OperationKey = "second" };
        await InTransactionAsync(admission, tx => this.allocator.RecordIntentAsync(tx, second));

        await using var inProgress = await admission.BeginTransactionAsync();
        var secondReceipt = await this.allocator.AdmitAsync(inProgress, second, Limits);
        await Assert.That(secondReceipt.Status).IsEqualTo(AdmissionStatus.Accepted);
        await using var advancing = await supersession.BeginTransactionAsync();
        var nextGeneration = this.allocator.AdvanceGenerationAsync(advancing, first.Tenant, first.Scope, 2);
        await WaitUntilBlockedAsync(audit, supersession.ProcessID);
        await FencedCommit.CommitOnceAsync(inProgress);

        var advanced = await nextGeneration;
        await Assert.That(advanced.Active).IsTrue();
        await Assert.That(advanced.Superseded.Count).IsEqualTo(2);
        foreach (var retired in advanced.Superseded)
        {
            var outcome = await this.allocator.FindOutcomeAsync(advancing, first.Tenant, retired.WorkId, retired.Revision);
            await Assert.That((outcome ?? throw new InvalidOperationException("Expected non-null value.")).Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Superseded);
        }

        await FencedCommit.CommitOnceAsync(advancing);

        var lateWorker = await InTransactionAsync(admission,
            tx => this.allocator.CompleteAsync(tx, first.Tenant, admittedWork, (lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId, Success));
        await Assert.That(lateWorker.Status).IsEqualTo(OutcomeStatus.Stale);
        var retry = await InTransactionAsync(admission, tx => this.allocator.AdmitAsync(tx, second, Limits));
        await Assert.That(retry.Receipt).IsEqualTo(secondReceipt.Receipt);
        var newVisit = first with { Generation = 2, InvocationId = Guid.NewGuid(), OperationKey = "new" };
        await InTransactionAsync(admission, tx => this.RecordAsync(tx, newVisit));
        var withFreedCapacity = await InTransactionAsync(admission, tx => this.allocator.AdmitAsync(tx, newVisit, new() { Pool = 1, PerTenant = 1 }));
        await Assert.That(withFreedCapacity.Status).IsEqualTo(AdmissionStatus.Accepted);

        var duplicateAdvance = await InTransactionAsync(admission,
            tx => this.allocator.AdvanceGenerationAsync(tx, first.Tenant, first.Scope, 2));
        await Assert.That(duplicateAdvance.Active).IsTrue();
        await Assert.That(duplicateAdvance.Superseded.Count).IsEqualTo(0);
    }

    [Test]
    public async Task ReplacedGenerationRejectsNewDecisionsButRetainsCommittedOutcomes()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        var request = NewRequest();
        var work = await this.AdmitAsync(connection, request);
        var lease = await InTransactionAsync(connection,
            tx => this.allocator.ClaimAsync(tx, request.Tenant, work, TimeSpan.FromMinutes(1)));
        var review = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "manual review");
        var original = await InTransactionAsync(connection,
            tx => this.allocator.CompleteAsync(tx, request.Tenant, work, (lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId, review));
        await Assert.That(original.Status).IsEqualTo(OutcomeStatus.Applied);

        await InTransactionAsync(connection,
            tx => this.allocator.AdvanceGenerationAsync(tx, request.Tenant, request.Scope, request.Generation + 1));
        var decision = new AllocationDecision(Guid.NewGuid(), 1, "operator", "result supplied", Success);
        var late = await InTransactionAsync(connection,
            tx => this.allocator.DecideAsync(tx, request.Tenant, work, decision));
        await Assert.That(late.Status).IsEqualTo(OutcomeStatus.Stale);
        await Assert.That(await InTransactionAsync(connection,
            tx => this.allocator.FindOutcomeAsync(tx, request.Tenant, work, 2))).IsNull();

        var snapshot = await InTransactionAsync(connection,
            tx => this.allocator.ObserveVisitAsync(tx, request.Tenant, request.Scope, request.InvocationId));
        await Assert.That((snapshot ?? throw new InvalidOperationException("Expected non-null value.")).ActiveGeneration).IsEqualTo(request.Generation + 1);
        await Assert.That(snapshot.VisitGeneration).IsEqualTo(request.Generation);
        await Assert.That(snapshot.WorkId).IsEqualTo(work);
        await Assert.That(snapshot.CurrentOutcome).IsEqualTo(original.Receipt);

        var duplicate = await InTransactionAsync(connection,
            tx => this.allocator.CompleteAsync(tx, request.Tenant, work, TestValue.Required(lease).LeaseId, review));
        await Assert.That(duplicate.Status).IsEqualTo(OutcomeStatus.Duplicate);
        await Assert.That(duplicate.Receipt).IsEqualTo(original.Receipt);
    }

    [Test]
    public async Task InterruptionAfterEachAllocationWriteLeavesNoPartialState()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        var request = NewRequest();
        var harness = new ExecutionHarness(DateTimeOffset.UtcNow);
        var observed = new PostgresAllocator(harness);
        var scopeId = $"{request.Tenant}/{request.Scope}";
        var invocationId = request.InvocationId.ToString("N");
        var limits = Limits with { ReceiptRetention = TimeSpan.FromMinutes(10) };

        await InterruptAsync(ExecutionTransaction.Request, scopeId, "generation",
            tx => observed.AdvanceGenerationAsync(tx, request.Tenant, request.Scope, request.Generation));
        var absentGeneration = await InTransactionAsync(connection, tx => this.allocator.RecordIntentAsync(tx, request));
        await Assert.That(absentGeneration).IsEqualTo(IntentStatus.UnknownGeneration);
        await InTransactionAsync(connection, tx => this.allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, request.Generation));

        await InterruptAsync(ExecutionTransaction.Request, invocationId, "intent", tx => observed.RecordIntentAsync(tx, request));
        await Assert.That(await InTransactionAsync(connection, tx => this.allocator.RecordIntentAsync(tx, request)))
            .IsEqualTo(IntentStatus.Recorded);
        await InterruptAsync(ExecutionTransaction.Admit, invocationId, "pool", tx => observed.AdmitAsync(tx, request, limits));
        await Assert.That(await ExecuteAsync(connection, null,
            "SELECT pool FROM bifrost_allocation.pool WHERE pool = $1", request.Pool)).IsNull();
        await InterruptAsync(ExecutionTransaction.Admit, invocationId, "receipt", tx => observed.AdmitAsync(tx, request, limits));
        var missingReceipt = await InTransactionAsync(connection,
            tx => this.allocator.FindReceiptAsync(tx, request.Tenant, request.Scope, request.Pool, request.OperationKey));
        await Assert.That(missingReceipt).IsNull();
        var receipt = await InTransactionAsync(connection, tx => this.allocator.AdmitAsync(tx, request, limits));
        var work = (receipt.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).WorkId;

        await InterruptAsync(ExecutionTransaction.Admit, invocationId, "lease",
            tx => observed.ClaimAsync(tx, request.Tenant, work, TimeSpan.FromMinutes(1)));
        var lease = await InTransactionAsync(connection, tx => this.allocator.ClaimAsync(tx, request.Tenant, work, TimeSpan.FromMinutes(1)));
        await Assert.That(lease).IsNotNull();
        await InterruptAsync(ExecutionTransaction.Outcome, invocationId, "outcome",
            tx => observed.CompleteAsync(tx, request.Tenant, work, TestValue.Required(lease).LeaseId, Success));
        await Assert.That(await InTransactionAsync(connection,
            tx => this.allocator.FindOutcomeAsync(tx, request.Tenant, work, 1))).IsNull();

        await InterruptAsync(ExecutionTransaction.Request, scopeId, "superseded-outcomes",
            tx => observed.AdvanceGenerationAsync(tx, request.Tenant, request.Scope, request.Generation + 1));
        var validLease = await InTransactionAsync(connection,
            tx => this.allocator.CompleteAsync(tx, request.Tenant, work, TestValue.Required(lease).LeaseId, Success));
        await Assert.That(validLease.Status).IsEqualTo(OutcomeStatus.Applied);
        await ExpireReceiptAsync(connection, request.Tenant, work);

        await InterruptAsync(ExecutionTransaction.Outcome, invocationId, "pruned-receipt",
            tx => observed.PruneReceiptAsync(tx, request.Tenant, work));
        var stillRetained = await InTransactionAsync(connection,
            tx => this.allocator.FindReceiptAsync(tx, request.Tenant, request.Scope, request.Pool, request.OperationKey));
        await Assert.That(stillRetained).IsEqualTo(receipt.Receipt);

        async Task InterruptAsync(ExecutionTransaction phase, string id, string write, Func<NpgsqlTransaction, Task> operation)
        {
            var checkpoint = new TransactionCheckpoint(phase, TransactionMoment.AfterWrite, id, write);
            var barrier = harness.StopAt(checkpoint);
            await using var transaction = await connection.BeginTransactionAsync();
            var pending = operation(transaction);
            try
            {
                await Task.WhenAny(barrier.Reached, pending).WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(6)));
                barrier.Interrupt();
                await pending.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(6)));
                throw new InvalidOperationException($"The expected interruption after '{write}' did not occur.");
            }
            catch (CheckpointInterruptedException exception)
            {
                await Assert.That(exception.Checkpoint).IsEqualTo(checkpoint);
            }
            finally
            {
                barrier.Interrupt();
                await transaction.RollbackAsync();
            }
        }
    }

    private static Task<object?> ExpireReceiptAsync(NpgsqlConnection connection, string tenant, Guid work) =>
        ExecuteAsync(connection, null, """
            UPDATE bifrost_allocation.intent SET receipt_replay_until = clock_timestamp()
            WHERE tenant = $1 AND work_id = $2
            """, tenant, work);
}
