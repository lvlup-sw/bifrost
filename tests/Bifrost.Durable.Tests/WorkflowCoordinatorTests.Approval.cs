using Npgsql;

using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Testing;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task BlockedApprovalReadsPostgresTimeAfterTheGenerationLock()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        var ct = timeout.Token;
        await using var fixture = await Fixture.StartAsync(listen: true, approvalTimeout: TimeSpan.FromSeconds(5));
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(4), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
        var open = (await fixture.ReadRunAsync(run))!;
        var approval = (await ReadApprovalAsync(fixture, open.CursorId!.Value))!;
        var deadline = approval.Deadline!.Value;
        await using var database = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var connection = await database.OpenConnectionAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);
        await using var gate = new NpgsqlCommand(
            "SELECT generation FROM bifrost_allocation.generation WHERE tenant=$1 AND scope=$2 FOR UPDATE", connection, transaction);
        gate.Parameters.AddWithValue(run.Tenant);
        gate.Parameters.AddWithValue(run.Scope);
        await Assert.That(await gate.ExecuteScalarAsync(ct)).IsEqualTo((object)run.Generation);

        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "reviewer", true, new HashSet<string> { "review.accept" });
        var actor = fixture.Coordinator.DecideApprovalAsync(open.Run, approval.Id, decision, ct);
        await using var waiting = database.CreateCommand(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))");
        waiting.Parameters.AddWithValue(connection.ProcessID);
        while (await waiting.ExecuteScalarAsync(ct) is not true)
        {
            await Task.Delay(20, ct);
        }

        await using var before = database.CreateCommand("SELECT clock_timestamp() < $1");
        before.Parameters.AddWithValue(deadline);
        await Assert.That(await before.ExecuteScalarAsync(ct) is true).IsTrue();
        await using var cross = database.CreateCommand(
            "SELECT pg_sleep(greatest(0, extract(epoch from ($1 - clock_timestamp()))) + 0.05)");
        cross.Parameters.AddWithValue(deadline);
        await cross.ExecuteNonQueryAsync(ct);
        await transaction.RollbackAsync(ct);
        await Assert.That((await actor).Receipt?.DecisionId).IsNotEqualTo(decision.Id);
        var successor = await fixture.WaitForAsync("timed-out successor", async () =>
            (await ReadApprovalAsync(fixture, approval.Id))?.SuccessorInvocation);
        var terminal = (await ReadApprovalAsync(fixture, approval.Id))!;
        await Assert.That(terminal.Outcome).IsEqualTo(DurableApprovalOutcome.TimedOut);
        await Assert.That(terminal.DecidedAt!.Value).IsGreaterThanOrEqualTo(deadline);
        await Assert.That((await fixture.ReadVisitAsync(successor))!.Visit.Intent.Node).IsEqualTo("rejected");
        var repeat = await fixture.Coordinator.ExpireApprovalAsync(new(open.Run, approval.Id, approval.WakeToken!.Value), cancellationToken: ct);
        await Assert.That(repeat.Receipt!.DecisionId).IsEqualTo(terminal.DecisionId);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
    }

    [Test]
    public async Task UnboundedApprovalWithoutWindowRollsBackAndDrainsThroughTheNormalRoute()
    {
        await using var fixture = await Fixture.StartAsync(listen: true, service: Compile(approvalFirst: true));
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        await Assert.That(await fixture.Coordinator.StartAsync(run, Json(4), inputs)).IsNull();
        var open = (await fixture.ReadRunAsync(run))!;
        var id = open.CursorId!.Value;
        var original = (await ReadApprovalAsync(fixture, id))!;
        await Assert.That(original.Deadline).IsNull();
        await Assert.That(original.WakeToken).IsNull();
        await RemoveApprovalFixtureRowAsync(fixture, id);

        var other = fixture.NewRun();
        await fixture.Coordinator.StartAsync(other, Json(5), inputs);
        var unrelated = (await fixture.ReadRunAsync(other))!;
        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "reviewer", true, new HashSet<string> { "review.accept" });
        await Assert.That((await fixture.Coordinator.DecideApprovalAsync(unrelated.Run, id, decision)).Receipt).IsNull();
        await Assert.That((await fixture.Coordinator.ExpireApprovalAsync(new(open.Run, id, Guid.NewGuid()))).Receipt).IsNull();
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => fixture.Coordinator.DecideApprovalAsync(open.Run, id,
            decision with { Grants = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "REVIEW.ACCEPT" } }));
        await Assert.That(await ReadApprovalAsync(fixture, id)).IsNull();

        fixture.Fault.Cut(ExecutionTransaction.Resume);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.DecideApprovalAsync(open.Run, id, decision));
        await Assert.That(await ReadApprovalAsync(fixture, id)).IsNull();
        await Assert.That((await fixture.ReadRunAsync(run))!.Revision).IsEqualTo(open.Revision);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(0L);

        var reject = decision with { Id = Guid.NewGuid(), Approved = false };
        var winner = await fixture.Coordinator.DecideApprovalAsync(open.Run, id, reject);
        var successor = winner.NextIntent!;
        await Assert.That(successor.Node).IsEqualTo("rejected");
        await fixture.WaitForAsync("recovered approval successor admission", async () => (await fixture.ReadVisitAsync(successor.InvocationId))?.Visit.WorkId);
        var persisted = (await ReadApprovalAsync(fixture, id))!;
        await Assert.That(persisted.Outcome).IsEqualTo(DurableApprovalOutcome.Rejected);
        await Assert.That(persisted.DecisionId).IsEqualTo(reject.Id);
        await Assert.That(persisted.Deadline).IsNull();
        await Assert.That((await fixture.Coordinator.DecideApprovalAsync(open.Run, id, reject)).NextIntent!.InvocationId)
            .IsEqualTo(successor.InvocationId);
        await Assert.That((await fixture.ReadRunAsync(run))!.Revision).IsEqualTo(open.Revision + 1);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
    }

    [Test]
    public async Task MissingTimedApprovalDoesNotAcquireAnUnboundedWindow()
    {
        await using var fixture = await Fixture.StartAsync(approvalTimeout: TimeSpan.FromMinutes(2));
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(4), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        var open = (await fixture.ReadRunAsync(run))!;
        var id = open.CursorId!.Value;
        var timed = (await ReadApprovalAsync(fixture, id))!;
        await Assert.That(timed.Deadline).IsNotNull();
        await RemoveApprovalFixtureRowAsync(fixture, id);

        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "reviewer", true, new HashSet<string> { "review.accept" });
        await Assert.That((await fixture.Coordinator.DecideApprovalAsync(open.Run, id, decision)).Receipt).IsNull();
        await Assert.That((await fixture.Coordinator.ExpireApprovalAsync(new(open.Run, id, timed.WakeToken!.Value))).Receipt).IsNull();
        await Assert.That(await ReadApprovalAsync(fixture, id)).IsNull();
        await Assert.That((await fixture.ReadRunAsync(run))!.Revision).IsEqualTo(open.Revision);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(0L);
    }

    // Only the Wolverine timeout handler sends this inbox acknowledgement. No timeout is called by the test.
    [Test]
    public async Task ScheduledApprovalTimeoutCommitsScopedInboxAcknowledgementAfterTheWinningDecision()
    {
        var harness = new ExecutionHarness(DateTimeOffset.UtcNow);
        await using var fixture = await Fixture.StartAsync(listen: true, approvalTimeout: TimeSpan.FromSeconds(5), transactionObserver: harness);
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(25)));
        var ct = timeout.Token;
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(4), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
        var open = (await fixture.ReadRunAsync(run))!;
        var id = open.CursorId!.Value;
        var original = (await ReadApprovalAsync(fixture, id))!;
        await Assert.That(original.WakeToken).IsNotNull();
        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "reviewer", true, new HashSet<string> { "review.accept" });
        var winner = await fixture.Coordinator.DecideApprovalAsync(open.Run, id, decision, ct);
        await Assert.That(winner.Receipt!.DecidedAt!.Value).IsLessThan(original.Deadline!.Value);
        var invocation = id.ToString("N");
        var acknowledged = harness.StopAt(new(ExecutionTransaction.Resume, TransactionMoment.AfterWrite, invocation, "inbox"));
        var beforeCommit = harness.StopAt(new(ExecutionTransaction.Resume, TransactionMoment.BeforeCommit, invocation));
        var committed = harness.StopAt(new(ExecutionTransaction.Resume, TransactionMoment.AfterCommit, invocation));
        try
        {
            await acknowledged.Reached.WaitAsync(ct);
            acknowledged.Continue();
            await beforeCommit.Reached.WaitAsync(ct);
            beforeCommit.Continue();
            await committed.Reached.WaitAsync(ct);
            var successor = winner.NextIntent!;
            await fixture.WaitForAsync("winning approval admission", async () => (await fixture.ReadVisitAsync(successor.InvocationId))?.Visit.WorkId);
            await Assert.That((await ReadApprovalAsync(fixture, id))!.DecisionId).IsEqualTo(decision.Id);
            await Assert.That((await fixture.ReadRunAsync(run))!.Revision).IsEqualTo(open.Revision + 1);
            await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
        }
        finally
        {
            acknowledged.Continue();
            beforeCommit.Continue();
            committed.Continue();
        }
    }

    private static async Task<WorkflowApprovalDocument?> ReadApprovalAsync(Fixture fixture, Guid id)
    {
        using var documents = fixture.Documents.QuerySession();
        return await documents.LoadAsync<WorkflowApprovalDocument>(id);
    }

    private static async Task RemoveApprovalFixtureRowAsync(Fixture fixture, Guid id)
    {
        await using var documents = fixture.Documents.LightweightSession();
        documents.Delete<WorkflowApprovalDocument>(id);
        await documents.SaveChangesAsync();
    }
}
