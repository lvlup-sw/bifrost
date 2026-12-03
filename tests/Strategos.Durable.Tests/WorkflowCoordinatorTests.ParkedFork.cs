using System.Text.Json;

using Marten;

using Npgsql;

using Strategos.Builders;
using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WinningApprovalParksAndRecoversAllForkSiblingsTogether(bool child)
    {
        await using var fixture = await Fixture.StartAsync(pending: new WorkflowPendingLimits(2, 2),
            service: CompileApprovalFork(child));
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var blocker = (await fixture.Coordinator.StartAsync(run with
        {
            Scope = Guid.NewGuid().ToString("N"),
            Workflow = new VersionedKey("filler", 1),
        }, Json(1), inputs))!;
        await fixture.Coordinator.StartAsync(run, Json(2), inputs);
        var before = (await fixture.ReadRunAsync(run))!;
        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "approver", true, new HashSet<string> { "review.accept" });
        var winner = await fixture.Coordinator.DecideApprovalAsync(before.Run, before.CursorId!.Value, decision);
        await Assert.That(winner.Receipt!.Outcome).IsEqualTo(DurableApprovalOutcome.Approved);
        var first = winner.NextIntent!;
        var forkRun = (await fixture.ReadRunAsync(first.Run))!;
        await Assert.That(forkRun.Run.Scope == run.Scope).IsEqualTo(!child);
        await Assert.That(await fixture.CountIntentsAsync(forkRun.Run)).IsEqualTo(0L);

        using var documents = fixture.Documents.QuerySession();
        var parked = (await documents.LoadAsync<WorkflowForkDocument>(forkRun.CursorId!.Value))!;
        await Assert.That(parked.AdmissionParked).IsTrue();
        await Assert.That(parked.Arms.Select(arm => arm.Label)).IsEquivalentTo(["left", "right"]);
        var right = (await fixture.ReadVisitAsync(parked.Arms[1].Invocation!.Value))!;
        foreach (var arm in parked.Arms)
        {
            var visit = (await fixture.ReadVisitAsync(arm.Invocation!.Value))!;
            await Assert.That(visit.PendingOverloaded).IsTrue();
            await Assert.That(visit.PendingReserved).IsFalse();
            await Assert.That(visit.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingReview);
            await Assert.That(await fixture.FindReceiptAsync(visit.Visit.Intent)).IsNull();
        }

        var replay = await fixture.Coordinator.DecideApprovalAsync(before.Run, before.CursorId.Value, decision);
        await Assert.That(replay.Receipt!.DecisionId).IsEqualTo(decision.Id);
        await Assert.That(replay.NextIntent!.InvocationId).IsEqualTo(first.InvocationId);
        var loser = await fixture.Coordinator.DecideApprovalAsync(before.Run, before.CursorId.Value,
            decision with { Id = Guid.NewGuid(), Approved = false });
        await Assert.That(loser.Receipt!.DecisionId).IsEqualTo(decision.Id);
        await Assert.That(loser.NextIntent).IsNull();

        var grant = new HashSet<string> { DurableCoordinator.RecoverPendingGrant };
        var address = right.Visit.Intent.Address;
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => fixture.Coordinator.RecoverPendingAdmissionAsync(
            forkRun.Run, address, "operator", new HashSet<string>()));
        await Assert.That(await fixture.Coordinator.RecoverPendingAdmissionAsync(forkRun.Run, address with { Tenant = "other" }, "operator", grant))
            .IsEqualTo(DurablePendingRecovery.Unavailable);
        await Assert.That(await fixture.Coordinator.RecoverPendingAdmissionAsync(forkRun.Run, address, "operator", grant))
            .IsEqualTo(DurablePendingRecovery.Full);
        await Assert.That(await fixture.CountIntentsAsync(forkRun.Run)).IsEqualTo(0L);

        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(blocker.Address))).Status).IsEqualTo(AdmissionStatus.Accepted);
        fixture.Fault.Cut(ExecutionTransaction.Request, "pending-admission-recovered");
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.RecoverPendingAdmissionAsync(forkRun.Run, address, "operator", grant));
        await Assert.That(await fixture.CountIntentsAsync(forkRun.Run)).IsEqualTo(0L);
        await Assert.That(await fixture.Coordinator.RecoverPendingAdmissionAsync(forkRun.Run, address, "operator", grant))
            .IsEqualTo(DurablePendingRecovery.Queued);
        await Assert.That(await fixture.Coordinator.RecoverPendingAdmissionAsync(forkRun.Run, first.Address, "another operator", grant))
            .IsEqualTo(DurablePendingRecovery.AlreadyQueued);
        await Assert.That(await fixture.CountIntentsAsync(forkRun.Run)).IsEqualTo(2L);
        var savedRight = (await fixture.ReadVisitAsync(right.Id))!;
        await Assert.That(savedRight.Visit.Intent.InvocationId).IsEqualTo(address.InvocationId);
        await Assert.That(savedRight.Visit.Intent.AdmissionDeadline).IsEqualTo(right.Visit.Intent.AdmissionDeadline);
        await Assert.That(savedRight.Visit.Intent.OperationKey).IsEqualTo(right.Visit.Intent.OperationKey);
        await Assert.That(savedRight.Visit.Intent.InputBytes.ToArray()).IsEquivalentTo(right.Visit.Intent.InputBytes.ToArray());
        await Assert.That(savedRight.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingAdmission);
    }

    [Test]
    public async Task ParkedSiblingRecoveryRechecksItsDeadlineAfterTakingThePoolLock()
    {
        await using var fixture = await Fixture.StartAsync(pending: new WorkflowPendingLimits(2, 2),
            service: CompileApprovalFork(child: false));
        var run = fixture.NewRun();
        var blocker = (await fixture.Coordinator.StartAsync(run with
        {
            Scope = Guid.NewGuid().ToString("N"),
            Workflow = new VersionedKey("filler", 1),
        }, Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var deadline = DateTimeOffset.UtcNow.AddSeconds(5);
        await fixture.Coordinator.StartAsync(run, Json(2), Inputs(deadline));
        var parent = (await fixture.ReadRunAsync(run))!;
        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "approver", true, new HashSet<string> { "review.accept" });
        var parked = (await fixture.Coordinator.DecideApprovalAsync(parent.Run, parent.CursorId!.Value, decision)).NextIntent!;
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(blocker.Address))).Status).IsEqualTo(AdmissionStatus.Accepted);

        await using var database = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var connection = await database.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        await using var lockPool = new NpgsqlCommand("""
            SELECT pool FROM strategos_allocation.pool
            WHERE pool = (SELECT pool FROM strategos_allocation.intent WHERE tenant = $1 AND invocation_id = $2)
            FOR UPDATE
            """, connection, transaction);
        lockPool.Parameters.AddWithValue(run.Tenant);
        lockPool.Parameters.AddWithValue(blocker.InvocationId);
        await Assert.That(await lockPool.ExecuteScalarAsync()).IsNotNull();

        var grant = new HashSet<string> { DurableCoordinator.RecoverPendingGrant };
        var recovery = fixture.Coordinator.RecoverPendingAdmissionAsync(parent.Run, parked.Address, "operator", grant);
        await using var waiting = database.CreateCommand("""
            SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))
            """);
        waiting.Parameters.AddWithValue(connection.ProcessID);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        while (await waiting.ExecuteScalarAsync(timeout.Token) is not true)
        {
            await Task.Delay(25, timeout.Token);
        }

        var untilExpired = deadline - DateTimeOffset.UtcNow + TimeSpan.FromMilliseconds(100);
        if (untilExpired > TimeSpan.Zero)
        {
            await Task.Delay(untilExpired);
        }

        await transaction.CommitAsync();
        await Assert.That(await recovery).IsEqualTo(DurablePendingRecovery.Expired);
        await Assert.That(await fixture.CountIntentsAsync(parent.Run)).IsEqualTo(0L);
        await Assert.That(await fixture.FindReceiptAsync(parked)).IsNull();
    }

    private static CompiledService CompileApprovalFork(bool child)
    {
        var definition = Service.Create("durable-approval-fork-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var job = definition.Job("execute", 1, number, number).In(pool).Handler("durable.execute");
        definition.Workflow("filler", 1, number)
            .Dispatch("filler", job, dispatch => dispatch.Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce));

        var flow = definition.Workflow("flow", 1, number)
            .Approval("approval", "review.accept", child ? "call-child" : "split", "done");
        var forks = flow;
        if (child)
        {
            forks = definition.Workflow("child", 1, number);
            flow.Subworkflow("call-child", forks, "durable.child.input", ChildInput, "durable.child.completion", ChildCompletion, "done");
            flow.End("done");
        }

        forks.Fork("split", "left", "right")
            .Dispatch("left", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "join"))
            .Dispatch("right", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "join"))
            .JoinAll("join", "done", "durable.merge", Merge, "left", "right")
            .End("done");
        var compilation = ServiceCompiler.Compile(definition.Build());
        return compilation.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compilation.Diagnostics));
    }
}
