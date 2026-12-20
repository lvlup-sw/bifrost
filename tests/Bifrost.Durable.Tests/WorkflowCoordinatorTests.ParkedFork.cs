using System.Text.Json;

using Npgsql;

using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WinningApprovalParksAndRecoversAllForkSiblingsTogether(bool child)
    {
        await using var fixture = await Fixture.StartAsync(pending: new WorkflowPendingLimits { Pool = 2, PerTenant = 2 },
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
        await Assert.That(EmbeddedWorkflowKernelStore.TryParseForkArmScope(first.Run.Scope, out var parentScope, out _, out _)).IsTrue();
        var forkRun = (await fixture.ReadRunAsync(first.Run with { Scope = parentScope }))!;
        await Assert.That(forkRun.Run.Scope == run.Scope).IsEqualTo(!child);
        await Assert.That(await fixture.CountIntentsAsync(forkRun.Run)).IsEqualTo(0L);

        var parked = await fixture.ReadForkAsync(forkRun.Run, forkRun.CursorId!.Value);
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
        fixture.Fault.Cut(ExecutionTransaction.Resume, "pending-admission-recovered");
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
        await using var fixture = await Fixture.StartAsync(pending: new WorkflowPendingLimits { Pool = 2, PerTenant = 2 },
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
            SELECT pool FROM bifrost_allocation.pool
            WHERE pool = (SELECT pool FROM bifrost_allocation.intent WHERE tenant = $1 AND invocation_id = $2)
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
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(3)));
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

    [Test]
    public async Task ParkedForkArmRecoversItsSuccessorWhileItsSiblingCompletes()
    {
        await using var fixture = await Fixture.StartAsync(pending: new WorkflowPendingLimits { Pool = 2, PerTenant = 2 },
            allocationLimits: new() { Pool = 8, PerTenant = 8 }, service: CompileApprovalFork(child: false, chained: true));
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        await fixture.Coordinator.StartAsync(run, Json(2), inputs);
        var waiting = (await fixture.ReadRunAsync(run))!;
        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "approver", true, new HashSet<string> { "review.accept" });
        await fixture.Coordinator.DecideApprovalAsync(waiting.Run, waiting.CursorId!.Value, decision);
        var root = (await fixture.ReadRunAsync(run))!;
        var frame = await fixture.ReadForkAsync(root.Run, root.CursorId!.Value);
        var proofs = new List<OutcomeNotification>();
        foreach (var arm in frame.Arms)
        {
            var visit = (await fixture.ReadVisitAsync(arm.Invocation!.Value))!.Visit.Intent;
            var work = (await fixture.Dispatcher.AdmitAsync(new(visit.Address))).Receipt!.WorkId;
            var lease = (await fixture.ClaimAsync(run.Tenant, work))!;
            var outcome = await fixture.Writer.CompleteAsync(visit.Address, work, lease.LeaseId,
                new(AllocationOutcomeKind.Succeeded), new(Schema, Json(3)));
            proofs.Add(new(visit.Address, work, outcome.Receipt!.Revision));
        }

        var blockers = new List<DispatchIntent>();
        for (var i = 0; i < 2; i++)
        {
            blockers.Add((await fixture.Coordinator.StartAsync(run with
            {
                Scope = Guid.NewGuid().ToString("N"),
                Workflow = new VersionedKey("filler", 1),
            }, Json(1), inputs))!);
        }

        var successor = (await fixture.Coordinator.ResumeAsync(proofs[0])).Mutation!.NextIntent!;
        await Assert.That(successor.Node).IsEqualTo("left-next");
        await Assert.That((await fixture.ReadVisitAsync(successor.InvocationId))!.PendingOverloaded).IsTrue();
        await Assert.That((await fixture.Coordinator.ResumeAsync(proofs[1])).Mutation!.NextIntent).IsNull();
        await Assert.That((await fixture.ReadRunAsync(run))!.CursorId).IsEqualTo(root.CursorId);
        var grant = new HashSet<string> { DurableCoordinator.RecoverPendingGrant };
        await Assert.That(await fixture.Coordinator.RecoverPendingAdmissionAsync(root.Run, successor.Address, "operator", grant))
            .IsEqualTo(DurablePendingRecovery.Full);
        var filler = blockers[0];
        var fillerWork = (await fixture.Dispatcher.AdmitAsync(new(filler.Address))).Receipt!.WorkId;
        var fillerLease = (await fixture.ClaimAsync(run.Tenant, fillerWork))!;
        await fixture.Writer.CompleteAsync(filler.Address, fillerWork, fillerLease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(1)));
        await Assert.That(await fixture.Coordinator.RecoverPendingAdmissionAsync(root.Run, successor.Address, "operator", grant))
            .IsEqualTo(DurablePendingRecovery.Queued);
        await fixture.Dispatcher.AdmitAsync(new(blockers[1].Address));
        var recovered = (await fixture.ReadVisitAsync(successor.InvocationId))!;
        var admission = await fixture.Dispatcher.AdmitAsync(new(successor.Address, WakeToken: recovered.WakeToken));
        await Assert.That(admission.Status).IsEqualTo(AdmissionStatus.Accepted);
        var remaining = admission.Receipt!.WorkId;
        var claimed = (await fixture.ClaimAsync(run.Tenant, remaining))!;
        var final = await fixture.Writer.CompleteAsync(successor.Address, remaining, claimed.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(5)));
        await fixture.Coordinator.ResumeAsync(new(successor.Address, remaining, final.Receipt!.Revision));
        await Assert.That((await fixture.ReadRunAsync(run))!.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(3L);
    }

    private static CompiledService CompileApprovalFork(bool child, bool chained = false)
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
                .OnSuccess("durable.reduce", Reduce, chained ? "left-next" : "join"))
            .Dispatch("right", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "join"));
        if (chained)
        {
            forks.Dispatch("left-next", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "join"));
        }

        forks.JoinAll("join", "done", "durable.merge", Merge, chained ? "left-next" : "left", "right")
            .End("done");
        var compilation = ServiceCompiler.Compile(definition.Build());
        return compilation.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compilation.Diagnostics));
    }
}
