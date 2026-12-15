using Npgsql;

using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task ApprovalWakeRepairRequiresIndependentRecoveryAuthority()
    {
        await using var fixture = await Fixture.StartAsync(approvalTimeout: TimeSpan.FromMinutes(2));
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(4), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        var open = (await fixture.ReadRunAsync(run))!;
        var original = (await ReadApprovalAsync(fixture, open.CursorId!.Value))!;
        await Assert.ThrowsAsync<RecoveryGateException>(() => fixture.Coordinator.RecoverApprovalTimeoutAsync(
            open.Run, original.Id, original.WakeToken!.Value));
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    [NotInParallel]
    public async Task ProtectedApprovalWakeRepairPreservesDeadlineAndDrainsOneNativeSuccessor()
    {
        await using var workload = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN")!);
        await using var control = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")!);
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(35)));
        var ct = timeout.Token;
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new EffectRevocationAuthority());
        var epoch = await gate.InitializeAsync($"approval-wake-{Guid.NewGuid():N}", ct);
        var authority = new RecoveryRuntimeSession(gate, epoch);
        await using var fixture = await Fixture.StartAsync(listen: true, approvalTimeout: TimeSpan.FromSeconds(8), recovery: authority);
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(4), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
        var open = (await fixture.ReadRunAsync(run))!;
        var original = (await ReadApprovalAsync(fixture, open.CursorId!.Value))!;
        var initialToken = original.WakeToken!.Value;

        await Assert.That(await fixture.Coordinator.RecoverApprovalTimeoutAsync(open.Run with { Generation = open.Run.Generation + 1 },
            original.Id, initialToken, ct)).IsFalse();
        await Assert.That(await fixture.Coordinator.RecoverApprovalTimeoutAsync(open.Run, original.Id, Guid.NewGuid(), ct)).IsFalse();
        await Assert.That(await fixture.Coordinator.RecoverApprovalTimeoutAsync(open.Run, Guid.NewGuid(), initialToken, ct)).IsFalse();

        fixture.Fault.Cut(ExecutionTransaction.Resume);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.RecoverApprovalTimeoutAsync(open.Run, original.Id, initialToken, ct));
        await Assert.That((await ReadApprovalAsync(fixture, original.Id))!.WakeToken).IsEqualTo(initialToken);

        await Assert.That(await fixture.Coordinator.RecoverApprovalTimeoutAsync(open.Run, original.Id, initialToken, ct)).IsTrue();
        var repaired = (await ReadApprovalAsync(fixture, original.Id))!;
        await Assert.That(repaired.WakeToken).IsNotEqualTo(initialToken);
        await Assert.That(repaired.Deadline).IsEqualTo(original.Deadline);
        await Assert.That(repaired.Outcome).IsNull();
        await Assert.That(await fixture.Coordinator.RecoverApprovalTimeoutAsync(open.Run, original.Id, initialToken, ct)).IsFalse();
        await Assert.That((await fixture.Coordinator.ExpireApprovalAsync(new(open.Run, original.Id, initialToken), cancellationToken: ct)).Receipt).IsNull();
        await Assert.That((await ReadApprovalAsync(fixture, original.Id))!.WakeToken).IsEqualTo(repaired.WakeToken);

        var decisionId = await fixture.WaitForAsync("recovered native timeout delivery", async () =>
        {
            var window = await ReadApprovalAsync(fixture, original.Id);
            return window?.Outcome is DurableApprovalOutcome.TimedOut ? window.DecisionId : null;
        });
        await Assert.That(decisionId).IsEqualTo(repaired.WakeToken!.Value);
        var settled = (await ReadApprovalAsync(fixture, original.Id))!;
        await Assert.That(settled.DecidedAt!.Value).IsGreaterThanOrEqualTo(original.Deadline!.Value);
        await Assert.That((await fixture.ReadVisitAsync(settled.SuccessorInvocation!.Value))!.Visit.Intent.Node).IsEqualTo("rejected");
        var late = await fixture.Coordinator.DecideApprovalAsync(open.Run, original.Id,
            new(Guid.NewGuid(), "reviewer", true, new HashSet<string> { "review.accept" }), ct);
        await Assert.That(late.Receipt).IsEqualTo(settled);
        await Assert.That(late.NextIntent).IsNull();
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
        await Assert.That(await fixture.Coordinator.RecoverApprovalTimeoutAsync(open.Run, original.Id, repaired.WakeToken!.Value, ct)).IsFalse();
    }
}
