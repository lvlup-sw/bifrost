using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using TUnit.Assertions.Enums;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task RunHistoryPagesOnlyCommittedTransitionsAcrossRestart()
    {
        var schema = "h" + Guid.NewGuid().ToString("N");
        WorkflowRunDocument open;
        IReadOnlyList<WorkflowHistoryEntry> beforeRestart;
        await using (var fixture = await StartEmissionFixtureAsync(schema, spendFirst: true, history: true))
        {
            var run = fixture.NewRun() with { Workflow = new("repair-finding", 7) };
            var input = JsonSerializer.SerializeToElement(Digest("candidate bytes"));
            await fixture.Coordinator.StartAsync(run, input, Inputs(DateTimeOffset.UtcNow));
            open = (await fixture.ReadRunAsync(run))!;
            var reader = new WorkflowHistoryReader(fixture.Documents);
            var first = (await reader.ReadAsync(run.Tenant, run.Scope, open.Id))!;
            await Assert.That(first.Entries.Single().Node).IsEqualTo(TerminalEmissionProbe.SpendGate);
            await Assert.That(first.NextNode).IsEqualTo(TerminalEmissionProbe.SpendGate);
            await Assert.That(await reader.ReadAsync("another-tenant", run.Scope, open.Id)).IsNull();
            await Assert.That(await reader.ReadAsync(run.Tenant, "another-scope", open.Id)).IsNull();
            var last = (await reader.ReadAsync(run.Tenant, run.Scope, open.Id, after: long.MaxValue))!;
            await Assert.That(last.Entries).IsEmpty();
            await Assert.That(last.HasMore).IsFalse();
            var spend = new WorkflowApprovalDecision(Guid.NewGuid(), "spender", true, new HashSet<string> { TerminalEmissionProbe.SpendGrant });
            await fixture.Coordinator.DecideApprovalAsync(open.Run, open.CursorId!.Value, spend);
            await fixture.Coordinator.DecideApprovalAsync(open.Run, open.CursorId.Value, spend);
            var patch = (await fixture.ReadRunAsync(run))!;
            var approve = new WorkflowApprovalDecision(Guid.NewGuid(), "approver", true, PatchGrants);
            fixture.Fault.Cut(ExecutionTransaction.Resume, "documents");
            await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.DecideApprovalAsync(open.Run, patch.CursorId!.Value, approve));
            var afterRollback = (await reader.ReadAsync(run.Tenant, run.Scope, open.Id, after: 1))!;
            await Assert.That(afterRollback.Entries.Select(row => row.Kind)).IsEquivalentTo(["ApprovalDecided", "ApprovalOpened"], CollectionOrdering.Matching);
            await fixture.Coordinator.DecideApprovalAsync(open.Run, patch.CursorId!.Value, approve);
            var final = (await reader.ReadAsync(run.Tenant, run.Scope, open.Id))!;
            await Assert.That(final.NextNode).IsNull();
            beforeRestart = final.Entries;
            await Assert.That(beforeRestart.Select(row => row.Sequence)).IsEquivalentTo([1L, 2L, 3L, 4L, 5L], CollectionOrdering.Matching);
            await Assert.That(beforeRestart.Select(row => row.Kind)).IsEquivalentTo(
                ["ApprovalOpened", "ApprovalDecided", "ApprovalOpened", "ApprovalDecided", "TerminalEmitted"], CollectionOrdering.Matching);
            await Assert.That(beforeRestart[^1].Detail).IsEqualTo(TerminalEmissionProbe.PatchSchema);
            await Assert.That(beforeRestart[^1].OccurrenceId).IsEqualTo(WorkflowEmissionReceipt.Key(open.Run, 3, TerminalEmissionProbe.PatchEnd));
        }

        await using var reopened = await StartEmissionFixtureAsync(schema, spendFirst: true, history: true);
        var restored = new WorkflowHistoryReader(reopened.Documents);
        var entries = new List<WorkflowHistoryEntry>();
        bool more;
        do
        {
            var page = (await restored.ReadAsync(open.Run.Tenant, open.Run.Scope, open.Id, entries.LastOrDefault()?.Sequence ?? 0, 2))!;
            more = page.HasMore;
            entries.AddRange(page.Entries);
        }
        while (more);
        await Assert.That(entries).IsEquivalentTo(beforeRestart, CollectionOrdering.Matching);
    }

    [Test]
    public async Task RunHistorySequencesConcurrentWritersInCommitOrder()
    {
        await using var fixture = await StartEmissionFixtureAsync("h" + Guid.NewGuid().ToString("N"), history: true);
        var requested = fixture.NewRun() with { Workflow = new("repair-finding", 7) };
        await fixture.Coordinator.StartAsync(requested, JsonSerializer.SerializeToElement(Digest("candidate")), Inputs(DateTimeOffset.UtcNow));
        var open = (await fixture.ReadRunAsync(requested))!;
        var reader = new WorkflowHistoryReader(fixture.Documents);
        using var scope = fixture.OpenEffectScope();
        var transactions = scope.ServiceProvider.GetRequiredService<WorkflowTransactions>();
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var earlier = Guid.NewGuid();
        var later = Guid.NewGuid();
        var earlierWriter = transactions.ExecuteAsync(ExecutionTransaction.Resume, earlier, null, async (context, ct) =>
        {
            context.Record(open.Run, "WorkerReserved", "parallel-arm-a", DateTimeOffset.UtcNow, earlier, 1);
            ready.SetResult();
            await release.Task.WaitAsync(ct);
            return true;
        }, timeout.Token);
        try
        {
            await ready.Task.WaitAsync(timeout.Token);
            await transactions.ExecuteAsync(ExecutionTransaction.Resume, later, null, (context, _) =>
            {
                context.Record(open.Run, "WorkerReserved", "parallel-arm-b", DateTimeOffset.UtcNow, later, 1);
                return Task.FromResult(true);
            }, timeout.Token);
            var live = (await reader.ReadAsync(open.Run.Tenant, open.Run.Scope, open.Id, after: 1))!.Entries.Single();
            await Assert.That(live.OccurrenceId).IsEqualTo(later);
            release.SetResult();
            await earlierWriter;
            var resumed = (await reader.ReadAsync(open.Run.Tenant, open.Run.Scope, open.Id, after: live.Sequence))!.Entries.Single();
            await Assert.That(resumed.OccurrenceId).IsEqualTo(earlier);
            await Assert.That(resumed.Sequence).IsEqualTo(live.Sequence + 1);
        }
        finally
        {
            release.TrySetResult();
            await earlierWriter;
        }
    }

    [Test]
    public async Task ManualSupervisorPagesKernelLaunchHistoryAcrossRetries()
    {
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            supervisedRetry: true, useWorkflowKernel: true, configureProducer: services => services.AddWorkflowHistory());
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var run = fixture.NewRun();
        var intent = (await fixture.Coordinator.StartAsync(run, Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var work = await fixture.WaitForAsync("manual kernel grant", async () => await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT work_id FROM bifrost_allocation.intent WHERE tenant = $1 AND invocation_id = $2",
            run.Tenant, intent.InvocationId) as Guid?);
        await Assert.That(await fixture.ReadVisitAsync(intent.InvocationId)).IsNull();
        var claim = (await supervisor.ClaimAsync(intent.Address, work))!;
        var reader = new WorkflowHistoryReader(fixture.Documents);
        Task<WorkflowHistoryPage?> Read(long after = 0) => reader.ReadAsync(run.Tenant, run.Scope, WorkflowRunDocument.Key(run), after);
        var initial = (await Read())!.Entries;
        await Assert.That(initial[^1].Kind).IsEqualTo("StepDispatched");
        var first = (await supervisor.AdvanceAsync(claim)).LaunchId!.Value;
        var reserved = (await Read(initial[^1].Sequence))!.Entries.Single();
        await Assert.That(reserved.Kind).IsEqualTo("WorkerReserved");
        await Assert.That(reserved.OccurrenceId).IsEqualTo(first);
        await Assert.That(reserved.Attempt).IsEqualTo(1);
        runner.Fail(first);
        await supervisor.AdvanceAsync(claim);
        var second = (await supervisor.AdvanceAsync(claim)).LaunchId!.Value;
        runner.Fail(second);
        await supervisor.AdvanceAsync(claim);
        var entries = (await Read(reserved.Sequence))!.Entries.Where(row => row.Kind.StartsWith("Worker", StringComparison.Ordinal)).ToArray();
        await Assert.That(entries.Select(row => row.Kind)).IsEquivalentTo(["WorkerClosed", "WorkerReserved", "WorkerClosed"], CollectionOrdering.Matching);
        await Assert.That(entries.Select(row => row.Attempt!.Value)).IsEquivalentTo([1, 2, 2], CollectionOrdering.Matching);
        await Assert.That(entries.Select(row => row.OccurrenceId)).IsEquivalentTo([first, second, second], CollectionOrdering.Matching);
        await Assert.That(entries[0].Detail).IsEqualTo("Failed");
    }

    [Test]
    public async Task RunHistoryDistinguishesEveryRetriedWorkerLaunch()
    {
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            supervisedRetry: true, configureProducer: services => services.AddWorkflowHistory());
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var run = (await fixture.ReadVisitAsync(claim.Address.InvocationId))!.Visit.Intent.Run;
        var reader = new WorkflowHistoryReader(fixture.Documents);
        Task<WorkflowHistoryPage?> Read() => reader.ReadAsync(run.Tenant, run.Scope, WorkflowRunDocument.Key(run));
        fixture.Fault.Cut(ExecutionTransaction.Admit, "documents");
        await Assert.ThrowsAsync<FixtureFault>(() => supervisor.AdvanceAsync(claim));
        await Assert.That((await Read())!.Entries).IsEmpty();
        var first = (await supervisor.AdvanceAsync(claim)).LaunchId!.Value;
        runner.Fail(first);
        await supervisor.AdvanceAsync(claim);
        var second = (await supervisor.AdvanceAsync(claim)).LaunchId!.Value;
        runner.Fail(second);
        await supervisor.AdvanceAsync(claim);
        var entries = (await Read())!.Entries;
        await Assert.That(entries.Select(row => row.Kind)).IsEquivalentTo(["WorkerReserved", "WorkerClosed", "WorkerReserved", "WorkerClosed"], CollectionOrdering.Matching);
        await Assert.That(entries.Select(row => row.Attempt!.Value)).IsEquivalentTo([1, 1, 2, 2], CollectionOrdering.Matching);
        await Assert.That(entries.Select(row => row.OccurrenceId)).IsEquivalentTo([first, first, second, second], CollectionOrdering.Matching);
        await Assert.That(entries[1].Detail).IsEqualTo("Failed");
    }
}
