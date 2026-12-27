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
            open = (await fixture.ReadRunAsync(run)) ?? throw new InvalidOperationException("Expected non-null value.");
            var reader = new WorkflowHistoryReader(fixture.Documents);
            var first = (await reader.ReadAsync(run.Tenant, run.Scope, open.Id)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(first.Entries.Select(row => row.Kind)).IsEquivalentTo(["WorkflowStarted", "ApprovalOpened"], CollectionOrdering.Matching);
            await Assert.That(first.Entries[^1].Node).IsEqualTo(TerminalEmissionProbe.SpendGate);
            await Assert.That(first.NextNode).IsEqualTo(TerminalEmissionProbe.SpendGate);
            await Assert.That(await reader.ReadAsync("another-tenant", run.Scope, open.Id)).IsNull();
            await Assert.That(await reader.ReadAsync(run.Tenant, "another-scope", open.Id)).IsNull();
            var last = (await reader.ReadAsync(run.Tenant, run.Scope, open.Id, after: long.MaxValue)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(last.Entries).IsEmpty();
            await Assert.That(last.HasMore).IsFalse();
            var spend = new WorkflowApprovalDecision(Guid.NewGuid(), "spender", true, new HashSet<string> { TerminalEmissionProbe.SpendGrant });
            await fixture.Coordinator.DecideApprovalAsync(open.Run, open.CursorId ?? throw new InvalidOperationException("Expected non-null value."), spend);
            await fixture.Coordinator.DecideApprovalAsync(open.Run, open.CursorId.Value, spend);
            var patch = TestValue.Required(await fixture.ReadRunAsync(run));
            var approve = new WorkflowApprovalDecision(Guid.NewGuid(), "approver", true, PatchGrants);
            fixture.Fault.Cut(ExecutionTransaction.Resume);
            await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.DecideApprovalAsync(open.Run, patch.CursorId ?? throw new InvalidOperationException("Expected non-null value."), approve));
            var afterRollback = (await reader.ReadAsync(run.Tenant, run.Scope, open.Id, after: 2)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(afterRollback.Entries.Select(row => row.Kind)).IsEquivalentTo(["ApprovalDecided", "ApprovalOpened"], CollectionOrdering.Matching);
            await fixture.Coordinator.DecideApprovalAsync(open.Run, TestValue.Required(patch.CursorId), approve);
            var final = TestValue.Required(await reader.ReadAsync(run.Tenant, run.Scope, open.Id));
            await Assert.That(final.NextNode).IsNull();
            beforeRestart = final.Entries;
            await Assert.That(beforeRestart.Select(row => row.Sequence)).IsEquivalentTo([1L, 2L, 3L, 4L, 5L, 6L, 7L], CollectionOrdering.Matching);
            await Assert.That(beforeRestart.Select(row => row.Kind)).IsEquivalentTo(
                ["WorkflowStarted", "ApprovalOpened", "ApprovalDecided", "ApprovalOpened", "ApprovalDecided", "WorkflowSucceeded", "TerminalEmitted"],
                CollectionOrdering.Matching);
            await Assert.That(beforeRestart[^1].Detail).IsEqualTo(TerminalEmissionProbe.PatchSchema);
            await Assert.That(beforeRestart[^1].OccurrenceId).IsEqualTo(WorkflowEmissionReceipt.Key(open.Run, 3, TerminalEmissionProbe.PatchEnd));
        }

        await using var reopened = await StartEmissionFixtureAsync(schema, spendFirst: true, history: true);
        var restored = new WorkflowHistoryReader(reopened.Documents);
        var entries = new List<WorkflowHistoryEntry>();
        bool more;
        do
        {
            var page = (await restored.ReadAsync(open.Run.Tenant, open.Run.Scope, open.Id, entries.LastOrDefault()?.Sequence ?? 0, 2)) ?? throw new InvalidOperationException("Expected non-null value.");
            more = page.HasMore;
            entries.AddRange(page.Entries);
        }
        while (more);
        await Assert.That(entries).IsEquivalentTo(beforeRestart, CollectionOrdering.Matching);
    }
}
