using Bifrost.Execution;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task InspectionSourceProjectsRunsPoolSlicesAndDecidesApprovalsAgainstPostgres()
    {
        await using var fixture = await Fixture.StartAsync(service: Compile(approvalFirst: true));
        await using var scope = fixture.OpenEffectScope();
        var inspection = scope.ServiceProvider.GetRequiredService<IWorkflowInspectionSource>();

        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        await Assert.That(await fixture.Coordinator.StartAsync(run, Json(7), inputs)).IsNull();

        var runs = await inspection.ReadWorkflowRunsAsync(run.Workflow, 10);
        var projectedRun = runs.Single(item => item.Tenant == run.Tenant && item.Scope == run.Scope);
        await Assert.That(projectedRun.NextNode).IsNotNull();

        var openApprovals = await inspection.ReadApprovalsAsync(includeResolved: false, maxApprovals: 10);
        var pending = openApprovals.Single(item => item.RunId == projectedRun.RunId);
        await Assert.That(pending.Status).IsEqualTo("Pending");

        var loaded = await inspection.FindApprovalAsync(pending.CursorId);
        await Assert.That(loaded).IsNotNull();
        await Assert.That(loaded!.CursorId).IsEqualTo(pending.CursorId);

        var decided = await inspection.DecideApprovalAsync(
            pending.CursorId,
            Guid.NewGuid(),
            "reviewer-1",
            approved: true,
            new HashSet<string>(StringComparer.Ordinal) { "review.accept" });
        await Assert.That(decided).IsNotNull();
        await Assert.That(decided!.Status).IsEqualTo("Approved");
        await Assert.That(decided.Actor).IsEqualTo("reviewer-1");

        for (int i = 0; i < 3; i++)
        {
            await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(7), inputs);
        }

        var limited = await inspection.ReadWorkflowRunsAsync(run.Workflow, 2);
        await Assert.That(limited.Count).IsEqualTo(2);
        await Assert.That(limited.All(item => item.TerminalOutcome is null)).IsTrue();
        await Assert.That(await inspection.ReadWorkflowRunsAsync(new(run.Workflow.Name, run.Workflow.Version + 1), 2)).IsEmpty();
        var newest = await inspection.ReadApprovalsAsync(includeResolved: false, maxApprovals: 2);
        await Assert.That(newest.Count).IsEqualTo(2);
        await Assert.That(newest.All(item => item.Status == "Pending")).IsTrue();
        await Assert.That(newest[0].OpenedAt >= newest[1].OpenedAt).IsTrue();

        var poolStore = await inspection.ReadPoolStoreAsync();
        await Assert.That(poolStore.Pools).IsNotNull();
        await Assert.That(poolStore.Slices.Any(slice => slice.Tenant == run.Tenant)).IsTrue();
    }
}
