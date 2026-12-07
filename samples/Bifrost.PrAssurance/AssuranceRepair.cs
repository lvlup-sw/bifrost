using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Strategos.Durable.Workflow;

namespace Strategos.PrAssurance;

// Trusted operator entry points. Both workflows share the PR's generation fence.
internal sealed class AssuranceRepair(AssuranceHost host)
{
    // Intake replay keeps the original deadline, including time for the 24-hour spend gate.
    internal async Task<WorkflowStartReceipt> StartAsync(ReviewSnapshot snapshot, AssuranceAuthority authority, string actor, CancellationToken ct)
    {
        RequireScope(snapshot, authority, AssuranceIngress.Grant);
        var reads = host.StateReader();
        var review = await reads.ReadAsync(snapshot, ct).ConfigureAwait(false);
        if (review is not { Evidence: not null, ReceivedAt: { } received } || !review.Summary.Contains('\t') ||
            !await reads.IsCurrentAsync(snapshot, ct).ConfigureAwait(false))
        {
            throw new InvalidOperationException("Repair requires a current, completed review with the summary-tabs finding.");
        }

        var deadline = received.AddDays(2);
        if (deadline <= DateTimeOffset.UtcNow.AddHours(24))
        {
            throw new InvalidOperationException("The repair intake window has insufficient remaining time for the spend gate and patch admission.");
        }

        var state = new RepairState(snapshot, review.Summary, deadline);
        await using var scope = host.Services.CreateAsyncScope();
        var producer = scope.ServiceProvider.GetRequiredService<AssuranceProducer>();
        producer.AuthorizeRepair(state, actor);
        var result = await scope.ServiceProvider.GetRequiredService<IWorkflowClient>().StartWorkflowAsync(
            AssuranceDefinition.Workflows.RepairFindingV1, state, producer.Delivery, ct).ConfigureAwait(false);
        return result is WorkflowStartResult.Accepted accepted ? accepted.Receipt :
            throw new InvalidOperationException($"Repair start was rejected: {result}.");
    }

    internal Task<WorkflowRunDocument> StatusAsync(ReviewSnapshot snapshot, AssuranceAuthority authority, CancellationToken ct)
    {
        RequireScope(snapshot, authority, AssuranceIngress.Grant);
        return this.LoadAsync(snapshot, ct);
    }

    internal async Task<DurableApprovalResult> DecideAsync(ReviewSnapshot snapshot, AssuranceAuthority authority, string grant,
        string actor, Guid cursorId, Guid decisionId, bool approve, CancellationToken ct)
    {
        if (grant is not (RepairFinding.SpendGrant or RepairFinding.ApplyGrant))
        {
            throw new UnauthorizedAccessException("A repair operator grant is required.");
        }

        RequireScope(snapshot, authority, grant);
        var row = await this.LoadAsync(snapshot, ct).ConfigureAwait(false);
        return await host.Services.GetRequiredService<DurableCoordinator>().DecideApprovalAsync(row.Run, cursorId,
            new WorkflowApprovalDecision(decisionId, actor, approve, new HashSet<string> { grant }), ct).ConfigureAwait(false);
    }

    private async Task<WorkflowRunDocument> LoadAsync(ReviewSnapshot snapshot, CancellationToken ct) =>
        await host.StateReader().ReadRepairAsync(snapshot, ct).ConfigureAwait(false) ??
            throw new InvalidOperationException("No repair exists for this review snapshot.");

    private static void RequireScope(ReviewSnapshot snapshot, AssuranceAuthority authority, string grant)
    {
        if (authority.RequireRepository(snapshot.Repository, grant) != snapshot.Repository ||
            authority.Tenant != snapshot.Tenant || authority.Installation != snapshot.Installation)
        {
            throw new UnauthorizedAccessException("The operator does not have access to this review snapshot.");
        }
    }
}
