using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Services;

namespace Bifrost.PrAssurance;

internal sealed class AssuranceProducer : IDurableWorkflowStartPolicy
{
    private ReviewSnapshot? authorized;
    private RepairState? authorizedRepair;
    internal RemoteJobPrincipal Principal { get; private set; } = null!;
    internal string Delivery => AssuranceIdentity.Digest(this.Snapshot.Scope, this.Snapshot.Generation.ToString(CultureInfo.InvariantCulture));
    private ReviewSnapshot Snapshot => this.authorized ?? throw new InvalidOperationException("A normalized, authorized PR event is required.");

    internal static void Register(IServiceCollection services)
    {
        services.AddScoped<AssuranceProducer>();
        services.AddScoped<IDurableWorkflowStartPolicy>(s => s.GetRequiredService<AssuranceProducer>());
        services.AddScoped(s => s.GetRequiredService<AssuranceProducer>().Principal);
        services.AddScoped<AssuranceIngress>();
        services.AddDurableWorkflowStarts(AssuranceJson.State);
    }

    internal void Authorize(ReviewSnapshot snapshot, string actor)
    {
        if (this.authorized is not null)
        {
            throw new InvalidOperationException("Each authenticated contribution has its own producer scope.");
        }

        this.authorized = snapshot;
        this.Principal = new() { TenantId = snapshot.Tenant, ActorId = actor };
    }

    internal void AuthorizeRepair(RepairState state, string actor)
    {
        this.Authorize(state.Snapshot, actor);
        this.authorizedRepair = state;
    }

    public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(RemoteJobPrincipal principal, string service, VersionedKey workflow,
        string schema, JsonElement state, string delivery, CancellationToken ct)
    {
        if (principal != this.Principal || service != AssuranceDefinition.ServiceKey || delivery != this.Delivery)
        {
            return ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Forbidden));
        }

        var allowed = this.authorizedRepair is { } repair
            ? Matches(AssuranceDefinition.Workflows.RepairFindingV1) && AssuranceJson.Read<RepairState>(state) == repair
                && repair.Operation == this.Snapshot.RepairOperation() && repair.Candidate is null && repair.PendingReview is null
            : Matches(AssuranceDefinition.Workflows.ReviewGenerationV1) && AssuranceJson.Read<ReviewState>(state) is
                { Evidence: null, PendingReview: null } review && review.Snapshot == this.Snapshot && review.Operation == this.Snapshot.ReviewOperation();
        if (!allowed)
        {
            return ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Forbidden));
        }

        return ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Allowed,
            AssuranceJson.Element(this.Snapshot), this.Snapshot.Scope, this.Snapshot.Generation));

        bool Matches<T>(WorkflowHandle<T> handle) => workflow.Name == handle.Workflow &&
            workflow.Version == handle.Version && schema == handle.StateSchema;
    }
}
