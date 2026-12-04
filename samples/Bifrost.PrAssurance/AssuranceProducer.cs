using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Strategos.Durable.Workflow;
using Strategos.Execution;
using Strategos.Services;

namespace Strategos.PrAssurance;

internal sealed class AssuranceProducer : IDurableWorkflowStartPolicy
{
    private ReviewSnapshot? authorized;
    internal RemoteJobPrincipal Principal { get; private set; } = null!;
    internal string Delivery => AssuranceIdentity.Digest(this.Snapshot.Scope, this.Snapshot.Generation.ToString(CultureInfo.InvariantCulture));
    private ReviewSnapshot Snapshot => this.authorized ?? throw new InvalidOperationException("A normalized, authorized PR event is required.");

    internal static void Register(IServiceCollection services)
    {
        services.AddScoped<AssuranceProducer>();
        services.AddScoped<IDurableWorkflowStartPolicy>(s => s.GetRequiredService<AssuranceProducer>());
        services.AddScoped(s => s.GetRequiredService<AssuranceProducer>().Principal);
        services.AddScoped<AssuranceIngress>();
        services.AddDurableWorkflowStarts(AssuranceJson.Options);
    }

    internal void Authorize(ReviewSnapshot snapshot, string actor)
    {
        if (this.authorized is not null)
        {
            throw new InvalidOperationException("Each authenticated contribution has its own producer scope.");
        }

        this.authorized = snapshot;
        this.Principal = new(snapshot.Tenant, actor);
    }

    public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(RemoteJobPrincipal principal, string service, VersionedKey workflow,
        string schema, JsonElement state, string delivery, CancellationToken ct)
    {
        var handle = AssuranceDefinition.Workflows.ReviewGenerationV1;
        if (principal != this.Principal || service != handle.Service || workflow != new VersionedKey(handle.Workflow, handle.Version) ||
            schema != handle.StateSchema || delivery != this.Delivery || AssuranceJson.Read<ReviewState>(state).Snapshot != this.Snapshot)
        {
            return ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Forbidden));
        }

        return ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Allowed,
            AssuranceJson.Element(this.Snapshot), this.Snapshot.Scope, this.Snapshot.Generation));
    }
}
