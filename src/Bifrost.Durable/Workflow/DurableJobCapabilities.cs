using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Strategos.Durable.Workflow.Scheduling;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Durable.Workflow;

/// <summary>Resolves schema-only producer contracts for the active graph independently of workflow membership.</summary>
public sealed class DurableProducerCatalog(CompiledJobCatalog catalog)
{
    internal CoordinatorJobContract? Find(WorkflowActivation active, JobKeyV1 key)
    {
        if (catalog.Header.GraphDigest != active.Manifest.GraphDigest || catalog.Header.ServiceKey != key.Service ||
            active.Manifest.Service != key.Service)
        {
            return null;
        }

        var job = catalog.Jobs.FirstOrDefault(entry => entry.Identity.Service == key.Service && entry.Identity.Job == key.Job &&
            entry.Identity.Version == key.Version);
        return job?.ResultSchema is { } result ? new(new VersionedKey(key.Job, job.Identity.Version), job.InputSchema, result) : null;
    }
}

internal sealed class DurableJobCapabilities(
    RemoteJobPrincipal caller, IJobStartPolicy policy, WorkflowActivationCatalog activations, DurableDispatchRoutes routes,
    IEnumerable<RemoteJobInput> inputs, IServiceProviderIsService registered, DurableProducerCatalog catalog) : IJobCapabilities
{
    public async ValueTask<JobCarrierCapabilities?> GetCapabilitiesAsync(JobKeyV1 job, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(caller.TenantId) || string.IsNullOrWhiteSpace(caller.ActorId) ||
            await policy.AuthorizeAsync(caller, job, JobStartOperation.Read, cancellationToken).ConfigureAwait(false) != JobStartAccess.Allowed)
        {
            return null;
        }

        var active = activations.Current;
        var declared = catalog.Find(active, job);
        if (declared is null || job.Service != active.Manifest.Service || !inputs.Any(input => input.Job == job && input.Schema == declared.InputSchema) ||
            routes.Find(active.Manifest.GraphDigest, declared.Key) is not { } route)
        {
            return null;
        }

        bool supervised = registered.IsService(typeof(AttemptSupervisor));
        return new(true, route.Limits.ReceiptRetention ?? TimeSpan.MaxValue, supervised, supervised,
            registered.IsService(typeof(PostgresWorkflowScheduleJournal)), registered.IsService(typeof(IRemoteJobStatusByWorkId)));
    }
}
