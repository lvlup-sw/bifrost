using Bifrost.Collections;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

/// <summary>Resolves schema-only producer contracts for the active graph independently of workflow membership.</summary>
public sealed class DurableProducerCatalog(CompiledJobCatalog catalog)
{
    internal void Validate(WorkflowActivation active, DurableDispatchRoutes routes, IEnumerable<RemoteJobInput> inputs)
    {
        if (catalog.Header.GraphDigest != active.Manifest.GraphDigest || catalog.Header.ServiceKey != active.Manifest.Service)
        {
            throw new InvalidOperationException("The producer catalog must match the active graph and service.");
        }

        var declared = catalog.Jobs.ToDictionary(job => new JobKeyV1(job.Identity.Service, job.Identity.Job, job.Identity.Version));
        var registered = inputs.ToDictionary(input => input.Job);
        foreach (var (key, job) in declared)
        {
            var version = new VersionedKey(key.Job, job.Identity.Version);
            if (key.Service != active.Manifest.Service || string.IsNullOrWhiteSpace(job.ResultSchema) ||
                !registered.TryGetValue(key, out var input) || input.Schema != job.InputSchema ||
                routes.Find(active.Manifest.GraphDigest, version) is null)
            {
                throw new InvalidOperationException($"Job {key} requires matching producer schemas, input metadata and an active route.");
            }

            _ = active.Manifest.GetExecutable(version);
        }
    }

    internal CoordinatorJobContract? Find(WorkflowActivation active, JobKeyV1 key)
    {
        if (catalog.Header.GraphDigest != active.Manifest.GraphDigest || catalog.Header.ServiceKey != key.Service ||
            active.Manifest.Service != key.Service)
        {
            return null;
        }

        var job = catalog.Jobs.FirstOrDefault(key, static (key, entry) => entry.Identity.Service == key.Service && entry.Identity.Job == key.Job &&
            entry.Identity.Version == key.Version);
        return job?.ResultSchema is { } result ? new(new VersionedKey(key.Job, job.Identity.Version), job.InputSchema, result) : null;
    }
}

internal sealed class DurableJobCapabilities(
    IJobStartPolicy policy, WorkflowActivationCatalog activations, DurableDispatchRoutes routes,
    IEnumerable<RemoteJobInput> inputs, IServiceProviderIsService registered, DurableProducerCatalog catalog) : IStandaloneJobCapabilities
{
    public async ValueTask<JobCarrierCapabilities?> GetCapabilitiesAsync(RemoteJobPrincipal caller, JobKeyV1 job, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(caller.TenantId) || string.IsNullOrWhiteSpace(caller.ActorId) ||
            await policy.AuthorizeAsync(caller, job, JobStartOperation.Read, cancellationToken) != JobStartAccess.Allowed)
        {
            return null;
        }

        var active = activations.Current;
        var declared = catalog.Find(active, job);
        if (declared is null || job.Service != active.Manifest.Service || !inputs.Any((job, declared), static (state, input) => input.Job == state.job && input.Schema == state.declared.InputSchema) ||
            routes.Find(active.Manifest.GraphDigest, declared.Key) is not { } route)
        {
            return null;
        }

        bool supervised = registered.IsService(typeof(AttemptSupervisor));
        bool management = registered.IsService(typeof(IRemoteRevisionCheckedJobWorkStop)) ||
            registered.IsService(typeof(IRemoteJobEffectFreeRerun)) ||
            registered.IsService(typeof(IRemoteJobExternalRerun)) ||
            registered.IsService(typeof(IRemoteEffectReview));
        return new(true, route.Limits.ReceiptRetention ?? TimeSpan.MaxValue, supervised, supervised,
            registered.IsService(typeof(PostgresWorkflowScheduleJournal)), management);
    }
}
