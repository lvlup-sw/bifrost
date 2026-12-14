using Bifrost.Contracts;

using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Npgsql;

using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow;

/// <summary>Authorizes the unfinished-run census of a service.</summary>
/// <remarks>A census with no tenant counts the runs of every tenant, so grant it only to operators who may see all tenants.</remarks>
public interface IWorkflowRunCensusAccess
{
    /// <summary>Checks the actor's grant to count the runs of the service, for one tenant or, when <paramref name="tenant"/> is null, for every tenant.</summary>
    ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, string service, string? tenant, CancellationToken cancellationToken);
}

public static partial class DurableRemoteJobRegistration
{
    /// <summary>Registers the unfinished-run census on a durable coordinator host with an explicit access policy.</summary>
    /// <remarks>The census counts every run in the host's workflow document schema, so each service needs its own schema.</remarks>
    /// <typeparam name="TAccess">The policy that grants the census per service and tenant.</typeparam>
    /// <param name="services">The host service collection.</param>
    /// <returns>The same collection.</returns>
    public static IServiceCollection AddBifrostWorkflowRunCensus<TAccess>(this IServiceCollection services)
        where TAccess : class, IWorkflowRunCensusAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddScoped<IWorkflowRunCensusAccess, TAccess>();
        services.TryAddScoped<IWorkflowRunCensus>(provider => new DurableWorkflowRunCensus(
            provider.GetRequiredService<IDocumentStore>(),
            provider.GetRequiredService<WorkflowActivationCatalog>(),
            provider.GetRequiredService<IWorkflowRunCensusAccess>(),
            DurableWorkflowRegistration.TryGetDataSource(provider)));
        return services;
    }
}

/// <summary>Counts unfinished runs in the host's durable store and classifies each by the node it waits at.</summary>
/// <remarks>
/// A run is unfinished while it has no terminal outcome and still has a next node or an open rollback. A run that waits for
/// review keeps its next node, so it counts. The wait kind comes from the next node of the run's activation; a run whose
/// activation the host does not serve counts as unfinished with no wait kind.
/// </remarks>
internal sealed class DurableWorkflowRunCensus(
    IDocumentStore documents,
    WorkflowActivationCatalog catalog,
    IWorkflowRunCensusAccess access,
    NpgsqlDataSource? dataSource = null)
    : IWorkflowRunCensus
{
    private const int MaxEntries = 1000;

    public async ValueTask<WorkflowRunCensusV1?> ReadAsync(RemoteJobPrincipal principal, string service, string? tenant, string? activationId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        if (tenant is not null)
        {
            _ = new OperationKey(tenant);
        }

        if (service != catalog.Current.Manifest.Service || !await access.AllowsAsync(principal, service, tenant, cancellationToken))
        {
            return null;
        }

        await using var session = documents.QuerySession();
        IQueryable<WorkflowRunDocument> runs = session.Query<WorkflowRunDocument>().Where(run => run.TerminalOutcome == null);
        if (tenant is not null)
        {
            runs = runs.Where(run => run.Run.Tenant == tenant);
        }

        if (activationId is not null)
        {
            runs = runs.Where(run => run.Run.ActivationId == activationId);
        }

        var groups = new Dictionary<(string? Activation, string Graph, string Workflow, long Version), OpenGroup>();
        await foreach (var run in runs.Select(run => new OpenRun(run.Run.ActivationId, run.Run.GraphDigest, run.Run.Workflow, run.NextNode, run.Rollback))
            .ToAsyncEnumerable(cancellationToken))
        {
            if (run.NextNode is null && run.Rollback is not { Completed: false })
            {
                continue;
            }

            var key = (run.ActivationId, run.GraphDigest, run.Workflow.Name, run.Workflow.Version);
            if (!groups.TryGetValue(key, out var group))
            {
                if (groups.Count == MaxEntries)
                {
                    throw new InvalidOperationException(
                        $"The run census has more than {MaxEntries} activation and workflow entries. Filter by tenant or activation.");
                }

                groups[key] = group = new OpenGroup(run.Workflow);
            }

            group.Add(run.NextNode);
        }

        if (dataSource is not null)
        {
            var kernelRuns = await EmbeddedWorkflowKernelStore.ReadUnfinishedKernelRunsForCensusAsync(
                dataSource,
                documents.Options.DatabaseSchemaName,
                tenant,
                activationId,
                cancellationToken);
            foreach (var kRun in kernelRuns)
            {
                var key = ((string?)kRun.ActivationId, kRun.GraphDigest, kRun.Workflow.Name, (long)kRun.Workflow.Version);
                if (!groups.TryGetValue(key, out var group))
                {
                    if (groups.Count == MaxEntries)
                    {
                        throw new InvalidOperationException(
                            $"The run census has more than {MaxEntries} activation and workflow entries. Filter by tenant or activation.");
                    }

                    groups[key] = group = new OpenGroup(kRun.Workflow);
                }

                group.Add(kRun.NextNode);
            }
        }

        var entries = groups
            .Select(pair => this.Entry(pair.Key.Activation, pair.Key.Graph, pair.Value))
            .OrderBy(entry => entry.ActivationId, StringComparer.Ordinal)
            .ThenBy(entry => entry.Workflow, StringComparer.Ordinal)
            .ThenBy(entry => entry.WorkflowVersion)
            .ToArray();
        return new(1, service, entries, tenant, activationId);
    }

    private WorkflowRunCensusEntryV1 Entry(string? activationId, string graphDigest, OpenGroup group)
    {
        var activation = activationId is null ? null : catalog.Find(activationId);
        var standing = activation is null ? WorkflowActivationStandingV1.NotServed
            : ReferenceEquals(activation, catalog.Current) ? WorkflowActivationStandingV1.Current : WorkflowActivationStandingV1.Retained;
        var nodes = activation?.Coordinator.Workflows.FirstOrDefault(flow => flow.Key == group.Workflow)?.Nodes
            .ToDictionary(node => node.Key, node => node.Kind, StringComparer.Ordinal);
        long sleeping = 0, signal = 0, approval = 0;
        foreach (var (node, count) in group.ByNextNode)
        {
            if (nodes is null || !nodes.TryGetValue(node, out var kind))
            {
                continue;
            }

            sleeping += kind == NodeKind.Sleep ? count : 0;
            signal += kind == NodeKind.Signal ? count : 0;
            approval += kind == NodeKind.Approval ? count : 0;
        }

        return new(graphDigest, group.Workflow.Name, group.Workflow.Version, standing, group.Unfinished, sleeping, signal, approval, activationId);
    }

    /// <summary>The running counts of one activation and workflow version, kept per next node so that no run row stays in memory.</summary>
    private sealed class OpenGroup(VersionedKey workflow)
    {
        public VersionedKey Workflow { get; } = workflow;

        public long Unfinished { get; private set; }

        public Dictionary<string, long> ByNextNode { get; } = new(StringComparer.Ordinal);

        public void Add(string? nextNode)
        {
            this.Unfinished++;
            if (nextNode is not null)
            {
                this.ByNextNode[nextNode] = this.ByNextNode.GetValueOrDefault(nextNode) + 1;
            }
        }
    }

    private sealed record OpenRun(string? ActivationId, string GraphDigest, VersionedKey Workflow, string? NextNode, WorkflowRollbackState? Rollback);
}
