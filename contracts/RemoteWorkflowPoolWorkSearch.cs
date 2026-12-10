using Bifrost.Contracts;
using Bifrost.Execution;

namespace Bifrost.Durable.Workflow;

/// <summary>The workload class explicitly bound to a durable job route at admission.</summary>
public enum WorkflowWorkClass
{
    /// <summary>Background batch work.</summary>
    Batch,

    /// <summary>Interactive work.</summary>
    Interactive,

    /// <summary>Normal work without interactive credit or batch penalty.</summary>
    Default,
}

/// <summary>An authorized in-process read of current retained workflow work across scopes in one native pool.</summary>
public interface IRemoteWorkflowPoolWorkSearch
{
    /// <summary>Finds a bounded page using the current pool and visit grants.</summary>
    ValueTask<WorkflowPoolWorkSearchPage?> SearchAsync(RemoteJobPrincipal principal, WorkflowPoolWorkSearchQuery query,
        CancellationToken cancellationToken = default);
}

/// <summary>Filters retained work in one exact physical allocation pool.</summary>
public sealed record WorkflowPoolWorkSearchQuery(JobKeyV1 Job, string PhysicalPool,
    DateTimeOffset AdmittedFrom, DateTimeOffset AdmittedBefore, int Limit = 50, WorkflowPoolWorkSearchCursor? Cursor = null)
{
    /// <summary>Filters by current visible work state when supplied.</summary>
    public JobStateV1? State { get; init; }

    /// <summary>Filters by the class recorded with the original visit when supplied.</summary>
    public WorkflowWorkClass? WorkClass { get; init; }

    /// <summary>Finds work of every version of the job name, not only the named version.</summary>
    /// <remarks>Each returned item carries its own job version. The access policy is asked once for each other version found,
    /// and items of a refused version are left out.</remarks>
    public bool AllVersions { get; init; }
}

/// <summary>An in-process continuation bound to the authenticated actor, tenant and complete pool query.</summary>
public sealed class WorkflowPoolWorkSearchCursor
{
    internal WorkflowPoolWorkSearchCursor(RemoteJobPrincipal principal, WorkflowPoolWorkSearchQuery filter, Guid workId) =>
        (this.Principal, this.Filter, this.WorkId) = (principal, filter, workId);

    internal RemoteJobPrincipal Principal { get; }

    internal WorkflowPoolWorkSearchQuery Filter { get; }

    internal Guid WorkId { get; }
}

/// <summary>A page of visible retained work, or a signal to narrow the authorized admission window.</summary>
public sealed record WorkflowPoolWorkSearchPage(
    IReadOnlyList<JobStatusV1> Items, WorkflowPoolWorkSearchCursor? Next, bool WindowTooBroad = false);
