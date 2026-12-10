using Bifrost.Contracts;
using Bifrost.Execution;

namespace Bifrost.Durable.Workflow;

/// <summary>A retained-work query bounded to one scope, generation and admission time window.</summary>
/// <param name="Job">The job and version to find. Set <see cref="AllVersions"/> to find every version of the job.</param>
/// <param name="Scope">The application's workflow scope identifier.</param>
/// <param name="Generation">The workflow generation to find.</param>
/// <param name="AdmittedFrom">Inclusive UTC start of the admission window.</param>
/// <param name="AdmittedBefore">Exclusive UTC end, at most one day after the start.</param>
/// <param name="Limit">The number of visible results, from one to one hundred.</param>
/// <param name="AfterWorkId">The last visible work ID from the preceding page, if any.</param>
public sealed record WorkflowWorkSearchQuery(
    JobKeyV1 Job, string Scope, long Generation, DateTimeOffset AdmittedFrom, DateTimeOffset AdmittedBefore,
    int Limit = 25, Guid? AfterWorkId = null)
{
    /// <summary>An optional current state for returned items.</summary>
    public JobStateV1? State { get; init; }

    /// <summary>Finds work of every version of the job name, not only the named version.</summary>
    /// <remarks>Each returned item carries its own job version. The access policy is asked once for each other version found,
    /// and items of a refused version are left out.</remarks>
    public bool AllVersions { get; init; }
}

/// <summary>The currently visible work ordered by admission time and work ID.</summary>
/// <param name="Items">The committed retained statuses visible to the caller.</param>
/// <param name="NextAfterWorkId">Present when another visible row was found in the window.</param>
/// <param name="WindowTooBroad">The authorized scope census exceeded the scan budget. Narrow the admission window.</param>
public sealed record WorkflowWorkSearchPage(
    IReadOnlyList<JobStatusV1> Items, Guid? NextAfterWorkId, bool WindowTooBroad = false);

/// <summary>Discovers retained work through the application scope grant and current visit policy.</summary>
public interface IRemoteWorkflowWorkSearch
{
    /// <summary>Searches from a host-authenticated actor. An unavailable scope or cursor returns null.</summary>
    ValueTask<WorkflowWorkSearchPage?> SearchAsync(
        RemoteJobPrincipal principal, WorkflowWorkSearchQuery query, CancellationToken cancellationToken = default);
}
