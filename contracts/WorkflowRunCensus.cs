using Bifrost.Contracts;

namespace Bifrost.Execution;

/// <summary>Counts the unfinished runs of a service per activation and workflow version, for a drain before a graph change.</summary>
/// <remarks>
/// A run is unfinished until it records a terminal outcome, including while it sleeps, waits for a signal, an approval or a
/// review, or rolls back. Each entry says whether the reading host can resume that activation.
/// </remarks>
public interface IWorkflowRunCensus
{
    /// <summary>Returns the census, or null when the actor lacks a census grant for the service and tenant.</summary>
    /// <param name="principal">The authenticated actor.</param>
    /// <param name="service">The service whose runs to count.</param>
    /// <param name="tenant">The tenant to count, or null for every tenant.</param>
    /// <param name="activationId">The activation to count, or null for every activation.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    ValueTask<WorkflowRunCensusV1?> ReadAsync(RemoteJobPrincipal principal, string service, string? tenant, string? activationId,
        CancellationToken cancellationToken = default);
}
