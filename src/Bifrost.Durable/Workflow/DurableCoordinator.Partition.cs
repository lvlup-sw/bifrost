using System.Text;
using System.Text.Json;

using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>The partition already belongs to a nonterminal workflow. Retry after it settles.</summary>
public sealed class WorkflowPartitionBusyException : InvalidOperationException
{
    internal WorkflowPartitionBusyException() : base("Another run owns this workflow partition.")
    {
    }
}

public sealed partial class DurableCoordinator
{
    /// <summary>Starts a single owner per authenticated tenant and logical partition in this workflow store.</summary>
    /// <remarks>Use a distinct initial scope for each run. The committed owner survives parking, review and
    /// host replacement. Only a terminal cursor allows transfer. Contenders receive a conflict without allocation.</remarks>
    public Task<DispatchIntent?> StartPartitionedAsync(RemoteJobPrincipal principal, string partition,
        WorkflowRunIdentity run, JsonElement initialState, WorkflowActivationInputs inputs,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(run);
        ArgumentException.ThrowIfNullOrWhiteSpace(partition);
        ArgumentException.ThrowIfNullOrWhiteSpace(principal.ActorId);
        ArgumentException.ThrowIfNullOrWhiteSpace(principal.TenantId);
        if (run.Tenant != principal.TenantId || principal.ActorId.Length > 256)
            throw new UnauthorizedAccessException("Partition outside the authenticated tenant.");
        if (partition.Contains('\0') || Encoding.UTF8.GetByteCount(partition) > 512 || run.Generation != 1)
            throw new ArgumentException("Partition starts require a bounded key and a fresh workflow scope.", nameof(partition));
        return this.StartAuthorizedAsync(run, initialState, inputs, principal.ActorId, cancellationToken,
            partition: partition);
    }
}
