using System.Collections.Immutable;
using System.Data;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow;

/// <summary>One owned handle. A null sequence indicates that the child has yet to commit its final receipt.</summary>
public sealed record WorkflowChildStatus(
    string Key, Guid CallId, bool Eligible, long? Sequence, EdgeKind? Outcome);

/// <summary>Membership and successor of one wait occurrence, without any child input or result payloads.</summary>
public sealed record WorkflowChildSelection(
    Guid Id, string Node, long Revision, ImmutableArray<WorkflowChildStatus> Children, Guid? Winner, Guid? Successor);

public sealed partial class WorkflowHistoryReader
{
    /// <summary>Reads the current wait or a prior occurrence for a parent authorized by the host.</summary>
    /// <remarks>Pass the exact pinned run identity. A mismatched tenant, activation, generation or wait returns null.</remarks>
    public async Task<WorkflowChildSelection?> ReadChildSelectionAsync(
        WorkflowRunIdentity parent, Guid? occurrence = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(parent);
        await using var connScope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        var conn = connScope.Connection;
        return await EmbeddedWorkflowKernelStore.TryReadKernelChildSelectionAsync(
            conn,
            documents.Options.DatabaseSchemaName,
            parent,
            occurrence,
            cancellationToken);
    }
}
