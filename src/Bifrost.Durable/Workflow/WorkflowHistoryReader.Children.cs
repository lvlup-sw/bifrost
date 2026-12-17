using System.Collections.Immutable;
using System.Data;
using Bifrost.Execution.Continuation;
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
        await using (var session = documents.LightweightSession(IsolationLevel.RepeatableRead))
        {
            await session.BeginTransactionAsync(cancellationToken);
            var run = await session.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(parent), cancellationToken);
            if (run is not null)
            {
                if (run.Run != parent) return null;
                if (occurrence is null && session.Connection is { } connection)
                {
                    run = await WorkflowActivationStore.OverlayRunCursorOnConnectionAsync(
                        null, documents, connection, null, run, cancellationToken);
                }

                if ((occurrence ?? run.CursorId) is not { } id) return null;
                var wait = await session.LoadAsync<WorkflowChildWait>(id, cancellationToken);
                if (wait is null || wait.ParentId != run.Id) return null;
                var results = (await session.LoadManyAsync<WorkflowChildTerminalDocument>(cancellationToken,
                    wait.Members.Select(m => m.CallId))).ToDictionary(o => o.Id);
                var children = ImmutableArray.CreateBuilder<WorkflowChildStatus>(wait.Members.Length);
                foreach (var member in wait.Members)
                {
                    results.TryGetValue(member.CallId, out var result);
                    children.Add(new(member.Key, member.CallId, wait.Eligible.Contains(member.CallId), result?.Sequence, result?.Outcome));
                }

                return new(wait.Id, wait.Node, wait.Revision, children.MoveToImmutable(), wait.Winner, wait.Successor);
            }
        }

        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        return await EmbeddedWorkflowKernelStore.TryReadKernelChildSelectionAsync(
            conn,
            documents.Options.DatabaseSchemaName,
            parent,
            occurrence,
            cancellationToken);
    }
}
