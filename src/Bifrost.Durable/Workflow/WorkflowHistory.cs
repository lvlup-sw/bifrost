using System.Data;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow;

/// <summary>A committed gate, isolated worker attempt, or terminal emission in a workflow run.</summary>
public sealed record WorkflowHistoryEntry(long Sequence, string Kind, string Node, DateTimeOffset OccurredAt,
    Guid OccurrenceId, int? Attempt, string? Detail);

/// <summary>The run position and an ordered page from the same database snapshot.</summary>
public sealed record WorkflowHistoryPage(WorkflowRunIdentity Run, string? NextNode, IReadOnlyList<WorkflowHistoryEntry> Entries, bool HasMore);

/// <summary>Reads durable history for a run in the tenant and scope authorized by the caller.</summary>
public sealed partial class WorkflowHistoryReader(DurableRecordStore documents)
{
    /// <summary>Returns entries after an exclusive sequence, or null when this scope does not contain the run.</summary>
    public async Task<WorkflowHistoryPage?> ReadAsync(string tenant, string scope, Guid runId, long after = 0,
        int limit = 100, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        ArgumentOutOfRangeException.ThrowIfNegative(after);
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 256);

        await using var conn = await documents.DataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        return await EmbeddedWorkflowKernelStore.ReadDerivedKernelHistoryAsync(
            conn, tx, documents.Options.DatabaseSchemaName, tenant, scope, runId, after, limit, cancellationToken);
    }

    internal async Task<(IReadOnlyList<WorkflowUpdate> Updates, bool Terminal, bool HasMore)> ReadUpdatesAsync(
        WorkflowRunIdentity run, WorkflowRunId id, long after, int limit, CancellationToken cancellationToken)
    {
        var runId = DurableWorkflowRunReader.Key(run);
        await using var connection = await documents.DataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        long activeGeneration = await EmbeddedWorkflowKernelStore.ReadActiveGenerationAsync(transaction, run, cancellationToken);

        return await this.ReadKernelUpdatesAsync(connection, transaction, run, id, runId, activeGeneration, after, limit, cancellationToken);
    }

    private async Task<(IReadOnlyList<WorkflowUpdate> Updates, bool Terminal, bool HasMore)> ReadKernelUpdatesAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        WorkflowRunIdentity run,
        WorkflowRunId id,
        Guid runId,
        long activeGeneration,
        long after,
        int limit,
        CancellationToken cancellationToken)
    {
        var kernelRow = await EmbeddedWorkflowKernelStore.TryReadKernelRunHeaderByRunIdAsync(
            connection,
            transaction,
            documents.Options.DatabaseSchemaName,
            run.Tenant,
            run.Scope,
            runId,
            cancellationToken);
        if (kernelRow is null)
        {
            throw new UnauthorizedAccessException("Workflow unavailable.");
        }

        var kernelDocument = EmbeddedWorkflowKernelStore.ToRunSnapshot(kernelRow);
        if (kernelDocument.Run != run)
        {
            throw new UnauthorizedAccessException("Workflow unavailable.");
        }

        await EmbeddedWorkflowKernelStore.RequireCheckpointPrefixAsync(connection, transaction, runId, kernelRow.Revision, cancellationToken);
        var classified = WorkflowRunStatus.Classify(
            run.Generation,
            activeGeneration,
            kernelDocument.NextNode,
            kernelDocument.CurrentInvocation,
            kernelDocument.TerminalOutcome,
            kernelDocument.Rollback,
            awaitingReview: false);
        bool terminal = classified is WorkflowRunStatus.Terminal;

        int anchor = after == 0 ? 0 : 1;
        var rows = await EmbeddedWorkflowKernelStore.ReadDerivedKernelEntriesAsync(
            connection,
            transaction,
            kernelRow,
            classified,
            after == 0 ? 0 : after - 1,
            anchor + limit + 1,
            cancellationToken);
        if (anchor == 0)
        {
            if (rows.Count == 0 || rows[0].Sequence != 1)
            {
                throw new WorkflowHistoryGapException();
            }
        }
        else
        {
            if (rows.Count == 0)
            {
                throw new ArgumentOutOfRangeException(nameof(after), "The cursor is beyond the last committed entry.");
            }

            if (rows[0].Sequence != after)
            {
                throw new WorkflowHistoryGapException();
            }
        }

        var updates = new WorkflowUpdate[Math.Min(limit, rows.Count - anchor)];
        for (int i = 0; i < updates.Length; i++)
        {
            var row = rows[anchor + i];
            if (row.Sequence != ++after)
            {
                throw new WorkflowHistoryGapException();
            }

            updates[i] = new(new(id, row.Sequence), row.Kind, row.Node, row.OccurredAt);
        }

        return (updates, terminal, rows.Count > anchor + limit);
    }

    internal static string KernelTerminalUpdateKind(WorkflowRunStatus? classified, string rawStatus)
    {
        if (classified is WorkflowRunStatus.Terminal terminal)
        {
            return terminal.Outcome switch
            {
                EdgeKind.Success => "WorkflowSucceeded",
                EdgeKind.Cancelled => "WorkflowCancelled",
                EdgeKind.Superseded => "WorkflowSuperseded",
                _ => "WorkflowFailed",
            };
        }

        if (classified is WorkflowRunStatus.Review)
        {
            return "WorkflowReviewRequired";
        }

        return rawStatus switch
        {
            "Succeeded" => "WorkflowSucceeded",
            "Cancelled" or "Stopped" => "WorkflowCancelled",
            "Superseded" => "WorkflowSuperseded",
            "ReviewRequired" => "WorkflowReviewRequired",
            _ => "WorkflowFailed",
        };
    }
}

/// <summary>Enables transactional history on the coordinator and dispatcher that own a run.</summary>
public static class WorkflowHistoryRegistration
{
    /// <summary>Enables transactional capture of future transitions and registers the history reader and typed observer.</summary>
    /// <remarks>
    /// Enable capture on all participating hosts before admission. Typed observation requires a retained start
    /// and throws <see cref="NotSupportedException"/> when capture from admission cannot be established.
    /// Resume after the last processed cursor. Earlier checkpoints may replay updates, so deduplicate by
    /// run ID and sequence. A watch ends after draining a terminal revision. To see a later operator
    /// rollback, reconnect with the last processed cursor and read the new snapshot. A missing retained range raises <see cref="WorkflowHistoryGapException"/>.
    /// </remarks>
    public static IServiceCollection AddWorkflowHistory(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddSingleton<WorkflowHistoryReader>();
        services.TryAddSingleton<IRunObservation, WorkflowRunObservation>();
        return services;
    }
}
