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
    /// <summary>
    /// Reads the committed state and cursor of the requested generation in this service.
    /// Callers must authorize access to the tenant and scope before reading its state.
    /// </summary>
    public async Task<WorkflowRunDocument?> ReadRunAsync(WorkflowRunIdentity run, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        await using var connection = await documents.DataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        var row = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
            documents.DataSource, connection, transaction, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
        if (row is null || row.ServiceSchema != documents.SchemaName || row.Generation < run.Generation)
        {
            return null;
        }

        if (row.Generation > run.Generation)
        {
            return await EmbeddedWorkflowKernelStore.ReadPriorDeliveryRunAsync(
                connection, transaction, documents.SchemaName, run, cancellationToken);
        }

        return row.GraphDigest == run.GraphDigest && (run.ActivationId is null || row.ActivationId == run.ActivationId)
            ? EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(row)
            : null;
    }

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
        await using (var session = documents.LightweightSession(tx))
        {
            var loadedRun = await session.LoadAsync<WorkflowRunDocument>(runId, cancellationToken);
            if (loadedRun is not null && loadedRun.Run.Tenant == tenant && loadedRun.Run.Scope == scope)
            {
                if (after == long.MaxValue)
                {
                    return new(loadedRun.Run, loadedRun.NextNode, [], false);
                }

                var rows = await session.QueryHistoryAsync(
                    runId,
                    fromSequenceInclusive: after + 1,
                    limit: limit + 1,
                    descending: false,
                    cancellationToken: cancellationToken);
                return new(
                    loadedRun.Run,
                    loadedRun.NextNode,
                    rows.Take(limit).Select(static row => row.Entry).ToArray(),
                    rows.Count > limit);
            }
        }

        return await EmbeddedWorkflowKernelStore.ReadDerivedKernelHistoryAsync(
            conn, tx, documents.Options.DatabaseSchemaName, tenant, scope, runId, after, limit, cancellationToken);
    }

    internal async Task<(IReadOnlyList<WorkflowUpdate> Updates, bool Terminal, bool HasMore)> ReadUpdatesAsync(
        WorkflowRunIdentity run, WorkflowRunId id, long after, int limit, CancellationToken cancellationToken)
    {
        var runId = WorkflowRunDocument.Key(run);
        await using var connection = await documents.DataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        await using var session = documents.LightweightSession(transaction);

        await using var generationCmd = new NpgsqlCommand(
            "SELECT generation FROM bifrost_allocation.generation WHERE tenant = $1 AND scope = $2",
            connection,
            transaction);
        generationCmd.Parameters.AddWithValue(run.Tenant);
        generationCmd.Parameters.AddWithValue(run.Scope);
        if (await generationCmd.ExecuteScalarAsync(cancellationToken) is not long activeGeneration || activeGeneration < run.Generation)
        {
            throw new UnauthorizedAccessException("Workflow unavailable.");
        }

        var position = await session.LoadAsync<WorkflowRunDocument>(runId, cancellationToken);
        if (position is null)
        {
            return await this.ReadKernelUpdatesAsync(connection, transaction, run, id, runId, activeGeneration, after, limit, cancellationToken);
        }

        if (position.Run != run)
        {
            throw new UnauthorizedAccessException("Workflow unavailable.");
        }

        var reviewing = await WorkflowRunStatus.AwaitingReviewAsync(session, position.CurrentInvocation, cancellationToken);
        bool terminal = WorkflowRunStatus.Classify(run.Generation, activeGeneration, position.NextNode, position.CurrentInvocation,
            position.TerminalOutcome, position.Rollback, reviewing) is WorkflowRunStatus.Terminal;

        var firstRows = await session.QueryHistoryAsync(runId, fromSequenceInclusive: 0, limit: 1, descending: false, cancellationToken: cancellationToken);
        var first = firstRows.Count > 0 ? firstRows[0].Entry : null;
        if (first is { Sequence: > 1 })
        {
            throw new WorkflowHistoryGapException();
        }

        if (first is not { Sequence: 1, Kind: "WorkflowStarted" })
        {
            throw new NotSupportedException("History from admission cannot be verified. Enable AddWorkflowHistory on all roles before starting the run.");
        }

        int anchor = after == 0 ? 0 : 1;
        var rows = await session.QueryHistoryAsync(
            runId,
            fromSequenceInclusive: after,
            limit: anchor + limit + 1,
            descending: false,
            cancellationToken: cancellationToken);
        if (anchor != 0)
        {
            if (rows.Count == 0)
            {
                throw new ArgumentOutOfRangeException(nameof(after), "The cursor is beyond the last committed entry.");
            }

            if (rows[0].Entry.Sequence != after)
            {
                throw new WorkflowHistoryGapException();
            }
        }

        var updates = new WorkflowUpdate[Math.Min(limit, rows.Count - anchor)];
        for (int i = 0; i < updates.Length; i++)
        {
            var row = rows[anchor + i].Entry;
            if (row.Sequence != ++after)
            {
                throw new WorkflowHistoryGapException();
            }

            updates[i] = new(new(id, row.Sequence), row.Kind, row.Node, row.OccurredAt);
        }

        return (updates, terminal, rows.Count > anchor + limit);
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
        bool derivedHistory;
        bool terminal;
        int anchor = after == 0 ? 0 : 1;
        IReadOnlyList<WorkflowHistoryEntry> rows;
        if (kernelRow is null)
        {
            if (run.Generation >= activeGeneration ||
                await EmbeddedWorkflowKernelStore.TryReadSupersededKernelRunAsync(connection, transaction, run, cancellationToken) is not { } superseded)
            {
                throw new UnauthorizedAccessException("Workflow unavailable.");
            }

            derivedHistory = true;
            terminal = true;
            rows = await EmbeddedWorkflowKernelStore.ReadSupersededKernelEntriesAsync(
                connection,
                transaction,
                documents.Options.DatabaseSchemaName,
                run,
                runId,
                superseded.Inputs.CapturedAt,
                after == 0 ? 0 : after - 1,
                anchor + limit + 1,
                cancellationToken);
        }
        else
        {
            var kernelDocument = EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelRow);
            if (kernelDocument.Run != run)
            {
                throw new UnauthorizedAccessException("Workflow unavailable.");
            }

            var classified = WorkflowRunStatus.Classify(
                run.Generation,
                activeGeneration,
                kernelDocument.NextNode,
                kernelDocument.CurrentInvocation,
                kernelDocument.TerminalOutcome,
                kernelDocument.Rollback,
                awaitingReview: false);
            derivedHistory = kernelRow.DerivedHistory;
            terminal = classified is WorkflowRunStatus.Terminal;
            rows = await EmbeddedWorkflowKernelStore.ReadDerivedKernelEntriesAsync(
                connection,
                transaction,
                kernelRow,
                classified,
                after == 0 ? 0 : after - 1,
                anchor + limit + 1,
                cancellationToken);
        }

        if (anchor == 0)
        {
            if (rows is [{ Sequence: > 1 }, ..])
            {
                throw new WorkflowHistoryGapException();
            }

            if (!derivedHistory && rows is not [{ Sequence: 1, Kind: "WorkflowStarted" }, ..])
            {
                throw new NotSupportedException("History from admission cannot be verified. Enable AddWorkflowHistory on all roles before starting the run.");
            }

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
        services.TryAddSingleton<WorkflowHistoryRecorder>();
        services.TryAddSingleton<WorkflowHistoryReader>();
        services.TryAddSingleton<IRunObservation, WorkflowRunObservation>();
        return services;
    }
}

/// <summary>One append-only record in the indexed history of a run.</summary>
public sealed record WorkflowHistoryDocument(Guid Id, Guid RunId, WorkflowHistoryEntry Entry);

internal sealed class WorkflowHistoryRecorder
{
    internal static async Task WriteAsync(WorkflowTransactionContext context,
        List<(Guid RunId, WorkflowHistoryEntry Entry)> entries, CancellationToken cancellationToken)
    {
        foreach (var run in entries.GroupBy(static row => row.RunId).OrderBy(static group => group.Key))
        {
            await using var mutex = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text, 369481))",
                context.Transaction.Connection, context.Transaction);
            mutex.Parameters.AddWithValue(run.Key);
            await mutex.ExecuteNonQueryAsync(cancellationToken);
            var runId = run.Key;
            var sequence = await context.Documents.ReadMaxHistorySequenceAsync(runId, cancellationToken);
            foreach (var item in run)
            {
                context.Documents.Insert(new WorkflowHistoryDocument(Guid.NewGuid(), runId,
                    item.Entry with { Sequence = checked(++sequence) }));
            }
        }
    }
}
