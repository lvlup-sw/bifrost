using System.Data;
using Marten;
using Marten.Services;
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
public sealed partial class WorkflowHistoryReader(IDocumentStore documents)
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
        await using (var session = documents.LightweightSession(IsolationLevel.RepeatableRead))
        {
            await session.BeginTransactionAsync(cancellationToken);
            var loadedRun = await session.LoadAsync<WorkflowRunDocument>(runId, cancellationToken);
            if (loadedRun is not null && loadedRun.Run.Tenant == tenant && loadedRun.Run.Scope == scope)
            {
                var currentRun = session.Connection is { } connForOverlay
                    ? await WorkflowActivationStore.OverlayRunCursorOnConnectionAsync(
                        dataSource: null,
                        documents,
                        connForOverlay,
                        transaction: null,
                        loadedRun,
                        cancellationToken)
                    : loadedRun;
                var rows = await session.Query<WorkflowHistoryDocument>()
                    .Where(row => row.RunId == runId && row.Entry.Sequence > after)
                    .OrderBy(row => row.Entry.Sequence).Take(limit + 1)
                    .Select(row => row.Entry).ToListAsync(cancellationToken);
                return new(currentRun.Run, currentRun.NextNode, rows.Take(limit).ToArray(), rows.Count > limit);
            }
        }

        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        var kernelRun = await EmbeddedWorkflowKernelStore.TryReadKernelRunByRunIdAsync(
            conn,
            tx,
            documents.Options.DatabaseSchemaName,
            tenant,
            scope,
            runId,
            cancellationToken);
        if (kernelRun is null)
        {
            return null;
        }

        var runIdentity = new WorkflowRunIdentity(
            kernelRun.Tenant,
            kernelRun.Scope,
            kernelRun.Generation,
            new Services.VersionedKey(kernelRun.WorkflowName, kernelRun.WorkflowVersion),
            kernelRun.GraphDigest)
        {
            ActivationId = kernelRun.ActivationId,
        };
        if (await EmbeddedWorkflowKernelStore.HasKernelHistoryEntriesAsync(conn, tx, runId, cancellationToken))
        {
            var explicitHistory = await EmbeddedWorkflowKernelStore.ReadKernelHistoryEntriesAsync(
                conn,
                tx,
                runId,
                after,
                limit + 1,
                cancellationToken);
            return new(runIdentity, kernelRun.CurrentNode, explicitHistory.Take(limit).ToArray(), explicitHistory.Count > limit);
        }

        var checkpoints = await EmbeddedWorkflowKernelStore.ReadKernelCheckpointsAsync(
            conn,
            tx,
            kernelRun.Tenant,
            kernelRun.WorkflowName,
            kernelRun.WorkflowVersion,
            kernelRun.Scope,
            after,
            limit + 1,
            cancellationToken);
        var entries = checkpoints
            .Take(limit)
            .Select(cp => new WorkflowHistoryEntry(
                Sequence: cp.Revision,
                Kind: "StepDispatched",
                Node: cp.NodeKey,
                OccurredAt: cp.RecordedAt,
                OccurrenceId: Guid.TryParseExact(cp.EffectScope, "N", out var eid) ? eid : Guid.Empty,
                Attempt: 1,
                Detail: cp.EffectScope))
            .ToArray();
        return new(runIdentity, kernelRun.CurrentNode, entries, checkpoints.Count > limit);
    }

    // Keep terminal detection and the final page on one committed generation. A separate
    // terminal check after an empty page could skip a concurrent final transition.
    internal async Task<(IReadOnlyList<WorkflowUpdate> Updates, bool Terminal, bool HasMore)> ReadUpdatesAsync(
        WorkflowRunIdentity run, WorkflowRunId id, long after, int limit, CancellationToken cancellationToken)
    {
        var runId = WorkflowRunDocument.Key(run);
        await using var connection = documents.Storage.Database.CreateConnection();
        await connection.OpenAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        await using var session = documents.LightweightSession(SessionOptions.ForTransaction(transaction, shouldAutoCommit: false));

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

        var loaded = await session.LoadAsync<WorkflowRunDocument>(runId, cancellationToken);
        if (loaded is null)
        {
            return await ReadKernelUpdatesAsync(connection, transaction, run, id, runId, activeGeneration, after, limit, cancellationToken);
        }

        if (loaded.Run != run)
        {
            throw new UnauthorizedAccessException("Workflow unavailable.");
        }

        var position = await WorkflowActivationStore.OverlayRunCursorOnConnectionAsync(
            dataSource: null,
            documents,
            connection,
            transaction,
            loaded,
            cancellationToken);

        var reviewing = await WorkflowRunStatus.AwaitingReviewAsync(session, position.CurrentInvocation, cancellationToken);
        bool terminal = WorkflowRunStatus.Classify(run.Generation, activeGeneration, position.NextNode, position.CurrentInvocation,
            position.TerminalOutcome, position.Rollback, reviewing) is WorkflowRunStatus.Terminal;

        var history = session.Query<WorkflowHistoryDocument>().Where(row => row.RunId == runId);
        var first = await history.OrderBy(row => row.Entry.Sequence)
            .Select(row => new { row.Entry.Sequence, row.Entry.Kind }).FirstOrDefaultAsync(cancellationToken);
        if (first is { Sequence: > 1 })
        {
            throw new WorkflowHistoryGapException();
        }

        if (first is not { Sequence: 1, Kind: "WorkflowStarted" })
        {
            throw new NotSupportedException("History from admission cannot be verified. Enable AddWorkflowHistory on all roles before starting the run.");
        }

        int anchor = after == 0 ? 0 : 1;
        var rows = await history.Where(row => row.Entry.Sequence >= after).OrderBy(row => row.Entry.Sequence)
            .Take(anchor + limit + 1)
            .Select(row => new { row.Entry.Sequence, row.Entry.Kind, row.Entry.Node, row.Entry.OccurredAt })
            .ToListAsync(cancellationToken);
        if (anchor != 0)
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
        var kernelRow = await EmbeddedWorkflowKernelStore.TryReadKernelRunByRunIdAsync(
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
        bool terminal = classified is WorkflowRunStatus.Terminal;

        int anchor = after == 0 ? 0 : 1;
        long fromRevision = after == 0 ? 1 : after;
        var rows = await EmbeddedWorkflowKernelStore.ReadKernelCheckpointUpdatesAsync(
            connection,
            transaction,
            runId,
            fromRevision,
            anchor + limit + 1,
            cancellationToken);
        if (anchor == 0)
        {
            if (rows.Count == 0 || rows[0].Revision != 1)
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

            if (rows[0].Revision != after)
            {
                throw new WorkflowHistoryGapException();
            }
        }

        var updates = new WorkflowUpdate[Math.Min(limit, rows.Count - anchor)];
        for (int i = 0; i < updates.Length; i++)
        {
            var row = rows[anchor + i];
            if (row.Revision != ++after)
            {
                throw new WorkflowHistoryGapException();
            }

            string kind = row.NodeKey is not null
                ? "StepDispatched"
                : row.TerminalStatus is { Length: > 0 } recordedTerminal
                    ? KernelTerminalUpdateKind(null, recordedTerminal)
                    : row.Revision < kernelRow.Revision
                        ? "WorkflowSucceeded"
                        : KernelTerminalUpdateKind(classified, kernelRow.Status);
            string node = row.NodeKey ?? kernelRow.WorkflowName;
            updates[i] = new(new(id, row.Revision), kind, node, row.RecordedAt);
        }

        return (updates, terminal, rows.Count > anchor + limit);
    }

    private static string KernelTerminalUpdateKind(WorkflowRunStatus? classified, string rawStatus)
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

/// <summary>One append-only Marten document in the indexed history of a run.</summary>
public sealed record WorkflowHistoryDocument(Guid Id, Guid RunId, WorkflowHistoryEntry Entry);

internal sealed class WorkflowHistoryRecorder
{
    // Multiple transitions can be staged in a transaction (including parent/child workflows).
    // Acquire run locks in stable order only after domain operations have finished. A reader can
    // then advance past any committed sequence without skipping a concurrent, slower transaction.
    internal static async Task WriteAsync(WorkflowTransactionContext context,
        List<(Guid RunId, WorkflowHistoryEntry Entry)> entries, CancellationToken cancellationToken)
    {
        foreach (var run in entries.GroupBy(row => row.RunId).OrderBy(group => group.Key))
        {
            await using var mutex = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text, 369481))",
                context.Transaction.Connection, context.Transaction);
            mutex.Parameters.AddWithValue(run.Key);
            await mutex.ExecuteNonQueryAsync(cancellationToken);
            var runId = run.Key;
            var sequence = await context.Documents.Query<WorkflowHistoryDocument>()
                .Where(row => row.RunId == runId).OrderByDescending(row => row.Entry.Sequence)
                .Select(row => row.Entry.Sequence).FirstOrDefaultAsync(cancellationToken);
            foreach (var item in run)
            {
                context.Documents.Insert(new WorkflowHistoryDocument(Guid.NewGuid(), runId,
                    item.Entry with { Sequence = checked(++sequence) }));
            }
        }
    }
}
