using System.Data;
using Marten;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow;

/// <summary>A committed gate, isolated worker attempt, or terminal emission in a workflow run.</summary>
public sealed record WorkflowHistoryEntry(long Sequence, string Kind, string Node, DateTimeOffset OccurredAt,
    Guid OccurrenceId, int? Attempt, string? Detail);

/// <summary>The run position and an ordered page from the same database snapshot.</summary>
public sealed record WorkflowHistoryPage(WorkflowRunIdentity Run, string? NextNode, IReadOnlyList<WorkflowHistoryEntry> Entries, bool HasMore);

/// <summary>Reads durable history for a run in the tenant and scope authorized by the caller.</summary>
public sealed class WorkflowHistoryReader(IDocumentStore documents)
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
        await using var session = documents.LightweightSession(IsolationLevel.RepeatableRead);
        await session.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var run = await session.Query<WorkflowRunDocument>()
            .Where(row => row.Id == runId && row.Run.Tenant == tenant && row.Run.Scope == scope)
            .Select(row => new { row.Run, row.NextNode }).SingleOrDefaultAsync(cancellationToken).ConfigureAwait(false);
        if (run is null) return null;
        var rows = await session.Query<WorkflowHistoryDocument>()
            .Where(row => row.RunId == runId && row.Entry.Sequence > after)
            .OrderBy(row => row.Entry.Sequence).Take(limit + 1)
            .Select(row => row.Entry).ToListAsync(cancellationToken).ConfigureAwait(false);
        return new(run.Run, run.NextNode, rows.Take(limit).ToArray(), rows.Count > limit);
    }
}

/// <summary>Enables transactional history on the coordinator and dispatcher that own a run.</summary>
public static class WorkflowHistoryRegistration
{
    /// <summary>Enables capture of future transitions and registers the scoped history reader.</summary>
    public static IServiceCollection AddWorkflowHistory(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddSingleton<WorkflowHistoryRecorder>();
        services.TryAddSingleton<WorkflowHistoryReader>();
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
        List<(Guid RunId, WorkflowHistoryEntry Entry)> entries, CancellationToken ct)
    {
        foreach (var run in entries.GroupBy(row => row.RunId).OrderBy(group => group.Key))
        {
            await using var mutex = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text, 369481))",
                context.Transaction.Connection, context.Transaction);
            mutex.Parameters.AddWithValue(run.Key);
            await mutex.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            var runId = run.Key;
            var sequence = await context.Documents.Query<WorkflowHistoryDocument>()
                .Where(row => row.RunId == runId).OrderByDescending(row => row.Entry.Sequence)
                .Select(row => row.Entry.Sequence).FirstOrDefaultAsync(ct).ConfigureAwait(false);
            foreach (var item in run)
            {
                context.Documents.Insert(new WorkflowHistoryDocument(Guid.NewGuid(), runId,
                    item.Entry with { Sequence = checked(++sequence) }));
            }
        }
    }
}
