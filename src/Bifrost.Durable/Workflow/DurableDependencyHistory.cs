using System.Data;

using Bifrost.Contracts;
using Marten;
using Marten.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;
using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow;

/// <summary>Connects native work inspection to the authorized durable receipt and its committed journal.</summary>
public static class DurableWorkHistoryRegistration
{
    /// <summary>Registers the scoped work-history reader on a durable host.</summary>
    public static IServiceCollection AddStrategosDurableWorkHistory(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        DurableDependencyHistory.Register(services);
        return services;
    }
}

internal sealed class DurableDependencyHistory(NpgsqlDataSource database, IDocumentStore documents, PostgresAllocator allocator,
    WorkflowActivationCatalog activations, IJobStartPolicy? starts, IRemoteWorkflowVisitAccess? workflows,
    IRemoteWorkflowActionAuditAccess? audits) : IRemoteJobDependencyHistory, IRemoteJobWorkHistory
{
    internal static void Register(IServiceCollection services)
    {
        services.TryAddScoped(sp => new DurableDependencyHistory(DurableWorkflowRegistration.DataSource(sp),
            sp.GetRequiredService<IDocumentStore>(), sp.GetRequiredService<PostgresAllocator>(), sp.GetRequiredService<WorkflowActivationCatalog>(),
            sp.GetService<IJobStartPolicy>(), sp.GetService<IRemoteWorkflowVisitAccess>(), sp.GetService<IRemoteWorkflowActionAuditAccess>()));
        services.TryAddScoped<IRemoteJobDependencyHistory>(sp => sp.GetRequiredService<DurableDependencyHistory>());
        services.TryAddScoped<IRemoteJobWorkHistory>(sp => sp.GetRequiredService<DurableDependencyHistory>());
    }

    public async ValueTask<JobDependencyHistoryV1?> FindDependencyHistoryAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        long after, int limit, CancellationToken cancellationToken = default)
    {
        if (!JobOutcomeHistoryPaging.IsValid(after, limit)) throw new ArgumentOutOfRangeException(nameof(limit));
        await using var conn = await database.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken).ConfigureAwait(false);
        await using var session = documents.LightweightSession(SessionOptions.ForTransaction(tx, shouldAutoCommit: false));
        var resolved = await ResolveAsync(principal, job, workId, session, tx, cancellationToken).ConfigureAwait(false);
        if (resolved is null) return null;
        var wire = resolved.Value.Receipt;
        var current = await session.Query<WorkflowSupervisorLaunch>().Where(l => l.WorkId == workId)
            .OrderByDescending(l => l.Number).FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false);
        var rows = await session.Query<WorkflowDependencyTransition>().Where(e => e.WorkId == workId && e.Revision > after)
            .OrderBy(e => e.Revision).Take(limit + 1).ToListAsync(cancellationToken).ConfigureAwait(false);
        var entries = rows.Take(limit).Select(e => new JobDependencyTransitionV1(e.Revision, e.Launch, e.RecordedAt, e.Phase switch
        {
            SupervisorLaunchPhase.Reserved => JobWorkerLaunchStateV1.Reserved,
            SupervisorLaunchPhase.ExternalWait => JobWorkerLaunchStateV1.ExternalWait,
            SupervisorLaunchPhase.Closed when e.Retired => JobWorkerLaunchStateV1.Retired,
            SupervisorLaunchPhase.Closed => JobWorkerLaunchStateV1.Closed,
            _ => throw new InvalidOperationException("Unknown supervisor transition."),
        }, e.PermitHeld, e.WaitCount)).ToArray();
        return new(1, wire, current is not null && SupervisorStore.HasRetainedPermit(current), current is null || current.DependencyHistoryFromFirstLaunch, entries, rows.Count > limit ? entries[^1].Revision : null);
    }

    private async ValueTask<(ReceiptV1 Receipt, DispatchIntent Intent)?> ResolveAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        IDocumentSession session, NpgsqlTransaction tx, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(principal?.TenantId) || string.IsNullOrWhiteSpace(principal.ActorId) ||
            job.Service != activations.Current.Manifest.Service || workId == Guid.Empty) return null;
        var id = await PostgresAllocator.FindRetainedInvocationAsync(tx, principal.TenantId, workId, cancellationToken).ConfigureAwait(false);
        var visit = id is { } invocation ? await session.LoadAsync<WorkflowVisitDocument>(invocation, cancellationToken).ConfigureAwait(false) : null;
        if (visit is null || visit.Visit.WorkId != workId) return null;
        var intent = visit.Visit.Intent;
        if (intent.InvocationId != id || intent.Run.Tenant != principal.TenantId || intent.Job.Name != job.Job || intent.Job.Version != job.Version) return null;
        if (visit.Origin is { } origin)
        {
            if (origin.Key.Job != job || starts is null ||
                await starts.AuthorizeAsync(principal, job, JobStartOperation.Read, cancellationToken).ConfigureAwait(false) != JobStartAccess.Allowed) return null;
        }
        else if (workflows is null || !await workflows.AllowsAsync(principal, intent, false, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        var receipt = await allocator.FindReceiptAsync(tx, principal.TenantId, intent.Run.Scope, visit.Route.Pool, intent.OperationKey, cancellationToken).ConfigureAwait(false);
        if (receipt is null || receipt.WorkId != workId || receipt.InvocationId != id) return null;
        var wire = DurableRemoteJobAdmission.Receipt(job, intent, receipt);
        if (visit.Origin is { } producer) wire = wire with { OperationKey = producer.Key.DeliveryKey };
        return (wire, intent);
    }

    public async ValueTask<JobWorkHistoryV1?> FindWorkHistoryAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        long after, int limit, CancellationToken cancellationToken = default)
    {
        if (!JobOutcomeHistoryPaging.IsValid(after, limit)) throw new ArgumentOutOfRangeException(nameof(limit));
        await using var conn = await database.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken).ConfigureAwait(false);
        await using var session = documents.LightweightSession(SessionOptions.ForTransaction(tx, shouldAutoCommit: false));
        var resolved = await ResolveAsync(principal, job, workId, session, tx, cancellationToken).ConfigureAwait(false);
        if (resolved is null) return null;

        await using var command = new NpgsqlCommand("""
            SELECT first.from_admission, e.revision, e.kind, e.recorded_at, e.snapshot->>'state',
                (e.snapshot->>'attempts')::bigint, (e.snapshot->>'failures')::bigint, (e.snapshot->>'waits')::bigint,
                e.snapshot->>'waitReason', (e.snapshot->>'eligible')::timestamptz, (e.snapshot->>'deadline')::timestamptz,
                (e.snapshot->>'permit')::boolean, e.decision_id, e.actor, e.evidence, e.snapshot->>'failureCode'
            FROM (SELECT from_admission FROM strategos_allocation.work_history
                WHERE tenant = $1 AND work_id = $2 ORDER BY revision LIMIT 1) first
            LEFT JOIN LATERAL (SELECT * FROM strategos_allocation.work_history
                WHERE tenant = $1 AND work_id = $2 AND revision > $3 ORDER BY revision LIMIT $4) e ON true
            ORDER BY e.revision
            """, conn, tx);
        command.Parameters.AddWithValue(principal.TenantId);
        command.Parameters.AddWithValue(workId);
        command.Parameters.AddWithValue(after);
        command.Parameters.AddWithValue(limit + 1);
        var entries = new List<JobWorkHistoryEntryV1>();
        bool fromAdmission = false;
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                fromAdmission = reader.GetBoolean(0);
                if (await reader.IsDBNullAsync(1, cancellationToken).ConfigureAwait(false)) break;
                entries.Add(ReadEntry(reader));
            }
        }

        long? next = null;
        if (entries.Count > limit)
        {
            entries.RemoveAt(limit);
            next = entries[^1].Revision;
        }

        for (int i = 0; i < entries.Count; i++)
        {
            var entry = entries[i];
            if (entry.DecisionId is { } decision && (audits is null ||
                !await audits.AllowsAsync(principal, resolved.Value.Intent, Guid.Parse(decision), cancellationToken).ConfigureAwait(false)))
                entries[i] = entry with { DecisionId = null, ReconciledBy = null, Evidence = null };
        }

        return new(1, resolved.Value.Receipt, fromAdmission, entries.ToArray(), next);
    }

    private static JobWorkHistoryEntryV1 ReadEntry(NpgsqlDataReader reader) =>
        new(reader.GetInt64(1), reader.GetString(2), reader.GetFieldValue<DateTimeOffset>(3),
                    reader.IsDBNull(4) ? null : reader.GetString(4), reader.IsDBNull(5) ? null : reader.GetInt64(5),
                    reader.IsDBNull(6) ? null : reader.GetInt64(6), reader.IsDBNull(7) ? null : reader.GetInt64(7),
                    reader.IsDBNull(8) ? null : reader.GetString(8), reader.IsDBNull(9) ? null : reader.GetFieldValue<DateTimeOffset>(9),
                    reader.IsDBNull(10) ? null : reader.GetFieldValue<DateTimeOffset>(10), reader.IsDBNull(11) ? null : reader.GetBoolean(11),
                    reader.IsDBNull(12) ? null : reader.GetGuid(12).ToString("D"), reader.IsDBNull(13) ? null : reader.GetString(13),
                    reader.IsDBNull(14) ? null : reader.GetString(14), reader.IsDBNull(15) ? null : reader.GetString(15));
}
