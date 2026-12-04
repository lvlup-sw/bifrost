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

internal sealed class DurableDependencyHistory(NpgsqlDataSource database, IDocumentStore documents, PostgresAllocator allocator,
    WorkflowActivationCatalog activations, IJobStartPolicy? starts, IRemoteWorkflowVisitAccess? workflows) : IRemoteJobDependencyHistory
{
    internal static void Register(IServiceCollection services) =>
        services.TryAddScoped<IRemoteJobDependencyHistory>(sp => new DurableDependencyHistory(DurableWorkflowRegistration.DataSource(sp),
            sp.GetRequiredService<IDocumentStore>(), sp.GetRequiredService<PostgresAllocator>(), sp.GetRequiredService<WorkflowActivationCatalog>(),
            sp.GetService<IJobStartPolicy>(), sp.GetService<IRemoteWorkflowVisitAccess>()));

    public async ValueTask<JobDependencyHistoryV1?> FindDependencyHistoryAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        long after, int limit, CancellationToken cancellationToken = default)
    {
        if (!JobOutcomeHistoryPaging.IsValid(after, limit)) throw new ArgumentOutOfRangeException(nameof(limit));
        if (string.IsNullOrWhiteSpace(principal?.TenantId) || string.IsNullOrWhiteSpace(principal.ActorId) ||
            job.Service != activations.Current.Manifest.Service || workId == Guid.Empty) return null;
        await using var conn = await database.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken).ConfigureAwait(false);
        await using var session = documents.LightweightSession(SessionOptions.ForTransaction(tx, shouldAutoCommit: false));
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
}
