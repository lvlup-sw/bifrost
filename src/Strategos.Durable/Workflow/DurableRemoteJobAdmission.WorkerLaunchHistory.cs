using System.Data;

using Bifrost.Contracts;

using Marten;
using Marten.Services;

using Strategos.Durable.Workflow.Supervisor;

using Strategos.Execution;

namespace Strategos.Durable.Workflow;

internal sealed partial class DurableRemoteJobAdmission : IRemoteJobWorkerLaunchHistory
{
    public async ValueTask<JobWorkerLaunchHistoryV1?> FindWorkerLaunchHistoryAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, long after, int limit, CancellationToken cancellationToken = default)
    {
        if (!JobOutcomeHistoryPaging.IsValid(after, limit))
        {
            throw new ArgumentOutOfRangeException(nameof(limit), "Worker launch history requires a bounded page and launch number.");
        }

        var visit = await this.ResolveWorkAsync(principal, job, workId, cancellationToken).ConfigureAwait(false);
        if (visit is null)
        {
            return null;
        }

        var intent = visit.Visit.Intent;
        await using var connection = await database.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
        await using var session = documents.LightweightSession(SessionOptions.ForTransaction(transaction, shouldAutoCommit: false));
        int afterLaunch = (int)Math.Min(int.MaxValue, after);
        var launches = await session.Query<WorkflowSupervisorLaunch>().Where(launch => launch.WorkId == workId && launch.Number > afterLaunch)
            .OrderBy(launch => launch.Number).Take(limit + 1).ToListAsync(cancellationToken).ConfigureAwait(false);
        var status = await allocator.FindStatusAsync(transaction, intent, visit.Route.Pool, cancellationToken).ConfigureAwait(false);
        if (status?.Receipt.WorkId != workId)
        {
            return null;
        }

        if (launches.Any(launch => launch.Request.Address != intent.Address || launch.Request.LaunchId != launch.Id))
        {
            throw new InvalidOperationException("Supervisor launch history belongs to a different workflow visit.");
        }

        var entries = launches.Take(limit).Select(ProjectLaunch).ToArray();
        return new(1, Receipt(job, intent, status.Receipt), entries, launches.Count > limit ? entries[^1].Number : null);
    }

    private static JobWorkerLaunchV1 ProjectLaunch(WorkflowSupervisorLaunch launch) =>
        new(launch.Id.ToString("N"), launch.Number, launch.Phase switch
        {
            SupervisorLaunchPhase.Reserved => JobWorkerLaunchStateV1.Reserved,
            SupervisorLaunchPhase.ExternalWait => JobWorkerLaunchStateV1.ExternalWait,
            SupervisorLaunchPhase.Closed when launch.Outcome is null => JobWorkerLaunchStateV1.Retired,
            SupervisorLaunchPhase.Closed => JobWorkerLaunchStateV1.Closed,
            _ => throw new InvalidOperationException("The supervisor returned an unknown launch phase."),
        }, launch.ReservedAt, launch.ClosedAt, launch.RetryAt, launch.Outcome is { } outcome ? ToWireOutcome(outcome) : null);
}
