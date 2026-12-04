using Bifrost.Contracts;

using Marten;

using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution;

namespace Strategos.Durable.Workflow;

/// <summary>Retained external wait evidence for an exact launch, including the original wait deadline.</summary>
public sealed record DurableExternalWait(Guid LaunchId, int LaunchNumber, string Reason, long Observations,
    DateTimeOffset? RecheckAt, DateTimeOffset Deadline, bool Closed);

/// <summary>Reads waits through the same tenant, job and visit authorization as worker launch history.</summary>
public interface IDurableExternalWaitHistory
{
    /// <summary>Reads a bounded page in increasing launch order. The last launch number is the exclusive continuation.</summary>
    ValueTask<IReadOnlyList<DurableExternalWait>?> ReadAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        int afterLaunch, int limit, CancellationToken cancellationToken = default);
}

internal sealed partial class DurableRemoteJobAdmission : IDurableExternalWaitHistory
{
    async ValueTask<IReadOnlyList<DurableExternalWait>?> IDurableExternalWaitHistory.ReadAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, int afterLaunch, int limit, CancellationToken cancellationToken)
    {
        if (!JobOutcomeHistoryPaging.IsValid(afterLaunch, limit))
        {
            throw new ArgumentOutOfRangeException(nameof(limit));
        }

        var visit = await this.ResolveWorkAsync(principal, job, workId, cancellationToken).ConfigureAwait(false);
        if (visit is null || (await this.ReadStatusAsync(visit, cancellationToken).ConfigureAwait(false))?.Receipt.WorkId != workId)
        {
            return null;
        }

        await using var session = documents.QuerySession();
        var launches = await session.Query<WorkflowSupervisorLaunch>().Where(entry => entry.WorkId == workId &&
                entry.Number > afterLaunch && entry.WaitUntil != null).OrderBy(entry => entry.Number)
            .Take(limit).ToListAsync(cancellationToken).ConfigureAwait(false);
        return launches.Where(entry => entry.Request.Address == visit.Visit.Intent.Address)
            .Select(entry => new DurableExternalWait(entry.Id, entry.Number, entry.WaitReason ?? "External operation pending.",
                Math.Max(1, entry.WaitCount), entry.RecheckAt, entry.WaitUntil!.Value, entry.Phase == SupervisorLaunchPhase.Closed))
            .ToArray();
    }
}
