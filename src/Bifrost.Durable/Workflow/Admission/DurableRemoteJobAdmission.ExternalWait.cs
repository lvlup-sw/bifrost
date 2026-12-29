using Bifrost.Collections;
using Bifrost.Contracts;

using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Postgres;

namespace Bifrost.Durable.Workflow;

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

internal sealed partial class DurableRemoteJobAdmission : IDurableExternalWaitHistory, IRemoteExternalWaitHistory
{
    async ValueTask<IReadOnlyList<DurableExternalWait>?> IDurableExternalWaitHistory.ReadAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, int afterLaunch, int limit, CancellationToken cancellationToken)
    {
        var page = await this.FindWaitHistoryAsync(principal, job, workId, afterLaunch, limit, cancellationToken);
        return page?.Entries.Select(entry => new DurableExternalWait(Guid.ParseExact(entry.LaunchId, "D"), checked((int)entry.Number),
            entry.Reason, entry.Observations, entry.RecheckAt, entry.Deadline, entry.Closed)).ToArray();
    }

    public async ValueTask<JobExternalWaitHistoryV1?> FindWaitHistoryAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        long afterLaunch, int limit, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(job);
        if (!JobOutcomeHistoryPaging.IsValid(afterLaunch, limit))
        {
            throw new ArgumentOutOfRangeException(nameof(limit));
        }

        if (job.Service != activations.Current.Manifest.Service || workId == Guid.Empty)
        {
            return null;
        }

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database, cancellationToken);
        var connection = connectionScope.Connection;
        await using var tx = await VisitAndResultStore.BeginReadOnlySnapshotAsync(connection, cancellationToken);
        await using var session = documents.LightweightSession(tx);
        var visit = await this.ReadLineageVisitAsync(tx, session, principal, job, workId, cancellationToken);
        if (visit is null)
        {
            return null;
        }

        int after = (int)Math.Min(int.MaxValue, afterLaunch);
        var launches = await SqlSupervisorAndBatchStore.ListLaunchesByWorkAsync(
            connection, tx, documents.Options.DatabaseSchemaName, workId, after, limit + 1, requireWaitUntil: true, cancellationToken);
        var intent = visit.Document.Visit.Intent;
        if (launches.Any(intent, static (intent, entry) => entry.Request.Address != intent.Address || entry.Request.LaunchId != entry.Id))
        {
            throw new InvalidOperationException("A retained external wait belongs to another workflow visit.");
        }

        var entries = launches.Take(limit).Select(entry => new JobExternalWaitV1(entry.Id.ToString("D"), entry.Number,
            entry.WaitReason ?? "External operation pending.", Math.Max(1, entry.WaitCount),
            entry.WaitUntil ?? throw new InvalidOperationException("External wait entry is missing WaitUntil."),
            entry.Phase == SupervisorLaunchPhase.Closed, entry.RecheckAt)).ToArray();
        return new(1, Receipt(job, intent, visit.Receipt), entries, launches.Count > limit ? entries[^1].Number : null);
    }
}
