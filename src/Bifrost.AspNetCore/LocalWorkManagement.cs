using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Services;

namespace Bifrost.AspNetCore;

/// <summary>Grants for operating a host's retained process-local work.</summary>
public enum LocalManagementOperation
{
    /// <summary>Read one item and its transitions.</summary>
    Read,
    /// <summary>Discover items in one tenant's pool or workflow scope.</summary>
    Search,
    /// <summary>Disclose complete tenant counts in a physical pool across jobs.</summary>
    Count,
    /// <summary>Cancel a queued item.</summary>
    Stop,
    /// <summary>Issue a replacement for retained work that never started.</summary>
    Rerun,
    /// <summary>Read an operator's audit or retained ancestry.</summary>
    Audit,
}

/// <summary>Checks current authority before discovery, every item read, and each operator decision.</summary>
public interface ILocalWorkManagementAccess
{
    /// <summary>Checks the trusted principal in the exact compiled pool, job, optional workflow scope and retained work.</summary>
    bool Allows(RemoteJobPrincipal principal, JobKeyV1 job, string pool, LocalManagementOperation operation, string? scope, LocalWorkSnapshot? work);
}

/// <summary>Connects the process-local dispatcher to the operator ports used by Bifrost HTTP.</summary>
public static class LocalWorkManagementRegistration
{
    /// <summary>Enables management in a local-only host with an explicit authority policy and bounded history on each managed pool.</summary>
    public static IServiceCollection AddBifrostLocalWorkManagement<TAccess>(this IServiceCollection services)
        where TAccess : class, ILocalWorkManagementAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddScoped<ILocalWorkManagementAccess, TAccess>();
        services.TryAddScoped<LocalWorkManagement>();
        services.TryAddScoped<IRemoteJobStatusByWorkId>(p => p.GetRequiredService<LocalWorkManagement>());
        services.TryAddScoped<IRemoteJobOutcomeHistory>(p => p.GetRequiredService<LocalWorkManagement>());
        services.TryAddScoped<IRemoteJobAttemptHistoryV2>(p => p.GetRequiredService<LocalWorkManagement>());
        services.TryAddScoped<IRemoteJobAttemptHistory>(p => p.GetRequiredService<LocalWorkManagement>());
        services.TryAddScoped<IRemoteWorkflowPoolWorkSearch>(p => p.GetRequiredService<LocalWorkManagement>());
        services.TryAddScoped<IRemoteWorkflowWorkSearch>(p => p.GetRequiredService<LocalWorkManagement>());
        services.TryAddScoped<IRemoteTenantCounts>(p => p.GetRequiredService<LocalWorkManagement>());
        services.TryAddScoped<IRemoteRevisionCheckedJobWorkStop>(p => p.GetRequiredService<LocalWorkManagement>());
        services.TryAddScoped<IRemoteJobWorkStop>(p => p.GetRequiredService<IRemoteRevisionCheckedJobWorkStop>());
        services.TryAddScoped<IRemoteJobActionAudit>(p => p.GetRequiredService<LocalWorkManagement>());
        services.TryAddScoped<IRemoteJobEffectFreeRerun>(p => p.GetRequiredService<LocalWorkManagement>());
        services.TryAddScoped<IRemoteJobRerunLineage>(p => p.GetRequiredService<LocalWorkManagement>());
        return services;
    }
}

internal sealed partial class LocalWorkManagement(LocalDispatcher dispatcher, ILocalWorkManagementAccess access) :
    IRemoteJobStatusByWorkId, IRemoteJobOutcomeHistory, IRemoteJobAttemptHistoryV2, IRemoteJobAttemptHistory,
    IRemoteWorkflowPoolWorkSearch, IRemoteWorkflowWorkSearch, IRemoteTenantCounts, IRemoteRevisionCheckedJobWorkStop, IRemoteJobActionAudit,
    IRemoteJobEffectFreeRerun, IRemoteJobRerunLineage
{
    public ValueTask<JobStatusV1?> FindStatusByWorkIdAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, CancellationToken cancellationToken = default)
    {
        var resolved = this.Find(principal, job, workId, LocalManagementOperation.Read, cancellationToken);
        return ValueTask.FromResult(resolved is { } hit ? Status(job, hit.Item) : null);
    }

    public ValueTask<JobTenantCountsV1?> ReadAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (this.Pool(job) != physicalPool || !access.Allows(principal, job, physicalPool, LocalManagementOperation.Count, null, null))
        {
            return ValueTask.FromResult<JobTenantCountsV1?>(null);
        }

        var counts = dispatcher.ReadWorkCounts(physicalPool, principal.TenantId);
        return ValueTask.FromResult<JobTenantCountsV1?>(new(1, job, principal.TenantId, physicalPool, counts.Pending, counts.Pending,
            counts.Running, 0, counts.Succeeded, counts.Failed, counts.Cancelled + counts.Abandoned, 0, Waiting: 0, RetryScheduled: 0, RetryDue: 0, Unclassified: 0));
    }

    public ValueTask<JobOutcomeHistoryV1?> FindOutcomeHistoryAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        long after, int limit, CancellationToken cancellationToken = default)
    {
        CheckPage(after, limit);
        var hit = this.Find(principal, job, workId, LocalManagementOperation.Read, cancellationToken);
        if (hit is not { } found)
        {
            return ValueTask.FromResult<JobOutcomeHistoryV1?>(null);
        }

        var work = found.Item;
        var changes = work.History
            .Select(entry => (Entry: entry, Outcome: Outcome(entry.State)))
            .Where(item => item.Outcome.HasValue)
            .Select((item, index) => new JobOutcomeHistoryEntryV1(index + 1L, item.Outcome.GetValueOrDefault(), item.Entry.At))
            .Where(entry => entry.Revision > after)
            .ToArray();
        var page = changes.Take(limit).ToArray();
        return ValueTask.FromResult<JobOutcomeHistoryV1?>(new(1, Receipt(job, work), page,
            changes.Length > limit ? page[^1].Revision : null));
    }

    public ValueTask<JobAttemptHistoryV1?> FindAttemptHistoryAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        long after, int limit, CancellationToken cancellationToken = default)
    {
        CheckPage(after, limit);
        var hit = this.Find(principal, job, workId, LocalManagementOperation.Read, cancellationToken);
        if (hit is not { } found)
        {
            return ValueTask.FromResult<JobAttemptHistoryV1?>(null);
        }

        var start = found.Item.History.FirstOrDefault(e => e.State == LocalWorkState.Running);
        JobAttemptEventV1[] entries = start is not null && after == 0 ? [new(1, 1, JobAttemptEventKindV1.Claimed, start.At)] : [];
        return ValueTask.FromResult<JobAttemptHistoryV1?>(new(1, Receipt(job, found.Item), entries));
    }

    public ValueTask<JobAttemptHistoryV2?> FindAttemptHistoryV2Async(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        long after, int limit, CancellationToken cancellationToken = default)
    {
        CheckPage(after, limit);
        var hit = this.Find(principal, job, workId, LocalManagementOperation.Read, cancellationToken);
        if (hit is not { } found)
        {
            return ValueTask.FromResult<JobAttemptHistoryV2?>(null);
        }

        var work = found.Item;
        var entries = new List<JobAttemptEventV2>(2);
        if (work.History.FirstOrDefault(e => e.State == LocalWorkState.Running) is { } started)
        {
            if (after == 0)
            {
                entries.Add(new(1, 1, JobAttemptEventKindV2.Claimed, started.At));
            }

            if (after < 2 && Outcome(work.Current.State).HasValue)
            {
                entries.Add(new(2, 1, JobAttemptEventKindV2.Finished, work.Current.At, 1));
            }
        }

        return ValueTask.FromResult<JobAttemptHistoryV2?>(new(2, Receipt(job, work), [.. entries.Take(limit)], entries.Count > limit ? 1 : null));
    }

    private (string Pool, LocalWorkSnapshot Item)? Find(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        LocalManagementOperation operation, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return this.Pool(job) is { } pool && dispatcher.FindWork(pool, principal.TenantId, workId) is { } work &&
            work.Job.Name == job.Job && work.Job.Version == job.Version &&
            access.Allows(principal, job, pool, operation, work.Origin?.Scope, work) ? (pool, work) : null;
    }

    private string? Pool(JobKeyV1 job) => job.Version is > 0 and <= int.MaxValue
        ? dispatcher.FindManagedPool(job.Service, new VersionedKey(job.Job, (int)job.Version)) : null;

    private static ReceiptV1 Receipt(JobKeyV1 job, LocalWorkSnapshot work)
    {
        var origin = work.Origin ?? throw new InvalidOperationException("The local admission has no retained origin.");
        return new(1, job, work.Tenant, origin.InvocationId.ToString("N"), origin.Operation, work.WorkId.ToString("N"),
            origin.Generation, work.History[0].At, origin.Deadline.ToUniversalTime());
    }

    private static JobStatusV1 Status(JobKeyV1 job, LocalWorkSnapshot work)
    {
        var state = work.Current.State switch
        {
            LocalWorkState.Pending => JobStateV1.Pending,
            LocalWorkState.Running => JobStateV1.Running,
            LocalWorkState.Succeeded => JobStateV1.Succeeded,
            LocalWorkState.Failed => JobStateV1.Failed,
            LocalWorkState.Cancelled or LocalWorkState.Abandoned => JobStateV1.Cancelled,
            _ => throw new InvalidOperationException("Unknown local work state."),
        };
        return new(1, Receipt(job, work), state, Outcome(work.Current.State).HasValue ? (work.Replacement is null ? 1 : 2) : 0);
    }

    private static OutcomeKindV1? Outcome(LocalWorkState state) => state switch
    {
        LocalWorkState.Succeeded => OutcomeKindV1.Succeeded,
        LocalWorkState.Failed => OutcomeKindV1.Failed,
        LocalWorkState.Cancelled or LocalWorkState.Abandoned => OutcomeKindV1.Cancelled,
        _ => null,
    };

    private static void CheckPage(long after, int limit)
    {
        if (!JobOutcomeHistoryPaging.IsValid(after, limit))
        {
            throw new ArgumentOutOfRangeException(nameof(limit));
        }
    }
}
