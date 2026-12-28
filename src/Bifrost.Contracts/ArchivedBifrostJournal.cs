using System.Diagnostics.CodeAnalysis;

using Bifrost.Contracts;
using Bifrost.Execution;

namespace Bifrost.Durable.Workflow;

/// <summary>The originally addressed inbox or portable work.</summary>
public sealed record RetainedBifrostWork(string SourceSchema, string Pool, Guid WorkId);

/// <summary>The separately authorized reads of original Bifrost work history and audit.</summary>
public interface IRetainedBifrostJournal
{
    /// <summary>Reads original revisions after the caller's exclusive position.</summary>
    ValueTask<ArchivedWorkHistoryV1?> ReadHistoryAsync(RemoteJobPrincipal principal, RetainedBifrostWork work,
        long afterRevision = 0, int limit = 100, CancellationToken cancellationToken = default);

    /// <summary>Reads one committed original action with its original actor, reason and receipt.</summary>
    ValueTask<ArchivedWorkActionV1?> ReadActionAsync(RemoteJobPrincipal principal, RetainedBifrostWork work,
        Guid actionId, CancellationToken cancellationToken = default);
}

/// <summary>An in-process position bound to the operator and the exact original ledger query.</summary>
public sealed class ArchivedWorkPosition
{
    internal ArchivedWorkPosition(RemoteJobPrincipal principal, ArchivedWorkSearchV1 filter, DateTimeOffset acceptedAt, Guid workId) =>
        (this.Principal, this.Filter, this.AcceptedAt, this.WorkId) = (principal, filter, acceptedAt, workId);

    internal RemoteJobPrincipal Principal { get; }

    internal ArchivedWorkSearchV1 Filter { get; }

    internal DateTimeOffset AcceptedAt { get; }

    internal Guid WorkId { get; }
}

/// <summary>A bounded page of source summaries and an exclusive position.</summary>
[SuppressMessage("Performance", "CA1819:Properties should not return arrays", Justification = "Items becomes ArchivedWorkPageV1.Items, a generated wire record whose lists are arrays.")]
public sealed record ArchivedWorkDiscoveryPage(ArchivedWorkSummaryV1[] Items, ArchivedWorkPosition? Next);

/// <summary>Finds work on a registered original ledger under the operator's dedicated discovery grant.</summary>
public interface IRetainedBifrostDiscovery
{
    /// <summary>Searches the original source under a fresh discovery decision for the exact query.</summary>
    ValueTask<ArchivedWorkDiscoveryPage?> SearchAsync(RemoteJobPrincipal principal, ArchivedWorkSearchV1 filter,
        ArchivedWorkPosition? after = null, CancellationToken cancellationToken = default);
}

/// <summary>The supported scope and bounds of a source-native work search.</summary>
public static class ArchivedWorkDiscovery
{
    /// <summary>Validates the time, scope, filters and page size before a caller starts a source census.</summary>
    public static bool IsValid(ArchivedWorkSearchV1 query)
    {
        ArgumentNullException.ThrowIfNull(query);
        return query.SchemaVersion == 1 && !string.IsNullOrWhiteSpace(query.SourceSchema) && !string.IsNullOrWhiteSpace(query.Tenant) &&
            !string.IsNullOrWhiteSpace(query.Pool) && query.Limit is >= 1 and <= 100 && query.AcceptedFrom.Offset == TimeSpan.Zero &&
            query.AcceptedBefore.Offset == TimeSpan.Zero && query.AcceptedBefore > query.AcceptedFrom &&
            query.AcceptedBefore - query.AcceptedFrom <= TimeSpan.FromDays(1) &&
            query.State is not (< 0 or > 7) && query.WorkClass is not (< 0 or > 2) &&
            (query.JobType is null || !string.IsNullOrWhiteSpace(query.JobType));
    }
}

/// <summary>Requests a revision-checked native stop through an explicitly approved historical handoff.</summary>
public interface IImportedWorkStop
{
    /// <summary>Checks both the source and native operator authorities at the recorded revisions.</summary>
    ValueTask<RemoteJobWorkStop> RequestStopAsync(RemoteJobPrincipal principal, RetainedBifrostWork original,
        long sourceRevision, long nativeRevision, Guid decision, string reason, CancellationToken cancellationToken = default);
}
