using Bifrost.Contracts;
using Strategos.Execution;

namespace Strategos.Durable.Workflow;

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
