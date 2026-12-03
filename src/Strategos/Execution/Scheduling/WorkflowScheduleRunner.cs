using Strategos.Services.Scheduling;

namespace Strategos.Execution.Scheduling;

/// <summary>Lets a journal reconcile a batch with its own eligibility and paging rules.</summary>
public interface IBatchedWorkflowScheduleJournal : IWorkflowScheduleJournal
{
    /// <summary>Reconciles up to the requested number of eligible due cursors and returns new obligations.</summary>
    ValueTask<int> ReconcileDueAsync(string service, DateTimeOffset now, int limit, CancellationToken cancellationToken = default);
}

/// <summary>Consumes schedule wake hints through the host's registered journal.</summary>
/// <param name="journal">The active schedule journal.</param>
/// <param name="clock">The calendar clock.</param>
public sealed class WorkflowScheduleRunner(IWorkflowScheduleJournal journal, TimeProvider? clock = null)
{
    private readonly IWorkflowScheduleJournal journal = journal ?? throw new ArgumentNullException(nameof(journal));
    private readonly TimeProvider clock = clock ?? TimeProvider.System;

    /// <summary>Reconciles one bounded batch of due hints for the trusted service.</summary>
    /// <param name="service">The service scope observed by this runner.</param>
    /// <param name="limit">The maximum number of schedules to reconcile.</param>
    /// <param name="cancellationToken">Cancellation for this wake pass.</param>
    /// <returns>The number of new immutable delivery obligations.</returns>
    public async ValueTask<int> WakeDueAsync(string service, int limit, CancellationToken cancellationToken = default)
    {
        var now = this.clock.GetUtcNow();
        if (this.journal is IBatchedWorkflowScheduleJournal batched)
        {
            return await batched.ReconcileDueAsync(service, now, limit, cancellationToken).ConfigureAwait(false);
        }

        var due = await this.journal.ReadDueAsync(service, now, limit, cancellationToken).ConfigureAwait(false);
        int occurrences = 0;
        foreach (var wake in due)
        {
            occurrences += await this.journal.ReconcileAsync(wake, now, cancellationToken).ConfigureAwait(false);
        }

        return occurrences;
    }
}
