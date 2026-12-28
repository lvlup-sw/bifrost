using System.Diagnostics.Metrics;

using Bifrost.Concurrency;
using Bifrost.Services.Scheduling;

namespace Bifrost.Execution.Scheduling;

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
    private static readonly Meter Meter = ProcessLifetime.Own(new Meter("Bifrost.Scheduling")).Value;
    private static readonly Counter<long> Transitions = Meter.CreateCounter<long>("bifrost.scheduling.transitions", "{occurrence}");
    private static readonly Histogram<double> Lag = Meter.CreateHistogram<double>("bifrost.scheduling.lag", "s");

    private static readonly Counter<long> Settlements =
        Meter.CreateCounter<long>("bifrost.scheduling.settlements", "{occurrence}");
    private static readonly Histogram<double> DeliveryLag =
        Meter.CreateHistogram<double>("bifrost.scheduling.nominal_to_delivery", "s");
    private static readonly Counter<long> Archived =
        Meter.CreateCounter<long>("bifrost.scheduling.archived", "{occurrence}");

    private readonly IWorkflowScheduleJournal journal = journal ?? throw new ArgumentNullException(nameof(journal));
    private readonly TimeProvider clock = clock ?? TimeProvider.System;

    /// <summary>Reconciles one bounded batch of due hints for the trusted service.</summary>
    /// <param name="service">The service scope observed by this runner.</param>
    /// <param name="limit">The maximum number of schedules to reconcile.</param>
    /// <param name="cancellationToken">Cancellation for this wake pass.</param>
    /// <returns>The number of new immutable delivery obligations.</returns>
    public ValueTask<int> WakeDueAsync(string service, int limit, CancellationToken cancellationToken = default) =>
        this.WakeDueAtAsync(service, limit, this.clock.GetUtcNow(), cancellationToken);

    internal async ValueTask<int> WakeDueAtAsync(string service, int limit, DateTimeOffset now, CancellationToken cancellationToken)
    {
        if (this.journal is IBatchedWorkflowScheduleJournal batched)
        {
            int count = await batched.ReconcileDueAsync(service, now, limit, cancellationToken);
            RecordWake("batched", count);
            return count;
        }

        var due = await this.journal.ReadDueAsync(service, now, limit, cancellationToken);
        int occurrences = 0;
        foreach (var wake in due)
        {
            int count = await this.journal.ReconcileAsync(wake, now, cancellationToken);
            RecordWake("per-schedule", count, now - wake.DueAt);
            occurrences += count;
        }

        return occurrences;
    }

    // Measurement listeners are independent of the settled occurrence.
    internal static void RecordSettlement(WorkflowOccurrenceStatus status, int count, TimeSpan? lag = null)
    {
        if (count <= 0)
        {
            return;
        }

        try
        {
            Settlements.Add(count, new KeyValuePair<string, object?>("outcome", OutcomeName(status)));
            if (status == WorkflowOccurrenceStatus.Delivered && lag is { } elapsed)
            {
                DeliveryLag.Record(Math.Max(0, elapsed.TotalSeconds));
            }
        }
        catch (Exception)
        {
        }
    }

    private static string OutcomeName(WorkflowOccurrenceStatus status) => status switch
    {
        WorkflowOccurrenceStatus.Pending => nameof(WorkflowOccurrenceStatus.Pending),
        WorkflowOccurrenceStatus.Delivered => nameof(WorkflowOccurrenceStatus.Delivered),
        WorkflowOccurrenceStatus.NeedsReview => nameof(WorkflowOccurrenceStatus.NeedsReview),
        WorkflowOccurrenceStatus.Superseded => nameof(WorkflowOccurrenceStatus.Superseded),
        WorkflowOccurrenceStatus.Rejected => nameof(WorkflowOccurrenceStatus.Rejected),
        WorkflowOccurrenceStatus.Throttled => nameof(WorkflowOccurrenceStatus.Throttled),
        _ => status.ToString(),
    };

    // Measurement listeners are independent of the archived occurrence.
    internal static void RecordArchive(int count)
    {
        if (count > 0)
        {
            try
            {
                Archived.Add(count);
            }
            catch (Exception)
            {
            }
        }
    }

    // Exporter callbacks are independent from the reconciled schedule state.
    private static void RecordWake(string provider, int count, TimeSpan? lag = null)
    {
        if (count <= 0)
        {
            return;
        }

        try
        {
            Transitions.Add(count, new KeyValuePair<string, object?>("provider", provider),
                new KeyValuePair<string, object?>("operation", "wake"),
                new KeyValuePair<string, object?>("outcome", "recorded"));
            if (lag is { } elapsed)
            {
                Lag.Record(Math.Max(0, elapsed.TotalSeconds),
                    new KeyValuePair<string, object?>("provider", provider),
                    new KeyValuePair<string, object?>("phase", "reconcile"));
            }
        }
        catch (Exception)
        {
        }
    }
}
