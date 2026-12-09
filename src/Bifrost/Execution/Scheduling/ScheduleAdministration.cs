using Bifrost.Contracts;

using Bifrost.Services.Scheduling;

namespace Bifrost.Execution.Scheduling;

/// <summary>Calendar creation and committed change history on a schedule store.</summary>
public interface IWorkflowScheduleAdministration : IWorkflowScheduleOperations
{
    /// <summary>Creates only an absent calendar or a newer generation of a removed calendar. Repeating a live, identical generation is idempotent.</summary>
    ValueTask<ScheduleRegistrationOutcome> CreateAsync(WorkflowSchedule schedule, CancellationToken cancellationToken = default);

    /// <summary>Returns committed changes strictly after an exclusive calendar cursor. Partial marks a lost or unavailable prefix.</summary>
    ValueTask<ScheduleChangePage> ReadChangesAsync(ScheduleScope scope, long after, int limit, Guid? historyId = null, CancellationToken cancellationToken = default);
}

/// <summary>A bounded page of immutable changes belonging to the addressed calendar.</summary>
public sealed record ScheduleChangePage(long Through, bool Partial, IReadOnlyList<ScheduleChangeV1> Changes, Guid? HistoryId);
