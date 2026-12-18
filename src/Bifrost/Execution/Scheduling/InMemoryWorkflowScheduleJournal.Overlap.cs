using Bifrost.Services.Scheduling;

namespace Bifrost.Execution.Scheduling;

public sealed partial class InMemoryWorkflowScheduleJournal
{
    private readonly Dictionary<ScheduleScope, Delivery> owners = [];
    private readonly Dictionary<ScheduleScope, Delivery> successors = [];

    // Called from the dispatch callback under the journal gate. Keep the actual task
    // even after its worker returns a permit or its schedule is replaced.
    internal void TrackExecution(WorkflowOccurrence occurrence, Task execution)
    {
        lock (this.gate)
        {
            if (this.owners.TryGetValue(occurrence.Scope, out var owner) && owner.Occurrence.Id == occurrence.Id)
            {
                owner.Execution = execution;
            }
        }
    }

    private void ReserveOccurrence(WorkflowScheduleState state, Delivery delivery, DateTimeOffset now)
    {
        var scope = state.Schedule.Scope;
        this.RefreshOwner(state, now);
        if (!this.owners.ContainsKey(scope))
        {
            if (state.Schedule.Overlap != ScheduleOverlapPolicy.QueueAll && delivery.Pending)
            {
                this.owners.Add(scope, delivery);
            }

            return;
        }

        if (state.Schedule.Overlap == ScheduleOverlapPolicy.KeepOnePending && !this.successors.ContainsKey(scope))
        {
            if (delivery.Pending)
            {
                delivery.Reason = "OverlapPending";
                this.successors.Add(scope, delivery);
            }

            return;
        }

        delivery.Status = WorkflowOccurrenceStatus.Rejected;
        delivery.Reason = "OverlapSkipped";
    }

    private void RefreshOwner(WorkflowScheduleState state, DateTimeOffset now)
    {
        var scope = state.Schedule.Scope;
        if (this.successors.TryGetValue(scope, out var waiting) &&
            (!waiting.Pending || state.Lifecycle == ScheduleLifecycle.Removed))
        {
            waiting.Status = WorkflowOccurrenceStatus.Superseded;
            this.successors.Remove(scope);
        }

        if (!this.owners.TryGetValue(scope, out var owner) ||
            (owner.Status is not (WorkflowOccurrenceStatus.Rejected or WorkflowOccurrenceStatus.Superseded) &&
            !(owner.Status == WorkflowOccurrenceStatus.Delivered && owner.Execution is { IsCompleted: true })))
        {
            return;
        }

        if (!this.successors.TryGetValue(scope, out var next))
        {
            this.owners.Remove(scope);
        }
        else if (state.Lifecycle == ScheduleLifecycle.Active)
        {
            this.successors.Remove(scope);
            this.owners[scope] = next;
            next.Reason = null;
            next.AvailableAt = now;
            next.Occurrence = next.Occurrence with { AdmissionDeadline = ScheduleDeliveryRules.ExpireAt(now, state.Schedule.AdmissionWindow) };
            this.NotifyDelivery(next, now);
        }
    }
}
