using Bifrost.Contracts;
using Strategos.Services.Scheduling;

namespace Strategos.Execution.Scheduling;

public sealed partial class InMemoryWorkflowScheduleJournal : IWorkflowScheduleDiscovery
{
    /// <inheritdoc />
    public ValueTask<IReadOnlyList<ScheduleDescriptorV1>> DiscoverAsync(string service, string tenant, string? name,
        string? afterKey, int limit, CancellationToken cancellationToken = default)
    {
        ScheduleDeliveryRules.ValidateSchedulePage(service, tenant, afterKey, limit);
        if (name is not null) ScheduleDeliveryRules.ValidateSchedulePage(service, tenant, name, 1);
        cancellationToken.ThrowIfCancellationRequested();
        lock (this.gate)
        {
            return ValueTask.FromResult(this.DiscoverLocked(service, tenant, name, afterKey, limit));
        }
    }

    private IReadOnlyList<ScheduleDescriptorV1> DiscoverLocked(string service, string tenant, string? name, string? afterKey, int limit)
    {
        var states = this.schedules.Values.Select(entry => entry.State)
            .Where(s => s.Schedule.Scope.Service == service && s.Schedule.Scope.Tenant == tenant &&
                s.Lifecycle != ScheduleLifecycle.Removed && (name is null || s.Schedule.Scope.Key == name) &&
                string.CompareOrdinal(s.Schedule.Scope.Key, afterKey) > 0)
            .OrderBy(s => s.Schedule.Scope.Key, StringComparer.Ordinal).Take(limit).ToArray();
        var projections = new List<ScheduleDescriptorV1>(states.Length);
        var selected = states.Select(s => (s.Schedule.Scope, s.Schedule.Definition.Generation)).ToHashSet();
        var fires = this.deliveries.Values.Select(d => (d.Occurrence, d.Status, d.IsManual))
            .Concat(this.archive.Values.Select(r => (r.Occurrence, r.Status, IsManual: false)))
            .Where(d => selected.Contains((d.Occurrence.Scope, d.Occurrence.Generation)))
            .ToLookup(d => d.Occurrence.Scope);
        foreach (var state in states)
        {
            var calendar = fires[state.Schedule.Scope];
            static DateTimeOffset? Due(WorkflowOccurrence o) => o.JitteredDueAt ?? o.NominalAt;
            var blocked = calendar.Where(f => f.Status != WorkflowOccurrenceStatus.Delivered).Select(f => Due(f.Occurrence)).Min();
            var pending = calendar.Where(f => !f.IsManual && f.Status != WorkflowOccurrenceStatus.Delivered).Select(f => Due(f.Occurrence)).Min();
            var last = calendar.Where(f => f.Status == WorkflowOccurrenceStatus.Delivered)
                .Select(f => Due(f.Occurrence)).Where(t => blocked is null || t < blocked).Max();
            projections.Add(WorkflowScheduleDescriptor.Create(state, last, pending, this.cadences));
        }

        return projections;
    }
}
