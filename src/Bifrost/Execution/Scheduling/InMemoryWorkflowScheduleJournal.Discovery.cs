// =============================================================================
// <copyright file="InMemoryWorkflowScheduleJournal.Discovery.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Collections;
using Bifrost.Contracts;
using Bifrost.Services.Scheduling;

namespace Bifrost.Execution.Scheduling;

public sealed partial class InMemoryWorkflowScheduleJournal : IWorkflowScheduleDiscovery, IWorkflowScheduleServiceDiscovery
{
    /// <inheritdoc />
    public ValueTask<IReadOnlyList<ScheduleListing>> DiscoverServiceAsync(string service, ScheduleListingCursor? after, int limit,
        CancellationToken cancellationToken = default)
    {
        var (afterTenant, afterKey) = (after?.Tenant, after?.Key);
        ScheduleServiceListing.ValidatePage(service, afterTenant, afterKey, limit);
        cancellationToken.ThrowIfCancellationRequested();
        lock (this.gate)
        {
            var page = this.schedules.Values
                .Select(entry => entry.State)
                .Where((service, afterTenant, afterKey), static (stateArg, state) => state.Lifecycle != ScheduleLifecycle.Removed
                    && string.Equals(state.Schedule.Scope.Service, stateArg.service, StringComparison.Ordinal)
                    && ScheduleServiceListing.IsAfter(state.Schedule.Scope, stateArg.afterTenant, stateArg.afterKey))
                .OrderBy(state => state.Schedule.Scope.Tenant, StringComparer.Ordinal)
                .ThenBy(state => state.Schedule.Scope.Key, StringComparer.Ordinal)
                .Take(limit)
                .Select(state => new ScheduleListing(state.Schedule.Scope.Tenant, this.ProjectSingleStateLocked(state)))
                .ToList();
            return ValueTask.FromResult<IReadOnlyList<ScheduleListing>>(page);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<ScheduleDescriptorV1>> DiscoverAsync(string service, string tenant, string? name,
        string? afterKey, int limit, CancellationToken cancellationToken = default)
    {
        ScheduleDeliveryRules.ValidateSchedulePage(service, tenant, afterKey, limit);
        if (name is not null)
        {
            ScheduleDeliveryRules.ValidateSchedulePage(service, tenant, name, 1);
        }

        cancellationToken.ThrowIfCancellationRequested();
        lock (this.gate)
        {
            return ValueTask.FromResult(this.DiscoverLocked(service, tenant, name, afterKey, limit));
        }
    }

    private ScheduleDescriptorV1? DiscoverSingleLocked(string service, string tenant, string name)
    {
        var scope = new ScheduleScope(service, tenant, name);
        if (!this.schedules.TryGetValue(scope, out var entry) || entry.State.Lifecycle == ScheduleLifecycle.Removed)
        {
            return null;
        }

        return this.ProjectSingleStateLocked(entry.State);
    }

    private IReadOnlyList<ScheduleDescriptorV1> DiscoverLocked(string service, string tenant, string? name, string? afterKey, int limit)
    {
        if (name is not null)
        {
            if (string.CompareOrdinal(name, afterKey) <= 0)
            {
                return Array.Empty<ScheduleDescriptorV1>();
            }

            return this.DiscoverSingleLocked(service, tenant, name) is { } single
                ? [single]
                : Array.Empty<ScheduleDescriptorV1>();
        }

        List<WorkflowScheduleState>? states = null;
        foreach (var entry in this.schedules.Values)
        {
            var state = entry.State;
            var scope = state.Schedule.Scope;
            if (state.Lifecycle == ScheduleLifecycle.Removed
                || !string.Equals(scope.Service, service, StringComparison.Ordinal)
                || !string.Equals(scope.Tenant, tenant, StringComparison.Ordinal)
                || string.CompareOrdinal(scope.Key, afterKey) <= 0)
            {
                continue;
            }

            states ??= new List<WorkflowScheduleState>();
            states.Add(state);
        }

        if (states is null)
        {
            return Array.Empty<ScheduleDescriptorV1>();
        }

        states.Sort(ScheduleKeyComparison);
        if (states.Count > limit)
        {
            states.RemoveRange(limit, states.Count - limit);
        }

        if (states.Count == 1)
        {
            return [this.ProjectSingleStateLocked(states[0])];
        }

        var statsByScope = new Dictionary<ScheduleScope, FireSummary>(states.Count);
        for (int i = 0; i < states.Count; i++)
        {
            var state = states[i];
            statsByScope[state.Schedule.Scope] = new FireSummary(state.Schedule.Definition.Generation);
        }

        foreach (var delivery in this.deliveries.Values)
        {
            var occ = delivery.Occurrence;
            if (!statsByScope.TryGetValue(occ.Scope, out var summary) || summary.Generation != occ.Generation)
            {
                continue;
            }

            summary.ObserveFirstPass(occ, delivery.Status, delivery.IsManual);
            statsByScope[occ.Scope] = summary;
        }

        foreach (var receipt in this.archive.Values)
        {
            var occ = receipt.Occurrence;
            if (!statsByScope.TryGetValue(occ.Scope, out var summary) || summary.Generation != occ.Generation)
            {
                continue;
            }

            summary.ObserveFirstPass(occ, receipt.Status, isManual: false);
            statsByScope[occ.Scope] = summary;
        }

        foreach (var delivery in this.deliveries.Values)
        {
            var occ = delivery.Occurrence;
            if (delivery.Status != WorkflowOccurrenceStatus.Delivered
                || !statsByScope.TryGetValue(occ.Scope, out var summary)
                || summary.Generation != occ.Generation)
            {
                continue;
            }

            summary.ObserveDeliveredPass(occ);
            statsByScope[occ.Scope] = summary;
        }

        foreach (var receipt in this.archive.Values)
        {
            var occ = receipt.Occurrence;
            if (receipt.Status != WorkflowOccurrenceStatus.Delivered
                || !statsByScope.TryGetValue(occ.Scope, out var summary)
                || summary.Generation != occ.Generation)
            {
                continue;
            }

            summary.ObserveDeliveredPass(occ);
            statsByScope[occ.Scope] = summary;
        }

        var projections = new List<ScheduleDescriptorV1>(states.Count);
        for (int i = 0; i < states.Count; i++)
        {
            var state = states[i];
            var summary = statsByScope[state.Schedule.Scope];
            projections.Add(WorkflowScheduleDescriptor.Create(state, summary.LastDeliveredBeforeBlocked, summary.PendingAutomatic, this.cadences));
        }

        return projections;
    }

    private ScheduleDescriptorV1 ProjectSingleStateLocked(WorkflowScheduleState state)
    {
        var scope = state.Schedule.Scope;
        var summary = new FireSummary(state.Schedule.Definition.Generation);

        foreach (var delivery in this.deliveries.Values)
        {
            var occ = delivery.Occurrence;
            if (occ.Scope == scope && occ.Generation == summary.Generation)
            {
                summary.ObserveFirstPass(occ, delivery.Status, delivery.IsManual);
            }
        }

        foreach (var receipt in this.archive.Values)
        {
            var occ = receipt.Occurrence;
            if (occ.Scope == scope && occ.Generation == summary.Generation)
            {
                summary.ObserveFirstPass(occ, receipt.Status, isManual: false);
            }
        }

        foreach (var delivery in this.deliveries.Values)
        {
            var occ = delivery.Occurrence;
            if (delivery.Status == WorkflowOccurrenceStatus.Delivered && occ.Scope == scope && occ.Generation == summary.Generation)
            {
                summary.ObserveDeliveredPass(occ);
            }
        }

        foreach (var receipt in this.archive.Values)
        {
            var occ = receipt.Occurrence;
            if (receipt.Status == WorkflowOccurrenceStatus.Delivered && occ.Scope == scope && occ.Generation == summary.Generation)
            {
                summary.ObserveDeliveredPass(occ);
            }
        }

        return WorkflowScheduleDescriptor.Create(state, summary.LastDeliveredBeforeBlocked, summary.PendingAutomatic, this.cadences);
    }

    private struct FireSummary(long generation)
    {
        public long Generation { get; } = generation;

        public DateTimeOffset? Blocked { get; private set; }

        public DateTimeOffset? PendingAutomatic { get; private set; }

        public DateTimeOffset? LastDeliveredBeforeBlocked { get; private set; }

        public void ObserveFirstPass(WorkflowOccurrence occurrence, WorkflowOccurrenceStatus status, bool isManual)
        {
            if (status == WorkflowOccurrenceStatus.Delivered)
            {
                return;
            }

            var due = occurrence.JitteredDueAt ?? occurrence.NominalAt;
            if (this.Blocked is null || due < this.Blocked.Value)
            {
                this.Blocked = due;
            }

            if (!isManual && (this.PendingAutomatic is null || due < this.PendingAutomatic.Value))
            {
                this.PendingAutomatic = due;
            }
        }

        public void ObserveDeliveredPass(WorkflowOccurrence occurrence)
        {
            var due = occurrence.JitteredDueAt ?? occurrence.NominalAt;
            if ((this.Blocked is null || due < this.Blocked.Value)
                && (this.LastDeliveredBeforeBlocked is null || due > this.LastDeliveredBeforeBlocked.Value))
            {
                this.LastDeliveredBeforeBlocked = due;
            }
        }
    }
}
