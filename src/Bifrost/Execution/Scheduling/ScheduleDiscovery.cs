using System.Globalization;
using Bifrost.Contracts;
using Bifrost.Services.Scheduling;

namespace Bifrost.Execution.Scheduling;

/// <summary>Reads committed descriptors in ordinal key order within an exact tenant and service.</summary>
public interface IWorkflowScheduleDiscovery
{
    /// <summary>Reads one exact name, or a bounded page after the exclusive key.</summary>
    ValueTask<IReadOnlyList<ScheduleDescriptorV1>> DiscoverAsync(string service, string tenant, string? name,
        string? afterKey, int limit, CancellationToken cancellationToken = default);
}

/// <summary>Projects a live registration and its acknowledged dispatch checkpoint.</summary>
public static class WorkflowScheduleDescriptor
{
    /// <summary>Builds a detached descriptor, retaining the first unacknowledged automatic fire as the next fire.</summary>
    public static ScheduleDescriptorV1 Create(WorkflowScheduleState state, DateTimeOffset? acknowledged, DateTimeOffset? pending) =>
        Create(state, acknowledged, pending, null);

    /// <summary>Includes a callback fault observed by this host for the exact current wake.</summary>
    public static ScheduleDescriptorV1 Create(WorkflowScheduleState state, DateTimeOffset? acknowledged, DateTimeOffset? pending,
        WorkflowScheduleCadences? cadences)
    {
        ArgumentNullException.ThrowIfNull(state);

        var definition = state.Schedule.Definition;
        var cadence = definition.Cadence;
        bool faulted = cadences?.IsFaulted(state) == true;
        var running = !faulted && state.Lifecycle == ScheduleLifecycle.Active;
        string status = faulted ? "Faulted" : running ? "Running" : state.Lifecycle.ToString();
        var details = new ScheduleCadenceV1(cadence.Kind.ToString(), definition.TimeZone, cadence.Cron,
            cadence.Interval?.ToString("c", CultureInfo.InvariantCulture), cadence.At,
            cadence.Jitter?.Fraction.ToString("R", CultureInfo.InvariantCulture),
            (cadence.Jitter?.MinimumSpacing ?? cadence.Registration?.MinimumSpacing)?.ToString("c", CultureInfo.InvariantCulture),
            cadence.Registration?.Key.Name, cadence.Registration?.Key.Version, cadence.Registration?.PayloadJson);
        var next = pending is not null && (state.NextAt is null || pending < state.NextAt) ? pending : state.NextAt;
        if (state.PreviousGenerationCheckpoint is { } prior && (acknowledged is null || acknowledged < prior)) acknowledged = prior;
        return new(state.Schedule.Scope.Key, status, details, running,
            definition.Generation, state.Revision, acknowledged, next);
    }
}
