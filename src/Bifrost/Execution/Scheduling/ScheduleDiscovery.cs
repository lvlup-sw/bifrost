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

/// <summary>Reads the live calendars of one service in every tenant, for trusted host code.</summary>
/// <remarks>
/// This listing crosses tenants. The operator discovery route serves it only for a query with <c>allTenants</c>, to an actor
/// that has the service-wide listing grant and the state-read grant of each calendar. Use it, for example, to find a calendar
/// after its tenant changed.
/// </remarks>
public interface IWorkflowScheduleServiceDiscovery
{
    /// <summary>Reads one bounded page in ordinal (tenant, key) order, after an exclusive (tenant, key) cursor.</summary>
    /// <param name="service">The schedule service.</param>
    /// <param name="after">The position of the last listing read, or <see langword="null"/> for the first page.</param>
    /// <param name="limit">The page size, 1 to 100.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The page. A page shorter than <paramref name="limit"/> is the last one.</returns>
    ValueTask<IReadOnlyList<ScheduleListing>> DiscoverServiceAsync(string service, ScheduleListingCursor? after, int limit,
        CancellationToken cancellationToken = default);
}

/// <summary>The exclusive (tenant, key) position after the last calendar of a service-wide listing page.</summary>
/// <remarks>The members are named, not positional: the tenant and the key are both strings, and a swap would still compile.</remarks>
public sealed record ScheduleListingCursor
{
    /// <summary>Gets the tenant of the last listing read.</summary>
    public required string Tenant { get; init; }

    /// <summary>Gets the schedule key of the last listing read.</summary>
    public required string Key { get; init; }

    /// <summary>Returns the cursor that continues after <paramref name="listing"/>.</summary>
    /// <param name="listing">The last listing read.</param>
    /// <returns>The cursor for the next page.</returns>
    public static ScheduleListingCursor After(ScheduleListing listing)
    {
        ArgumentNullException.ThrowIfNull(listing);
        return new() { Tenant = listing.Tenant, Key = listing.Descriptor.Name };
    }
}

/// <summary>One live calendar of a service-wide listing.</summary>
/// <param name="Tenant">The tenant that owns the calendar.</param>
/// <param name="Descriptor">The calendar's descriptor, as per-tenant discovery projects it.</param>
public sealed record ScheduleListing(string Tenant, ScheduleDescriptorV1 Descriptor);

/// <summary>Validates a service-wide listing page.</summary>
internal static class ScheduleServiceListing
{
    /// <summary>Validates the service, the (tenant, key) cursor and the page size.</summary>
    internal static void ValidatePage(string service, string? afterTenant, string? afterKey, int limit)
    {
        _ = new OperationKey(service);
        if ((afterTenant is null) != (afterKey is null))
        {
            throw new ArgumentException("Set both the tenant and the key of the cursor, or neither.", nameof(afterKey));
        }

        if (afterTenant is not null)
        {
            ScheduleDeliveryRules.ValidateSchedulePage(service, afterTenant, afterKey, limit);
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 100);
    }

    /// <summary>Returns whether a calendar scope comes after the exclusive (tenant, key) cursor.</summary>
    internal static bool IsAfter(ScheduleScope scope, string? afterTenant, string? afterKey)
    {
        if (afterTenant is null)
        {
            return true;
        }

        int tenant = string.CompareOrdinal(scope.Tenant, afterTenant);
        return tenant > 0 || (tenant == 0 && string.CompareOrdinal(scope.Key, afterKey) > 0);
    }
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
        string status = ResolveStatus(faulted, running, state.Lifecycle);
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

    private static string ResolveStatus(bool faulted, bool running, ScheduleLifecycle lifecycle)
    {
        if (faulted)
        {
            return "Faulted";
        }

        return running ? "Running" : lifecycle.ToString();
    }
}
