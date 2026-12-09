using System.Text.Json;

using Bifrost.Services.Scheduling;

namespace Bifrost.Quartz;

/// <summary>Names one original portable Bifrost schedule revision in its authorized PostgreSQL runtime.</summary>
public sealed record PortableScheduleSource(
    string RuntimeNamespace, Guid RuntimeGeneration, string Tenant, string ScheduleId, Guid Generation, long Version);

/// <summary>Effective settings supplied from the original scheduler's deployment configuration.</summary>
public sealed record PortableScheduleSourceSettings
{
    /// <summary>Gets the shortest cadence the original scheduler accepted.</summary>
    public required TimeSpan MinimumCadence { get; init; }

    /// <summary>Gets how late a wake could be before the original scheduler counted it as missed.</summary>
    public required TimeSpan LateThreshold { get; init; }

    /// <summary>Gets the admission window the original scheduler applied when a schedule set none.</summary>
    public required TimeSpan DefaultAdmissionWindow { get; init; }
}

/// <summary>The original nominal and actual wake clocks and one-based ordinal.</summary>
public sealed record PortableScheduleCursor(DateTimeOffset NominalAt, DateTimeOffset DueAt, long Ordinal);

/// <summary>The original bounded late scan in progress.</summary>
public sealed record PortableScheduleLateRange(DateTimeOffset Cutoff, long Count, PortableScheduleCursor Latest);

/// <summary>The persisted source control state.</summary>
public enum PortableScheduleLifecycle
{
    /// <summary>The source can advance the calendar.</summary>
    Active,
    /// <summary>The source holds the original cursor.</summary>
    Paused,
    /// <summary>The source has exhausted the cadence.</summary>
    Finished,
    /// <summary>The source retains a removal marker.</summary>
    Removed,
}

/// <summary>The scope, immutable revision, and mutable clock observed together in the source.</summary>
public sealed record PortableScheduleObservation(
    PortableScheduleSource Identity, PortableScheduleLifecycle Lifecycle, DateTimeOffset Anchor,
    Guid JitterSeed, Guid WakeRevision, PortableScheduleCursor? Cursor, PortableScheduleLateRange? LateRange,
    string? SourcePool, JsonElement? SourceDefinition, DateTimeOffset ObservedAt);

/// <summary>Identifies the scope of the clock comparison.</summary>
public enum PortableScheduleCompatibility
{
    /// <summary>The clock and supported missed-fire settings agree. Handover still requires a writer fence and receipt reconciliation.</summary>
    EquivalentTiming,
    /// <summary>The source and target differ in a checked calendar property.</summary>
    Incompatible,
    /// <summary>The evidence does not establish timing equivalence.</summary>
    Unresolved,
    /// <summary>The exhausted or removed source must stay ineligible for a transferred wake.</summary>
    NoSourceWake,
}

/// <summary>The translated clock boundary and original replay identities expected from a verified partial interval scan.</summary>
/// <remarks>The listed replay identities are selections derived from the source clock. Inspect retained receipts separately
/// across the original generation before deciding which deliveries were recorded or admitted.</remarks>
public sealed record PortableScheduleLateRangeEvidence(ScheduleSweepWindow ProposedWindow, long FirstScannedOrdinal,
    IReadOnlyList<string> SourceReplayOccurrenceIds);

/// <summary>A bounded read-only disposition tied to one observed source revision and exact target definition.</summary>
public sealed record PortableScheduleHandoverCheck(
    PortableScheduleSource SourceIdentity, PortableScheduleSourceSettings SourceSettings,
    WorkflowSchedule Target, PortableScheduleObservation? Source,
    PortableScheduleCompatibility Compatibility, string Reason)
{
    /// <summary>The automatic source occurrence ID for the current cursor when its nominal time is available.</summary>
    public string? SourceOccurrenceId { get; init; }

    /// <summary>The target's due time at a fresh installation, regardless of the original cursor.</summary>
    public DateTimeOffset? TargetInitialDueAt { get; init; }

    /// <summary>The original next due time when the timing check establishes an equivalent cursor.</summary>
    public DateTimeOffset? EquivalentNextDueAt { get; init; }

    /// <summary>Verified partial interval arithmetic when recorded replay and handover authority remain unresolved.</summary>
    public PortableScheduleLateRangeEvidence? LateRangeEvidence { get; init; }
}
