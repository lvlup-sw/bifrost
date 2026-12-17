// =============================================================================
// <copyright file="ScheduleContracts.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json.Serialization;
#if BIFROST_ANALYZER
using Bifrost.Generators.ServiceModel;
#else
using Bifrost.Services;
#endif

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel.Scheduling;
#else
namespace Bifrost.Services.Scheduling;
#endif

/// <summary>The service and tenant that own a logical schedule.</summary>
public sealed record ScheduleScope(string Service, string Tenant, string Key);

internal sealed record WeekdayInput(DayOfWeek Day, string Input);

internal sealed record CalendarInputs(string Template, string Input, ImmutableArray<WeekdayInput> Weekdays,
    ImmutableArray<string> ExcludedDates, bool RunNow)
{
    internal string Select(DayOfWeek day)
    {
        foreach (var value in this.Weekdays)
        {
            if (value.Day == day)
            {
                return value.Input;
            }
        }

        return this.Input;
    }
}

/// <summary>Controls ticks that arrive before the previous occurrence settles.</summary>
public enum ScheduleOverlapPolicy
{
    /// <summary>Offer every eligible occurrence independently.</summary>
    QueueAll = 0,

    /// <summary>Record a refusal for each overlapping tick.</summary>
    SkipIfActive = 1,

    /// <summary>Retain the first overlapping tick until the owner settles.</summary>
    KeepOnePending = 2,
}

/// <summary>The compiled definition and immutable deployment settings for one schedule generation.</summary>
/// <param name="Scope">The trusted service, tenant and schedule key.</param>
/// <param name="Definition">The corresponding compiled dispatcher definition.</param>
/// <param name="GraphDigest">The compiled graph that owns the input binding.</param>
/// <param name="Anchor">The installation instant from which recurring occurrences are calculated.</param>
/// <param name="MissedAfter">The time after a nominal occurrence at which it is missed.</param>
/// <param name="AdmissionWindow">The time after journaling in which admission may occur.</param>
[method: JsonConstructor]
public sealed record WorkflowSchedule(
    ScheduleScope Scope, ScheduleDefinition Definition, string GraphDigest, DateTimeOffset Anchor,
    TimeSpan MissedAfter, TimeSpan AdmissionWindow)
{
    /// <summary>Uses the portable scheduler's inclusive sixty-second late threshold and five-minute admission window.</summary>
    public WorkflowSchedule(ScheduleScope scope, ScheduleDefinition definition, string graphDigest, DateTimeOffset anchor)
        : this(scope, definition, graphDigest, anchor,
            TimeSpan.FromSeconds(60) - TimeSpan.FromTicks(PortablePlatform.TicksPerMicrosecond), TimeSpan.FromMinutes(5))
    {
    }

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal CalendarInputs? Runtime { get; init; }

    /// <summary>How this calendar handles ticks during an unfinished execution.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public ScheduleOverlapPolicy Overlap { get; init; }

    /// <summary>The original portable scheduler seed when adopting its interval clock.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public Guid? PortableIntervalSeed { get; init; }

    /// <summary>Applies the original portable Cronos gap and fold rules when adopting a cron clock.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public bool PortableCronTransitions { get; init; }

    /// <summary>Settles a definitive full-pool rejection instead of retrying until the admission deadline.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public bool RejectOnFull { get; init; }

    /// <summary>Attempt timeout for single-owner durable job schedules, bounded by the supervisor limit.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public TimeSpan? ExecutionTimeout { get; init; }

    /// <summary>Retry budget for single-owner durable job schedules within the compiled standalone ceiling.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public RetryPolicy? AttemptRetry { get; init; }
}

/// <summary>A provider-neutral wake hint for one persisted cursor.</summary>
public sealed record ScheduleWake(ScheduleScope Scope, long Generation, DateTimeOffset DueAt)
{
    /// <summary>The calendar control revision that issued this hint.</summary>
    public long Revision { get; init; }
}

/// <summary>Progress through one bounded observation window.</summary>
public sealed record ScheduleSweepWindow(
    DateTimeOffset Through, DateTimeOffset LateBefore, long LateCount = 0,
    DateTimeOffset? LatestLate = null, bool LateSettled = false);

/// <summary>The durable or in-memory state needed to resume the exact calendar.</summary>
public sealed record WorkflowScheduleState(WorkflowSchedule Schedule, DateTimeOffset? NextAt, ScheduleSweepWindow? Window = null)
{
    /// <summary>The last acknowledged fire carried forward by an in-place cadence replacement.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public DateTimeOffset? PreviousGenerationCheckpoint { get; init; }

    /// <summary>The current lifecycle of the calendar.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public ScheduleLifecycle Lifecycle { get; init; }

    /// <summary>The optimistic calendar control revision within this generation.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public long Revision { get; init; }

    /// <summary>The unshifted calendar instant for the next due occurrence.</summary>
    [JsonIgnore]
    public DateTimeOffset? NextNominalAt => this.NextAt is { } due ? IntervalScheduleJitter.NominalAt(this.Schedule, due) : null;

    /// <summary>The current wake token, if an active schedule has another occurrence.</summary>
    [JsonIgnore]
    public ScheduleWake? Wake => this.Lifecycle == ScheduleLifecycle.Active && NextAt is { } next
        ? new ScheduleWake(Schedule.Scope, Schedule.Definition.Generation, next) { Revision = this.Revision }
        : null;
}

/// <summary>The immutable delivery obligation selected by a schedule wake.</summary>
public sealed record WorkflowOccurrence(
    string Id, ScheduleScope Scope, long Generation, VersionedKey Job, BindingReference Input, string GraphDigest,
    DateTimeOffset NominalAt, DateTimeOffset AdmissionDeadline)
{
    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal string? RuntimeTemplate { get; init; }

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal string? RuntimeInput { get; init; }

    /// <summary>The due time when interval jitter shifted it away from the original nominal instant.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public DateTimeOffset? JitteredDueAt { get; init; }

    /// <summary>The delivery policy captured from the installed generation.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public bool RejectOnFull { get; init; }

    /// <summary>Attempt timeout for single-owner durable job schedules, bounded by the supervisor limit.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public TimeSpan? ExecutionTimeout { get; init; }

    /// <summary>Retry budget for single-owner durable job schedules within the compiled standalone ceiling.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public RetryPolicy? AttemptRetry { get; init; }

    /// <summary>The control revision that authorized the manual occurrence.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public long ScheduleRevision { get; init; }

    /// <summary>The input to the compiled occurrence projection.</summary>
    public ScheduleOccurrence Projection => new(Scope.Key, Generation, NominalAt);
}

/// <summary>Changes to persist together when reconciling one occurrence window.</summary>
public sealed record WorkflowSchedulePlan(WorkflowScheduleState State, ImmutableArray<WorkflowOccurrence> Occurrences)
{
    /// <summary>Number of newly observed late positions in this reconciliation transaction.</summary>
    public long NewlyMissed { get; internal init; }
}

/// <summary>An idempotent installation result or a reason a generation was rejected.</summary>
public enum ScheduleRegistrationOutcome
{
    /// <summary>This generation was installed.</summary>
    Registered,

    /// <summary>The same immutable generation already exists.</summary>
    Duplicate,

    /// <summary>The immutable registration conflicts with the stored settings or the expected version is stale.</summary>
    Conflict,

    /// <summary>A newer generation already owns this schedule.</summary>
    Superseded,

    /// <summary>The tenant or service cannot install another active calendar.</summary>
    Capacity,

    /// <summary>There is no installed calendar to replace.</summary>
    Missing,

    /// <summary>
    /// The same generation was registered by a catalog whose graph digest changed; the stored schedule and its undelivered
    /// occurrences now name the new digest, and the cadence state is unchanged.
    /// </summary>
    Rebound,
}

/// <summary>An obligation claimed by a delivery process.</summary>
public sealed record ScheduleDeliveryClaim(WorkflowOccurrence Occurrence, Guid Token, DateTimeOffset ExpiresAt);

/// <summary>How a delivery attempt resolved its obligation.</summary>
public enum ScheduleSettlement
{
    /// <summary>A consumer accepted the original identity.</summary>
    Delivered,

    /// <summary>The consumer is at capacity and should receive the same identity again.</summary>
    Deferred,

    /// <summary>Delivery cannot safely continue without reconciliation.</summary>
    Reconcile,

    /// <summary>The destination definitively refused admission.</summary>
    Rejected,
}

/// <summary>Stores schedule cursors and settles their immutable delivery obligations.</summary>
public interface IWorkflowScheduleJournal
{
    /// <summary>Installs or idempotently resolves a schedule generation.</summary>
    ValueTask<ScheduleRegistrationOutcome> RegisterAsync(WorkflowSchedule schedule, CancellationToken cancellationToken = default);

    /// <summary>Returns ready wake hints in due order for one service.</summary>
    ValueTask<IReadOnlyList<ScheduleWake>> ReadDueAsync(
        string service, DateTimeOffset now, int limit, CancellationToken cancellationToken = default);

    /// <summary>Advances the exact active cursor and records its occurrences as one state change.</summary>
    ValueTask<int> ReconcileAsync(ScheduleWake wake, DateTimeOffset now, CancellationToken cancellationToken = default);

    /// <summary>Claims an obligation in occurrence order for a bounded duration.</summary>
    ValueTask<ScheduleDeliveryClaim?> ClaimAsync(
        string service, DateTimeOffset now, TimeSpan lease, CancellationToken cancellationToken = default);

    /// <summary>Fences settlement by generation, lease and original occurrence identity.</summary>
    ValueTask<bool> SettleAsync(ScheduleDeliveryClaim claim, ScheduleSettlement settlement,
        DateTimeOffset now, DateTimeOffset? retryAt = null, CancellationToken cancellationToken = default);
}

/// <summary>The optimistic version of an installed schedule.</summary>
public readonly record struct ScheduleVersion(long Generation, long Revision);

/// <summary>The current calendar control state.</summary>
public enum ScheduleLifecycle
{
    /// <summary>The calendar may advance if it has another due instant.</summary>
    Active,

    /// <summary>The current calendar cursor is retained until resume.</summary>
    Paused,

    /// <summary>New triggers and automatic wakes are disabled. Previously recorded obligations remain readable.</summary>
    Removed,
}

/// <summary>A caller's requested calendar lifecycle change.</summary>
public enum ScheduleControl
{
    /// <summary>Pause the automatic calendar.</summary>
    Pause,

    /// <summary>Resume the calendar from its stored cursor.</summary>
    Resume,

    /// <summary>Close the current generation to new triggers and wakes.</summary>
    Remove,
}

/// <summary>The status of a calendar control request.</summary>
public enum ScheduleControlOutcome
{
    /// <summary>The new lifecycle and revision committed.</summary>
    Updated,

    /// <summary>The calendar already matched the requested state.</summary>
    Unchanged,

    /// <summary>The caller's supplied version did not match.</summary>
    Conflict,

    /// <summary>There is no installed calendar at this scope.</summary>
    Missing,
}

/// <summary>The disposition and state observed at the guarded transition.</summary>
public sealed record ScheduleControlResult(ScheduleControlOutcome Outcome, WorkflowScheduleState? State = null);

/// <summary>The outcome of recording a caller-identified manual occurrence.</summary>
public enum ManualScheduleOutcome
{
    /// <summary>The occurrence was recorded for delivery.</summary>
    Accepted,

    /// <summary>This request already owns the returned occurrence.</summary>
    Duplicate,

    /// <summary>The schedule or the retained request belongs to a different generation.</summary>
    Conflict,

    /// <summary>No schedule exists at the trusted scope.</summary>
    Missing,

    /// <summary>The service, tenant, or manual pending delivery limit has been reached.</summary>
    Capacity,
}

/// <summary>The committed outcome and original occurrence identity when available.</summary>
public sealed record ManualScheduleResult(ManualScheduleOutcome Outcome, string? OccurrenceId = null);

/// <summary>The last committed delivery disposition of a recorded occurrence.</summary>
public enum WorkflowOccurrenceStatus
{
    /// <summary>The occurrence awaits delivery or retry.</summary>
    Pending = 0,

    /// <summary>The destination accepted the occurrence.</summary>
    Delivered = 1,

    /// <summary>The delivery expired or requires reconciliation.</summary>
    NeedsReview = 2,

    /// <summary>A newer generation retired this obligation before delivery.</summary>
    Superseded = 3,

    /// <summary>The destination definitively refused admission.</summary>
    Rejected = 4,

    /// <summary>The calendar advanced, but the journal could not reserve pending capacity.</summary>
    Throttled = 5,
}

/// <summary>A recorded occurrence and its allocation identity if known.</summary>
public sealed record WorkflowOccurrenceReceipt(WorkflowOccurrence Occurrence, WorkflowOccurrenceStatus Status, Guid? WorkId)
{
    /// <summary>The provider's recorded delivery reason, when known.</summary>
    public string? Reason { get; init; }
}

/// <summary>The exclusive position in one scoped occurrence history query.</summary>
public sealed record WorkflowOccurrenceHistoryCursor(
    ScheduleScope Scope, WorkflowOccurrenceStatus? Status, DateTimeOffset NominalAt, string OccurrenceId)
{
    /// <summary>The order of the query this cursor continues.</summary>
    public WorkflowOccurrenceHistoryOrder Order { get; init; }
}

/// <summary>The direction of an occurrence history query over nominal time, then occurrence ID.</summary>
public enum WorkflowOccurrenceHistoryOrder
{
    /// <summary>The earliest nominal time first.</summary>
    OldestFirst = 0,

    /// <summary>The latest nominal time first.</summary>
    NewestFirst = 1,
}

/// <summary>A bounded page of retained occurrences in nominal time and occurrence ID order.</summary>
public sealed record WorkflowOccurrenceHistoryPage(
    IReadOnlyList<WorkflowOccurrenceReceipt> Occurrences, WorkflowOccurrenceHistoryCursor? NextCursor);

/// <summary>Reads retained occurrence receipts from the authoritative schedule journal.</summary>
/// <remarks>The calling host supplies an independently authorized scope on every read.</remarks>
public interface IWorkflowScheduleHistory
{
    /// <summary>Lists retained receipts, including superseded generations and removed schedules.</summary>
    /// <remarks>
    /// Each page observes current dispositions. Status changes and newly recorded rows can affect future pages.
    /// Use the same scope, filter and order when continuing the query.
    /// </remarks>
    ValueTask<WorkflowOccurrenceHistoryPage> ReadHistoryAsync(ScheduleScope scope, WorkflowOccurrenceStatus? status = null,
        WorkflowOccurrenceHistoryCursor? after = null, int limit = 100,
        WorkflowOccurrenceHistoryOrder order = WorkflowOccurrenceHistoryOrder.OldestFirst, CancellationToken cancellationToken = default);
}

/// <summary>Archives exact, delivered occurrence bodies while retaining their deduplication and receipts.</summary>
/// <remarks>The host authorizes the trusted scope. Neither pending delivery nor unresolved review is eligible.</remarks>
public interface IWorkflowScheduleArchive
{
    /// <summary>Previews or archives up to 100 selected occurrences past both the requested cutoff and the provider clock.</summary>
    /// <returns>The original IDs eligible for this preview or newly archived by this write.</returns>
    ValueTask<IReadOnlyList<string>> ArchiveDeliveredAsync(ScheduleScope scope, IReadOnlyCollection<string> occurrenceIds,
        DateTimeOffset admissionCutoff, bool dryRun = true, CancellationToken cancellationToken = default);
}

/// <summary>Bounds installed calendars and outstanding deliveries in the same journal.</summary>
public sealed record WorkflowScheduleLimits
{
    /// <summary>The minimum interval a host accepts at registration. The native default retains microsecond resolution.</summary>
    public TimeSpan MinimumInterval { get; init; } = TimeSpan.FromTicks(PortablePlatform.TicksPerMicrosecond);

    /// <summary>Checks both the period and the minimum spacing promised by a jittered interval.</summary>
    public void ValidateInterval(CadenceDefinition cadence)
    {
        PortablePlatform.ThrowIfNull(cadence, nameof(cadence));
        if (cadence.Kind == CadenceKind.Interval && cadence.Interval is { } period &&
            (period < MinimumInterval || cadence.Jitter is { Fraction: > 0 } jitter && jitter.MinimumSpacing < MinimumInterval))
        {
            throw new ArgumentOutOfRangeException(nameof(cadence), "The interval must meet the configured minimum spacing.");
        }
    }

    /// <summary>The maximum number of calendars installed for one tenant.</summary>
    public int SchedulesPerTenant { get; init; } = 8;

    /// <summary>The maximum number of calendars installed for a service.</summary>
    public int SchedulesPerService { get; init; } = 1024;

    /// <summary>The maximum number of unsettled deliveries for one tenant.</summary>
    public int PendingPerTenant { get; init; } = 16;

    /// <summary>The maximum number of unsettled deliveries for a service.</summary>
    public int PendingPerService { get; init; } = 1024;

    /// <summary>The maximum number of unsettled manual deliveries for a service.</summary>
    public int ManualSlotsPerService { get; init; } = 4;

    /// <summary>Validates the configured positive limits.</summary>
    public void Validate()
    {
        if (MinimumInterval.Ticks < PortablePlatform.TicksPerMicrosecond || MinimumInterval.Ticks % PortablePlatform.TicksPerMicrosecond != 0)
            throw new ArgumentOutOfRangeException(nameof(MinimumInterval));
        PortablePlatform.ThrowIfLessThan(this.SchedulesPerTenant, 1, nameof(this.SchedulesPerTenant));
        PortablePlatform.ThrowIfLessThan(this.SchedulesPerService, 1, nameof(this.SchedulesPerService));
        PortablePlatform.ThrowIfLessThan(this.PendingPerTenant, 1, nameof(this.PendingPerTenant));
        PortablePlatform.ThrowIfLessThan(this.PendingPerService, 1, nameof(this.PendingPerService));
        PortablePlatform.ThrowIfLessThan(this.ManualSlotsPerService, 1, nameof(this.ManualSlotsPerService));
    }
}

/// <summary>Scoped reads and manual admission into the authoritative schedule journal.</summary>
/// <remarks>The calling host must supply a trusted scope. Manual work uses the installed generation and its delivery binding.</remarks>
public interface IWorkflowScheduleOperations
{
    /// <summary>Reads the installed generation and calendar cursor at the trusted scope.</summary>
    ValueTask<WorkflowScheduleState?> ReadScheduleAsync(ScheduleScope scope, CancellationToken cancellationToken = default);

    /// <summary>Lists installed calendars within one trusted tenant, after an optional exclusive key.</summary>
    ValueTask<IReadOnlyList<WorkflowScheduleState>> ReadSchedulesAsync(string service, string tenant,
        string? afterKey = null, int limit = 100, CancellationToken cancellationToken = default);

    /// <summary>Installs a newer compiled generation only if it matches the live calendar's expected version.</summary>
    ValueTask<ScheduleRegistrationOutcome> ReplaceAsync(ScheduleVersion expected, WorkflowSchedule replacement,
        CancellationToken cancellationToken = default);

    /// <summary>Changes the current generation lifecycle using its exact optimistic version.</summary>
    ValueTask<ScheduleControlResult> ChangeLifecycleAsync(ScheduleScope scope, ScheduleVersion expected,
        ScheduleControl control, CancellationToken cancellationToken = default);

    /// <summary>Records one occurrence for a request without advancing the calendar cursor.</summary>
    ValueTask<ManualScheduleResult> TriggerAsync(ScheduleScope scope, ScheduleVersion expected, string requestId,
        DateTimeOffset now, CancellationToken cancellationToken = default);

    /// <summary>Reads the original occurrence and its delivery state at the trusted scope.</summary>
    ValueTask<WorkflowOccurrenceReceipt?> ReadOccurrenceAsync(ScheduleScope scope, string occurrenceId,
        CancellationToken cancellationToken = default);
}
