// =============================================================================
// <copyright file="ScheduleContracts.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
#if STRATEGOS_ANALYZER
using Strategos.Generators.ServiceModel;
#else
using Strategos.Services;
#endif

#if STRATEGOS_ANALYZER
namespace Strategos.Generators.ServiceModel.Scheduling;
#else
namespace Strategos.Services.Scheduling;
#endif

/// <summary>The service and tenant that own a logical schedule.</summary>
public sealed record ScheduleScope(string Service, string Tenant, string Key);

/// <summary>The compiled definition and immutable deployment settings for one schedule generation.</summary>
/// <param name="Scope">The trusted service, tenant and schedule key.</param>
/// <param name="Definition">The corresponding compiled dispatcher definition.</param>
/// <param name="GraphDigest">The compiled graph that owns the input binding.</param>
/// <param name="Anchor">The installation instant from which recurring occurrences are calculated.</param>
/// <param name="MissedAfter">The time after a nominal occurrence at which it is missed.</param>
/// <param name="AdmissionWindow">The time after journaling in which admission may occur.</param>
public sealed record WorkflowSchedule(
    ScheduleScope Scope, ScheduleDefinition Definition, string GraphDigest, DateTimeOffset Anchor,
    TimeSpan MissedAfter, TimeSpan AdmissionWindow);

/// <summary>A provider-neutral wake hint for one persisted cursor.</summary>
public sealed record ScheduleWake(ScheduleScope Scope, long Generation, DateTimeOffset DueAt);

/// <summary>Progress through one bounded observation window.</summary>
public sealed record ScheduleSweepWindow(
    DateTimeOffset Through, DateTimeOffset LateBefore, long LateCount = 0,
    DateTimeOffset? LatestLate = null, bool LateSettled = false);

/// <summary>The durable or in-memory state needed to resume the exact calendar.</summary>
public sealed record WorkflowScheduleState(WorkflowSchedule Schedule, DateTimeOffset? NextAt, ScheduleSweepWindow? Window = null)
{
    /// <summary>The current wake token, if the schedule has another occurrence.</summary>
    public ScheduleWake? Wake => NextAt is { } next
        ? new ScheduleWake(Schedule.Scope, Schedule.Definition.Generation, next)
        : null;
}

/// <summary>The immutable delivery obligation selected by a schedule wake.</summary>
public sealed record WorkflowOccurrence(
    string Id, ScheduleScope Scope, long Generation, VersionedKey Job, BindingReference Input, string GraphDigest,
    DateTimeOffset NominalAt, DateTimeOffset AdmissionDeadline)
{
    /// <summary>The input to the compiled occurrence projection.</summary>
    public ScheduleOccurrence Projection => new(Scope.Key, Generation, NominalAt);
}

/// <summary>Changes to persist together when reconciling one occurrence window.</summary>
public sealed record WorkflowSchedulePlan(WorkflowScheduleState State, ImmutableArray<WorkflowOccurrence> Occurrences);

/// <summary>An idempotent installation result or a reason a generation was rejected.</summary>
public enum ScheduleRegistrationOutcome
{
    /// <summary>This generation was installed.</summary>
    Registered,

    /// <summary>The same immutable generation already exists.</summary>
    Duplicate,

    /// <summary>The generation belongs to different immutable settings.</summary>
    Conflict,

    /// <summary>A newer generation already owns this schedule.</summary>
    Superseded,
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
