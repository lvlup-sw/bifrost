// =============================================================================
// <copyright file="ScheduleDefinition.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#if STRATEGOS_ANALYZER
namespace Strategos.Generators.ServiceModel;
#else
namespace Strategos.Services;
#endif

/// <summary>Schedules typed work with a stable generation and explicit missed-fire disposition.</summary>
public sealed record ScheduleDefinition(
    string Key,
    long Generation,
    VersionedKey Job,
    CadenceDefinition Cadence,
    string TimeZone,
    MissedOccurrencePolicy Missed,
    int? ReplayLimit,
    BindingReference? Input);

/// <summary>A portable cadence interpreted by the shared occurrence calculator.</summary>
public sealed record CadenceDefinition(CadenceKind Kind, string? Cron = null, TimeSpan? Interval = null, DateTimeOffset? At = null)
{
    /// <summary>Creates a candidate five-field cron cadence for compiler validation.</summary>
    public static CadenceDefinition CronExpression(string expression)
    {
        PortablePlatform.ThrowIfNullOrWhiteSpace(expression, nameof(expression));
        return new(CadenceKind.Cron, Cron: expression);
    }

    /// <summary>Creates a recurring, positive interval.</summary>
    public static CadenceDefinition Every(TimeSpan interval)
    {
        PortablePlatform.ThrowIfLessThanOrEqual(interval, TimeSpan.Zero, nameof(interval));
        return new(CadenceKind.Interval, Interval: interval);
    }

    /// <summary>Creates a single occurrence at an absolute instant.</summary>
    public static CadenceDefinition Once(DateTimeOffset at) => new(CadenceKind.OneShot, At: at.ToUniversalTime());
}

/// <summary>Distinguishes portable cadence forms.</summary>
public enum CadenceKind
{
    /// <summary>A five-field cron expression.</summary>
    Cron,

    /// <summary>A positive duration between occurrences.</summary>
    Interval,

    /// <summary>A single absolute occurrence.</summary>
    OneShot,
}

/// <summary>Determines what happens when a scheduler falls behind.</summary>
public enum MissedOccurrencePolicy
{
    /// <summary>Discard missed occurrences.</summary>
    Skip,

    /// <summary>Deliver a single eligible missed occurrence.</summary>
    Coalesce,

    /// <summary>Deliver missed occurrences up to an explicit bound.</summary>
    Replay,
}

/// <summary>Inputs available to a deterministic scheduled request projection.</summary>
public sealed record ScheduleOccurrence(string Schedule, long Generation, DateTimeOffset OccursAt);
