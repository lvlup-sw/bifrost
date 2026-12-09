// =============================================================================
// <copyright file="ScheduleDefinition.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json.Serialization;

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel;
#else
namespace Bifrost.Services;
#endif

/// <summary>Schedules a typed job or workflow with a stable generation and explicit missed-fire disposition.</summary>
public sealed record ScheduleDefinition(
    string Key,
    long Generation,
    VersionedKey Job,
    CadenceDefinition Cadence,
    string TimeZone,
    MissedOccurrencePolicy Missed,
    int? ReplayLimit,
    BindingReference? Input)
{
    /// <summary>Gets what each occurrence reaches. For <see cref="ScheduleTargetKind.Workflow"/>, <see cref="Job"/> names the workflow.</summary>
    /// <remarks>Omitted from the graph when it is a job, so job schedules keep their graph digest.</remarks>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public ScheduleTargetKind Target { get; init; }
}

/// <summary>Distinguishes what a schedule occurrence reaches.</summary>
public enum ScheduleTargetKind
{
    /// <summary>The occurrence dispatches one job request.</summary>
    Job,

    /// <summary>The occurrence starts one workflow run.</summary>
    Workflow,
}

/// <summary>A portable cadence interpreted by the shared occurrence calculator.</summary>
public sealed record CadenceDefinition(CadenceKind Kind, string? Cron = null, TimeSpan? Interval = null, DateTimeOffset? At = null)
{
    /// <summary>Gets the optional deterministic spread and minimum spacing for an interval.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public IntervalJitter? Jitter { get; init; }

    /// <summary>Gets the exact version, JSON payload and spacing of an application calendar.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public RegisteredCadence? Registration { get; init; }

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

    /// <summary>Creates a recurring interval with a bounded deterministic offset and minimum actual spacing.</summary>
    public static CadenceDefinition Every(TimeSpan interval, double jitter, TimeSpan minimumSpacing) =>
        Every(interval) with { Jitter = new(jitter, minimumSpacing) };

    /// <summary>Creates a single occurrence at an absolute instant.</summary>
    public static CadenceDefinition Once(DateTimeOffset at) => new(CadenceKind.OneShot, At: at.ToUniversalTime());

    /// <summary>Uses an application calendar pinned by name, version, JSON payload and minimum spacing.</summary>
    public static CadenceDefinition Custom(string id, int version, string payloadJson, TimeSpan minimumSpacing) =>
        new(CadenceKind.Custom) { Registration = new(new(id, version), payloadJson, minimumSpacing) };
}

/// <summary>Limits the spread to a fraction of the interval and preserves a minimum gap between due instants.</summary>
public sealed record IntervalJitter(double Fraction, TimeSpan MinimumSpacing);

/// <summary>The immutable application calendar declaration included in the compiled graph.</summary>
/// <remarks>
/// PayloadJson is part of graph identity. Normalization version 3 replaces CRLF and CR line endings with LF before the digest is computed;
/// earlier versions keep the payload as written. Calendar implementations receive parsed JSON.
/// </remarks>
public sealed record RegisteredCadence(VersionedKey Key, string PayloadJson, TimeSpan MinimumSpacing);

/// <summary>Distinguishes portable cadence forms.</summary>
public enum CadenceKind
{
    /// <summary>A five-field cron expression.</summary>
    Cron,

    /// <summary>A positive duration between occurrences.</summary>
    Interval,

    /// <summary>A single absolute occurrence.</summary>
    OneShot,

    /// <summary>A registered versioned application calendar.</summary>
    Custom,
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
