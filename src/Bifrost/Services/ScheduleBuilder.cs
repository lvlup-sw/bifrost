// =============================================================================
// <copyright file="ScheduleBuilder.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel;
#else
namespace Bifrost.Services;
#endif

/// <summary>Configures the input, zone, and missed-fire behavior of a schedule.</summary>
internal sealed class ScheduleBuilder<TRequest>
{
    private readonly string key;
    private readonly long generation;
    private readonly VersionedKey job;
    private readonly Schema<TRequest> request;
    private readonly CadenceDefinition cadence;
    private string zone = "UTC";
    private MissedOccurrencePolicy missed;
    private int? replayLimit;

    internal ScheduleBuilder(
        string key, long generation, VersionedKey job, Schema<TRequest> request, CadenceDefinition cadence)
    {
        this.key = key;
        this.generation = generation;
        this.job = job;
        this.request = request;
        this.cadence = cadence;
    }

    internal BindingReference? InputProjection { get; set; }

    internal ScheduleTargetKind Target { get; init; }

    /// <summary>Names the IANA time zone that interprets the cadence.</summary>
    public ScheduleBuilder<TRequest> InTimeZone(string zone)
    {
        PortablePlatform.ThrowIfNullOrWhiteSpace(zone, nameof(zone));
        this.zone = zone;
        return this;
    }

    /// <summary>Adopts a missed-occurrence policy and optional bounded replay count.</summary>
    public ScheduleBuilder<TRequest> OnMissed(MissedOccurrencePolicy policy, int? replayLimit = null)
    {
        this.missed = policy;
        this.replayLimit = replayLimit;
        return this;
    }

    /// <summary>Binds the static projection from one occurrence to the job request.</summary>
    public ScheduleBuilder<TRequest> Input(string binding, Func<ScheduleOccurrence, TRequest> projection)
    {
        this.InputProjection = ServiceBuilder.Bind(binding, projection, this.request.Id, PlatformSchemas.Occurrence);
        return this;
    }

    internal ScheduleDefinition Build() => new(this.key, this.generation, this.job, this.cadence, this.zone, this.missed,
        this.replayLimit, this.InputProjection) { Target = this.Target };
}
