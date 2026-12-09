// =============================================================================
// <copyright file="BifrostTelemetry.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Diagnostics;

/// <summary>The names of every meter and activity source Bifrost emits, for a host's OpenTelemetry setup.</summary>
/// <remarks>
/// Subscribe to all of them with <c>metrics.AddMeter([.. BifrostTelemetry.MeterNames])</c> and
/// <c>tracing.AddSource([.. BifrostTelemetry.ActivitySourceNames])</c>; no Aspire AppHost is needed.
/// </remarks>
public static class BifrostTelemetry
{
    /// <summary>The meters: local execution, durable dispatch, durable scaling, scheduling and step telemetry.</summary>
    public static IReadOnlyList<string> MeterNames { get; } = Array.AsReadOnly(BifrostTelemetryNames.Meters.Split(','));

    /// <summary>The activity sources: HTTP transport, client, durable execution, agent framework hosting and step execution.</summary>
    public static IReadOnlyList<string> ActivitySourceNames { get; } = Array.AsReadOnly(BifrostTelemetryNames.ActivitySources.Split(','));
}
