// =============================================================================
// <copyright file="ServerAlertSignals.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics.Metrics;
using Bifrost.Concurrency;

namespace Bifrost.Server;

/// <summary>
/// The server instruments that the alert rules in <c>docs/operations/portable-alerts.json</c> read. The meter is
/// <c>Bifrost.Dispatch.PostgreSql</c>, which the host already subscribes to. The instrument has no label, so a tenant,
/// a lease or a payload never reaches a metric.
/// </summary>
internal static class ServerAlertSignals
{
    /// <summary>The name of the counter of stale results.</summary>
    internal const string StaleResultsName = "bifrost.workflow.stale_results";

    private static readonly Meter AlertMeter = ProcessLifetime.Own(new Meter("Bifrost.Dispatch.PostgreSql")).Value;

    private static readonly Counter<long> StaleResults = AlertMeter.CreateCounter<long>(StaleResultsName, "{result}");

    /// <summary>Counts one callback or operator call that the server answered as stale, and returns the stale status.</summary>
    /// <returns>The stale status, so that a caller can return it in the same expression.</returns>
    internal static LeaseFenceStatus StaleResult()
    {
        StaleResults.Add(1);
        return LeaseFenceStatus.StaleLease;
    }
}
