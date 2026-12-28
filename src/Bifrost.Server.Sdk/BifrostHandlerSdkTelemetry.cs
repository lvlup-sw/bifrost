// =============================================================================
// <copyright file="BifrostHandlerSdkTelemetry.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using Bifrost.Concurrency;
using Microsoft.AspNetCore.Http;

namespace Bifrost.Server.Sdk;

/// <summary>
/// OpenTelemetry <see cref="ActivitySource"/> and W3C trace-context helpers for <c>LevelUp.Bifrost.Server.Sdk</c>.
/// </summary>
public static class BifrostHandlerSdkTelemetry
{
    /// <summary>The OpenTelemetry activity source name emitted by Handler SDK worker hosts.</summary>
    public const string ActivitySourceName = "Bifrost.Server.Sdk";

    internal static readonly ActivitySource Source = ProcessLifetime.Own(new ActivitySource(ActivitySourceName)).Value;

    internal static Activity? StartInboundActivity(
        HttpContext httpContext,
        string? wireTraceParent,
        string? wireTraceState,
        string operationName)
    {
        string? traceParent = !string.IsNullOrWhiteSpace(wireTraceParent)
            ? wireTraceParent
            : httpContext.Request.Headers.TryGetValue("traceparent", out var headerValues)
                ? headerValues.ToString()
                : null;
        string? traceState = !string.IsNullOrWhiteSpace(wireTraceState)
            ? wireTraceState
            : httpContext.Request.Headers.TryGetValue("tracestate", out var stateValues)
                ? stateValues.ToString()
                : null;

        if (!string.IsNullOrWhiteSpace(traceParent) &&
            ActivityContext.TryParse(traceParent, traceState, isRemote: true, out var parentContext))
        {
            return Source.StartActivity(operationName, ActivityKind.Server, parentContext);
        }

        return Source.StartActivity(operationName, ActivityKind.Server);
    }

    internal static void InjectTraceContext(HttpRequestMessage request, Activity? activity)
    {
        Activity? current = activity ?? Activity.Current;
        if (current is null)
        {
            return;
        }

        string? traceParent = current.Id;
        if (!string.IsNullOrWhiteSpace(traceParent))
        {
            request.Headers.TryAddWithoutValidation("traceparent", traceParent);
        }

        string? traceState = current.TraceStateString;
        if (!string.IsNullOrWhiteSpace(traceState))
        {
            request.Headers.TryAddWithoutValidation("tracestate", traceState);
        }
    }
}
