// =============================================================================
// <copyright file="BifrostServerTelemetry.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using Microsoft.AspNetCore.Http;
using Bifrost.Concurrency;

namespace Bifrost.Server;

/// <summary>
/// OpenTelemetry activity source names and W3C Trace Context helpers emitted by <c>LevelUp.Bifrost.Server</c>.
/// </summary>
public static class BifrostServerTelemetry
{
    /// <summary>The <see cref="ActivitySource"/> name emitted by Bifrost Server ingress, remote step execution, and effect callbacks.</summary>
    public const string ActivitySourceName = "Bifrost.Server";

    internal static readonly ActivitySource Source = ProcessLifetime.Own(new ActivitySource(ActivitySourceName, "1.0.0")).Value;

    internal static Activity? StartIngressActivity(HttpContext httpContext, string operationName)
    {
        if (TryExtractHttpParent(httpContext, out var parentContext))
        {
            return Source.StartActivity(operationName, ActivityKind.Server, parentContext);
        }

        return Source.StartActivity(operationName, ActivityKind.Server);
    }

    internal static Activity? StartOutboundActivity(string operationName, ActivityContext fallbackParent = default)
    {
        var current = Activity.Current;
        if (current is not null)
        {
            return Source.StartActivity(operationName, ActivityKind.Client, current.Context);
        }

        if (fallbackParent != default)
        {
            return Source.StartActivity(operationName, ActivityKind.Client, fallbackParent);
        }

        return Source.StartActivity(operationName, ActivityKind.Client);
    }

    internal static void ExtractOutboundTraceContext(Activity? activity, out string? traceparent, out string? tracestate)
    {
        var source = activity ?? Activity.Current;
        if (source is { IdFormat: ActivityIdFormat.W3C, Id: { Length: > 0 } id })
        {
            traceparent = id;
            tracestate = string.IsNullOrWhiteSpace(source.TraceStateString) ? null : source.TraceStateString;
            return;
        }

        traceparent = null;
        tracestate = null;
    }

    internal static void InjectTraceContext(HttpRequestMessage request, Activity? activity, out string? traceparent, out string? tracestate)
    {
        ExtractOutboundTraceContext(activity, out traceparent, out tracestate);
        if (traceparent is null)
        {
            return;
        }

        request.Headers.TryAddWithoutValidation("traceparent", traceparent);
        if (tracestate is not null)
        {
            request.Headers.TryAddWithoutValidation("tracestate", tracestate);
        }
    }

    internal static bool TryExtractHttpParent(HttpContext httpContext, out ActivityContext parentContext)
    {
        if (httpContext.Request.Headers.TryGetValue("traceparent", out var values))
        {
            string? raw = values.ToString();
            string? state = httpContext.Request.Headers.TryGetValue("tracestate", out var stateValues)
                ? stateValues.ToString()
                : null;
            if (!string.IsNullOrWhiteSpace(raw) && ActivityContext.TryParse(raw, state, isRemote: true, out parentContext))
            {
                return true;
            }
        }

        parentContext = default;
        return false;
    }

    internal static void SetStepTags(Activity? activity, Guid invocationId, Guid workId, string jobKey, int attemptNumber)
    {
        if (activity is not { IsAllDataRequested: true })
        {
            return;
        }

        activity.SetTag("bifrost.invocation.id", invocationId);
        activity.SetTag("bifrost.work.id", workId);
        activity.SetTag("bifrost.job", jobKey);
        activity.SetTag("bifrost.attempt", attemptNumber);
    }

    internal static void SetEffectTags(Activity? activity, Guid invocationId, Guid workId, Guid caseId)
    {
        if (activity is not { IsAllDataRequested: true })
        {
            return;
        }

        activity.SetTag("bifrost.invocation.id", invocationId);
        activity.SetTag("bifrost.work.id", workId);
        activity.SetTag("bifrost.effect.case.id", caseId);
    }

    internal static void SetBatchTags(Activity? activity, string tenant, string deploymentId, int batchSize)
    {
        if (activity is not { IsAllDataRequested: true })
        {
            return;
        }

        activity.SetTag("bifrost.tenant", tenant);
        activity.SetTag("bifrost.deployment.id", deploymentId);
        activity.SetTag("bifrost.batch.size", batchSize);
    }
}
