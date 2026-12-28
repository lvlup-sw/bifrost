// =============================================================================
// <copyright file="AgentFrameworkTelemetry.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;

using Bifrost.Concurrency;
using Bifrost.Execution;

namespace Bifrost.Agents.AgentFramework;

/// <summary>
/// OpenTelemetry activity source and tag names emitted by <c>LevelUp.Bifrost.Agents.AgentFramework</c>.
/// </summary>
public static class AgentFrameworkTelemetry
{
    /// <summary>The <see cref="ActivitySource"/> name registered for Microsoft Agent Framework turns hosted on Bifrost.</summary>
    public const string ActivitySourceName = "Bifrost.Agents.AgentFramework";

    /// <summary>Span name emitted for one <see cref="DurableAgentRunner.RunTurnAsync"/> execution.</summary>
    public const string TurnActivityName = "bifrost.agent_framework.turn";

    /// <summary>Span name emitted for each model round-trip routed through <see cref="MemoizingAgentChatClient"/>.</summary>
    public const string ChatActivityName = "bifrost.agent_framework.chat";

    /// <summary>Span name emitted for each tool call routed through <see cref="MemoizingAIFunction"/> or <see cref="BifrostAgentToolBridge"/>.</summary>
    public const string ToolActivityName = "bifrost.agent_framework.tool";

    internal static readonly ActivitySource Source = ProcessLifetime.Own(new ActivitySource(ActivitySourceName)).Value;

    internal static Activity? StartTurn(JobAttemptContext context, string sessionId, string? agentName)
    {
        var activity = Source.StartActivity(TurnActivityName, ActivityKind.Internal);
        if (activity is null)
        {
            return null;
        }

        activity.SetTag("bifrost.tenant", context.Tenant);
        activity.SetTag("bifrost.invocation.id", context.InvocationId.ToString("D"));
        activity.SetTag("bifrost.effect.id", context.EffectId.ToString("D"));
        activity.SetTag("bifrost.agent.session_id", sessionId);
        if (!string.IsNullOrWhiteSpace(agentName))
        {
            activity.SetTag("bifrost.agent.name", agentName);
        }

        return activity;
    }

    internal static Activity? StartChat(AttemptStepMemoScope? scope, int ordinal)
    {
        var activity = Source.StartActivity(ChatActivityName, ActivityKind.Client);
        if (activity is null)
        {
            return null;
        }

        activity.SetTag("bifrost.agent.chat_ordinal", ordinal);
        if (scope is null)
        {
            return activity;
        }

        activity.SetTag("bifrost.tenant", scope.Context.Tenant);
        activity.SetTag("bifrost.effect.id", scope.Context.EffectId.ToString("D"));
        activity.SetTag("bifrost.agent.session_id", scope.SessionId);
        return activity;
    }

    internal static Activity? StartTool(AttemptStepMemoScope? scope, string toolName, int ordinal)
    {
        var activity = Source.StartActivity(ToolActivityName, ActivityKind.Internal);
        if (activity is null)
        {
            return null;
        }

        activity.SetTag("bifrost.tool.name", toolName);
        activity.SetTag("bifrost.tool.ordinal", ordinal);
        if (scope is null)
        {
            return activity;
        }

        activity.SetTag("bifrost.tenant", scope.Context.Tenant);
        activity.SetTag("bifrost.effect.id", scope.Context.EffectId.ToString("D"));
        activity.SetTag("bifrost.agent.session_id", scope.SessionId);
        return activity;
    }
}
