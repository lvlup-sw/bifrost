using System.Text.Json.Serialization;

using Bifrost.Agents.AgentFramework;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.AgentFramework;

internal sealed record SupportEscalationState(
    string SessionId,
    string Prompt,
    string? SessionJson,
    string? InitialReply,
    string? FollowUpReply,
    DateTimeOffset Deadline,
    string? PendingReview = null);

[JsonSerializable(typeof(SupportEscalationState))]
[JsonSerializable(typeof(AgentTurnEnvelope))]
[JsonSerializable(typeof(AgentTurnOutcome))]
[JsonSerializable(typeof(string))]
internal sealed partial class SupportEscalationJsonContext : JsonSerializerContext;

[Workflow("support-escalation", 1, SupportEscalationCatalog.StateSchemaId)]
internal sealed class SupportEscalationWorkflow : Workflow<SupportEscalationState>
{
    private static WorkflowTerminalTarget<SupportEscalationState> ExpiredEnd { get; } = Finish("expired");

    /// <summary>
    /// Gets the admission budget shared by both turns: the initial turn, the 15-minute customer-reply window, then the follow-up turn.
    /// A reply that arrives late in the window still leaves the follow-up turn inside the deadline.
    /// </summary>
    internal static TimeSpan RunBudget { get; } = TimeSpan.FromMinutes(5) + TimeSpan.FromMinutes(15) + TimeSpan.FromMinutes(5);

    public override WorkflowPlan<SupportEscalationState> Flow =>
    [
        Dispatch(
            "initial-turn",
            SupportEscalationCatalog.AgentTurn,
            SupportEscalationBindings.BuildTurn,
            SupportEscalationBindings.ReadDeadline,
            SupportEscalationBindings.ApplyInitialReply,
            onFailure: SupportEscalationBindings.EndAfterFailure,
            onCancelled: SupportEscalationBindings.EndAfterCancellation,
            onReviewRequired: SupportEscalationBindings.AwaitReview),
        AwaitSignal<string>(
            "await-customer-reply",
            "support.customer-reply",
            SupportEscalationCatalog.ReplyContract,
            SupportEscalationBindings.ApplyCustomerSignal,
            timeout: TimeSpan.FromMinutes(15),
            onTimedOut: SupportEscalationBindings.MarkExpired,
            ifTimedOut: ExpiredEnd),
        Dispatch(
            "follow-up-turn",
            SupportEscalationCatalog.AgentTurn,
            SupportEscalationBindings.BuildTurn,
            SupportEscalationBindings.ReadDeadline,
            SupportEscalationBindings.ApplyFollowUpReply,
            onFailure: SupportEscalationBindings.EndAfterFailure,
            onCancelled: SupportEscalationBindings.EndAfterCancellation,
            onReviewRequired: SupportEscalationBindings.AwaitReview),
        Finish("resolved"),
    ];
}

internal static class SupportEscalationBindings
{
    [Binding("escalation.build-turn")]
    public static AgentTurnEnvelope BuildTurn(SupportEscalationState state) =>
        AgentTurnEnvelope.FromSessionJson(state.SessionId, state.Prompt, state.SessionJson);

    [Binding("escalation.deadline")]
    public static DateTimeOffset ReadDeadline(SupportEscalationState state) => state.Deadline;

    [Binding("escalation.apply-initial")]
    public static SupportEscalationState ApplyInitialReply(SupportEscalationState state, AgentTurnOutcome outcome) =>
        state with
        {
            InitialReply = outcome.ResponseText,
            SessionJson = outcome.SerializedSessionJson,
            PendingReview = null,
        };

    [Binding("escalation.await-review")]
    public static SupportEscalationState AwaitReview(SupportEscalationState state, DispatchReviewRequired review) =>
        state with { PendingReview = review.Code };

    /// <summary>Clears the review code when an agent turn fails, so a failed run shows no pending review.</summary>
    [Binding("escalation.turn-failed")]
    public static SupportEscalationState EndAfterFailure(SupportEscalationState state, DispatchFailure failure) =>
        state with { PendingReview = null };

    /// <summary>Clears the review code when an agent turn is cancelled.</summary>
    [Binding("escalation.turn-cancelled")]
    public static SupportEscalationState EndAfterCancellation(SupportEscalationState state, DispatchCancellation cancellation) =>
        state with { PendingReview = null };

    [Binding("escalation.apply-signal")]
    public static SupportEscalationState ApplyCustomerSignal(SupportEscalationState state, string reply) =>
        state with { Prompt = reply };

    [Binding("escalation.mark-expired")]
    public static SupportEscalationState MarkExpired(SupportEscalationState state) =>
        state with { FollowUpReply = "EXPIRED" };

    [Binding("escalation.apply-followup")]
    public static SupportEscalationState ApplyFollowUpReply(SupportEscalationState state, AgentTurnOutcome outcome) =>
        state with
        {
            FollowUpReply = outcome.ResponseText,
            SessionJson = outcome.SerializedSessionJson,
            PendingReview = null,
        };
}

[Service("agent-support-workflow")]
[IncludesWorkflow<SupportEscalationWorkflow>]
internal static partial class SupportEscalationCatalog
{
    internal const string StateSchemaId = "support.escalation.state.v1";
    internal const string TurnInSchemaId = "agent.turn.envelope.v1";
    internal const string TurnOutSchemaId = "agent.turn.outcome.v1";
    internal const string ReplySchemaId = "support.customer-reply.v1";

    public static ServiceOptions Options { get; } = new() { NormalizationVersion = 2 };

    public static Pool Sessions { get; } = new("workflow-sessions")
    {
        PerTenantConcurrency = 2,
        FairnessKey = new PoolKeySelector<AgentTurnEnvelope>(TurnInSchemaId, ReadSessionId),
    };

    public static MessageContract<string> ReplyContract { get; } = new(ReplySchemaId, 1);

    public static Job<AgentTurnEnvelope, AgentTurnOutcome> AgentTurn { get; } =
        new("agent-turn", 1)
        {
            InputSchema = TurnInSchemaId,
            ResultSchema = TurnOutSchemaId,
            Pool = Sessions,
            HandlerKey = "escalation.agent-turn",
            Recovery = JobRecovery.Idempotent,
        };

    [Binding("escalation.session-id")]
    public static string ReadSessionId(AgentTurnEnvelope turn) => turn.SessionId;
}
