using System.Collections.Immutable;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Agents.AgentFramework;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.AgentFramework;

internal sealed record SupportEscalationState(
    string SessionId,
    string Prompt,
    string? SessionJson,
    string? InitialReply,
    string? FollowUpReply,
    DateTimeOffset Deadline);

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
            SupportEscalationBindings.ApplyInitialReply),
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
            SupportEscalationBindings.ApplyFollowUpReply),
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
        };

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
        new("agent-turn", 1, TurnInSchemaId, TurnOutSchemaId)
        {
            Pool = Sessions,
            HandlerKey = "escalation.agent-turn",
            Recovery = JobRecovery.Idempotent,
        };

    [Binding("escalation.session-id")]
    public static string ReadSessionId(AgentTurnEnvelope turn) => turn.SessionId;
}

internal sealed class SupportEscalationContinuationBindings : IContinuationBindings
{
    public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments) =>
        binding.Id switch
        {
            "escalation.build-turn" => JsonSerializer.SerializeToElement(
                SupportEscalationBindings.BuildTurn(arguments[0].Deserialize(SupportEscalationJsonContext.Default.SupportEscalationState)!),
                SupportEscalationJsonContext.Default.AgentTurnEnvelope),
            "escalation.deadline" => JsonSerializer.SerializeToElement(
                SupportEscalationBindings.ReadDeadline(arguments[0].Deserialize(SupportEscalationJsonContext.Default.SupportEscalationState)!).ToString("O", CultureInfo.InvariantCulture),
                SupportEscalationJsonContext.Default.String),
            "escalation.apply-initial" => JsonSerializer.SerializeToElement(
                SupportEscalationBindings.ApplyInitialReply(
                    arguments[0].Deserialize(SupportEscalationJsonContext.Default.SupportEscalationState)!,
                    arguments[1].Deserialize(SupportEscalationJsonContext.Default.AgentTurnOutcome)!),
                SupportEscalationJsonContext.Default.SupportEscalationState),
            "escalation.apply-signal" => JsonSerializer.SerializeToElement(
                SupportEscalationBindings.ApplyCustomerSignal(
                    arguments[0].Deserialize(SupportEscalationJsonContext.Default.SupportEscalationState)!,
                    arguments[1].Deserialize(SupportEscalationJsonContext.Default.String)!),
                SupportEscalationJsonContext.Default.SupportEscalationState),
            "escalation.mark-expired" => JsonSerializer.SerializeToElement(
                SupportEscalationBindings.MarkExpired(arguments[0].Deserialize(SupportEscalationJsonContext.Default.SupportEscalationState)!),
                SupportEscalationJsonContext.Default.SupportEscalationState),
            "escalation.apply-followup" => JsonSerializer.SerializeToElement(
                SupportEscalationBindings.ApplyFollowUpReply(
                    arguments[0].Deserialize(SupportEscalationJsonContext.Default.SupportEscalationState)!,
                    arguments[1].Deserialize(SupportEscalationJsonContext.Default.AgentTurnOutcome)!),
                SupportEscalationJsonContext.Default.SupportEscalationState),
            _ => throw new InvalidOperationException($"Unknown support escalation binding '{binding.Id}'."),
        };
}
