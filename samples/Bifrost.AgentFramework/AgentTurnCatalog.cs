using Strategos.Services;
using Strategos.Services.Routes;

namespace Strategos.AgentFramework;

[Service("agent-turns")]
internal static partial class AgentTurnCatalog
{
    internal const string SessionId = "session-id";

    internal static Pool Sessions { get; } = new("sessions")
    {
        PerTenantConcurrency = 4,
        FairnessKey = new PoolKeySelector<AgentTurn>("agent-turn.request", ConversationKey),
    };

    internal static Job<AgentTurn, TurnResult> Turn { get; } = new("turn", 1, "agent-turn.request", "agent-turn.result")
    {
        Pool = Sessions,
        HandlerKey = "agent.turn",
    };

    [Binding(SessionId)]
    internal static string ConversationKey(AgentTurn turn) => turn.Session.SessionId;
}
