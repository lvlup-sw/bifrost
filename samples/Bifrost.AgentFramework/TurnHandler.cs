using Bifrost.Agents.AgentFramework;
using Bifrost.Execution;

namespace Bifrost.AgentFramework;

internal sealed class TurnHandler(SessionStore store, DurableAgentRunner runner)
{
    private readonly Guid scopeId = Guid.NewGuid();

    internal async ValueTask<TurnResult> HandleAsync(
        JobAttemptContext context,
        AgentTurn turn,
        CancellationToken cancellationToken)
    {
        string prompt = store.ReadPendingPrompt(turn, context.Tenant);
        var outcome = await runner.RunTurnAsync(
            context,
            new AgentTurnEnvelope(turn.Session.SessionId, prompt),
            cancellationToken);
        store.RecordCompleted(turn, outcome.ResponseText, cancellationToken);
        return new(this.scopeId);
    }
}
