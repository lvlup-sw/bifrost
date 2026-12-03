using Microsoft.Agents.AI;

namespace Strategos.AgentFramework;

internal sealed class TurnHandler(SessionStore store, AIAgent agent) : IDisposable
{
    private readonly Guid scopeId = Guid.NewGuid();
    private SessionKey? checkedOut;

    internal async ValueTask<TurnResult> HandleAsync(AgentTurn turn, string tenant, CancellationToken cancellationToken)
    {
        var request = store.CheckOut(turn, tenant);
        this.checkedOut = turn.Session;
        var session = request.State is { } state
            ? await agent.DeserializeSessionAsync(state, cancellationToken: cancellationToken)
            : await agent.CreateSessionAsync(cancellationToken);
        var response = await agent.RunAsync(request.Message, session, cancellationToken: cancellationToken);
        var updated = await agent.SerializeSessionAsync(session, cancellationToken: cancellationToken);
        store.SaveResult(turn, updated, response.Text, cancellationToken);
        return new(this.scopeId);
    }

    public void Dispose()
    {
        if (this.checkedOut is { } session)
        {
            this.checkedOut = null;
            store.Release(session);
        }
    }
}
