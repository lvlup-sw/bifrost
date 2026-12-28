using Bifrost.Agents.AgentFramework;
using Bifrost.Execution;

namespace Bifrost.AgentFramework;

internal readonly record struct SessionKey(string TenantId, string SessionId)
{
    public override string ToString() => $"{this.TenantId}/{this.SessionId}";
}

internal sealed record AgentTurn(SessionKey Session, Guid TurnId);

internal sealed record TurnResult(Guid ScopeId);

internal enum TurnStatus
{
    Pending,
    Rejected,
    Completed,
    TimedOut,
}

internal sealed record TurnRecord(SessionKey Session, int Sequence, string Message)
{
    internal TurnStatus Status { get; set; }

    internal string? Reply { get; set; }

    internal LocalAdmissionOutcome? Rejection { get; set; }
}

internal sealed class SessionStore(InMemoryDurableAgentSessionStore durableSessions)
{
    private readonly Lock gate = new();
    private readonly Dictionary<Guid, TurnRecord> turns = [];
    private readonly Dictionary<SessionKey, SessionLedger> sessions = [];

    internal int PeakConcurrentSessions => durableSessions.PeakConcurrentSessions;

    internal AgentTurn SaveRequest(SessionKey session, string message)
    {
        lock (this.gate)
        {
            if (!this.sessions.TryGetValue(session, out var saved))
            {
                saved = new SessionLedger();
                this.sessions.Add(session, saved);
            }

            var id = Guid.NewGuid();
            this.turns.Add(id, new(session, ++saved.Submitted, message));
            return new(session, id);
        }
    }

    internal void MarkRejected(Guid turnId, LocalAdmissionOutcome outcome)
    {
        lock (this.gate)
        {
            this.turns[turnId].Status = TurnStatus.Rejected;
            this.turns[turnId].Rejection = outcome;
        }
    }

    internal string ReadPendingPrompt(AgentTurn turn, string tenant)
    {
        lock (this.gate)
        {
            var request = this.turns[turn.TurnId];
            if (request.Session != turn.Session || request.Session.TenantId != tenant || request.Status != TurnStatus.Pending)
            {
                throw new InvalidOperationException("The saved turn does not match its admitted tenant and session.");
            }

            return request.Message;
        }
    }

    internal void RecordCompleted(AgentTurn turn, string reply, CancellationToken cancellationToken)
    {
        lock (this.gate)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var request = this.turns[turn.TurnId];
            this.sessions[request.Session].Completed.Add(turn.TurnId);
            request.Reply = reply;
            request.Status = TurnStatus.Completed;
        }
    }

    internal void MarkTimedOut(Guid turnId)
    {
        lock (this.gate)
        {
            this.turns[turnId].Status = TurnStatus.TimedOut;
        }
    }

    internal TurnRecord Read(AgentTurn turn)
    {
        lock (this.gate)
        {
            return this.turns[turn.TurnId] with { };
        }
    }

    internal IReadOnlyList<(SessionKey Session, IReadOnlyList<TurnRecord> Completed, IReadOnlyList<TurnRecord> Other)> Snapshot()
    {
        lock (this.gate)
        {
            return this.sessions.Select(this.SnapshotLedger).ToArray();
        }
    }

    private (SessionKey Session, IReadOnlyList<TurnRecord> Completed, IReadOnlyList<TurnRecord> Other) SnapshotLedger(
        KeyValuePair<SessionKey, SessionLedger> pair)
    {
        var completed = pair.Value.Completed.Select(id => this.turns[id] with { }).ToArray();
        var other = this.turns.Values
            .Where(turn => turn.Session == pair.Key && turn.Status != TurnStatus.Completed)
            .OrderBy(turn => turn.Sequence)
            .Select(static turn => turn with { })
            .ToArray();
        return (pair.Key, completed, other);
    }

    private sealed class SessionLedger
    {
        internal int Submitted { get; set; }

        internal List<Guid> Completed { get; } = [];
    }
}
