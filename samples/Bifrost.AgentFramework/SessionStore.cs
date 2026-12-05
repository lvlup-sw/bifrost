using System.Text.Json;

using Strategos.Execution;

namespace Strategos.AgentFramework;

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

internal sealed class SessionStore
{
    private readonly Lock gate = new();
    private readonly Dictionary<Guid, TurnRecord> turns = [];
    private readonly Dictionary<SessionKey, SessionRecord> sessions = [];
    private int checkedOut;
    private int peakCheckedOut;

    internal int PeakConcurrentSessions
    {
        get
        {
            lock (this.gate)
            {
                return this.peakCheckedOut;
            }
        }
    }

    internal AgentTurn SaveRequest(SessionKey session, string message)
    {
        lock (this.gate)
        {
            if (!this.sessions.TryGetValue(session, out var saved))
            {
                saved = new SessionRecord();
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

    internal (string Message, JsonElement? State) CheckOut(AgentTurn turn, string tenant)
    {
        lock (this.gate)
        {
            var request = this.turns[turn.TurnId];
            if (request.Session != turn.Session || request.Session.TenantId != tenant || request.Status != TurnStatus.Pending)
            {
                throw new InvalidOperationException("The saved turn does not match its admitted tenant and session.");
            }

            var session = this.sessions[request.Session];
            if (session.CheckedOut)
            {
                throw new InvalidOperationException($"Session {request.Session} is already running a turn.");
            }

            session.CheckedOut = true;
            this.peakCheckedOut = Math.Max(this.peakCheckedOut, ++this.checkedOut);
            return (request.Message, session.State);
        }
    }

    internal void SaveResult(AgentTurn turn, JsonElement state, string reply, CancellationToken cancellationToken)
    {
        lock (this.gate)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var request = this.turns[turn.TurnId];
            var session = this.sessions[request.Session];
            session.State = state.Clone();
            session.Completed.Add(turn.TurnId);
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

    internal void Release(SessionKey session)
    {
        lock (this.gate)
        {
            this.sessions[session].CheckedOut = false;
            this.checkedOut--;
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
            return [.. this.sessions.Select(pair => (
                pair.Key,
                (IReadOnlyList<TurnRecord>)pair.Value.Completed.Select(id => this.turns[id] with { }).ToArray(),
                (IReadOnlyList<TurnRecord>)this.turns.Values
                    .Where(turn => turn.Session == pair.Key && turn.Status != TurnStatus.Completed)
                    .OrderBy(turn => turn.Sequence).Select(turn => turn with { }).ToArray()))];
        }
    }

    private sealed class SessionRecord
    {
        internal JsonElement? State { get; set; }

        internal bool CheckedOut { get; set; }

        internal int Submitted { get; set; }

        internal List<Guid> Completed { get; } = [];
    }
}
