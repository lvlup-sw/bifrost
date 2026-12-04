using System.Collections.Immutable;
using Strategos.Services;

namespace Strategos.Execution;

/// <summary>The state of a process-local dispatch attempt.</summary>
public enum LocalWorkState
{
    /// <summary>Admitted and awaiting a slot.</summary>
    Pending,
    /// <summary>A handler owns the attempt.</summary>
    Running,
    /// <summary>The handler returned its result.</summary>
    Succeeded,
    /// <summary>The handler failed or timed out.</summary>
    Failed,
    /// <summary>The caller or an operator cancelled the attempt.</summary>
    Cancelled,
}

/// <summary>A committed transition in a process-local work history.</summary>
public sealed record LocalWorkEvent(long Revision, LocalWorkState State, DateTimeOffset At);

/// <summary>The immutable status and history of an admitted local item.</summary>
public sealed record LocalWorkSnapshot(Guid WorkId, Guid EffectId, string Tenant, VersionedKey Job, PoolWorkClass Class,
    long AdmissionSequence, ImmutableArray<LocalWorkEvent> History)
{
    /// <summary>The accepted operator cancellation decision, if one settled this item.</summary>
    public LocalWorkDecision? Decision { get; init; }

    /// <summary>The latest transition for this work.</summary>
    public LocalWorkEvent Current => this.History[^1];
}

/// <summary>A revision-fenced local operator cancellation.</summary>
public sealed record LocalWorkDecision(Guid ActionId, long ExpectedRevision, string Actor, string Reason);

/// <summary>Searches one tenant's retained local work in reverse admission order.</summary>
public sealed record LocalWorkQuery(VersionedKey? Job = null, PoolWorkClass? Class = null, LocalWorkState? State = null,
    DateTimeOffset? From = null, DateTimeOffset? Before = null);

/// <summary>A continuation bound to the originating pool, tenant and query.</summary>
public sealed class LocalWorkCursor
{
    internal LocalWorkCursor(object owner, string tenant, LocalWorkQuery query, long beforeSequence) =>
        (this.Owner, this.Tenant, this.Query, this.BeforeSequence) = (owner, tenant, query, beforeSequence);

    internal object Owner { get; }
    internal string Tenant { get; }
    internal LocalWorkQuery Query { get; }
    internal long BeforeSequence { get; }
}

/// <summary>A bounded page of visible local dispatch records.</summary>
public sealed record LocalWorkPage(IReadOnlyList<LocalWorkSnapshot> Items, LocalWorkCursor? Next);

internal sealed class LocalWorkHistory(int terminalLimit)
{
    private readonly Dictionary<Guid, LocalWorkSnapshot> items = [];
    private readonly Queue<Guid> terminal = [];

    internal void Admit<T>(Guid workId, VersionedKey job, LocalDispatchRequest<T> request, long sequence, DateTimeOffset now) =>
        this.items.Add(workId, new(workId, request.EffectId ?? request.InvocationId, request.Tenant, job, request.Class, sequence,
            [new(1, LocalWorkState.Pending, now)]));

    internal void RecordDecision(Guid workId, LocalWorkDecision decision) =>
        this.items[workId] = this.items[workId] with { Decision = decision };

    internal void Transition(Guid workId, LocalWorkState state, DateTimeOffset now)
    {
        var item = this.items[workId];
        this.items[workId] = item with { History = item.History.Add(new(item.Current.Revision + 1, state, now)) };
        if (state is LocalWorkState.Succeeded or LocalWorkState.Failed or LocalWorkState.Cancelled)
        {
            this.terminal.Enqueue(workId);
            if (this.terminal.Count > terminalLimit)
            {
                this.items.Remove(this.terminal.Dequeue());
            }
        }
    }

    internal LocalWorkSnapshot? Find(string tenant, Guid workId) =>
        this.items.TryGetValue(workId, out var item) && item.Tenant == tenant ? item : null;

    internal LocalWorkPage Search(string tenant, LocalWorkQuery query, int limit, LocalWorkCursor? cursor)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(query);
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 200);
        if (cursor is not null && (cursor.Owner != this || cursor.Tenant != tenant || cursor.Query != query))
        {
            throw new ArgumentException("The local continuation belongs to a different pool, tenant or query.", nameof(cursor));
        }

        var hits = this.items.Values.Where(item => item.Tenant == tenant &&
            (cursor is null || item.AdmissionSequence < cursor.BeforeSequence) && (query.Job is null || item.Job == query.Job) &&
            (query.Class is null || item.Class == query.Class) && (query.State is null || item.Current.State == query.State) &&
            (!query.From.HasValue || item.History[0].At >= query.From) && (!query.Before.HasValue || item.History[0].At < query.Before))
            .OrderByDescending(item => item.AdmissionSequence).Take(limit + 1).ToArray();
        return hits.Length <= limit ? new(hits, null) : new(hits[..limit], new(this, tenant, query, hits[limit - 1].AdmissionSequence));
    }
}
