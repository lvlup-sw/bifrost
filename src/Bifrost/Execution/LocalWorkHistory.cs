using System.Collections.Immutable;
using Bifrost.Collections;
using Bifrost.Services;

namespace Bifrost.Execution;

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
    /// <summary>The host aborted an accepted request before its handler started.</summary>
    Abandoned,
}

/// <summary>A committed transition in a process-local work history.</summary>
public sealed record LocalWorkEvent(long Revision, LocalWorkState State, DateTimeOffset At);

/// <summary>The immutable status and history of an admitted local item.</summary>
public sealed record LocalWorkSnapshot(Guid WorkId, Guid EffectId, string Tenant, VersionedKey Job, PoolWorkClass Class,
    long AdmissionSequence, ImmutableArray<LocalWorkEvent> History)
{
    /// <summary>The retained admission metadata carried by this process-local receipt.</summary>
    public LocalWorkOrigin? Origin { get; init; }

    /// <summary>The accepted operator cancellation decision, if one settled this item.</summary>
    public LocalWorkDecision? Decision { get; init; }

    /// <summary>The replacement work and original reviewed decision when available.</summary>
    public LocalWorkReplacement? Replacement { get; init; }

    /// <summary>The original parent and root of this replacement work.</summary>
    public LocalWorkLineage? Lineage { get; init; }

    /// <summary>The latest transition for this work.</summary>
    public LocalWorkEvent Current => this.History[^1];
}

/// <summary>Identifies the original admitted invocation and exclusive deadline.</summary>
public sealed record LocalWorkOrigin(Guid InvocationId, string Operation, DateTimeOffset Deadline, string? Scope, long Generation);

/// <summary>Counts retained records in the native states for a single tenant.</summary>
public sealed record LocalWorkCounts(long Pending, long Running, long Succeeded, long Failed, long Cancelled)
{
    /// <summary>Accepted work abandoned before the handler ran.</summary>
    public long Abandoned { get; init; }
}

/// <summary>The parent and original root work identities of a local rerun.</summary>
public sealed record LocalWorkLineage(Guid Parent, Guid Root);

/// <summary>The exact committed replacement for a reviewed local item.</summary>
public sealed record LocalWorkReplacement(LocalWorkDecision Decision, Guid Child);

/// <summary>Describes whether a reviewed local replacement could commit.</summary>
public enum LocalWorkRerunStatus
{
    /// <summary>The replacement committed or exactly replayed.</summary>
    Issued,
    /// <summary>The original is unavailable to the tenant.</summary>
    NotFound,
    /// <summary>The decision or revision differs from the recorded one.</summary>
    Conflict,
    /// <summary>The original lacks a safe retained command.</summary>
    Ineligible,
    /// <summary>The original admission deadline is past.</summary>
    DeadlineElapsed,
    /// <summary>The original route's current quota cannot admit another item.</summary>
    Full,
}

/// <summary>The fenced replacement result and committed child, if any.</summary>
public sealed record LocalWorkRerunResult(LocalWorkRerunStatus Status, LocalWorkReplacement? Replacement = null);

/// <summary>A revision-fenced local operator decision.</summary>
public sealed record LocalWorkDecision(Guid ActionId, long ExpectedRevision, string Actor, string Reason);

/// <summary>Searches one tenant's retained local work in reverse admission order.</summary>
public sealed record LocalWorkQuery(VersionedKey? Job = null, PoolWorkClass? Class = null, LocalWorkState? State = null,
    DateTimeOffset? From = null, DateTimeOffset? Before = null)
{
    /// <summary>Includes host-abandoned admissions in a protocol-level cancellation query.</summary>
    public bool IncludeAbandonedWithCancelled { get; init; }

    internal bool MatchesState(LocalWorkState state) => State is null || State == state ||
        (IncludeAbandonedWithCancelled && State == LocalWorkState.Cancelled && state == LocalWorkState.Abandoned);
}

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
    private readonly Dictionary<Guid, Func<Func<LocalWorkLineage, (LocalAdmissionOutcome Outcome, Guid? WorkId)>>> commands = [];
    private readonly Dictionary<string, TenantStateCounters> countsByTenant = new(StringComparer.Ordinal);

    private sealed class TenantStateCounters
    {
        internal long Pending;
        internal long Running;
        internal long Succeeded;
        internal long Failed;
        internal long Cancelled;
        internal long Abandoned;

        internal bool IsEmpty =>
            this.Pending == 0 && this.Running == 0 && this.Succeeded == 0 &&
            this.Failed == 0 && this.Cancelled == 0 && this.Abandoned == 0;

        internal void Add(LocalWorkState state, long delta)
        {
            switch (state)
            {
                case LocalWorkState.Pending:
                    this.Pending += delta;
                    break;
                case LocalWorkState.Running:
                    this.Running += delta;
                    break;
                case LocalWorkState.Succeeded:
                    this.Succeeded += delta;
                    break;
                case LocalWorkState.Failed:
                    this.Failed += delta;
                    break;
                case LocalWorkState.Cancelled:
                    this.Cancelled += delta;
                    break;
                case LocalWorkState.Abandoned:
                    this.Abandoned += delta;
                    break;
            }
        }
    }

    internal void KeepCommand(Guid id, Func<Func<LocalWorkLineage, (LocalAdmissionOutcome Outcome, Guid? WorkId)>> prepare) => this.commands.Add(id, prepare);

    internal Func<Func<LocalWorkLineage, (LocalAdmissionOutcome Outcome, Guid? WorkId)>>? Command(Guid id) => this.commands.GetValueOrDefault(id);

    internal void RecordReplacement(LocalWorkSnapshot original, LocalWorkDecision decision, Guid child, DateTimeOffset now) =>
        this.items[original.WorkId] = original with
        {
            Replacement = new(decision, child),
            History = original.History.Add(new(original.Current.Revision + 1, original.Current.State, now)),
        };

    internal void Admit<T>(Guid workId, VersionedKey job, LocalDispatchRequest<T> request, long sequence, DateTimeOffset now, LocalWorkLineage? lineage)
    {
        this.items.Add(workId, new(workId, request.EffectId ?? request.InvocationId, request.Tenant, job, request.Class, sequence,
            [new(1, LocalWorkState.Pending, now)])
        {
            Lineage = lineage,
            Origin = new(request.InvocationId, request.Operation.Value, request.Deadline, request.Scope, request.Generation),
        });
        if (!this.countsByTenant.TryGetValue(request.Tenant, out var counters))
        {
            counters = new();
            this.countsByTenant.Add(request.Tenant, counters);
        }

        ++counters.Pending;
    }

    internal void RecordDecision(Guid workId, LocalWorkDecision decision) =>
        this.items[workId] = this.items[workId] with { Decision = decision };

    internal void Transition(Guid workId, LocalWorkState state, DateTimeOffset now)
    {
        var item = this.items[workId];
        var previousState = item.Current.State;
        this.items[workId] = item with { History = item.History.Add(new(item.Current.Revision + 1, state, now)) };
        if (previousState != state && this.countsByTenant.TryGetValue(item.Tenant, out var counters))
        {
            counters.Add(previousState, -1);
            counters.Add(state, 1);
        }

        if (state is not (LocalWorkState.Succeeded or LocalWorkState.Failed or LocalWorkState.Cancelled or LocalWorkState.Abandoned))
        {
            return;
        }

        this.terminal.Enqueue(workId);
        if (this.terminal.Count <= terminalLimit)
        {
            return;
        }

        this.EvictTerminalItem(this.terminal.Dequeue());
    }

    private void EvictTerminalItem(Guid evicted)
    {
        if (this.items.Remove(evicted, out var evictedItem) &&
            this.countsByTenant.TryGetValue(evictedItem.Tenant, out var evictedCounters))
        {
            evictedCounters.Add(evictedItem.Current.State, -1);
            if (evictedCounters.IsEmpty)
            {
                this.countsByTenant.Remove(evictedItem.Tenant);
            }
        }

        this.commands.Remove(evicted);
    }

    internal LocalWorkSnapshot? Find(string tenant, Guid workId) =>
        this.items.TryGetValue(workId, out var item) && item.Tenant == tenant ? item : null;

    internal LocalWorkCounts Count(string tenant) =>
        this.countsByTenant.TryGetValue(tenant, out var c)
            ? new(c.Pending, c.Running, c.Succeeded, c.Failed, c.Cancelled) { Abandoned = c.Abandoned }
            : new(0, 0, 0, 0, 0);

    internal IReadOnlyList<LocalWorkSnapshot>? SearchAdmissions(string tenant, LocalWorkQuery query, string? scope, long generation,
        Guid? after, int limit, bool descending)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 101);
        var position = after is { } id ? this.Find(tenant, id) : null;
        if (after is not null && (position is null || position.Job != query.Job ||
            (query.Class.HasValue && position.Class != query.Class) || position.History[0].At < query.From || position.History[0].At >= query.Before ||
            (scope is not null && (position.Origin?.Scope != scope || position.Origin.Generation != generation))))
        {
            return null;
        }

        var hits = this.items.Values.Where((tenant, query, scope, generation), static (state, item) => item.Tenant == state.tenant && item.Job == state.query.Job &&
            (state.scope is null || (item.Origin?.Scope == state.scope && item.Origin.Generation == state.generation)) &&
            (state.query.Class is null || item.Class == state.query.Class) && state.query.MatchesState(item.Current.State) &&
            (state.query.From is null || item.History[0].At >= state.query.From) && (state.query.Before is null || item.History[0].At < state.query.Before));
        if (position is not null)
        {
            var key = (position.History[0].At, position.WorkId);
            hits = hits.Where((descending, key), static (state, item) => state.descending ? (item.History[0].At, item.WorkId).CompareTo(state.key) < 0 :
                (item.History[0].At, item.WorkId).CompareTo(state.key) > 0);
        }

        return (descending ? hits.OrderByDescending(item => (item.History[0].At, item.WorkId)) :
            hits.OrderBy(item => (item.History[0].At, item.WorkId))).Take(limit).ToArray();
    }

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

        var hits = this.items.Values.Where((tenant, query, cursor), static (state, item) => item.Tenant == state.tenant &&
            (state.cursor is null || item.AdmissionSequence < state.cursor.BeforeSequence) && (state.query.Job is null || item.Job == state.query.Job) &&
            (state.query.Class is null || item.Class == state.query.Class) && state.query.MatchesState(item.Current.State) &&
            (!state.query.From.HasValue || item.History[0].At >= state.query.From) && (!state.query.Before.HasValue || item.History[0].At < state.query.Before))
            .OrderByDescending(item => item.AdmissionSequence).Take(limit + 1).ToArray();
        return hits.Length <= limit ? new(hits, null) : new(hits[..limit], new(this, tenant, query, hits[limit - 1].AdmissionSequence));
    }
}
