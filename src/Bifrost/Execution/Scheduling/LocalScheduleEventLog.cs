using System.Runtime.CompilerServices;
using Bifrost.Collections;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Execution.Scheduling;

/// <summary>Calendar changes observed by the local scheduler.</summary>
public enum LocalScheduleChange
{
    Registered,
    Replaced,
    Paused,
    Resumed,
    Removed,
    Triggered,
    Missed,
    Occurrence,
    Fault,
}

/// <summary>A committed calendar change or a fault of the delivery host.</summary>
public sealed record LocalScheduleNotice(LocalScheduleChange Change, DateTimeOffset At, string Service,
    ScheduleScope? Scope = null, long Generation = 0, long Revision = 0)
{
    /// <summary>Gets the occurrence identity when this change concerns a delivery.</summary>
    public string? OccurrenceId { get; init; }

    /// <summary>Gets the allocation identity after a successful local admission.</summary>
    public Guid? WorkId { get; init; }

    /// <summary>Gets the new delivery state.</summary>
    public WorkflowOccurrenceStatus? Status { get; init; }

    /// <summary>Gets the number of newly observed late calendar positions in this reconciliation pass.</summary>
    public long MissedCount { get; init; }

    /// <summary>Gets the configured disposition of late calendar positions.</summary>
    public MissedOccurrencePolicy? MissedPolicy { get; init; }

    /// <summary>Gets the exception type for a host fault without exposing application messages.</summary>
    public string? ErrorType { get; init; }
}

/// <summary>A slice of the retained timeline. Resume from Through. LostHistory marks a cursor older than retention.</summary>
public sealed record LocalScheduleEventPage(long Through, bool LostHistory, IReadOnlyList<LocalScheduleNotice> Items);

/// <summary>Bounded, process-local schedule timeline with cancellable live reads.</summary>
/// <remarks>Register a host-owned singleton to enable capture. Readers use the trusted scope authorized by the host.</remarks>
public sealed class LocalScheduleEventLog : IDisposable
{
    private readonly Lock gate = new();
    private readonly Queue<LocalScheduleNotice> entries = new();
    private readonly int capacity;
    private readonly Dictionary<ScheduleScope, (long Last, Guid Id)> scopeSequences = [];
    private readonly List<ResettableWakeSignal> waiters = [];
    private long sequence;
    private bool stopped;

    /// <summary>The maximum number of notices retained across this process.</summary>
    public LocalScheduleEventLog(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        this.capacity = capacity;
    }

    /// <summary>Reads retained changes for one exact schedule after a previous cursor.</summary>
    public LocalScheduleEventPage Read(ScheduleScope scope, long after = 0)
    {
        ArgumentNullException.ThrowIfNull(scope);
        lock (this.gate)
        {
            return this.Page(scope.Service, scope, after);
        }
    }

    /// <summary>Follows a single schedule through retained and subsequent changes.</summary>
    public IAsyncEnumerable<LocalScheduleEventPage> Observe(ScheduleScope scope, long after = 0, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        return this.ObserveCore(scope.Service, scope, after, cancellationToken);
    }

    /// <summary>Follows delivery host faults for one service. Calendar and tenant data are excluded.</summary>
    public IAsyncEnumerable<LocalScheduleEventPage> ObserveFaults(string service, long after = 0, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        return this.ObserveCore(service, null, after, cancellationToken);
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        lock (this.gate)
        {
            this.stopped = true;
            foreach (var waiter in this.waiters)
            {
                waiter.Pulse();
            }
        }
    }

    internal void Record(LocalScheduleNotice notice)
    {
        lock (this.gate)
        {
            if (this.stopped)
            {
                return;
            }

            if (this.entries.Count == this.capacity)
            {
                this.entries.Dequeue();
            }

            if (notice.Scope is { } scope)
            {
                this.scopeSequences[scope] = this.scopeSequences.TryGetValue(scope, out var current)
                    ? (checked(current.Last + 1), current.Id) : (1, Guid.NewGuid());
            }

            this.entries.Enqueue(notice);
            ++this.sequence;
            foreach (var waiter in this.waiters)
            {
                waiter.Pulse();
            }
        }
    }

    internal ScheduleChangePage ReadChanges(ScheduleScope scope, long after, int limit, Guid? historyId)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(after);
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 100);
        lock (this.gate)
        {
            var (end, id) = this.scopeSequences.GetValueOrDefault(scope);
            var retained = this.entries.Where(scope, static (scope, e) => e.Scope == scope).ToArray();
            var first = end - retained.Length;
            bool partial = (historyId.HasValue && historyId != id) || after < first || after > end;
            long from = partial ? first : after;
            int offset = checked((int)(from - first));
            var changes = new global::Bifrost.Contracts.ScheduleChangeV1[Math.Min(limit, retained.Length - offset)];
            for (int index = 0; index < changes.Length; index++)
            {
                var entry = retained[offset + index];
                changes[index] = new(from + index + 1, entry.Change.ToString(), entry.At, entry.Generation, entry.Revision,
                    entry.OccurrenceId, entry.WorkId?.ToString("D"), entry.Status?.ToString(),
                    entry.MissedCount > 0 ? entry.MissedCount : null, entry.MissedPolicy?.ToString());
            }

            return new(changes.Length == 0 ? from : changes[^1].Sequence, partial, changes, id == Guid.Empty ? null : id);
        }
    }

    private LocalScheduleEventPage Page(string service, ScheduleScope? scope, long after)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(after);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(after, this.sequence);
        long oldestCursor = this.sequence - this.entries.Count;
        var items = this.entries.Skip((int)Math.Max(0, after - oldestCursor))
            .Where((service, scope), static (state, entry) => entry.Service == state.service && entry.Scope == state.scope).ToArray();
        return new(this.sequence, after < oldestCursor, items);
    }

    private async IAsyncEnumerable<LocalScheduleEventPage> ObserveCore(string service, ScheduleScope? scope, long after,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var wake = new ResettableWakeSignal();
        using var waiterScope = new WaiterRegistrationScope(this, wake);
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var (page, ticket, isStopped) = this.ReadNextPage(service, scope, after, wake);
            after = page.Through;
            if (page.LostHistory || page.Items.Count != 0)
            {
                yield return page;
            }

            if (isStopped)
            {
                yield break;
            }

            await wake.WaitAsync(ticket, cancellationToken);
        }
    }

    private (LocalScheduleEventPage Page, long Ticket, bool IsStopped) ReadNextPage(
        string service,
        ScheduleScope? scope,
        long after,
        ResettableWakeSignal wake)
    {
        lock (this.gate)
        {
            var page = this.Page(service, scope, after);
            bool isStopped = this.stopped;
            long ticket = isStopped ? 0 : wake.PrepareWait();
            return (page, ticket, isStopped);
        }
    }

    [Bifrost.Conventions.MustScopeResource]
    [Bifrost.Conventions.ResourcePrimitive]
    private readonly struct WaiterRegistrationScope : IDisposable
    {
        private readonly LocalScheduleEventLog owner;
        private readonly ResettableWakeSignal wake;

        public WaiterRegistrationScope(LocalScheduleEventLog owner, ResettableWakeSignal wake)
        {
            this.owner = owner;
            this.wake = wake;
            lock (owner.gate)
            {
                owner.waiters.Add(wake);
            }
        }

        public void Dispose()
        {
            lock (this.owner.gate)
            {
                this.owner.waiters.Remove(this.wake);
            }
        }
    }
}
