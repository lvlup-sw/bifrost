using System.Runtime.CompilerServices;
using Strategos.Services;
using Strategos.Services.Scheduling;

namespace Strategos.Execution.Scheduling;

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
    private long sequence;
    private TaskCompletionSource? changed;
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
            this.changed?.TrySetResult();
            this.changed = null;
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

            this.entries.Enqueue(notice);
            ++this.sequence;
            this.changed?.TrySetResult();
            this.changed = null;
        }
    }

    private LocalScheduleEventPage Page(string service, ScheduleScope? scope, long after)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(after);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(after, this.sequence);
        long oldestCursor = this.sequence - this.entries.Count;
        var items = this.entries.Skip((int)Math.Max(0, after - oldestCursor))
            .Where(entry => entry.Service == service && entry.Scope == scope).ToArray();
        return new(this.sequence, after < oldestCursor, items);
    }

    private async IAsyncEnumerable<LocalScheduleEventPage> ObserveCore(string service, ScheduleScope? scope, long after,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            LocalScheduleEventPage page;
            Task? next;
            lock (this.gate)
            {
                page = this.Page(service, scope, after);
                next = this.stopped ? null : (this.changed ??= new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
            }

            after = page.Through;
            if (page.LostHistory || page.Items.Count != 0)
            {
                yield return page;
            }

            if (next is null)
            {
                yield break;
            }

            await next.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
