using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Bifrost.Collections;
using Bifrost.Services;

namespace Bifrost.Execution;

/// <summary>Bounds process-local observation. Payloads stay out of events unless the host opts in.</summary>
public sealed record LocalPoolObservationOptions
{
    /// <summary>Gets the maximum concurrent subscribers.</summary>
    public required int SubscriberLimit { get; init; }

    /// <summary>Gets the notifications buffered for each subscriber.</summary>
    public required int BufferPerSubscriber { get; init; }

    /// <summary>Gets the dead letters retained for inspection.</summary>
    public required int DeadLetterCapacity { get; init; }

    /// <summary>Gets a value indicating whether events carry the job payload. The default is <see langword="false"/>.</summary>
    public bool IncludePayload { get; init; }

    /// <summary>An optional redaction or snapshot function. The host calls it once before admission, outside the pool lock.</summary>
    public Func<object?, object?>? SnapshotPayload { get; init; }
}

/// <summary>The outcome of capturing terminal or rejected work in this process.</summary>
public enum LocalCaptureDisposition
{
    None,
    Captured,
    PayloadCaptureFailed,
}

/// <summary>The boundary that produced a terminal work notification.</summary>
public enum LocalTerminalStage
{
    None,
    Admission,
    Queue,
    Handler,
    Shutdown,
}

internal readonly record struct LocalObservedPayload(object? Value, bool Failed);

/// <summary>A notification from one process-local pool in transition order.</summary>
public abstract record LocalPoolNotification(DateTimeOffset At);

/// <summary>Reports a rejection before allocation or a state change for an admitted work ID.</summary>
public sealed record LocalWorkNotification(DateTimeOffset At, string Tenant, VersionedKey Job, Guid InvocationId,
    Guid? WorkId, LocalAdmissionOutcome Admission, LocalWorkState? State, object? Payload) : LocalPoolNotification(At)
{
    /// <summary>Whether the bounded local dead-letter buffer retained this failure when it occurred.</summary>
    public bool Captured { get; init; }

    /// <summary>Whether capture succeeded, was disabled, or retained only metadata after a snapshot failure.</summary>
    public LocalCaptureDisposition Capture { get; init; }

    internal bool PayloadCaptureFailed { get; init; }

    /// <summary>The stage that produced this terminal event.</summary>
    public LocalTerminalStage Stage
    {
        get
        {
            if (Admission == LocalAdmissionOutcome.Stopped || State == LocalWorkState.Abandoned)
            {
                return LocalTerminalStage.Shutdown;
            }

            if (Admission != LocalAdmissionOutcome.Accepted)
            {
                return LocalTerminalStage.Admission;
            }

            if (State is LocalWorkState.Succeeded or LocalWorkState.Failed or LocalWorkState.Cancelled)
            {
                return AttemptCount == 0 ? LocalTerminalStage.Queue : LocalTerminalStage.Handler;
            }

            return LocalTerminalStage.None;
        }
    }

    /// <summary>The elapsed duration across all handler attempts and delays.</summary>
    public TimeSpan? Duration { get; init; }

    /// <summary>The final exception type for a failed handler. Exception objects and messages are not retained.</summary>
    public string? FailureType { get; init; }

    /// <summary>The number of local handler invocations represented by this notification.</summary>
    public int AttemptCount { get; init; }
}

/// <summary>Identifies an executing local handler without retaining its input or adding identifiers to metrics.</summary>
public sealed record ActiveLocalWork(Guid WorkId, Guid InvocationId, VersionedKey Job, DateTimeOffset StartedAt);

/// <summary>One consistent view of a pool's configured capacity, live handlers and dead-letter pressure.</summary>
public sealed record LocalWorkerSnapshot(DateTimeOffset At, int Target, bool Accepting,
    IReadOnlyList<ActiveLocalWork> Active, int DeadLetters, int HandlerFailures, int DeadLetterCapacity, long EvictedDeadLetters)
{
    /// <summary>Logical local worker slots that have executed work. Unused capacity is counted by Idle.</summary>
    public IReadOnlyList<LocalWorkerRegistration> Workers { get; init; } = [];

    /// <summary>Slots available for another eligible item.</summary>
    public int Idle => Accepting ? Math.Max(0, Target - Active.Count) : 0;

    /// <summary>Active slots that must drain before replacements can start.</summary>
    public int Draining => Accepting ? Math.Max(0, Active.Count - Target) : Active.Count;
}

/// <summary>A stable slot identity, its active work and cumulative measurements across consecutive assignments.</summary>
public sealed record LocalWorkerRegistration(Guid WorkerId, Guid? WorkId, bool Retiring, long Completed, long Failed,
    long Attempts, TimeSpan ProcessingTime)
{
    internal bool ExplicitRetirement { get; init; }
}

/// <summary>Reports a target change. Active attempts above the new target drain normally.</summary>
public sealed record LocalScalingNotification(DateTimeOffset At, int PreviousTarget, int Target,
    int Active, bool Automatic) : LocalPoolNotification(At)
{
    /// <summary>The policy condition responsible for the change.</summary>
    public LocalScalingReason Reason
    {
        get
        {
            if (!Automatic)
            {
                return LocalScalingReason.Manual;
            }

            return Target > PreviousTarget ? LocalScalingReason.HighRunnableBacklog : LocalScalingReason.LowTotalBacklog;
        }
    }
}

/// <summary>The cause of an observable local concurrency change.</summary>
public enum LocalScalingReason
{
    Manual,
    HighRunnableBacklog,
    LowTotalBacklog,
}

/// <summary>A bounded, best-effort subscription. Dispose to stop delivery and detach from the pool.</summary>
public sealed class LocalPoolSubscription : IDisposable
{
    private readonly Channel<LocalPoolNotification> channel;
    private readonly LocalPoolObserver owner;
    private long dropped;
    private int readerStarted;

    internal LocalPoolSubscription(LocalPoolObserver owner, int capacity, string? tenant, Guid? invocation)
    {
        this.owner = owner;
        this.Tenant = tenant;
        this.Invocation = invocation;
        this.channel = Channel.CreateBounded<LocalPoolNotification>(
            new BoundedChannelOptions(capacity) { FullMode = BoundedChannelFullMode.DropOldest },
            entry =>
            {
                Interlocked.Increment(ref this.dropped);
                if (entry is LocalWorkNotification { Captured: true })
                {
                    ExecutionTelemetry.DropDeadLetterNotification();
                }
            });
    }

    /// <summary>Gets the number of older notifications evicted from this subscriber's buffer.</summary>
    public long Dropped => Interlocked.Read(ref this.dropped);

    internal string? Tenant { get; }

    internal Guid? Invocation { get; }

    /// <summary>Reads until disposal, pool shutdown, or cancellation of this reader.</summary>
    public async IAsyncEnumerable<LocalPoolNotification> ReadAllAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (Interlocked.Exchange(ref this.readerStarted, 1) != 0)
        {
            throw new InvalidOperationException("A pool subscription has one reader.");
        }

        using var disposeOnExit = new SubscriptionDisposeScope(this);
        await foreach (var entry in this.channel.Reader.ReadAllAsync(cancellationToken))
        {
            yield return entry;
        }
    }

    /// <inheritdoc/>
    public void Dispose() => this.owner.Remove(this);

    internal void Write(LocalPoolNotification entry) => this.channel.Writer.TryWrite(entry);

    internal void Complete() => this.channel.Writer.TryComplete();

    [Bifrost.Conventions.MustScopeResource]
    [Bifrost.Conventions.ResourcePrimitive]
    private readonly struct SubscriptionDisposeScope(LocalPoolSubscription owner) : IDisposable
    {
        public void Dispose() => owner.Dispose();
    }
}

/// <summary>Trusted in-process observer owned by one local pool. The application authorizes access.</summary>
public sealed class LocalPoolObserver
{
    private readonly Lock gate = new();
    private readonly LocalPoolObservationOptions options;
    private readonly Dictionary<Guid, ActiveLocalWork> active = [];
    private readonly List<LocalPoolSubscription> subscriptions = [];
    private readonly Queue<(long Order, LocalWorkNotification Notice)> failures = [];
    private readonly Queue<(long Order, LocalWorkNotification Notice)> rejections = [];
    private readonly Dictionary<Guid, LocalWorkerRegistration> workers = [];
    private readonly Dictionary<Guid, Guid> assigned = [];
    private int workerTarget;
    private long captureSequence;
    private bool completed;
    private long evicted;

    internal LocalPoolObserver(LocalPoolObservationOptions options, int workerTarget)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.SubscriberLimit);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.BufferPerSubscriber);
        ArgumentOutOfRangeException.ThrowIfNegative(options.DeadLetterCapacity);
        this.options = options;
        this.workerTarget = workerTarget;
    }

    /// <summary>Gets the count evicted from the pool's dead-letter buffer since startup.</summary>
    public long EvictedDeadLetters => Interlocked.Read(ref this.evicted);

    internal LocalObservedPayload CapturePayload<T>(T value)
    {
        if (!this.options.IncludePayload)
        {
            return default;
        }

        try
        {
            return new(this.options.SnapshotPayload is { } project ? project(value) : value, false);
        }
        catch (Exception)
        {
            return new(null, true);
        }
    }

    /// <summary>Subscribes to future events for a trusted tenant and optional invocation ID.</summary>
    public LocalPoolSubscription SubscribeWork(string tenant, Guid? invocationId = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        return this.Subscribe(tenant, invocationId);
    }

    /// <summary>Subscribes to pool-level scaling events.</summary>
    public LocalPoolSubscription SubscribeScaling() => this.Subscribe(null, null);

    /// <summary>Reads retained failed attempts and rejected requests for the selected tenant.</summary>
    public IReadOnlyList<LocalWorkNotification> ReadDeadLetters(string tenant)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        lock (this.gate)
        {
            return this.failures.Concat(this.rejections).Where(tenant, static (tenant, item) => item.Notice.Tenant == tenant)
                .OrderBy(item => item.Order).Select(item => item.Notice).ToArray();
        }
    }

    internal LocalWorkerSnapshot Snapshot(DateTimeOffset at, int target, bool accepting)
    {
        lock (this.gate)
        {
            return new(at, target, accepting, this.active.Values.ToArray(), this.failures.Count + this.rejections.Count, this.failures.Count,
                this.options.DeadLetterCapacity, this.evicted) { Workers = this.workers.Values.ToArray() };
        }
    }

    // Producer overload cannot evict evidence of an executed handler failure.
    internal void Record(LocalPoolNotification entry)
    {
        lock (this.gate)
        {
            if (this.completed)
            {
                return;
            }

            if (entry is LocalScalingNotification scale)
            {
                this.ResizeWorkers(scale.Target);
            }

            if (entry is LocalWorkNotification { WorkId: { } workId, State: { } state } transition)
            {
                this.RecordTransitionLocked(transition, workId, state);
            }

            if (entry is LocalWorkNotification work && this.ShouldCaptureDeadLetter(work))
            {
                entry = this.CaptureDeadLetterLocked(work);
            }

            this.PublishToSubscribersLocked(entry);
        }
    }

    internal bool TryRetireWorker(Guid workerId)
    {
        lock (this.gate)
        {
            if (!this.workers.TryGetValue(workerId, out var slot) || slot.Retiring)
            {
                return false;
            }

            if (slot.WorkId is null)
            {
                this.workers.Remove(workerId);
            }
            else
            {
                this.workers[workerId] = slot with { Retiring = true, ExplicitRetirement = true };
            }

            return true;
        }
    }

    private void RecordTransitionLocked(LocalWorkNotification transition, Guid workId, LocalWorkState state)
    {
        if (state == LocalWorkState.Running)
        {
            var slot = this.SelectIdleWorkerSlotLocked();
            this.workers[slot.WorkerId] = slot with { WorkId = workId };
            this.assigned.Add(workId, slot.WorkerId);
            this.active[workId] = new(workId, transition.InvocationId, transition.Job, transition.At);
            return;
        }

        if (state == LocalWorkState.Pending)
        {
            return;
        }

        this.active.Remove(workId);
        if (!this.assigned.Remove(workId, out var workerId))
        {
            return;
        }

        var worker = this.workers[workerId];
        if (worker.Retiring)
        {
            this.workers.Remove(workerId);
            return;
        }

        this.workers[workerId] = worker with
        {
            WorkId = null,
            Completed = worker.Completed + 1,
            Failed = worker.Failed + (state == LocalWorkState.Failed ? 1 : 0),
            Attempts = worker.Attempts + transition.AttemptCount,
            ProcessingTime = worker.ProcessingTime + (transition.Duration ?? TimeSpan.Zero),
        };
    }

    private LocalWorkerRegistration SelectIdleWorkerSlotLocked()
    {
        LocalWorkerRegistration? selected = null;
        foreach (var candidate in this.workers.Values)
        {
            if (candidate.WorkId is not null || candidate.Retiring)
            {
                continue;
            }

            if (selected is null || candidate.WorkerId.CompareTo(selected.WorkerId) < 0)
            {
                selected = candidate;
            }
        }

        return selected ?? new LocalWorkerRegistration(Guid.NewGuid(), null, this.workerTarget == 0, 0, 0, 0, TimeSpan.Zero);
    }

    private bool ShouldCaptureDeadLetter(LocalWorkNotification work) =>
        this.options.DeadLetterCapacity > 0
        && (work.Admission != LocalAdmissionOutcome.Accepted || work.State == LocalWorkState.Failed);

    private LocalWorkNotification CaptureDeadLetterLocked(LocalWorkNotification work)
    {
        var buffer = work.Admission == LocalAdmissionOutcome.Accepted ? this.failures : this.rejections;
        if (buffer.Count == this.options.DeadLetterCapacity)
        {
            buffer.Dequeue();
            Interlocked.Increment(ref this.evicted);
            ExecutionTelemetry.EvictDeadLetter();
        }
        else
        {
            ExecutionTelemetry.ChangeDeadLetterDepth(1);
        }

        if (work.PayloadCaptureFailed)
        {
            ExecutionTelemetry.DeadLetterCaptureFailed();
        }

        var retained = work with
        {
            Captured = true,
            Capture = work.PayloadCaptureFailed
                ? LocalCaptureDisposition.PayloadCaptureFailed
                : LocalCaptureDisposition.Captured,
        };
        buffer.Enqueue((++this.captureSequence, retained));
        ExecutionTelemetry.CaptureDeadLetter();
        return retained;
    }

    private void PublishToSubscribersLocked(LocalPoolNotification entry)
    {
        foreach (var subscriber in this.subscriptions)
        {
            if (MatchesSubscriber(subscriber, entry))
            {
                subscriber.Write(entry);
            }
        }
    }

    private static bool MatchesSubscriber(LocalPoolSubscription subscriber, LocalPoolNotification entry) =>
        entry is LocalWorkNotification notice
            ? subscriber.Tenant == notice.Tenant && (subscriber.Invocation is null || subscriber.Invocation == notice.InvocationId)
            : subscriber.Tenant is null;

    private void ResizeWorkers(int target)
    {
        this.workerTarget = target;
        var adjustable = this.workers.Values.Where(worker => !worker.ExplicitRetirement)
            .OrderBy(worker => worker.WorkId.HasValue).ToArray();
        int excess = adjustable.Length - target;
        foreach (var slot in adjustable)
        {
            this.ApplySlotResizeLocked(slot, ref excess);
        }
    }

    private void ApplySlotResizeLocked(LocalWorkerRegistration slot, ref int excess)
    {
        if (excess > 0)
        {
            --excess;
            if (slot.WorkId is null)
            {
                this.workers.Remove(slot.WorkerId);
            }
            else
            {
                this.workers[slot.WorkerId] = slot with { Retiring = true };
            }

            return;
        }

        if (slot.Retiring)
        {
            this.workers[slot.WorkerId] = slot with { Retiring = false };
        }
    }

    internal void Remove(LocalPoolSubscription subscriber)
    {
        lock (this.gate)
        {
            this.subscriptions.Remove(subscriber);
            subscriber.Complete();
        }
    }

    internal void Complete()
    {
        lock (this.gate)
        {
            if (this.completed)
            {
                return;
            }

            this.completed = true;
            this.workers.Clear();
            ExecutionTelemetry.ChangeDeadLetterDepth(-this.failures.Count - this.rejections.Count);
            foreach (var subscription in this.subscriptions)
            {
                subscription.Complete();
            }

            this.subscriptions.Clear();
        }
    }

    private LocalPoolSubscription Subscribe(string? tenant, Guid? invocation)
    {
        lock (this.gate)
        {
            if (this.completed || this.subscriptions.Count >= this.options.SubscriberLimit)
            {
                throw new InvalidOperationException("The pool has stopped or reached its configured subscriber limit.");
            }

            var subscription = new LocalPoolSubscription(this, this.options.BufferPerSubscriber, tenant, invocation);
            this.subscriptions.Add(subscription);
            return subscription;
        }
    }
}
