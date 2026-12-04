using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Strategos.Services;

namespace Strategos.Execution;

/// <summary>Bounds process-local observation. Payloads stay out of events unless the host opts in.</summary>
public sealed record LocalPoolObservationOptions(int SubscriberLimit, int BufferPerSubscriber,
    int DeadLetterCapacity, bool IncludePayload = false);

/// <summary>A notification from one process-local pool in transition order.</summary>
public abstract record LocalPoolNotification(DateTimeOffset At);

/// <summary>Reports a rejection before allocation or a state change for an admitted work ID.</summary>
public sealed record LocalWorkNotification(DateTimeOffset At, string Tenant, VersionedKey Job, Guid InvocationId,
    Guid? WorkId, LocalAdmissionOutcome Admission, LocalWorkState? State, object? Payload) : LocalPoolNotification(At)
{
    /// <summary>Whether the bounded local dead-letter buffer retained this failure when it occurred.</summary>
    public bool Captured { get; init; }

    /// <summary>The number of local handler invocations represented by this notification.</summary>
    public int AttemptCount { get; init; }
}

/// <summary>Identifies an executing local handler without retaining its input or adding identifiers to metrics.</summary>
public sealed record ActiveLocalWork(Guid WorkId, Guid InvocationId, VersionedKey Job, DateTimeOffset StartedAt);

/// <summary>One consistent view of a pool's configured capacity, live handlers and dead-letter pressure.</summary>
public sealed record LocalWorkerSnapshot(DateTimeOffset At, int Target, bool Accepting,
    IReadOnlyList<ActiveLocalWork> Active, int DeadLetters, int HandlerFailures, int DeadLetterCapacity, long EvictedDeadLetters)
{
    /// <summary>Slots available for another eligible item.</summary>
    public int Idle => Accepting ? Math.Max(0, Target - Active.Count) : 0;

    /// <summary>Active slots that must drain before replacements can start.</summary>
    public int Draining => Accepting ? Math.Max(0, Active.Count - Target) : Active.Count;
}

/// <summary>Reports a target change. Active attempts above the new target drain normally.</summary>
public sealed record LocalScalingNotification(DateTimeOffset At, int PreviousTarget, int Target,
    int Active, bool Automatic) : LocalPoolNotification(At);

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

        try
        {
            await foreach (var entry in this.channel.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                yield return entry;
            }
        }
        finally
        {
            this.Dispose();
        }
    }

    /// <inheritdoc/>
    public void Dispose() => this.owner.Remove(this);

    internal void Write(LocalPoolNotification entry) => this.channel.Writer.TryWrite(entry);

    internal void Complete() => this.channel.Writer.TryComplete();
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
    private long captureSequence;
    private bool completed;
    private long evicted;

    internal LocalPoolObserver(LocalPoolObservationOptions options)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.SubscriberLimit);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.BufferPerSubscriber);
        ArgumentOutOfRangeException.ThrowIfNegative(options.DeadLetterCapacity);
        this.options = options;
    }

    /// <summary>Gets the count evicted from the pool's dead-letter buffer since startup.</summary>
    public long EvictedDeadLetters => Interlocked.Read(ref this.evicted);

    internal bool IncludePayload => this.options.IncludePayload;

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
            return this.failures.Concat(this.rejections).Where(item => item.Notice.Tenant == tenant)
                .OrderBy(item => item.Order).Select(item => item.Notice).ToArray();
        }
    }

    internal LocalWorkerSnapshot Snapshot(DateTimeOffset at, int target, bool accepting)
    {
        lock (this.gate)
        {
            return new(at, target, accepting, this.active.Values.ToArray(), this.failures.Count + this.rejections.Count, this.failures.Count,
                this.options.DeadLetterCapacity, this.evicted);
        }
    }

    internal void Record(LocalPoolNotification entry)
    {
        lock (this.gate)
        {
            if (this.completed)
            {
                return;
            }

            if (entry is LocalWorkNotification { WorkId: { } workId, State: { } state } transition)
            {
                if (state == LocalWorkState.Running)
                {
                    this.active[workId] = new(workId, transition.InvocationId, transition.Job, transition.At);
                }
                else if (state != LocalWorkState.Pending)
                {
                    this.active.Remove(workId);
                }
            }

            if (entry is LocalWorkNotification work && this.options.DeadLetterCapacity > 0 &&
                (work.Admission != LocalAdmissionOutcome.Accepted || work.State == LocalWorkState.Failed))
            {
                // Producer overload cannot evict evidence of an executed handler failure.
                var buffer = work.Admission == LocalAdmissionOutcome.Accepted ? this.failures : this.rejections;
                if (buffer.Count == this.options.DeadLetterCapacity)
                {
                    buffer.Dequeue();
                    Interlocked.Increment(ref this.evicted);
                    ExecutionTelemetry.EvictDeadLetter();
                }

                var retained = work with { Captured = true };
                buffer.Enqueue((++this.captureSequence, retained));
                ExecutionTelemetry.CaptureDeadLetter();
                entry = retained;
            }

            foreach (var subscriber in this.subscriptions)
            {
                if (entry is LocalWorkNotification notice
                    ? subscriber.Tenant == notice.Tenant && (subscriber.Invocation is null || subscriber.Invocation == notice.InvocationId)
                    : subscriber.Tenant is null)
                {
                    subscriber.Write(entry);
                }
            }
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
            this.completed = true;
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
