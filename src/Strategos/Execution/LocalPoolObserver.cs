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
    Guid? WorkId, LocalAdmissionOutcome Admission, LocalWorkState? State, object? Payload) : LocalPoolNotification(At);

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
            _ => Interlocked.Increment(ref this.dropped));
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
    private readonly List<LocalPoolSubscription> subscriptions = [];
    private readonly Queue<LocalWorkNotification> deadLetters = [];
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
            return this.deadLetters.Where(item => item.Tenant == tenant).ToArray();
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

            if (entry is LocalWorkNotification work && this.options.DeadLetterCapacity > 0 &&
                (work.Admission != LocalAdmissionOutcome.Accepted || work.State == LocalWorkState.Failed))
            {
                if (this.deadLetters.Count == this.options.DeadLetterCapacity)
                {
                    this.deadLetters.Dequeue();
                    Interlocked.Increment(ref this.evicted);
                }

                this.deadLetters.Enqueue(work);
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
