using System.Threading.Tasks.Sources;

namespace Bifrost.Execution;

/// <summary>Single-waiter resettable async wake signal backed by <see cref="ManualResetValueTaskSourceCore{TResult}"/>.</summary>
internal sealed class ResettableWakeSignal : IValueTaskSource
{
    private readonly Lock gate = new();
    private ManualResetValueTaskSourceCore<bool> core = new() { RunContinuationsAsynchronously = true };
    private CancellationTokenRegistration cancellationRegistration;
    private long epoch;
    private bool signaled;
    private bool waiting;

    // True from arming a wait until its GetResult has run and its cancellation registration is
    // disposed: the core is not reset for a new wait while a completed one is still unconsumed.
    private bool armed;
    private short armedVersion;

    public long PrepareWait()
    {
        lock (this.gate)
        {
            this.signaled = false;
            return this.epoch;
        }
    }

    public ValueTask WaitAsync(CancellationToken cancellationToken = default) =>
        this.WaitCoreAsync(expectedEpoch: null, cancellationToken);

    public ValueTask WaitAsync(long observedEpoch, CancellationToken cancellationToken = default) =>
        this.WaitCoreAsync(observedEpoch, cancellationToken);

    public void Pulse()
    {
        lock (this.gate)
        {
            checked
            {
                this.epoch++;
            }

            if (this.waiting)
            {
                this.waiting = false;
                this.core.SetResult(true);
            }
            else
            {
                this.signaled = true;
            }
        }
    }

    ValueTaskSourceStatus IValueTaskSource.GetStatus(short token)
    {
        lock (this.gate)
        {
            return this.core.GetStatus(token);
        }
    }

    void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        lock (this.gate)
        {
            this.core.OnCompleted(continuation, state, token, flags);
        }
    }

    void IValueTaskSource.GetResult(short token)
    {
        CancellationTokenRegistration registrationToDispose = default;
        lock (this.gate)
        {
            if (token == this.core.Version)
            {
                registrationToDispose = this.cancellationRegistration;
                this.cancellationRegistration = default;
                this.waiting = false;
            }
        }

        registrationToDispose.Dispose();
        lock (this.gate)
        {
            using var disarm = new DisarmScope(this, token);
            this.core.GetResult(token);
        }
    }

    private ValueTask WaitCoreAsync(long? expectedEpoch, CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled(cancellationToken);
        }

        short version;
        lock (this.gate)
        {
            bool alreadySatisfied = expectedEpoch is { } observed
                ? this.epoch != observed || this.signaled
                : this.signaled;
            if (alreadySatisfied)
            {
                this.signaled = false;
                return ValueTask.CompletedTask;
            }

            if (this.waiting || this.armed)
            {
                throw new InvalidOperationException(
                    "ResettableWakeSignal supports at most one concurrent waiter; await the previous wait before waiting again.");
            }

            this.core.Reset();
            version = this.core.Version;
            this.armedVersion = version;
            this.waiting = true;
            this.armed = true;
        }

        if (cancellationToken.CanBeCanceled)
        {
            this.RegisterCancellation(cancellationToken, version);
        }

        return new ValueTask(this, version);
    }

    private void RegisterCancellation(CancellationToken cancellationToken, short version)
    {
        var registration = cancellationToken.UnsafeRegister(
            static (state, ct) =>
            {
                if (state is ResettableWakeSignal signal)
                {
                    signal.TryCancelArmed(ct);
                }
            },
            this);
        bool disposeNow;
        lock (this.gate)
        {
            disposeNow = !this.waiting || this.core.Version != version;
            if (!disposeNow)
            {
                this.cancellationRegistration = registration;
            }
        }

        if (disposeNow)
        {
            DisposeRegistration(registration);
        }
    }

    private static void DisposeRegistration(CancellationTokenRegistration registration) =>
        registration.Dispose();

    private void TryCancelArmed(CancellationToken cancellationToken)
    {
        lock (this.gate)
        {
            if (!this.waiting || this.core.Version != this.armedVersion)
            {
                return;
            }

            this.waiting = false;
            this.core.SetException(new OperationCanceledException(cancellationToken));
        }
    }

    [Bifrost.Conventions.MustScopeResource]
    [Bifrost.Conventions.ResourcePrimitive]
    private readonly struct DisarmScope(ResettableWakeSignal owner, short token) : IDisposable
    {
        public void Dispose()
        {
            if (token == owner.core.Version)
            {
                owner.armed = false;
            }
        }
    }
}
