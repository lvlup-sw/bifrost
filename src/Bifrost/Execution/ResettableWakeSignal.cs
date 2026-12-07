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
            try
            {
                this.core.GetResult(token);
            }
            finally
            {
                if (token == this.core.Version)
                {
                    this.armed = false;
                }
            }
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
            if (expectedEpoch is { } observed)
            {
                if (this.epoch != observed || this.signaled)
                {
                    this.signaled = false;
                    return ValueTask.CompletedTask;
                }
            }
            else if (this.signaled)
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
            this.waiting = true;
            this.armed = true;
        }

        if (cancellationToken.CanBeCanceled)
        {
            var registration = cancellationToken.UnsafeRegister(
                static (state, ct) =>
                {
                    var (signal, armedVersion) = ((ResettableWakeSignal, short))state!;
                    signal.TryCancel(armedVersion, ct);
                },
                (this, version));
            bool disposeNow;
            lock (this.gate)
            {
                if (this.waiting && this.core.Version == version)
                {
                    this.cancellationRegistration = registration;
                    disposeNow = false;
                }
                else
                {
                    disposeNow = true;
                }
            }

            if (disposeNow)
            {
                DisposeRegistration(registration);
            }
        }

        return new ValueTask(this, version);
    }

    private static void DisposeRegistration(CancellationTokenRegistration registration) =>
        registration.Dispose();

    private void TryCancel(short armedVersion, CancellationToken cancellationToken)
    {
        lock (this.gate)
        {
            // Only the wait this registration was created for may be cancelled.
            if (!this.waiting || this.core.Version != armedVersion)
            {
                return;
            }

            this.waiting = false;
            this.core.SetException(new OperationCanceledException(cancellationToken));
        }
    }
}
