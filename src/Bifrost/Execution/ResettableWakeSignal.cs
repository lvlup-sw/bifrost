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

            if (this.waiting)
            {
                throw new InvalidOperationException("ResettableWakeSignal supports at most one concurrent waiter.");
            }

            this.core.Reset();
            version = this.core.Version;
            this.waiting = true;
        }

        if (cancellationToken.CanBeCanceled)
        {
            var registration = cancellationToken.UnsafeRegister(
                static (state, ct) => ((ResettableWakeSignal)state!).TryCancel(ct),
                this);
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

    private void TryCancel(CancellationToken cancellationToken)
    {
        lock (this.gate)
        {
            if (!this.waiting)
            {
                return;
            }

            this.waiting = false;
            this.core.SetException(new OperationCanceledException(cancellationToken));
        }
    }
}
