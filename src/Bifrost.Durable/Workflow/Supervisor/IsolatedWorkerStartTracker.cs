using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;

using Bifrost.Concurrency;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>
/// Coordinates slow provider creates across supervisor polls on one host without retrying creates automatically.
/// </summary>
/// <remarks>
/// Keyed by <see cref="IsolatedWorkerLaunch.LaunchId"/>. A create that exceeds <see cref="HandoffTimeout"/> continues in the
/// background while <see cref="StartAsync"/> and <see cref="LookupAsync"/> report <see cref="IsolatedWorkerState.Running"/>.
/// Once the create completes, its observation is delivered once and its resources are released. After replica takeover, a launch
/// is not tracked locally and <see cref="LookupAsync"/> delegates to the host's provider recovery callback.
/// </remarks>
public sealed class IsolatedWorkerStartTracker : IAsyncDisposable
{
    private static readonly TimeSpan MaxTimerTimeout = TimeSpan.FromMilliseconds(uint.MaxValue - 1);
    private readonly TimeSpan handoffTimeout;
    private readonly TimeProvider clock;
    private readonly ConcurrentDictionary<Guid, TrackedStart> active = new();
    private readonly ConcurrentDictionary<Guid, DateTimeOffset> stopped = new();
    private readonly CancellationTokenSource shutdown = new();
    private int disposed;

    /// <summary>Creates a start tracker with the handoff wait before returning <see cref="IsolatedWorkerState.Running"/>.</summary>
    /// <param name="handoffTimeout">How long <see cref="StartAsync"/> waits for a fast create before handing off to background tracking.</param>
    /// <param name="clock">Optional clock used to enforce launch deadlines.</param>
    public IsolatedWorkerStartTracker(TimeSpan handoffTimeout, TimeProvider? clock = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(handoffTimeout, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(handoffTimeout, MaxTimerTimeout);
        this.handoffTimeout = handoffTimeout;
        this.clock = clock ?? TimeProvider.System;
    }

    /// <summary>Gets how long <see cref="StartAsync"/> waits before handing off an in-flight create.</summary>
    public TimeSpan HandoffTimeout => this.handoffTimeout;

    /// <summary>Gets the number of launches currently tracked in memory.</summary>
    public int TrackedCount => this.active.Count;

    /// <summary>
    /// Starts at most one background create for <paramref name="launch"/> and returns either its completed observation
    /// or <see cref="IsolatedWorkerState.Running"/> if it exceeds <see cref="HandoffTimeout"/>.
    /// </summary>
    public async ValueTask<IsolatedWorkerObservation> StartAsync(
        IsolatedWorkerLaunch launch,
        SupervisedClaim authority,
        Func<IsolatedWorkerLaunch, SupervisedClaim, CancellationToken, ValueTask<IsolatedWorkerObservation>> create,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(launch);
        ArgumentNullException.ThrowIfNull(authority);
        ArgumentNullException.ThrowIfNull(create);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref this.disposed) != 0, this);
        cancellationToken.ThrowIfCancellationRequested();

        if (this.IsStopped(launch.LaunchId))
        {
            return new(IsolatedWorkerState.Unknown);
        }

        if (!this.TryGetOrStart(launch, authority, create, out var tracked))
        {
            return new(IsolatedWorkerState.Unknown);
        }

        if (this.handoffTimeout == TimeSpan.Zero)
        {
            return tracked.Task.IsCompleted
                ? this.ConsumeCompleted(launch, tracked)
                : new(IsolatedWorkerState.Running);
        }

        try
        {
            await tracked.Task.WaitAsync(this.handoffTimeout, this.clock, cancellationToken);
        }
        catch (TimeoutException) when (!tracked.Task.IsCompleted)
        {
            return new(IsolatedWorkerState.Running);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception) when (tracked.Task.IsCompleted)
        {
            return this.ConsumeCompleted(launch, tracked);
        }
        catch (Exception)
        {
            return new(IsolatedWorkerState.Running);
        }

        return this.ConsumeCompleted(launch, tracked);
    }

    /// <summary>
    /// Reports the local background create if tracked on this host; otherwise invokes <paramref name="recoverFromProvider"/>
    /// to inspect or adopt the provider job after replica takeover or prior completion.
    /// </summary>
    public ValueTask<IsolatedWorkerObservation> LookupAsync(
        IsolatedWorkerLaunch launch,
        Func<IsolatedWorkerLaunch, CancellationToken, ValueTask<IsolatedWorkerObservation>> recoverFromProvider,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(launch);
        ArgumentNullException.ThrowIfNull(recoverFromProvider);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref this.disposed) != 0, this);
        cancellationToken.ThrowIfCancellationRequested();

        if (this.active.TryGetValue(launch.LaunchId, out var tracked))
        {
            if (this.IsStopped(launch.LaunchId))
            {
                this.RemoveAndDispose(launch.LaunchId, tracked);
                return ValueTask.FromResult(new IsolatedWorkerObservation(IsolatedWorkerState.Unknown));
            }

            if (!tracked.Task.IsCompleted)
            {
                return ValueTask.FromResult(new IsolatedWorkerObservation(IsolatedWorkerState.Running));
            }

            return ValueTask.FromResult(this.ConsumeCompleted(launch, tracked));
        }

        return recoverFromProvider(launch, cancellationToken);
    }

    /// <summary>
    /// Cancels any local in-flight create for <paramref name="launch"/>, prevents late publication of its result,
    /// and forwards the stop to <paramref name="stopProvider"/>.
    /// </summary>
    public async ValueTask<IsolatedWorkerObservation> StopAsync(
        IsolatedWorkerLaunch launch,
        IsolatedWorkerStop stop,
        Func<IsolatedWorkerLaunch, IsolatedWorkerStop, CancellationToken, ValueTask<IsolatedWorkerObservation>> stopProvider,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(launch);
        ArgumentNullException.ThrowIfNull(stop);
        ArgumentNullException.ThrowIfNull(stopProvider);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref this.disposed) != 0, this);

        var now = this.clock.GetUtcNow();
        this.PruneExpiredStops(now);
        var deadline = EffectiveDeadline(launch);
        if (deadline > now)
        {
            this.stopped[launch.LaunchId] = deadline;
        }

        if (this.active.TryRemove(launch.LaunchId, out var tracked))
        {
            tracked.CancelAndDisposeWhenDone();
        }

        return await stopProvider(launch, stop, cancellationToken);
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref this.disposed, 1) != 0)
        {
            return;
        }

        var cancelTask = this.shutdown.CancelAsync();
        List<Task> pending = [cancelTask];
        foreach (var entry in this.active)
        {
            if (!this.active.TryRemove(entry.Key, out var tracked))
            {
                continue;
            }

            tracked.CancelAndDisposeWhenDone();
            pending.Add(tracked.Task);
        }

        try
        {
            await Task.WhenAll(pending).WaitAsync(TimeSpan.FromSeconds(5));
        }
        catch (Exception)
        {
        }

        foreach (var entry in this.active)
        {
            if (this.active.TryRemove(entry.Key, out var tracked))
            {
                tracked.CancelAndDisposeWhenDone();
            }
        }

        this.stopped.Clear();
        if (cancelTask.IsCompleted)
        {
            this.shutdown.Dispose();
        }
        else
        {
            _ = cancelTask.ContinueWith(
                static (completed, state) =>
                {
                    _ = completed.Exception;
                    ((CancellationTokenSource)state!).Dispose();
                },
                this.shutdown,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }
    }

    private static DateTimeOffset EffectiveDeadline(IsolatedWorkerLaunch launch)
    {
        var deadline = launch.Request.ExecutionDeadline;
        if (launch.Request.DurableProgress?.ExternalDeadline is { } externalDeadline && externalDeadline < deadline)
        {
            deadline = externalDeadline;
        }

        return deadline;
    }

    private bool IsStopped(Guid launchId)
    {
        if (!this.stopped.TryGetValue(launchId, out var expiry))
        {
            return false;
        }

        if (expiry > this.clock.GetUtcNow())
        {
            return true;
        }

        this.stopped.TryRemove(new KeyValuePair<Guid, DateTimeOffset>(launchId, expiry));
        return false;
    }

    private void PruneExpiredStops(DateTimeOffset now)
    {
        if (this.stopped.IsEmpty)
        {
            return;
        }

        foreach (var entry in this.stopped)
        {
            if (entry.Value <= now)
            {
                this.stopped.TryRemove(entry);
            }
        }
    }

    private bool TryGetOrStart(
        IsolatedWorkerLaunch launch,
        SupervisedClaim authority,
        Func<IsolatedWorkerLaunch, SupervisedClaim, CancellationToken, ValueTask<IsolatedWorkerObservation>> create,
        [NotNullWhen(true)] out TrackedStart? tracked)
    {
        var launchId = launch.LaunchId;
        if (this.active.TryGetValue(launchId, out tracked))
        {
            return true;
        }

        var now = this.clock.GetUtcNow();
        this.PruneExpiredStops(now);
        var deadline = EffectiveDeadline(launch);
        var remaining = deadline - now;
        if (remaining <= TimeSpan.Zero)
        {
            return false;
        }

        using var candidate = ResourceAcquisition.Own(new TrackedStart(this.shutdown.Token, deadline, this.clock));
        tracked = candidate.Value;
        if (!this.active.TryAdd(launchId, tracked))
        {
            return this.active.TryGetValue(launchId, out tracked);
        }

        candidate.TransferTo(this.active);
        if (this.IsStopped(launchId) || Volatile.Read(ref this.disposed) != 0)
        {
            tracked.AbortBeforeStart();
            this.RemoveAndDispose(launchId, tracked);
            return false;
        }

        try
        {
            tracked.Start(remaining, launch, authority, create);
            return true;
        }
        catch (Exception)
        {
            tracked.AbortBeforeStart();
            this.RemoveAndDispose(launchId, tracked);
            throw;
        }
    }

    private IsolatedWorkerObservation ConsumeCompleted(IsolatedWorkerLaunch launch, TrackedStart tracked)
    {
        bool removed = this.active.TryRemove(new KeyValuePair<Guid, TrackedStart>(launch.LaunchId, tracked));
        tracked.Dispose();
        if (!removed || this.IsStopped(launch.LaunchId) || Volatile.Read(ref this.disposed) != 0)
        {
            return new(IsolatedWorkerState.Unknown);
        }

        if (!tracked.TryGetResult(out var observation))
        {
            return new(IsolatedWorkerState.Unknown);
        }

        if (observation.State == IsolatedWorkerState.Deferred &&
            (launch.ExternalReference is not null || observation.ExternalReference is not null))
        {
            return new(IsolatedWorkerState.Unknown);
        }

        return observation;
    }

    private void RemoveAndDispose(Guid launchId, TrackedStart tracked)
    {
        this.active.TryRemove(new KeyValuePair<Guid, TrackedStart>(launchId, tracked));
        tracked.CancelAndDisposeWhenDone();
    }

    private sealed class TrackedStart(CancellationToken shutdownToken, DateTimeOffset deadline, TimeProvider clock) : IDisposable
    {
        private readonly DeadlineScope.Cutoff cutoff = new(shutdownToken);
        private readonly TaskCompletionSource<IsolatedWorkerObservation> completion =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        private IsolatedWorkerObservation? outcome;
        private ITimer? deadlineTimer;
        private int ctsDisposed;

        public Task<IsolatedWorkerObservation> Task => this.completion.Task;

        public void AbortBeforeStart() => this.completion.TrySetCanceled();

        public bool TryGetResult([NotNullWhen(true)] out IsolatedWorkerObservation? observation)
        {
            observation = Volatile.Read(ref this.outcome);
            return observation is not null;
        }

        public void Start(
            TimeSpan remaining,
            IsolatedWorkerLaunch launch,
            SupervisedClaim authority,
            Func<IsolatedWorkerLaunch, SupervisedClaim, CancellationToken, ValueTask<IsolatedWorkerObservation>> run)
        {
            var initialDelay = remaining > MaxTimerTimeout ? MaxTimerTimeout : remaining;
            this.deadlineTimer = clock.CreateTimer(
                static state => ((TrackedStart)state!).OnDeadlineTick(),
                this,
                initialDelay,
                Timeout.InfiniteTimeSpan);
            _ = this.ExecuteAsync(launch, authority, run);
        }

        public void Cancel()
        {
            try
            {
                this.cutoff.CancelNow();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        public void CancelAndDisposeWhenDone()
        {
            this.Cancel();
            if (this.Task.IsCompleted)
            {
                this.Dispose();
                return;
            }

            this.Task.ConfigureAwait(false).GetAwaiter().UnsafeOnCompleted(this.Dispose);
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref this.ctsDisposed, 1) != 0)
            {
                return;
            }

            _ = this.Task.Exception;
            this.deadlineTimer?.Dispose();
            this.cutoff.Dispose();
        }

        private void OnDeadlineTick()
        {
            var remaining = deadline - clock.GetUtcNow();
            if (remaining <= TimeSpan.Zero)
            {
                this.Cancel();
                return;
            }

            try
            {
                var next = remaining > MaxTimerTimeout ? MaxTimerTimeout : remaining;
                this.deadlineTimer?.Change(next, Timeout.InfiniteTimeSpan);
            }
            catch (ObjectDisposedException)
            {
            }
        }

        private async Task ExecuteAsync(
            IsolatedWorkerLaunch launch,
            SupervisedClaim authority,
            Func<IsolatedWorkerLaunch, SupervisedClaim, CancellationToken, ValueTask<IsolatedWorkerObservation>> run)
        {
            using var timer = this.deadlineTimer;
            var token = this.cutoff.Token;
            try
            {
                if (clock.GetUtcNow() >= deadline)
                {
                    this.Cancel();
                    this.completion.TrySetCanceled(token);
                    return;
                }

                token.ThrowIfCancellationRequested();
                var observation = await run(launch, authority, token);
                Volatile.Write(ref this.outcome, observation);
                this.completion.TrySetResult(observation);
            }
            catch (OperationCanceledException ex) when (token.IsCancellationRequested || ex.CancellationToken.IsCancellationRequested)
            {
                this.completion.TrySetCanceled(ex.CancellationToken);
            }
            catch (Exception ex)
            {
                this.completion.TrySetException(ex);
            }
        }
    }
}
