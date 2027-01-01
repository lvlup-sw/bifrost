// =============================================================================
// <copyright file="DeadlineScope.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Buffers;
using Bifrost.Conventions;

namespace Bifrost.Concurrency;

/// <summary>
/// Zero-delegate, <see cref="CancellationTokenSource.TryReset"/>-pooled deadline and linked-cancellation
/// RAII scope with <see cref="TimeProvider"/> awareness, <c>49.7d</c> timer clamping, and mandatory
/// <see cref="OperationCanceledException"/> timeout discrimination (BFI011, BFI023, BFI026).
/// </summary>
[MustScopeResource]
[ResourcePrimitive]
internal readonly struct DeadlineScope : IDisposable
{
    /// <summary>Maximum timer duration accepted by <see cref="Timer"/> and <see cref="CancellationTokenSource.CancelAfter(TimeSpan)"/> (<c>uint.MaxValue - 2</c> ms).</summary>
    public static readonly TimeSpan MaxTimerDuration = TimeSpan.FromMilliseconds(uint.MaxValue - 2L);

    [ThreadStatic]
    private static CancellationTokenSource? cachedCts;

    private readonly CancellationToken callerToken;
    private readonly CancellationToken effectiveToken;
    private readonly CancellationTokenSource? cts;
    private readonly CancellationTokenRegistration firstRegistration;
    private readonly CancellationTokenRegistration secondRegistration;
    private readonly ITimer? clockTimer;
    private readonly TimeoutFlag? timeoutFlag;
    private readonly DeadlineKind kind;
    private readonly bool reuseSource;
    private readonly PooledLeaseToken lease;

    private DeadlineScope(
        CancellationToken callerToken,
        CancellationToken effectiveToken,
        CancellationTokenSource? cts,
        CancellationTokenRegistration firstRegistration,
        CancellationTokenRegistration secondRegistration,
        ITimer? clockTimer,
        TimeoutFlag? timeoutFlag,
        DeadlineKind kind,
        bool reuseSource = false)
    {
        this.callerToken = callerToken;
        this.effectiveToken = effectiveToken;
        this.cts = cts;
        this.firstRegistration = firstRegistration;
        this.secondRegistration = secondRegistration;
        this.clockTimer = clockTimer;
        this.timeoutFlag = timeoutFlag;
        this.kind = kind;
        this.reuseSource = reuseSource;
        this.lease = cts is null ? default : PooledLeaseToken.Acquire();
    }

    private enum DeadlineKind : byte
    {
        None,
        Timed,
        Expired,
    }

    /// <summary>Gets the effective <see cref="CancellationToken"/> for the scoped operation.</summary>
    public CancellationToken Token => this.cts is null || this.lease.IsActive
        ? this.effectiveToken
        : throw new ObjectDisposedException(nameof(DeadlineScope));

    /// <summary>
    /// HttpClient can signal its own timer through a TaskCanceledException before the enclosing deadline fires.
    /// Only an explicit inner timeout proves that origin. Cancellation of the caller always takes precedence.
    /// </summary>
    internal static TimeoutException? ProviderTimeout(Exception failure, CancellationToken caller) =>
        failure is OperationCanceledException { InnerException: TimeoutException timeout } && !caller.IsCancellationRequested
            ? timeout
            : null;

    /// <summary>Identifies local and provider timeouts without treating caller cancellation as a timeout.</summary>
    internal bool IsTimeout(OperationCanceledException exception) =>
        this.IsDeadlineExpired
        || (!this.callerToken.IsCancellationRequested && ProviderTimeout(exception, this.effectiveToken) is not null);

    /// <summary>Gets a value indicating whether the deadline expired without caller cancellation.</summary>
    public bool IsDeadlineExpired
    {
        get
        {
            if (this.kind == DeadlineKind.None || this.callerToken.IsCancellationRequested)
            {
                return false;
            }

            if (this.kind == DeadlineKind.Expired)
            {
                return true;
            }

            if (this.timeoutFlag is { } flag && flag.IsFired)
            {
                return true;
            }

            return this.lease.IsActive && this.cts is { IsCancellationRequested: true };
        }
    }

    /// <summary>
    /// Starts a zero-delegate deadline scope combining <paramref name="callerToken"/> with <paramref name="timeout"/>
    /// on <paramref name="timeProvider"/> (defaulting to <see cref="TimeProvider.System"/>).
    /// </summary>
    /// <param name="callerToken">The ambient caller cancellation token.</param>
    /// <param name="timeout">The deadline duration, or <see cref="Timeout.InfiniteTimeSpan"/> for no deadline.</param>
    /// <param name="timeProvider">Optional clock provider for deterministic deadline testing.</param>
    /// <returns>A scoped <see cref="DeadlineScope"/>.</returns>
    public static DeadlineScope Start(
        CancellationToken callerToken,
        TimeSpan timeout,
        TimeProvider? timeProvider = null) => Start(callerToken, timeout, timeProvider, reuseSource: false);

    // TryReset clears registrations but preserves token equality. A handler can pass its token
    // to a dispatcher which caches a shared registration as long as other work is running.
    // Only private waits whose listeners have all detached can safely reuse a source.
    internal static DeadlineScope Start(
        CancellationToken callerToken,
        TimeSpan timeout,
        TimeProvider? timeProvider,
        bool reuseSource)
    {
        if (timeout != Timeout.InfiniteTimeSpan && timeout < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), timeout, "Timeout must be non-negative or Timeout.InfiniteTimeSpan.");
        }

        if (callerToken.IsCancellationRequested || timeout == Timeout.InfiniteTimeSpan)
        {
            return new DeadlineScope(callerToken, callerToken, null, default, default, null, null, DeadlineKind.None);
        }

        if (timeout == TimeSpan.Zero)
        {
            return new DeadlineScope(callerToken, new CancellationToken(canceled: true), null, default, default, null, null, DeadlineKind.Expired);
        }

        TimeSpan clamped = timeout > MaxTimerDuration ? MaxTimerDuration : timeout;
        TimeProvider clock = timeProvider ?? TimeProvider.System;
        var rented = reuseSource ? RentCts() : new CancellationTokenSource();
        CancellationTokenRegistration registration = default;
        try
        {
            registration = RegisterCallerCancel(callerToken, rented);
            if (ReferenceEquals(clock, TimeProvider.System))
            {
                rented.CancelAfter(clamped);
                return new DeadlineScope(callerToken, rented.Token, rented, registration, default, null, null, DeadlineKind.Timed, reuseSource);
            }

            var flag = new TimeoutFlag(rented);
            var timer = clock.CreateTimer(TimeoutFlag.OnTimerElapsed, flag, clamped, Timeout.InfiniteTimeSpan);
            return new DeadlineScope(callerToken, rented.Token, rented, registration, default, timer, flag, DeadlineKind.Timed, reuseSource);
        }
        catch
        {
            registration.Dispose();
            rented.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Links two <see cref="CancellationToken"/> instances using a dedicated <see cref="CancellationTokenSource"/>
    /// without allocating when either token cannot be canceled or is already canceled.
    /// </summary>
    /// <param name="primaryToken">The primary caller cancellation token.</param>
    /// <param name="secondaryToken">The secondary cancellation token (e.g. host shutdown).</param>
    /// <returns>A scoped <see cref="DeadlineScope"/>.</returns>
    public static DeadlineScope Link(CancellationToken primaryToken, CancellationToken secondaryToken) =>
        Link(primaryToken, secondaryToken, reuseSource: false);

    // Pass true only for waits that cannot publish the token to a handler or another dispatcher.
    internal static DeadlineScope Link(CancellationToken primaryToken, CancellationToken secondaryToken, bool reuseSource)
    {
        if (!secondaryToken.CanBeCanceled || primaryToken == secondaryToken || primaryToken.IsCancellationRequested)
        {
            return new DeadlineScope(primaryToken, primaryToken, null, default, default, null, null, DeadlineKind.None);
        }

        if (!primaryToken.CanBeCanceled || secondaryToken.IsCancellationRequested)
        {
            return new DeadlineScope(primaryToken, secondaryToken, null, default, default, null, null, DeadlineKind.None);
        }

        var rented = reuseSource ? RentCts() : new CancellationTokenSource();
        CancellationTokenRegistration first = default;
        try
        {
            first = RegisterCallerCancel(primaryToken, rented);
            var second = RegisterCallerCancel(secondaryToken, rented);
            return new DeadlineScope(primaryToken, rented.Token, rented, first, second, null, null, DeadlineKind.None, reuseSource);
        }
        catch
        {
            first.Dispose();
            rented.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Discriminates <paramref name="exception"/> between caller cancellation (returning <paramref name="exception"/>)
    /// and deadline expiration (invoking <paramref name="timeoutExceptionFactory"/> or creating a <see cref="TimeoutException"/>).
    /// </summary>
    /// <param name="exception">The caught <see cref="OperationCanceledException"/>.</param>
    /// <param name="timeoutExceptionFactory">Optional factory producing the domain timeout exception.</param>
    /// <returns>The exception to throw or propagate.</returns>
    public Exception Translate(
        OperationCanceledException exception,
        Func<Exception>? timeoutExceptionFactory = null)
    {
        ArgumentNullException.ThrowIfNull(exception);
        if (!this.IsTimeout(exception))
        {
            return exception;
        }

        return timeoutExceptionFactory is not null
            ? timeoutExceptionFactory()
            : new TimeoutException("The operation exceeded its configured deadline.", exception);
    }

    /// <summary>
    /// Discriminates <paramref name="exception"/> between caller cancellation and deadline expiration using
    /// a <paramref name="timeoutMessage"/> without allocating a closure delegate.
    /// </summary>
    /// <param name="exception">The caught <see cref="OperationCanceledException"/>.</param>
    /// <param name="timeoutMessage">The message for the <see cref="TimeoutException"/> when the deadline expired.</param>
    /// <returns>The <see cref="TimeoutException"/> on deadline expiry, or <paramref name="exception"/> on caller cancellation.</returns>
    public Exception Translate(OperationCanceledException exception, string timeoutMessage)
    {
        ArgumentNullException.ThrowIfNull(exception);
        if (!this.IsTimeout(exception))
        {
            return exception;
        }

        return new TimeoutException(timeoutMessage, exception);
    }

    /// <summary>Registers a non-throwing callback invoked when either the caller cancels or the deadline elapses.</summary>
    /// <param name="callback">The callback to invoke on cancellation or expiration.</param>
    /// <param name="state">The state object passed to <paramref name="callback"/>.</param>
    /// <returns>A registration that synchronously detaches the callback on disposal.</returns>
    internal CancellationTokenRegistration RegisterCallback(Action<object?> callback, object? state)
    {
        ArgumentNullException.ThrowIfNull(callback);
        return this.Token.UnsafeRegister(callback, state);
    }

    /// <summary>
    /// Executes <paramref name="action"/> under a deadline scope and translates deadline expiration via
    /// <paramref name="onTimeout"/> while rethrowing caller cancellation untouched.
    /// </summary>
    /// <typeparam name="TState">Caller state passed without closure capture.</typeparam>
    /// <typeparam name="TResult">The asynchronous result type.</typeparam>
    /// <param name="state">The caller state value.</param>
    /// <param name="timeout">The deadline duration.</param>
    /// <param name="callerToken">The caller cancellation token.</param>
    /// <param name="action">The asynchronous body receiving <paramref name="state"/> and the scoped token.</param>
    /// <param name="onTimeout">Optional factory producing the timeout exception from <paramref name="state"/>.</param>
    /// <param name="timeProvider">Optional clock provider.</param>
    /// <returns>The result of <paramref name="action"/>.</returns>
    public static async ValueTask<TResult> ExecuteAsync<TState, TResult>(
        TState state,
        TimeSpan timeout,
        CancellationToken callerToken,
        Func<TState, CancellationToken, ValueTask<TResult>> action,
        Func<TState, OperationCanceledException, Exception>? onTimeout = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(action);
        using var scope = Start(callerToken, timeout, timeProvider);
        try
        {
            return await action(state, scope.Token);
        }
        catch (OperationCanceledException ex)
        {
            if (!scope.IsTimeout(ex))
            {
                throw;
            }

            throw onTimeout is not null
                ? onTimeout(state, ex)
                : new TimeoutException("The operation exceeded its configured deadline.", ex);
        }
    }

    /// <summary>
    /// Bounds the wait even when the operation ignores cancellation. An unfinished operation retains its token
    /// source until completion so the source cannot be disposed or reused under a late registration.
    /// </summary>
    internal static async ValueTask<TResult> RunBoundedAsync<TState, TResult>(
        TState state,
        TimeSpan timeout,
        CancellationToken callerToken,
        Func<TState, CancellationToken, ValueTask<TResult>> action,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(action);
        using var call = new BoundedCall(callerToken, timeout, timeProvider);
        try
        {
            call.Token.ThrowIfCancellationRequested();
            var pending = action(state, call.Token);
            if (pending.IsCompleted)
            {
                return await pending;
            }

            var running = pending.AsTask();
            call.Track(running);
            return await running.WaitAsync(call.Token);
        }
        catch (OperationCanceledException error)
        {
            callerToken.ThrowIfCancellationRequested();
            throw call.Translate(error);
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private sealed class BoundedCall : IDisposable
    {
        private DeadlineScope deadline;
        private Task? running;

        internal BoundedCall(CancellationToken callerToken, TimeSpan timeout, TimeProvider? timeProvider) =>
            this.deadline = Start(callerToken, timeout, timeProvider);

        internal CancellationToken Token => this.deadline.Token;

        internal Exception Translate(OperationCanceledException error) => this.deadline.Translate(error);

        internal void Track(Task operation) => this.running = operation;

        public void Dispose()
        {
            if (this.running is { IsCompleted: false } pending)
            {
                TrackedLoopOwner.DisposeAfter(pending, this);
                return;
            }

            this.Release();
        }

        private void Release()
        {
            _ = this.running?.Exception;
            this.running = null;
            this.deadline.Dispose();
        }
    }

    /// <summary>
    /// A long-lived cancellation signal whose consumers may subscribe before a grace period starts.
    /// Arming, explicit shutdown and parent cancellation all stop admission through the same stable token.
    /// </summary>
    [ResourcePrimitive]
    internal sealed class Cutoff : IDisposable
    {
        private readonly CancellationTokenSource source;

        internal Cutoff(CancellationToken parent = default)
        {
            this.source = parent.CanBeCanceled
                ? CancellationTokenSource.CreateLinkedTokenSource(parent)
                : new CancellationTokenSource();
            this.Token = this.source.Token;
        }

        internal CancellationToken Token { get; }

        /// <summary>Starts the grace period. A period that no timer can hold is shortened to <see cref="MaxTimerDuration"/>.</summary>
        internal void Arm(TimeSpan remaining) => this.source.CancelAfter(remaining > MaxTimerDuration ? MaxTimerDuration : remaining);

        internal void CancelNow() => this.source.Cancel();

        internal Task CancelAsync() => this.source.CancelAsync();

        public void Dispose() => this.source.Dispose();
    }

    /// <summary>Disposes registrations and timers. Only isolated waits can return a resettable source to the thread-local pool.</summary>
    public void Dispose()
    {
        if (this.cts is not { } source || !this.lease.TryRelease())
        {
            return;
        }

        bool canReuse = this.timeoutFlag is null || this.timeoutFlag.TryDetach();
        try
        {
            using var first = this.firstRegistration;
            using var second = this.secondRegistration;
            this.clockTimer?.Dispose();
        }
        catch
        {
            source.Dispose();
            throw;
        }

        if (this.reuseSource && canReuse && cachedCts is null && source.TryReset())
        {
            cachedCts = source;
            return;
        }

        source.Dispose();
    }

    private static CancellationTokenSource RentCts()
    {
        var cts = cachedCts;
        if (cts is not null)
        {
            cachedCts = null;
            return cts;
        }

        return new CancellationTokenSource();
    }

    private static CancellationTokenRegistration RegisterCallerCancel(
        CancellationToken token,
        CancellationTokenSource target)
    {
        if (!token.CanBeCanceled)
        {
            return default;
        }

        return token.UnsafeRegister(
            static state =>
            {
                if (state is CancellationTokenSource cts)
                {
                    cts.Cancel();
                }
            },
            target);
    }

    private sealed class TimeoutFlag
    {
        public static readonly TimerCallback OnTimerElapsed = static state =>
        {
            if (state is TimeoutFlag flag)
            {
                flag.Fire();
            }
        };

        private CancellationTokenSource? target;
        private int fired;

        public TimeoutFlag(CancellationTokenSource target) => this.target = target;

        public bool IsFired => Volatile.Read(ref this.fired) != 0;

        /// <summary>A timer that already claimed the source can still cancel it. Never lend that source to another scope.</summary>
        public bool TryDetach() => Interlocked.Exchange(ref this.target, null) is not null;

        [ExpectedTransientException(Reason = "Timer callback can race with concurrent DeadlineScope disposal.")]
        private void Fire()
        {
            var cts = Interlocked.Exchange(ref this.target, null);
            if (cts is null)
            {
                return;
            }

            Volatile.Write(ref this.fired, 1);
            try
            {
                cts.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }
}
