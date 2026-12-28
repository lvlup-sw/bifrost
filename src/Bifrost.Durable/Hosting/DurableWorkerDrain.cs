using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Bifrost.Durable.Hosting;

/// <summary>A host-wide, one-way barrier for worker claims and handler launches.</summary>
public sealed class DurableWorkerDrain : IDisposable
{
    private readonly CancellationTokenSource stop = new();
    private readonly CancellationTokenSource cutoff = new();
    private readonly CancellationTokenRegistration registration;
    private readonly TimeSpan grace;
    private readonly WorkerDependency[] dependencies;
    private readonly Lock admission = new();
    private long version;
    private int activities;
    private int maintenance;
    private TaskCompletionSource? maintenanceChanged;
    private int paused;
    private int draining;
    private int disposed;

    internal DurableWorkerDrain(TimeSpan grace, IHostApplicationLifetime? lifetime, IEnumerable<WorkerDependency>? dependencies = null)
    {
        this.dependencies = dependencies?.ToArray() ?? [];
        this.grace = grace;
        this.Stopping = this.stop.Token;
        this.Cutoff = this.cutoff.Token;
        if (lifetime is not null)
            this.registration = lifetime.ApplicationStopping.Register(this.BeginDrain);
    }

    /// <summary>Whether another claim or launch may begin on this replica.</summary>
    public bool IsAccepting => Volatile.Read(ref this.draining) == 0 && Volatile.Read(ref this.paused) == 0 && this.DependenciesReady;

    internal bool DependenciesReady => this.dependencies.Length == 0 || this.dependencies.All(item => item.Ready);

    /// <summary>Cancelled as soon as the host stops accepting new work.</summary>
    public CancellationToken Stopping { get; }

    /// <summary>Cancelled at the end of the grace period to stop work still running.</summary>
    public CancellationToken Cutoff { get; }

    /// <summary>Closes readiness and claim admission before starting the grace period. Repeats cannot extend it.</summary>
    public void BeginDrain()
    {
        lock (this.admission)
        {
            if (Interlocked.Exchange(ref this.draining, 1) != 0) return;
            Volatile.Write(ref this.paused, 0);
            this.SignalChange();
        }

        this.cutoff.CancelAfter(this.grace);
        this.stop.Cancel();
    }

    /// <summary>
    /// Admits work that cannot yet resume from storage. Hold the returned scope through the last callback.
    /// A null result means the host has closed admission. Retry the delivery on a running generation.
    /// </summary>
    /// <returns>An idempotent activity scope, or null when the host is unavailable.</returns>
    public IDisposable? TryBeginActivity()
    {
        lock (this.admission)
        {
            if (!this.IsAccepting) return null;
            this.activities++;
            this.version++;
            this.SignalChange();
            return new Activity(this, false);
        }
    }

    // A handler that crossed the fence before the drain still has to record what it did. Admit its record during
    // the drain, but not during a pause: a paused host has no open handler.
    internal IDisposable? TryBeginSettlement()
    {
        lock (this.admission)
        {
            if (this.draining == 0) return this.TryBeginActivity();
            this.activities++;
            return new Activity(this, false);
        }
    }

    // Close admission, then wait for the open activities or for the end of the grace period.
    internal async Task DrainActivitiesAsync(CancellationToken cancellationToken)
    {
        this.BeginDrain();
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(this.Cutoff, cancellationToken);
        while (true)
        {
            Task changed;
            lock (this.admission)
            {
                if (this.activities == 0) return;
                this.maintenanceChanged ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
                changed = this.maintenanceChanged.Task;
            }

            try
            {
                await changed.WaitAsync(bound.Token);
            }
            catch (OperationCanceledException) when (bound.IsCancellationRequested)
            {
                return;
            }
        }
    }

    // A maintenance tick must finish before handoff but an empty tick does not restart the idle clock.
    internal IDisposable? TryBeginMaintenance()
    {
        lock (this.admission)
        {
            if (this.paused != 0) return null;
            this.maintenance++;
            return new Activity(this, true);
        }
    }

    // A pool can receive just one wake for a timer. Keep it until a rejected
    // handoff resumes the host, or a committed stop transfers responsibility.
    internal async ValueTask<IDisposable?> BeginSweepAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            Task changed;
            lock (this.admission)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (this.draining != 0) return null;
                if (this.paused == 0)
                {
                    this.maintenance++;
                    return new Activity(this, true);
                }

                this.maintenanceChanged ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
                changed = this.maintenanceChanged.Task;
            }

            await changed.WaitAsync(cancellationToken);
        }
    }

    internal long? IdleVersion
    {
        get
        {
            lock (this.admission)
            {
                return this.activities == 0 && this.IsAccepting ? this.version : null;
            }
        }
    }

    // Keep admitting real work while a maintenance tick finishes. If a tick
    // launches a handler, its activity changes the version and wins the race.
    internal async ValueTask<bool> TryPauseAsync(long expected, CancellationToken cancellationToken)
    {
        while (true)
        {
            Task changed;
            lock (this.admission)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (this.version != expected || this.activities != 0 || !this.IsAccepting) return false;
                if (this.maintenance == 0)
                {
                    Volatile.Write(ref this.paused, 1);
                    return true;
                }

                this.maintenanceChanged ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
                changed = this.maintenanceChanged.Task;
            }

            await changed.WaitAsync(cancellationToken);
        }
    }

    private void SignalChange()
    {
        this.maintenanceChanged?.TrySetResult();
        this.maintenanceChanged = null;
    }

    internal void Resume(long expected)
    {
        lock (this.admission)
        {
            if (this.version != expected || this.paused == 0 || this.draining != 0) return;
            this.version++;
            Volatile.Write(ref this.paused, 0);
            this.SignalChange();
        }
    }

    private sealed class Activity(DurableWorkerDrain owner, bool maintenance) : IDisposable
    {
        private DurableWorkerDrain? current = owner;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref this.current, null) is not { } active) return;
            lock (active.admission)
            {
                if (maintenance)
                {
                    if (--active.maintenance == 0) active.SignalChange();
                }
                else
                {
                    if (--active.activities == 0 && active.draining != 0) active.SignalChange();
                }
            }
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref this.disposed, 1) != 0) return;
        this.registration.Dispose();
        this.BeginDrain();
        this.cutoff.Cancel();
        this.stop.Dispose();
        this.cutoff.Dispose();
    }
}

/// <summary>Registers opt-in drain behavior shared across the workers of one host.</summary>
public static class DurableWorkerDrainRegistration
{
    /// <summary>Stop admitting work at application shutdown and allow active handlers the specified grace period.</summary>
    /// <remarks>Set the host shutdown timeout above the grace period to allow time for durable settlement.</remarks>
    public static IServiceCollection AddBifrostWorkerDrain(this IServiceCollection services, TimeSpan grace)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentOutOfRangeException.ThrowIfLessThan(grace, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(grace, TimeSpan.FromMilliseconds(int.MaxValue));
        if (services.Any(s => s.ServiceType == typeof(DurableWorkerDrain)))
            throw new InvalidOperationException("Register one grace period per host.");
        return services.AddSingleton(provider => new DurableWorkerDrain(grace, provider.GetService<IHostApplicationLifetime>(),
            provider.GetServices<WorkerDependency>()));
    }
}
