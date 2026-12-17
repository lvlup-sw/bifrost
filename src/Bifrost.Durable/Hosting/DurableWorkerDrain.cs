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
    public bool IsAccepting => Volatile.Read(ref this.draining) == 0 && this.DependenciesReady;

    internal bool DependenciesReady => this.dependencies.Length == 0 || this.dependencies.All(item => item.Ready);

    /// <summary>Cancelled as soon as the host stops accepting new work.</summary>
    public CancellationToken Stopping { get; }

    /// <summary>Cancelled at the end of the grace period to stop work still running.</summary>
    public CancellationToken Cutoff { get; }

    /// <summary>Closes readiness and claim admission before starting the grace period. Repeats cannot extend it.</summary>
    public void BeginDrain()
    {
        if (Interlocked.Exchange(ref this.draining, 1) != 0) return;
        this.cutoff.CancelAfter(this.grace);
        this.stop.Cancel();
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
