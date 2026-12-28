using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Bifrost.Durable.Hosting;

/// <summary>Health probes for a supervised workflow worker.</summary>
public static class SupervisorHealthChecks
{
    /// <summary>Drains the replica if repeated probes see runnable demand without a completed supervisor poll.</summary>
    /// <remarks>Register worker drain and supervisor polling. Probe more often than the stall window and
    /// set the window above the longest normal poll including bounded provider calls. The host replaces the
    /// unhealthy replica. Successors still need their own durable lease.</remarks>
    public static IHealthChecksBuilder AddBifrostSupervisorWatchdog(this IHealthChecksBuilder checks,
        string pool, int tenantConcurrency, TimeSpan stallWindow)
    {
        ArgumentNullException.ThrowIfNull(checks);
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(tenantConcurrency);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(stallWindow, TimeSpan.Zero);
        checks.Services.TryAddSingleton<SupervisorProgress>();
        var registration = new WatchdogRegistration(pool, tenantConcurrency, stallWindow);
        checks.Services.AddKeyedSingleton<SupervisorWatchdog>(pool, registration.Create);
        return checks.Add(new HealthCheckRegistration("bifrost.supervisor." + pool,
            registration.Resolve, HealthStatus.Unhealthy, ["live"]));
    }

    private sealed class WatchdogRegistration(string pool, int tenantConcurrency, TimeSpan stallWindow)
    {
        internal SupervisorWatchdog Create(IServiceProvider provider, object? key) => new(
            provider.GetRequiredService<IWorkerDemandSource>(), provider.GetRequiredService<SupervisorProgress>(),
            provider.GetRequiredService<DurableWorkerDrain>(), provider.GetService<TimeProvider>() ?? TimeProvider.System,
            pool, tenantConcurrency, stallWindow);

        internal IHealthCheck Resolve(IServiceProvider provider) => provider.GetRequiredKeyedService<SupervisorWatchdog>(pool);
    }
}

internal sealed class SupervisorProgress
{
    private long heartbeat;
    internal long Heartbeat => Interlocked.Read(ref this.heartbeat);
    internal void Completed() => Interlocked.Increment(ref this.heartbeat);
}

internal sealed class SupervisorWatchdog(IWorkerDemandSource demand, SupervisorProgress progress, DurableWorkerDrain drain,
    TimeProvider clock, string pool, int tenantConcurrency, TimeSpan window) : IHealthCheck
{
    private readonly Lock gate = new();
    private long? waitingSince;
    private long tick;
    private volatile bool tripped;

    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        if (this.tripped) return Stalled();
        if (!drain.IsAccepting) return HealthCheckResult.Healthy();
        var before = progress.Heartbeat;
        var snapshot = await demand.GetDemandAsync(pool, tenantConcurrency, cancellationToken);
        lock (this.gate)
        {
            if (this.tripped) return Stalled();
            if (!drain.IsAccepting || snapshot.Runnable == 0 || progress.Heartbeat != before)
            {
                this.waitingSince = null;
                return HealthCheckResult.Healthy();
            }

            var now = clock.GetTimestamp();
            if (this.waitingSince is not { } since || this.tick != before)
            {
                this.waitingSince = now;
                this.tick = before;
                return HealthCheckResult.Healthy();
            }

            if (clock.GetElapsedTime(since, now) < window) return HealthCheckResult.Healthy();
            this.tripped = true;
        }

        drain.BeginDrain();
        return Stalled();
    }

    private static HealthCheckResult Stalled() => HealthCheckResult.Unhealthy("The supervisor stopped polling while work was runnable.");
}
