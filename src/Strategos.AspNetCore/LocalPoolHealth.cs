using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

using Strategos.Execution;

namespace Bifrost.AspNetCore;

/// <summary>Registers ASP.NET Core health checks for compiled in-process dispatch pools.</summary>
public static class LocalPoolHealth
{
    /// <summary>Adds a health check for an exact compiled pool key in the local dispatcher.</summary>
    /// <remarks>The host decides which health endpoint or publisher includes the check.</remarks>
    public static IHealthChecksBuilder AddStrategosLocalPoolHealth(this IHealthChecksBuilder checks, string pool, string? name = null)
    {
        ArgumentNullException.ThrowIfNull(checks);
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        name ??= $"strategos.local.pool.{pool}";
        return checks.Add(new HealthCheckRegistration(name,
            provider => new PoolHealthCheck(provider.GetService<LocalDispatcher>(), pool), HealthStatus.Unhealthy, tags: null));
    }

    private sealed class PoolHealthCheck(LocalDispatcher? dispatcher, string pool) : IHealthCheck
    {
        public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (dispatcher?.FindPoolHealth(pool) is not { } snapshot)
            {
                return Task.FromResult(HealthCheckResult.Unhealthy("The compiled local pool is unavailable."));
            }

            var data = new Dictionary<string, object>(StringComparer.Ordinal)
            {
                ["pending"] = snapshot.Pending,
                ["pendingCapacity"] = snapshot.PendingCapacity,
                ["active"] = snapshot.Concurrency.Active,
                ["target"] = snapshot.Concurrency.Target,
                ["ceiling"] = snapshot.Concurrency.Ceiling,
            };
            if (!snapshot.Accepting)
            {
                return Task.FromResult(HealthCheckResult.Unhealthy("The local pool has stopped admitting work.", data: data));
            }

            if (snapshot.Concurrency.Target == 0)
            {
                return Task.FromResult(HealthCheckResult.Unhealthy("The local pool is paused.", data: data));
            }

            return Task.FromResult(snapshot.Pending * 100L > snapshot.PendingCapacity * 95L
                ? HealthCheckResult.Degraded("The local pool queue is above 95% capacity.", data: data)
                : HealthCheckResult.Healthy("The local pool is available.", data));
        }
    }
}
