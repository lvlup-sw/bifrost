using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

using Strategos.Execution.Scheduling;

namespace Bifrost.AspNetCore;

/// <summary>Registers an ASP.NET Core health check for the compiled local scheduler.</summary>
public static class LocalScheduleHealthChecks
{
    /// <summary>Adds the local scheduler liveness and recent dispatch health check.</summary>
    public static IHealthChecksBuilder AddStrategosLocalScheduleHealth(this IHealthChecksBuilder checks,
        string name = "strategos.local.scheduling")
    {
        ArgumentNullException.ThrowIfNull(checks);
        return checks.Add(new HealthCheckRegistration(name,
            provider => new ScheduleHealthCheck(provider.GetService<LocalScheduleHealth>()), HealthStatus.Unhealthy, tags: null));
    }

    private sealed class ScheduleHealthCheck(LocalScheduleHealth? health) : IHealthCheck
    {
        public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (health is null)
            {
                return Task.FromResult(HealthCheckResult.Unhealthy("The local scheduler is unavailable."));
            }

            var snapshot = health.Read();
            var data = new Dictionary<string, object>(StringComparer.Ordinal)
            {
                ["state"] = snapshot.State.ToString(),
                ["recentOffers"] = snapshot.RecentOffers,
                ["failedOffers"] = snapshot.FailedOffers,
            };
            return Task.FromResult(snapshot.State switch
            {
                LocalScheduleHealthState.Running or LocalScheduleHealthState.Retrying when snapshot.FailedOffers * 2 > snapshot.RecentOffers =>
                    HealthCheckResult.Unhealthy("More than half of recent dispatches failed.", data: data),
                LocalScheduleHealthState.Running => HealthCheckResult.Healthy("The local scheduler is available.", data),
                LocalScheduleHealthState.Retrying => HealthCheckResult.Degraded("The local scheduler is waiting to retry.", data: data),
                _ => HealthCheckResult.Unhealthy("The local scheduler is not ready.", data: data),
            });
        }
    }
}
