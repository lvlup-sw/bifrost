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

    /// <summary>Checks the availability of local handler slots and reports the number that are draining.</summary>
    public static IHealthChecksBuilder AddBifrostLocalWorkerHealth(this IHealthChecksBuilder checks, string pool, string? name = null)
        => AddObservedHealth(checks, pool, name ?? $"bifrost.local.workers.{pool}", deadLetters: false);

    /// <summary>Checks retained handler failures, excluding admission rejections caused by producer load.</summary>
    public static IHealthChecksBuilder AddBifrostLocalDeadLetterHealth(this IHealthChecksBuilder checks, string pool, string? name = null)
        => AddObservedHealth(checks, pool, name ?? $"bifrost.local.deadletters.{pool}", deadLetters: true);

    /// <summary>Reports the local autoscaler’s configured bounds and worker availability.</summary>
    public static IHealthChecksBuilder AddBifrostLocalAutoscalingHealth(this IHealthChecksBuilder checks, string pool, string? name = null)
    {
        ArgumentNullException.ThrowIfNull(checks);
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        return checks.Add(new HealthCheckRegistration(name ?? $"bifrost.local.autoscaling.{pool}",
            provider => new AutoscalingHealthCheck(provider.GetService<LocalDispatcher>(), pool), HealthStatus.Unhealthy, ["autoscaling"]));
    }

    private sealed class AutoscalingHealthCheck(LocalDispatcher? dispatcher, string pool) : IHealthCheck
    {
        public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (dispatcher?.FindPoolHealth(pool) is not { AutoscalingMinimum: { } minimum } snapshot)
            {
                return Task.FromResult(HealthCheckResult.Unhealthy("No local autoscaling policy is configured."));
            }

            var slots = snapshot.Concurrency;
            var data = new Dictionary<string, object>
            {
                ["ActiveWorkers"] = slots.Target, ["MinWorkers"] = minimum, ["MaxWorkers"] = slots.Ceiling,
            };
            var status = !snapshot.Accepting || slots.Target == 0 ? HealthStatus.Unhealthy :
                slots.Target >= slots.Ceiling || (slots.Target <= minimum && slots.Active >= slots.Target)
                    ? HealthStatus.Degraded : HealthStatus.Healthy;
            return Task.FromResult(new HealthCheckResult(status, "Local autoscaling capacity.", data: data));
        }
    }

    private static IHealthChecksBuilder AddObservedHealth(IHealthChecksBuilder checks, string pool, string name, bool deadLetters)
    {
        ArgumentNullException.ThrowIfNull(checks);
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        return checks.Add(new HealthCheckRegistration(name,
            provider => new ObservedHealthCheck(provider.GetService<LocalDispatcher>(), pool, deadLetters), HealthStatus.Unhealthy, deadLetters ? ["deadletter"] : ["autoscaling"]));
    }

    private sealed class ObservedHealthCheck(LocalDispatcher? dispatcher, string pool, bool deadLetters) : IHealthCheck
    {
        public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (dispatcher?.FindPoolHealth(pool) is null || dispatcher.ReadPoolWorkers(pool) is not { } snapshot)
            {
                return Task.FromResult(HealthCheckResult.Unhealthy("Pool observation is unavailable."));
            }

            if (deadLetters)
            {
                var data = new Dictionary<string, object> { ["handlerFailures"] = snapshot.HandlerFailures, ["retained"] = snapshot.DeadLetters };
                var status = snapshot.HandlerFailures switch
                {
                    >= 1000 => HealthStatus.Unhealthy,
                    >= 100 => HealthStatus.Degraded,
                    _ => HealthStatus.Healthy,
                };
                return Task.FromResult(snapshot.DeadLetterCapacity == 0
                    ? HealthCheckResult.Unhealthy("Dead-letter capture is disabled.")
                    : new HealthCheckResult(status, "Retained local handler failures.", data: data));
            }

            var workers = new Dictionary<string, object>
            {
                ["active"] = snapshot.Active.Count,
                ["idle"] = snapshot.Idle,
                ["draining"] = snapshot.Draining,
                ["ActiveWorkers"] = snapshot.Active.Count + snapshot.Idle,
                ["IdleWorkers"] = snapshot.Idle,
                ["BusyWorkers"] = snapshot.Active.Count,
                ["StoppingWorkers"] = snapshot.Draining,
            };
            var availability = !snapshot.Accepting || snapshot.Target == 0 ? HealthStatus.Unhealthy :
                snapshot.Idle == 0 ? HealthStatus.Degraded : HealthStatus.Healthy;
            return Task.FromResult(new HealthCheckResult(availability, "Local handler slots.", data: workers));
        }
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
