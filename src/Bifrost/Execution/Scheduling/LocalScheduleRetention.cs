using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Strategos.Services.Scheduling;

namespace Strategos.Execution.Scheduling;

/// <summary>Sets process-local archive retention for one exact schedule scope.</summary>
/// <param name="Scope">The local service, tenant and schedule selected by the host.</param>
/// <param name="AutomaticHistoryLimit">The number of newest confirmed automatic deliveries kept in the mutable journal.</param>
/// <param name="ManualReceiptRetention">The time a confirmed manual delivery stays in the mutable journal after admission.</param>
public sealed record LocalScheduleRetentionPolicy(
    ScheduleScope Scope, int AutomaticHistoryLimit, TimeSpan ManualReceiptRetention);

/// <summary>Configures background retention for typed local schedule delivery.</summary>
public static class LocalScheduleRetentionRegistration
{
    /// <summary>Archives bounded batches of confirmed deliveries from the local schedule journal.</summary>
    /// <remarks>The immutable archive retains the original receipt and replay marker for the life of the process.</remarks>
    public static IServiceCollection AddStrategosLocalScheduleRetention(this IServiceCollection services,
        IEnumerable<LocalScheduleRetentionPolicy> policies, TimeSpan sweepInterval, int batchSize = 32)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(policies);
        ArgumentOutOfRangeException.ThrowIfLessThan(sweepInterval, TimeSpan.FromMilliseconds(1));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(sweepInterval, TimeSpan.FromMilliseconds(uint.MaxValue - 1));
        ArgumentOutOfRangeException.ThrowIfLessThan(batchSize, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(batchSize, 100);
        if (services.Any(descriptor => descriptor.ServiceType == typeof(RetentionSettings)))
        {
            throw new InvalidOperationException("Register exactly one set of local schedule retention policies.");
        }

        var configured = policies.ToArray();
        if (configured.Length == 0 || configured.Any(policy => policy?.Scope is null) ||
            configured.Select(policy => policy.Scope).Distinct().Count() != configured.Length)
        {
            throw new ArgumentException("Schedule retention requires distinct, explicitly configured scopes.", nameof(policies));
        }

        foreach (var policy in configured)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(policy.Scope.Key);
            ScheduleDeliveryRules.ValidateSchedulePage(policy.Scope.Service, policy.Scope.Tenant, policy.Scope.Key, batchSize);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(policy.AutomaticHistoryLimit);
            ArgumentOutOfRangeException.ThrowIfLessThan(policy.ManualReceiptRetention, TimeSpan.FromMicroseconds(1));
        }

        services.AddSingleton(new RetentionSettings(configured, sweepInterval, batchSize));
        services.AddHostedService<RetentionHost>();
        return services;
    }

    private sealed record RetentionSettings(IReadOnlyList<LocalScheduleRetentionPolicy> Policies, TimeSpan Interval, int BatchSize);

    private sealed class RetentionHost(InMemoryWorkflowScheduleJournal journal, RetentionSettings settings,
        TimeProvider? clock = null) : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            using var timer = new PeriodicTimer(settings.Interval, clock ?? TimeProvider.System);
            do
            {
                foreach (var policy in settings.Policies)
                {
                    journal.SweepRetention(policy, settings.BatchSize, stoppingToken);
                }
            }
            while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false));
        }
    }
}
