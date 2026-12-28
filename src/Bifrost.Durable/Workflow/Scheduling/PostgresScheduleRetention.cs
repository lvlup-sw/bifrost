using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Bifrost.Execution;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution.Scheduling;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Workflow.Scheduling;

/// <summary>Authorizes retention of hot delivered occurrence bodies within one exact schedule scope.</summary>
/// <param name="Scope">The existing schedule scope authorized by the calling host.</param>
/// <param name="AutomaticHistoryLimit">The number of newest confirmed automatic delivery bodies to keep hot.</param>
/// <param name="ManualReceiptRetention">The time to keep a confirmed manual delivery body hot after settlement.</param>
public sealed record PostgresScheduleRetentionPolicy(
    ScheduleScope Scope, int AutomaticHistoryLimit, TimeSpan ManualReceiptRetention);

public static partial class PostgresScheduleRegistration
{
    /// <summary>Registers an explicit hosted archive sweep against the existing protected PostgreSQL journal.</summary>
    /// <param name="services">The local host's service collection.</param>
    /// <param name="policies">The exact, separately approved schedule scopes and their policies.</param>
    /// <param name="sweepInterval">The interval between passes over the configured scopes.</param>
    /// <param name="batchSize">The maximum newly archived receipts per scope and pass, from 1 to 100.</param>
    /// <remarks>The caller authorizes each scope and upgrades all journal readers before enabling automatic archival.
    /// The journal requires its independent recovery session and keeps the original occurrence and work markers.</remarks>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostPostgresScheduleRetention(this IServiceCollection services,
        IEnumerable<PostgresScheduleRetentionPolicy> policies, TimeSpan sweepInterval, int batchSize = 32)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(policies);
        ArgumentOutOfRangeException.ThrowIfLessThan(sweepInterval, TimeSpan.FromMilliseconds(1));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(sweepInterval, TimeSpan.FromMilliseconds(uint.MaxValue - 1));
        ArgumentOutOfRangeException.ThrowIfLessThan(batchSize, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(batchSize, 100);
        var configured = policies.ToArray();
        if (configured.Length == 0 || configured.Any(policy => policy?.Scope is null) ||
            configured.Select(policy => policy.Scope).Distinct().Count() != configured.Length)
        {
            throw new ArgumentException("Schedule retention requires distinct, explicitly authorized scopes.", nameof(policies));
        }

        foreach (var policy in configured)
        {
            ArgumentNullException.ThrowIfNull(policy.Scope.Key);
            ScheduleDeliveryRules.ValidateSchedulePage(policy.Scope.Service, policy.Scope.Tenant, policy.Scope.Key, batchSize);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(policy.AutomaticHistoryLimit);
            ArgumentOutOfRangeException.ThrowIfLessThan(policy.ManualReceiptRetention, TimeSpan.FromMicroseconds(1));
        }

        if (services.Any(descriptor => descriptor.ServiceType == typeof(RetentionSettings)))
        {
            throw new InvalidOperationException("Register exactly one set of schedule retention policies.");
        }

        var settings = new RetentionSettings(Array.AsReadOnly(configured), sweepInterval, batchSize);
        Hosting.OnDemandHostingRegistration.RequireResident(services,
            "Automatic schedule retention needs a resident host. Run archive sweeps separately from the on-demand deployment.");
        services.AddSingleton(settings);
        services.AddHostedService(ServiceFactory.Bind(settings, static (provider, settings) =>
        {
            var journal = provider.GetRequiredService<PostgresWorkflowScheduleJournal>();
            var session = provider.GetService<RecoveryRuntimeSession>();
            if (session is null || !journal.UsesRecoverySession(session))
            {
                throw new InvalidOperationException("Hosted schedule retention requires the journal's independent recovery session.");
            }

            return new ScheduleRetentionHost(journal, settings,
                provider.GetService<TimeProvider>() ?? TimeProvider.System,
                provider.GetRequiredService<ILogger<ScheduleRetentionHost>>());
        }));
        return services;
    }

    private sealed record RetentionSettings(IReadOnlyList<PostgresScheduleRetentionPolicy> Policies, TimeSpan Interval, int BatchSize);

    private sealed partial class ScheduleRetentionHost(PostgresWorkflowScheduleJournal journal,
        RetentionSettings settings, TimeProvider clock, ILogger<ScheduleRetentionHost> logger) : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            using var timer = new PeriodicTimer(settings.Interval, clock);
            do
            {
                foreach (var policy in settings.Policies)
                {
                    await this.SweepPolicySafeAsync(policy, stoppingToken);
                }
            }
            while (await timer.WaitForNextTickAsync(stoppingToken));
        }

        private async Task SweepPolicySafeAsync(PostgresScheduleRetentionPolicy policy, CancellationToken stoppingToken)
        {
            try
            {
                await journal.SweepRetentionAsync(policy, settings.BatchSize, stoppingToken);
            }
            catch (Exception error) when (!stoppingToken.IsCancellationRequested)
            {
                LogRetentionRetry(logger, error.GetType().Name);
            }
        }

        [LoggerMessage(Level = LogLevel.Warning, Message = "The schedule retention sweep will retry after {ErrorType}")]
        private static partial void LogRetentionRetry(ILogger logger, string errorType);
    }
}
