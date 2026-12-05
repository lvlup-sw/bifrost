using System.Security.Cryptography;
using System.Text;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Npgsql;
using Quartz;
using Quartz.Configuration;

using Strategos.Durable.Workflow.Recovery;
using Strategos.Durable.Workflow.Scheduling;
using Strategos.Execution.Scheduling;
using Strategos.Services;
using Strategos.Services.Scheduling;

namespace Strategos.Quartz;

/// <summary>Configuration for the bounded, persistent Quartz wake job.</summary>
/// <param name="service">The compiled schedule service key.</param>
/// <param name="connectionString">The Quartz PostgreSQL connection.</param>
public sealed class QuartzWakeOptions(string service, string connectionString)
{
    /// <summary>Gets the service whose journal receives wakes.</summary>
    public string Service { get; } = service;

    /// <summary>Gets the PostgreSQL connection used by Quartz.</summary>
    public string ConnectionString { get; } = connectionString;

    /// <summary>Gets the real-time wake interval.</summary>
    public TimeSpan WakeInterval { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>Gets the scheduler idle wait period.</summary>
    public TimeSpan IdleWaitTime { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>Gets the maximum schedule count per bounded wake.</summary>
    public int WakeLimit { get; init; } = 100;

    /// <summary>Gets the Quartz SQL table prefix.</summary>
    public string TablePrefix { get; init; } = "qrtz_";

    /// <summary>Gets the explicit calendar clock. Quartz itself always wakes in real time.</summary>
    public TimeProvider? CalendarClock { get; init; }

    /// <summary>Gets whether Quartz can provision missing tables.</summary>
    public bool ProvisionQuartzSchema { get; init; }

    /// <summary>Gets whether the persistent store is enrolled in the PostgreSQL recovery epoch fence.</summary>
    public bool UseRecoveryFence { get; init; }

    internal string SchedulerName =>
        "strategos-schedule-" + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(this.Service)));
}

/// <summary>Registers Quartz as a wake source for the shared schedule journal.</summary>
public static class QuartzWakeRegistration
{
    /// <summary>Registers one clustered polling job for a previously configured schedule journal.</summary>
    public static IServiceCollection AddStrategosQuartzWake(this IServiceCollection services, QuartzWakeOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);
        _ = new OperationKey(options.Service);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.ConnectionString);
        ArgumentOutOfRangeException.ThrowIfLessThan(options.WakeInterval, TimeSpan.FromMilliseconds(10));
        ArgumentOutOfRangeException.ThrowIfLessThan(options.IdleWaitTime, TimeSpan.FromSeconds(1));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.WakeLimit);
        if (!ValidPrefix(options.TablePrefix))
        {
            throw new ArgumentException("Use qrtz_ or a lowercase PostgreSQL schema followed by .qrtz_.", nameof(options));
        }

        if (options.UseRecoveryFence)
        {
            _ = PostgresQuartzRecoveryFence.RequireSchema(options.TablePrefix);
            if (options.ProvisionQuartzSchema)
            {
                throw new ArgumentException("An operator must provision the recovery-protected Quartz schema before startup.", nameof(options));
            }
        }

        if (services.Count(descriptor => descriptor.ServiceType == typeof(IWorkflowScheduleJournal)) != 1 ||
            services.Any(descriptor => descriptor.ServiceType == typeof(QuartzWakeOptions)))
        {
            throw new InvalidOperationException("Register a schedule journal and one Quartz wake configuration.");
        }

        var instanceId = Guid.NewGuid().ToString("N");
        services.AddQuartz(builder =>
        {
            builder.UseTimeProvider(TimeProvider.System);
            builder.ConfigureScheduler(scheduler =>
            {
                scheduler.InstanceName = options.SchedulerName;
                scheduler.InstanceId = instanceId;
                scheduler.ShutdownJobInterruption = ShutdownJobInterruption.WhenWaitingForJobs;
                scheduler.IdleWaitTime = options.IdleWaitTime;
            });
            builder.UsePersistentStore(store =>
            {
                store.UsePostgres(NpgsqlFactory.Instance, options.ConnectionString);
                store.UseClustering(cluster =>
                {
                    cluster.CheckinInterval = TimeSpan.FromSeconds(8);
                    cluster.CheckinMisfireThreshold = TimeSpan.FromSeconds(30);
                });
                store.ConfigureStore(configuration =>
                {
                    configuration.TablePrefix = options.TablePrefix;
                    configuration.StoreJobDataAsStrings = true;
                    configuration.RecoverFiringsCancelledByShutdown = true;
                    configuration.SchemaProvisioning = options.ProvisionQuartzSchema
                        ? SchemaProvisioning.CreateIfMissing : SchemaProvisioning.Validate;
                });
            });
        });

        services.AddSingleton(options);
        services.AddSingleton(provider => new WorkflowQuartzClock(new WorkflowScheduleRunner(
            provider.GetRequiredService<IWorkflowScheduleJournal>(),
            options.CalendarClock ?? provider.GetService<TimeProvider>())));
        services.AddTransient<WorkflowQuartzWakeJob>();
        services.AddHostedService<WorkflowQuartzPollRegistration>();
        services.AddQuartzHostedService(static hosted =>
        {
            hosted.AutoStart = true;
            hosted.WaitForJobsToComplete = true;
        });
        return services;
    }

    internal static bool ValidPrefix(string value)
    {
        if (value == "qrtz_")
        {
            return true;
        }

        var split = value.Split('.');
        return split.Length == 2 && split[1] == "qrtz_" && split[0].Length is >= 1 and <= 63 &&
            char.IsAsciiLetterLower(split[0][0]) &&
            split[0].All(character => char.IsAsciiLetterLower(character) || char.IsAsciiDigit(character) || character == '_');
    }

    private sealed record WorkflowQuartzClock(WorkflowScheduleRunner Runner);

    [DisallowConcurrentExecution]
    private sealed class WorkflowQuartzWakeJob(WorkflowQuartzClock clock, QuartzWakeOptions options) : IJob
    {
        public async ValueTask Execute(IJobExecutionContext context, CancellationToken cancellationToken) =>
            _ = await clock.Runner.WakeDueAsync(options.Service, options.WakeLimit, cancellationToken).ConfigureAwait(false);
    }

    private sealed class WorkflowQuartzPollRegistration(
        ISchedulerFactory factory, QuartzWakeOptions options, IWorkflowScheduleJournal journal,
        RecoveryRuntimeSession? recovery = null) : IHostedLifecycleService
    {
        public async Task StartingAsync(CancellationToken cancellationToken)
        {
            if (options.UseRecoveryFence != (recovery is not null))
            {
                throw new InvalidOperationException("A recovery-protected host requires an epoch-aware Quartz relay.");
            }

            if (journal is not PostgresWorkflowScheduleJournal postgres)
            {
                throw new InvalidOperationException("Clustered Quartz wakeups require the shared PostgreSQL schedule journal.");
            }

            if (!postgres.UsesRecoverySession(recovery))
            {
                throw new RecoveryGateException("Quartz and the schedule journal must share the issued recovery session.");
            }

            if (recovery is not null)
            {
                await PostgresQuartzRecoveryFence.VerifyAsync(options, recovery, cancellationToken).ConfigureAwait(false);
            }
        }

        public async Task StartAsync(CancellationToken cancellationToken)
        {
            var scheduler = await factory.GetScheduler(cancellationToken).ConfigureAwait(false);
            var jobKey = new JobKey("reconcile", "strategos-workflow-wake");
            var job = JobBuilder.Create<WorkflowQuartzWakeJob>().WithIdentity(jobKey).StoreDurably().Build();
            try
            {
                await scheduler.AddJob(job, cancellationToken: cancellationToken).ConfigureAwait(false);
            }
            catch (ObjectAlreadyExistsException)
            {
                var installed = await scheduler.GetJobDetail(jobKey, cancellationToken).ConfigureAwait(false);
                if (installed?.JobType != typeof(WorkflowQuartzWakeJob))
                {
                    throw new InvalidOperationException("The installed Quartz job conflicts with this service's wake job.");
                }
            }

            var triggerKey = new TriggerKey("poll", jobKey.Group);
            var expected = TriggerBuilder.Create()
                .WithIdentity(triggerKey).ForJob(jobKey).StartNow()
                .WithSimpleSchedule(schedule => schedule.WithInterval(options.WakeInterval).RepeatForever()
                    .WithMisfireInstruction(SimpleTriggerMisfireInstruction.NowWithExistingCount))
                .Build();
            try
            {
                await scheduler.ScheduleJob(expected, cancellationToken: cancellationToken).ConfigureAwait(false);
            }
            catch (ObjectAlreadyExistsException)
            {
                if (await scheduler.GetTrigger(triggerKey, cancellationToken).ConfigureAwait(false) is not ISimpleTrigger installed ||
                    !installed.JobKey.Equals(jobKey) || installed.RepeatInterval != options.WakeInterval ||
                    installed.RepeatCount != ((ISimpleTrigger)expected).RepeatCount ||
                    installed.MisfireInstruction != ((ISimpleTrigger)expected).MisfireInstruction)
                {
                    throw new InvalidOperationException("The installed Quartz poll differs from this service's wake settings.");
                }
            }
        }

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
