using System.Security.Cryptography;
using System.Text;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Npgsql;
using Quartz;
using Quartz.Configuration;

using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Quartz;

/// <summary>Configuration for the bounded, persistent Quartz wake job.</summary>
public sealed class QuartzWakeOptions
{
    /// <summary>Gets or sets the compiled schedule service key whose journal receives wakes. Required.</summary>
    public string Service { get; set; } = string.Empty;

    /// <summary>Gets or sets the PostgreSQL connection used by Quartz. Required unless <see cref="DataSourceFactory"/> is set.</summary>
    /// <remarks>
    /// With <see cref="ConfigureDataSource"/>, leave out the credential the callback supplies. With
    /// <see cref="DataSourceFactory"/>, leave it empty: the factory's data source supplies every connection.
    /// </remarks>
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>Gets or sets a callback that configures the data source Bifrost builds from <see cref="ConnectionString"/>.</summary>
    /// <remarks>
    /// This follows Npgsql's <c>AddNpgsqlDataSource(connectionString, dataSourceBuilderAction)</c>. Use it when the connection
    /// string cannot hold the credential, such as a Microsoft Entra or managed-identity token refreshed with
    /// <c>UsePeriodicPasswordProvider</c>. Quartz and the recovery fence then open every connection from that data source,
    /// and the host disposes it. Set at most one of this and <see cref="DataSourceFactory"/>.
    /// </remarks>
    public Action<IServiceProvider, NpgsqlDataSourceBuilder>? ConfigureDataSource { get; set; }

    /// <summary>Gets or sets a factory that returns a data source built elsewhere, such as one registered by Aspire.</summary>
    /// <remarks>
    /// The factory runs once, when the scheduler first needs a connection. Bifrost does not dispose its result.
    /// Set at most one of this and <see cref="ConfigureDataSource"/>.
    /// </remarks>
    public Func<IServiceProvider, NpgsqlDataSource>? DataSourceFactory { get; set; }

    /// <summary>Gets or sets the real-time wake interval.</summary>
    /// <remarks>
    /// A host that starts with another interval than the stored poll trigger reschedules that trigger. In a cluster, the
    /// last host to start sets the interval.
    /// </remarks>
    public TimeSpan WakeInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Gets or sets the scheduler idle wait period.</summary>
    public TimeSpan IdleWaitTime { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Gets or sets the maximum schedule count per bounded wake.</summary>
    public int WakeLimit { get; set; } = 100;

    /// <summary>Gets or sets the Quartz SQL table prefix.</summary>
    public string TablePrefix { get; set; } = "qrtz_";

    /// <summary>Gets or sets the explicit calendar clock. Quartz itself always wakes in real time.</summary>
    public TimeProvider? CalendarClock { get; set; }

    /// <summary>Gets or sets whether Quartz can provision missing tables.</summary>
    /// <remarks>
    /// When it is set and <see cref="TablePrefix"/> names a schema, <c>MigrateBifrostWorkflowStorageAsync</c> creates that
    /// schema. Quartz creates its tables when the scheduler starts.
    /// </remarks>
    public bool ProvisionQuartzSchema { get; set; }

    /// <summary>Gets or sets whether the persistent store is enrolled in the PostgreSQL recovery epoch fence.</summary>
    public bool UseRecoveryFence { get; set; }

    internal bool UsesDataSource => this.ConfigureDataSource is not null || this.DataSourceFactory is not null;

    /// <summary>
    /// Quartz's PostgreSQL store refuses an empty connection string, even when a connection provider opens every
    /// connection. A factory host with no connection string gives Quartz this placeholder, which never connects.
    /// </summary>
    internal string QuartzConnectionString =>
        string.IsNullOrWhiteSpace(this.ConnectionString) && this.DataSourceFactory is not null
            ? "Host=bifrost-quartz-data-source-factory" : this.ConnectionString;

    internal string SchedulerName =>
        "bifrost-schedule-" + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(this.Service)));
}

/// <summary>Registers Quartz as a wake source for the shared schedule journal.</summary>
public static class QuartzWakeRegistration
{
    /// <summary>Registers one clustered polling job for a previously configured schedule journal.</summary>
    /// <param name="services">The host's service collection.</param>
    /// <param name="configure">Sets the wake options. The options are validated when this method runs.</param>
    /// <returns>The same <paramref name="services"/>, for chaining.</returns>
    public static IServiceCollection AddBifrostQuartzWake(this IServiceCollection services, Action<QuartzWakeOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);
        var options = new QuartzWakeOptions();
        configure(options);
        _ = new OperationKey(options.Service);
        if (options.DataSourceFactory is null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(options.ConnectionString);
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(options.WakeInterval, TimeSpan.FromMilliseconds(10));
        ArgumentOutOfRangeException.ThrowIfLessThan(options.IdleWaitTime, TimeSpan.FromSeconds(1));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.WakeLimit);
        if (options.ConfigureDataSource is not null && options.DataSourceFactory is not null)
        {
            throw new ArgumentException("Set either ConfigureDataSource or DataSourceFactory, not both.", nameof(configure));
        }

        if (!ValidPrefix(options.TablePrefix))
        {
            throw new ArgumentException("Use qrtz_ or a lowercase PostgreSQL schema followed by .qrtz_.", nameof(configure));
        }

        if (options.UseRecoveryFence)
        {
            _ = PostgresQuartzRecoveryFence.RequireSchema(options.TablePrefix);
            if (options.ProvisionQuartzSchema)
            {
                throw new ArgumentException("An operator must provision the recovery-protected Quartz schema before startup.", nameof(configure));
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
                store.UsePostgres(NpgsqlFactory.Instance, options.QuartzConnectionString);
                if (options.UsesDataSource)
                {
                    store.UseConnectionProvider(provider => new QuartzDataSourceProvider(
                        provider.GetRequiredService<QuartzWakeDataSource>().Value));
                }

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
        if (options.UsesDataSource)
        {
            services.AddSingleton(provider => QuartzWakeDataSource.Create(options, provider));
        }

        if (options.ProvisionQuartzSchema && QuartzStorageMigration.Schema(options.TablePrefix) is not null)
        {
            services.AddSingleton<IDurableStorageMigration, QuartzStorageMigration>();
        }

        services.AddSingleton(provider => new WorkflowQuartzClock(new WorkflowScheduleRunner(
            provider.GetRequiredService<IWorkflowScheduleJournal>(),
            options.CalendarClock ?? provider.GetService<TimeProvider>())));
        services.AddTransient<WorkflowQuartzWakeJob>();
        Bifrost.Durable.Hosting.OnDemandHostingRegistration.RequireResident(services,
            "Quartz wake needs a resident scheduler. Use the PostgreSQL journal directly for on-demand reconciliation.");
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
            _ = await clock.Runner.WakeDueAsync(options.Service, options.WakeLimit, cancellationToken);
    }

    private sealed class WorkflowQuartzPollRegistration(
        ISchedulerFactory factory, QuartzWakeOptions options, IWorkflowScheduleJournal journal,
        RecoveryRuntimeSession? recovery = null, QuartzWakeDataSource? dataSource = null) : IHostedLifecycleService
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
                await PostgresQuartzRecoveryFence.VerifyAsync(options, recovery, dataSource?.Value, cancellationToken);
            }
        }

        public async Task StartAsync(CancellationToken cancellationToken)
        {
            var scheduler = await factory.GetScheduler(cancellationToken);
            var jobKey = new JobKey("reconcile", "bifrost-workflow-wake");
            var job = JobBuilder.Create<WorkflowQuartzWakeJob>().WithIdentity(jobKey).StoreDurably().Build();
            try
            {
                await scheduler.AddJob(job, cancellationToken: cancellationToken);
            }
            catch (ObjectAlreadyExistsException)
            {
                var installed = await scheduler.GetJobDetail(jobKey, cancellationToken);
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
                await scheduler.ScheduleJob(expected, cancellationToken: cancellationToken);
            }
            catch (ObjectAlreadyExistsException)
            {
                if (await scheduler.GetTrigger(triggerKey, cancellationToken) is not ISimpleTrigger installed ||
                    !installed.JobKey.Equals(jobKey) ||
                    installed.RepeatCount != ((ISimpleTrigger)expected).RepeatCount ||
                    installed.MisfireInstruction != ((ISimpleTrigger)expected).MisfireInstruction)
                {
                    throw new InvalidOperationException("The installed Quartz poll differs from this service's wake settings.");
                }

                if (installed.RepeatInterval != options.WakeInterval)
                {
                    _ = await scheduler.RescheduleJob(triggerKey, expected, cancellationToken);
                }
            }
        }

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
