// =============================================================================
// <copyright file="QuartzWakeTests.Registration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

using Npgsql;
using Quartz;

using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

using Wolverine;

namespace Bifrost.Quartz.Tests;

public sealed partial class QuartzWakeTests
{
    private static readonly JobKey WakeJob = new("reconcile", "bifrost-workflow-wake");

    private static readonly TriggerKey PollTrigger = new("poll", "bifrost-workflow-wake");

    /// <summary>A data source factory supplies every Quartz connection, so the host sets no connection string.</summary>
    /// <returns>A task that completes after the wake claims a due occurrence.</returns>
    [Test]
    [QuartzWakeTests.QuartzPostgresRequired]
    public async Task FactoryWithoutConnectionStringWakesTheJournal()
    {
        using var time = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var source = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync(time.Token);
        var due = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
        var scope = new ScheduleScope($"quartz-{Guid.NewGuid():N}", "tenant", "report");
        await journal.RegisterAsync(new WorkflowSchedule(scope,
            new("report", 1, new("report", 1), CadenceDefinition.Once(due), "UTC", MissedOccurrencePolicy.Coalesce, null,
                new("report.request", [PlatformSchemas.Occurrence], "report.input")),
            new('a', 64), due.AddHours(-1), TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(10)), time.Token);
        var options = new QuartzWakeOptions
        {
            Service = scope.Service,
            DataSourceFactory = _ => source,
            ProvisionQuartzSchema = true,
            WakeInterval = TimeSpan.FromMilliseconds(100),
            IdleWaitTime = TimeSpan.FromSeconds(1),
            CalendarClock = new FakeTimeProvider(due),
        };

        var host = CreateHost(journal, options);
        await using var owner = (IAsyncDisposable)host;
        await host.StartAsync(time.Token);
        var claim = await WaitForClaimAsync(journal, scope.Service, due, time.Token);
        await Assert.That(claim.Occurrence.NominalAt).IsEqualTo(due);
        await host.StopAsync(time.Token);
    }

    /// <summary>Without a data source factory, the connection string stays required, also when Bifrost builds the data source.</summary>
    /// <param name="configure">Whether the host sets a data source callback.</param>
    /// <returns>A task that completes after the registration is refused.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ConnectionStringIsRequiredWithoutAFactory(bool configure)
    {
        var services = new ServiceCollection();
        services.AddSingleton<IWorkflowScheduleJournal>(new InMemoryWorkflowScheduleJournal());
        await Assert.That(() => services.AddBifrostQuartzWake(options =>
        {
            options.Service = "no-connection";
            options.ConfigureDataSource = configure ? (_, _) => { } : null;
        })).Throws<ArgumentException>();
    }

    /// <summary>A host with another wake interval reschedules the stored poll trigger and starts.</summary>
    /// <returns>A task that completes after the second host starts with its own interval.</returns>
    [Test]
    [QuartzWakeTests.QuartzPostgresRequired]
    public async Task ChangedWakeIntervalReschedulesTheStoredPoll()
    {
        using var time = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var source = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync(time.Token);
        var options = new QuartzWakeOptions
        {
            Service = $"quartz-{Guid.NewGuid():N}",
            ConnectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!,
            ProvisionQuartzSchema = true,
            WakeInterval = TimeSpan.FromSeconds(10),
        };

        var first = CreateHost(journal, options);
        await using (var firstOwner = (IAsyncDisposable)first)
        {
            await first.StartAsync(time.Token);
            await first.StopAsync(time.Token);
        }

        options.WakeInterval = TimeSpan.FromSeconds(2);
        var second = CreateHost(journal, options);
        await using var secondOwner = (IAsyncDisposable)second;
        await second.StartAsync(time.Token);
        var scheduler = await second.Services.GetRequiredService<ISchedulerFactory>().GetScheduler(time.Token);
        var installed = (ISimpleTrigger?)await scheduler.GetTrigger(PollTrigger, time.Token);
        await Assert.That(installed!.RepeatInterval).IsEqualTo(TimeSpan.FromSeconds(2));
        await second.StopAsync(time.Token);
    }

    /// <summary>A stored poll trigger that is not this service's simple wake trigger still stops the host.</summary>
    /// <returns>A task that completes after the second host is refused.</returns>
    [Test]
    [QuartzWakeTests.QuartzPostgresRequired]
    public async Task ForeignPollTriggerStillStopsTheHost()
    {
        using var time = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var source = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync(time.Token);
        var options = new QuartzWakeOptions
        {
            Service = $"quartz-{Guid.NewGuid():N}",
            ConnectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!,
            ProvisionQuartzSchema = true,
        };

        var first = CreateHost(journal, options);
        await using (var firstOwner = (IAsyncDisposable)first)
        {
            await first.StartAsync(time.Token);
            var scheduler = await first.Services.GetRequiredService<ISchedulerFactory>().GetScheduler(time.Token);
            var cron = TriggerBuilder.Create().WithIdentity(PollTrigger).ForJob(WakeJob).WithCronSchedule("0 0 * * * ?").Build();
            await scheduler.RescheduleJob(PollTrigger, cron, time.Token);
            await first.StopAsync(time.Token);
        }

        var second = CreateHost(journal, options);
        await using var secondOwner = (IAsyncDisposable)second;
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => second.StartAsync(time.Token));
        await Assert.That(error!.Message.Contains("installed Quartz poll differs", StringComparison.Ordinal)).IsTrue();
    }

    /// <summary>
    /// The workflow storage migration creates the schema of a provisioned Quartz table prefix, so the scheduler starts on a
    /// schema no host code created. Without provisioning, it creates nothing for Quartz.
    /// </summary>
    /// <param name="provision">Whether Quartz provisions its tables.</param>
    /// <returns>A task that completes after the migration and, with provisioning, the host start.</returns>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    [QuartzWakeTests.QuartzPostgresRequired]
    public async Task StorageMigrationCreatesTheProvisionedQuartzSchema(bool provision)
    {
        using var time = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var connectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string suffix = Guid.NewGuid().ToString("N");
        string schema = "quartz_" + suffix;
        string service = "quartz-" + suffix;
        var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
        {
            options.Discovery.DisableConventionalDiscovery();
            options.UseBifrostWorkflowPostgresql(connectionString, new DurableWorkflowSchemas
            {
                Documents = "qm_" + suffix + "_doc", Messages = "qm_" + suffix + "_msg", Queues = "qm_" + suffix + "_queue",
            });
            options.Services.AddBifrostPostgresSchedules();
            options.Services.AddBifrostQuartzWake(wake =>
            {
                wake.Service = service;
                wake.ConnectionString = connectionString;
                wake.TablePrefix = schema + ".qrtz_";
                wake.ProvisionQuartzSchema = provision;
            });
        }).Build();
        await using var owner = (IAsyncDisposable)host;
        await host.Services.MigrateBifrostWorkflowStorageAsync(time.Token);
        await host.Services.MigrateBifrostWorkflowStorageAsync(time.Token);

        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(time.Token);
            await using var exists = new NpgsqlCommand("SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)", connection);
            exists.Parameters.AddWithValue(schema);
            await Assert.That((bool)(await exists.ExecuteScalarAsync(time.Token))!).IsEqualTo(provision);
        }

        if (provision)
        {
            await host.StartAsync(time.Token);
            var scheduler = await host.Services.GetRequiredService<ISchedulerFactory>().GetScheduler(time.Token);
            await Assert.That(await scheduler.GetJobDetail(WakeJob, time.Token)).IsNotNull();
            await host.StopAsync(time.Token);
        }
    }
}
