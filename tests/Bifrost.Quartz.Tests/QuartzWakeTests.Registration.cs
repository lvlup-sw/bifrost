// =============================================================================
// <copyright file="QuartzWakeTests.Registration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Microsoft.Extensions.Options;

using Npgsql;
using Quartz;

using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Quartz.Tests;

public sealed partial class QuartzWakeTests
{
    private static readonly JobKey WakeJob = new("reconcile", "bifrost-workflow-wake");

    private static readonly TriggerKey PollTrigger = new("poll", "bifrost-workflow-wake");

    /// <summary>A Quartz poll trigger would have no scheduler to fire it after a shutdown.</summary>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task QuartzPollAndSuspensionCannotShareAHost(bool controllerFirst)
    {
        var services = new ServiceCollection();
        services.AddSingleton<IWorkflowScheduleJournal>(new InMemoryWorkflowScheduleJournal());
        if (controllerFirst) services.AddSingleton<IWorkflowHostController>(_ => throw new InvalidOperationException());
        services.AddBifrostQuartzWake(options =>
        {
            options.Service = "scheduled";
            options.ConnectionString = "Host=127.0.0.1";
        });
        if (!controllerFirst) services.AddSingleton<IWorkflowHostController>(_ => throw new InvalidOperationException());
        await using var provider = services.BuildServiceProvider();
        await Assert.That(() => provider.GetRequiredService<IOptions<OnDemandHostingOptions>>().Value)
            .Throws<OptionsValidationException>();
    }

    /// <summary>Two PostgreSQL journals catch up the same missed calendar across the 64-schedule batch boundary.</summary>
    /// <returns>A task that completes after both sets of occurrence IDs and deadlines have been checked.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [QuartzPasswordAuthentication.Required]
    public async Task ClusteredPollAndPrimaryWakeAgreeAfterFiveMissedTicks(bool primaryFirst)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var token = timeout.Token;
        const string Service = "catchup";
        const int Limit = 64;
        var anchor = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
        var sample = anchor.AddSeconds(5);
        var expected = new Dictionary<string, DateTimeOffset>(StringComparer.Ordinal);
        var inputs = new List<WorkflowSchedule>();
        for (var tenant = 0; tenant < 22; tenant++)
        {
            Add(tenant, MissedOccurrencePolicy.Skip, [5]);
            Add(tenant, MissedOccurrencePolicy.Coalesce, [4, 5]);
            Add(tenant, MissedOccurrencePolicy.Replay, [1, 2, 5]);
        }

        await CatchUpAsync(primaryFirst);
        await CatchUpAsync(!primaryFirst);

        void Add(int tenant, MissedOccurrencePolicy policy, int[] ticks)
        {
            var scope = new ScheduleScope(Service, $"tenant-{tenant}-{policy}", "report");
            inputs.Add(new WorkflowSchedule(scope,
                new("report", 1, new("report", 1), CadenceDefinition.Every(TimeSpan.FromSeconds(1)), "UTC", policy,
                    policy == MissedOccurrencePolicy.Replay ? 2 : null, new("report.request", [PlatformSchemas.Occurrence], "report.input")),
                new('a', 64), anchor, TimeSpan.Zero, TimeSpan.FromMinutes(10)));
            foreach (int tick in ticks)
            {
                var nominal = anchor.AddSeconds(tick);
                expected.Add(ScheduleOccurrenceCalculator.OccurrenceId(scope, 1, nominal), nominal);
            }
        }

        async Task CatchUpAsync(bool primary)
        {
            await using var database = await QuartzPasswordAuthentication.CreateDatabaseAsync(token);
            var connection = new NpgsqlConnectionStringBuilder(database.ConnectionString) { Pooling = true };
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection.ConnectionString);
            var journal = new PostgresWorkflowScheduleJournal(source);
            await journal.InitializeAsync(token);
            foreach (var schedule in inputs) await journal.RegisterAsync(schedule, token);
            var clock = new FakeTimeProvider(anchor);
            var runner = new WorkflowScheduleRunner(journal, clock);
            var interval = TimeSpan.FromMilliseconds(100);
            TimeSpan elapsed;
            if (primary)
            {
                var timer = Stopwatch.StartNew();
                clock.SetUtcNow(sample);
                int first = await runner.WakeDueAsync(Service, Limit, token);
                int backlog = (await journal.ReadDueAsync(Service, sample, Limit, token)).Count;
                await Task.Delay(interval, TimeProvider.System, token);
                int second = await runner.WakeDueAsync(Service, Limit, token);
                elapsed = timer.Elapsed;
                await Assert.That(backlog).IsEqualTo(2);
                await Assert.That(first + second).IsEqualTo(expected.Count);
            }
            else
            {
                var host = CreateHost(journal, new QuartzWakeOptions
                {
                    Service = Service,
                    DataSourceFactory = _ => source,
                    ProvisionQuartzSchema = true,
                    WakeInterval = interval,
                    IdleWaitTime = TimeSpan.FromSeconds(1),
                    CalendarClock = clock,
                    WakeLimit = Limit,
                });
                await using var owner = (IAsyncDisposable)host;
                await host.StartAsync(token);
                var timer = Stopwatch.StartNew();
                clock.SetUtcNow(sample);
                await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                    async ct => (await journal.ReadDueAsync(Service, sample, 1, ct)).Count == 0,
                    TimeSpan.FromSeconds(60),
                    token);
                elapsed = timer.Elapsed;
                await host.StopAsync(token);
            }

            await Assert.That(await runner.WakeDueAsync(Service, Limit, token)).IsEqualTo(0);
            var remaining = new Dictionary<string, DateTimeOffset>(expected, StringComparer.Ordinal);
            while (await journal.ClaimAsync(Service, sample, TimeSpan.FromSeconds(30), token) is { } claim)
            {
                await Assert.That(remaining.Remove(claim.Occurrence.Id, out var nominal)).IsTrue();
                await Assert.That(claim.Occurrence.NominalAt).IsEqualTo(nominal);
                await Assert.That(claim.Occurrence.AdmissionDeadline).IsEqualTo(sample.AddMinutes(10));
                await Assert.That(await journal.SettleAsync(claim, ScheduleSettlement.Delivered, sample, cancellationToken: token)).IsTrue();
            }

            await Assert.That(remaining).IsEmpty();
            Console.WriteLine(FormattableString.Invariant(
                $"Calendar primary={primary} first={primaryFirst} schedules={inputs.Count} occurrences={expected.Count} elapsed_ms={elapsed.TotalMilliseconds:F3}"));
        }
    }

    /// <summary>A data source factory supplies every Quartz connection, so the host sets no connection string.</summary>
    /// <returns>A task that completes after the wake claims a due occurrence.</returns>
    [Test]
    [QuartzWakeTests.QuartzPostgresRequired]
    public async Task FactoryWithoutConnectionStringWakesTheJournal()
    {
        using var time = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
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
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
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
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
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
        var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).ConfigureServices(services =>
        {
            services.AddBifrostWorkflowPostgresql(connectionString, new DurableWorkflowSchemas
            {
                Documents = "qm_" + suffix + "_doc", Messages = "qm_" + suffix + "_msg", Queues = "qm_" + suffix + "_queue",
            });
            services.AddBifrostPostgresSchedules();
            services.AddBifrostQuartzWake(wake =>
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

        await using (var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString, time.Token))
        {
            var connection = connectionScope.Connection;
            await using var exists = new NpgsqlCommand("SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)", connection);
            PgParamBuilder.For(exists.Parameters).Text(schema);
            await Assert.That((bool)(await exists.ExecuteScalarAsync(time.Token))!).IsEqualTo(provision);
        }

        if (!provision)
        {
            return;
        }

        await host.StartAsync(time.Token);
        var scheduler = await host.Services.GetRequiredService<ISchedulerFactory>().GetScheduler(time.Token);
        await Assert.That(await scheduler.GetJobDetail(WakeJob, time.Token)).IsNotNull();
        await host.StopAsync(time.Token);
    }
}
