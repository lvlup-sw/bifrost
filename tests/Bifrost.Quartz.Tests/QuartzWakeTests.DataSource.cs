// =============================================================================
// <copyright file="QuartzWakeTests.DataSource.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;

using Npgsql;
using Quartz;

using Bifrost.Durable.Workflow.Scheduling;

namespace Bifrost.Quartz.Tests;

public sealed partial class QuartzWakeTests
{
    /// <summary>
    /// A clustered scheduler signs in through the data source callback when the connection string holds no password.
    /// It runs on the password-authenticated fixture, which refuses a passwordless login, so the callback's password
    /// must be read for the scheduler to start.
    /// </summary>
    /// <returns>A task that completes after the scheduler starts on the data source.</returns>
    [Test]
    [QuartzPasswordAuthentication.Required]
    public async Task ClusteredPollSignsInThroughTheConfiguredDataSource()
    {
        using var time = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        await using var database = await QuartzPasswordAuthentication.CreateDatabaseAsync(time.Token);
        await Assert.That(await QuartzPasswordAuthentication.RefusesWithoutPasswordAsync(database.ConnectionString, time.Token)).IsTrue()
            .Because("the fixture must require a password, or the data source callback is never proven to sign in");
        var settings = new NpgsqlConnectionStringBuilder(database.ConnectionString);
        var password = settings.Password!;
        settings.Password = null;
        var passwordReads = 0;
        var configured = 0;
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var options = new QuartzWakeOptions
        {
            Service = $"quartz-{Guid.NewGuid():N}",
            ConnectionString = settings.ConnectionString,
            ProvisionQuartzSchema = true,
            ConfigureDataSource = (_, builder) =>
            {
                Interlocked.Increment(ref configured);
                builder.UsePasswordProvider(
                    _ => password,
                    (_, _) =>
                    {
                        Interlocked.Increment(ref passwordReads);
                        return ValueTask.FromResult(password);
                    });
            },
        };

        var host = CreateHost(journal, options);
        await using var owner = (IAsyncDisposable)host;
        await host.StartAsync(time.Token);
        var scheduler = await host.Services.GetRequiredService<ISchedulerFactory>().GetScheduler(time.Token);

        await Assert.That((await scheduler.GetMetadata(time.Token)).JobStoreClustered).IsTrue();
        await Assert.That(await scheduler.GetJobDetail(new JobKey("reconcile", "bifrost-workflow-wake"), time.Token)).IsNotNull();
        await Assert.That(Volatile.Read(ref configured)).IsGreaterThan(0);
        await Assert.That(Volatile.Read(ref passwordReads)).IsGreaterThan(0);

        await host.StopAsync(time.Token);
    }

    /// <summary>A host cannot both build a data source and take one from a factory.</summary>
    /// <returns>A task that completes after the registration is refused.</returns>
    [Test]
    public async Task WakeOptionsRefuseTwoDataSources()
    {
        var options = new QuartzWakeOptions
        {
            Service = "both",
            ConnectionString = "Host=127.0.0.1;Database=unused",
            ConfigureDataSource = (_, _) => { },
            DataSourceFactory = _ => BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=127.0.0.1;Database=unused"),
        };

        await Assert.That(() => new ServiceCollection().AddBifrostQuartzWake(options)).Throws<ArgumentException>();
    }
}
