using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

using Npgsql;
using Quartz;

using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Quartz.Tests;

[NotInParallel]
public sealed partial class QuartzWakeTests
{
    private const string ConnectionVariable = "BIFROST_ALLOCATION_TEST_CONN";

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [QuartzWakeTests.QuartzPostgresRequired]
    public async Task ClusteredPollKeepsTheSharedCalendarThroughHostReplacement(bool spring)
    {
        var connectionString = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        var firstJournal = new PostgresWorkflowScheduleJournal(source);
        var secondJournal = new PostgresWorkflowScheduleJournal(source);
        await firstJournal.InitializeAsync();
        var firstDue = spring ? new DateTimeOffset(2026, 3, 9, 6, 30, 0, TimeSpan.Zero)
            : new DateTimeOffset(2026, 11, 1, 5, 30, 0, TimeSpan.Zero);
        var anchor = spring ? new DateTimeOffset(2026, 3, 8, 0, 0, 0, TimeSpan.Zero) : firstDue.AddMinutes(-90);
        var clock = new FakeTimeProvider(firstDue);
        var scope = new ScheduleScope($"quartz-{Guid.NewGuid():N}", "tenant", "report");
        var spec = new WorkflowSchedule(scope,
            new("report", 1, new("report", 1), CadenceDefinition.CronExpression(spring ? "30 2 * * *" : "30 1 * * *"), "America/New_York",
                MissedOccurrencePolicy.Coalesce, null, new("report.request", [PlatformSchemas.Occurrence], "report.input")),
            new('a', 64), anchor, TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(10));
        var options = new QuartzWakeOptions
        {
            Service = scope.Service,
            ConnectionString = connectionString,
            ProvisionQuartzSchema = true,
            WakeInterval = TimeSpan.FromMilliseconds(100),
            IdleWaitTime = TimeSpan.FromSeconds(1),
            CalendarClock = clock,
        };

        await firstJournal.RegisterAsync(spec);
        var first = CreateHost(firstJournal, options);
        var second = CreateHost(secondJournal, options);
        await using var firstOwner = (IAsyncDisposable)first;
        await using var secondOwner = (IAsyncDisposable)second;
        using var time = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await first.StartAsync(time.Token);
        await second.StartAsync(time.Token);
        var a = await first.Services.GetRequiredService<ISchedulerFactory>().GetScheduler(time.Token);
        var b = await second.Services.GetRequiredService<ISchedulerFactory>().GetScheduler(time.Token);
        await Assert.That((await a.GetMetadata(time.Token)).JobStoreClustered).IsTrue();
        await Assert.That(a.SchedulerName).IsEqualTo(b.SchedulerName);
        await Assert.That(a.SchedulerInstanceId).IsNotEqualTo(b.SchedulerInstanceId);

        var original = await WaitForClaimAsync(firstJournal, scope.Service, firstDue, time.Token);
        await Assert.That(original.Occurrence.NominalAt).IsEqualTo(firstDue);
        await Assert.That(await firstJournal.SettleAsync(original, ScheduleSettlement.Delivered, firstDue, cancellationToken: time.Token)).IsTrue();
        await first.StopAsync(time.Token);

        await secondJournal.RegisterAsync(spec with { Definition = spec.Definition with { Generation = 2 } }, time.Token);
        var replacement = await WaitForClaimAsync(secondJournal, scope.Service, firstDue, time.Token);
        await Assert.That(replacement.Occurrence.Generation).IsEqualTo(2L);
        await Assert.That(replacement.Occurrence.NominalAt).IsEqualTo(firstDue);
        await Assert.That(replacement.Occurrence.Id).IsNotEqualTo(original.Occurrence.Id);
        await Assert.That(await secondJournal.SettleAsync(replacement, ScheduleSettlement.Delivered, firstDue,
            cancellationToken: time.Token)).IsTrue();
        clock.Advance(TimeSpan.FromHours(1));
        await Assert.That((await secondJournal.ReadDueAsync(scope.Service, clock.GetUtcNow(), 1, time.Token)).Count).IsEqualTo(0);
        await Assert.That(await secondJournal.ClaimAsync(scope.Service, clock.GetUtcNow(), TimeSpan.FromSeconds(1), time.Token)).IsNull();
        await second.StopAsync(time.Token);
    }

    [Test]
    public async Task ClusteredStartupRejectsAnInMemoryScheduleJournal()
    {
        var options = new QuartzWakeOptions { Service = "local-only", ConnectionString = "Host=127.0.0.1;Database=unused" };
        var host = CreateHost(new InMemoryWorkflowScheduleJournal(), options);
        await using var owner = (IAsyncDisposable)host;
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => host.StartAsync());
        await Assert.That(error!.Message.Contains("PostgreSQL schedule journal", StringComparison.Ordinal)).IsTrue();
    }

    [Test]
    public async Task ProtectedQuartzRefusesStartupBeforeOpeningAnUnfencedScheduler()
    {
        const string connection = "Host=127.0.0.1;Port=1;Database=unused";
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.Configure<HostOptions>(host => host.ServicesStartConcurrently = true);
        builder.Services.AddSingleton<IWorkflowScheduleJournal>(new PostgresWorkflowScheduleJournal(source));
        builder.Services.AddBifrostQuartzWake(new QuartzWakeOptions { Service = "protected", ConnectionString = connection });
        builder.Services.AddSingleton(new RecoveryRuntimeSession(new UnusedGate(), new("fixture", 1)));
        var host = builder.Build();
        await using var owner = (IAsyncDisposable)host;
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => host.StartAsync());
        await Assert.That(error!.Message.Contains("epoch-aware Quartz relay", StringComparison.Ordinal)).IsTrue();
    }

    private sealed class UnusedGate : IRecoveryRuntimeGate
    {
        public ValueTask<IRecoveryMutationPermit> EnterAsync(RecoveryEpoch epoch, RecoveryScope? scope,
            RecoveryMutation mutation, Guid operationId, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("Quartz must reject this host before using its schedule gate.");
    }

    private static IHost CreateHost(IWorkflowScheduleJournal journal, QuartzWakeOptions options, RecoveryRuntimeSession? recovery = null)
    {
        var host = Host.CreateApplicationBuilder();
        host.Logging.ClearProviders();
        host.Services.AddSingleton(journal);
        if (recovery is not null)
        {
            host.Services.AddSingleton(recovery);
        }

        host.Services.AddBifrostQuartzWake(options);
        return host.Build();
    }

    private static async Task<ScheduleDeliveryClaim> WaitForClaimAsync(
        IWorkflowScheduleJournal journal, string service, DateTimeOffset now, CancellationToken cancellationToken)
    {
        while (true)
        {
            var claim = await journal.ClaimAsync(service, now, TimeSpan.FromSeconds(1), cancellationToken);
            if (claim is not null)
            {
                return claim;
            }

            await Task.Delay(20, cancellationToken);
        }
    }

    private static async Task RunFixtureSqlAsync(NpgsqlDataSource source, string sql, CancellationToken ct)
    {
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    internal sealed class QuartzPostgresRequiredAttribute()
        : SkipAttribute($"Set {ConnectionVariable} to a disposable PostgreSQL fixture")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(ConnectionVariable)));
    }
}
