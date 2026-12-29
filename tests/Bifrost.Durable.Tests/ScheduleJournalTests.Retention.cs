using System.Text.Json;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

using Wolverine;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    [Test]
    public async Task HostedRetentionRejectsAJournalWithoutARecoverySession()
    {
        await using var source = DataSource();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(new PostgresWorkflowScheduleJournal(source));
        builder.Services.AddBifrostPostgresScheduleRetention(
            [new(ScheduleAt(DateTimeOffset.UtcNow).Scope, 4, TimeSpan.FromDays(1))], TimeSpan.FromMinutes(1));
        var host = builder.Build();
        await using var owner = (IAsyncDisposable)host;
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => host.StartAsync());
        await Assert.That(error!.Message).Contains("journal's independent recovery session");
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task HostedRetentionArchivesOnlyAuthorizedBatchesAndStopsAtTheRecoveryFence()
    {
        await using var source = DataSource();
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        using var deadline = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        var ct = deadline.Token;
        var gate = new PostgresRecoveryRuntimeGate(control, source, new ScheduleRevocationAuthority());
        var epoch = await gate.InitializeAsync($"schedule-retention-{Guid.NewGuid():N}", ct);
        var session = new RecoveryRuntimeSession(gate, epoch);
        var clock = new FakeTimeProvider();
        var interval = TimeSpan.FromMinutes(1);
        using var log = new RetentionLog();
        var spec = ScheduleAt(ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow));
        string prefix = "retention_" + Guid.NewGuid().ToString("N");
        var host = Host.CreateDefaultBuilder().ConfigureLogging(logging =>
        {
            logging.ClearProviders();
            logging.AddProvider(log);
        }).UseWolverine(options =>
        {
            options.Discovery.DisableConventionalDiscovery();
            options.UseBifrostWorkflowPostgresql(AllocationConnectionString, new DurableWorkflowSchemas { Documents = prefix + "_doc", Messages = prefix + "_msg", Queues = prefix + "_queue" });
            options.Services.AddSingleton<TimeProvider>(clock);
            options.Services.AddSingleton(session);
            options.Services.AddBifrostPostgresSchedules();
            options.Services.AddBifrostPostgresScheduleRetention([new(spec.Scope, 1, TimeSpan.FromSeconds(1))], interval, batchSize: 1);
        }).Build();
        await using var owner = (IAsyncDisposable)host;
        await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
        var journal = host.Services.GetRequiredService<PostgresWorkflowScheduleJournal>();
        await journal.InitializeAsync(ct);
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        spec = spec with
        {
            Anchor = now.AddSeconds(-4),
            MissedAfter = TimeSpan.Zero,
            AdmissionWindow = TestTiming.Deadline(TimeSpan.FromSeconds(3)),
            Definition = spec.Definition with
            {
                Cadence = CadenceDefinition.Every(TimeSpan.FromSeconds(1)),
                Missed = MissedOccurrencePolicy.Replay,
                ReplayLimit = 4,
            },
        };
        await Assert.That(await journal.RegisterAsync(spec, ct)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        var oldManual = await DeliverManualAsync(spec.Scope, "old-manual", now);
        var wake = ((await journal.ReadScheduleAsync(spec.Scope, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Wake ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(await journal.ReconcileAsync(wake, now, ct)).IsEqualTo(4);
        var automatic = new List<WorkflowOccurrenceReceipt>();
        for (int index = 0; index < 4; index++)
        {
            automatic.Add(await DeliverNextAsync());
        }

        var withoutTime = await DeliverManualAsync(spec.Scope, "previous-schema");
        await ExecuteFixtureAsync("UPDATE bifrost_schedule.occurrence SET delivered_at = NULL WHERE id = $1",
            withoutTime.Occurrence.Id);

        var foreignScope = spec.Scope with { Tenant = "other-" + Guid.NewGuid().ToString("N") };
        await Assert.That(await journal.RegisterAsync(spec with { Scope = foreignScope }, ct))
            .IsEqualTo(ScheduleRegistrationOutcome.Registered);
        var foreign = await DeliverManualAsync(foreignScope, "outside");
        var pending = await journal.TriggerAsync(spec.Scope, new(1, 0), "pending", now, ct);
        await WaitForDeadlineAsync(oldManual);

        await host.StartAsync(ct);
        await WaitForArchivedAsync(oldManual.Occurrence.Id);
        await Assert.That(await ArchivedCountAsync()).IsEqualTo(1L);
        clock.Advance(interval);
        await WaitForArchivedAsync(automatic[0].Occurrence.Id);
        await Assert.That(await ArchivedCountAsync()).IsEqualTo(2L);
        clock.Advance(interval);
        await WaitForArchivedAsync(automatic[1].Occurrence.Id);
        await Assert.That(await ArchivedCountAsync()).IsEqualTo(3L);
        clock.Advance(interval);
        await WaitForArchivedAsync(automatic[2].Occurrence.Id);
        await Assert.That(await ArchivedCountAsync()).IsEqualTo(4L);
        await Assert.That(await IsArchivedAsync(automatic[3].Occurrence.Id)).IsFalse();

        var reopened = new PostgresWorkflowScheduleJournal(source, recovery: session);
        var restored = (await reopened.ReadOccurrenceAsync(spec.Scope, oldManual.Occurrence.Id, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(restored.WorkId).IsEqualTo(oldManual.WorkId);
        await Assert.That(JsonSerializer.Serialize(restored.Occurrence, ScheduleJsonContext.Default.WorkflowOccurrence))
            .IsEqualTo(JsonSerializer.Serialize(oldManual.Occurrence, ScheduleJsonContext.Default.WorkflowOccurrence));
        await Assert.That(await reopened.TriggerAsync(spec.Scope, new(1, 0), "old-manual", now, ct))
            .IsEqualTo(new ManualScheduleResult(ManualScheduleOutcome.Duplicate, oldManual.Occurrence.Id));

        var lateManual = await DeliverManualAsync(spec.Scope, "late-manual");
        await WaitForDeadlineAsync(lateManual);
        await gate.PauseClaimsAsync(epoch, ct);
        clock.Advance(interval);
        await log.Fenced.Task.WaitAsync(ct);
        await host.StopAsync(ct);
        await Assert.That(await ArchivedCountAsync()).IsEqualTo(4L);
        await Assert.That(await IsArchivedAsync(lateManual.Occurrence.Id)).IsFalse();
        await Assert.That(await IsArchivedAsync(automatic[3].Occurrence.Id)).IsFalse();
        await Assert.That(await IsArchivedAsync(withoutTime.Occurrence.Id)).IsFalse();
        await Assert.That(await IsArchivedAsync(foreign.Occurrence.Id)).IsFalse();
        await Assert.That(await IsArchivedAsync(pending.OccurrenceId ?? throw new InvalidOperationException("Expected non-null value."))).IsFalse();

        async Task<WorkflowOccurrenceReceipt> DeliverManualAsync(ScheduleScope scope, string request, DateTimeOffset? at = null)
        {
            var requestedAt = at ?? ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
            var registered = await journal.TriggerAsync(scope, new(1, 0), request, requestedAt, ct);
            var receipt = await DeliverNextAsync(requestedAt);
            await Assert.That(receipt.Occurrence.Id).IsEqualTo(TestValue.Required(registered.OccurrenceId));
            return receipt;
        }

        async Task<WorkflowOccurrenceReceipt> DeliverNextAsync(DateTimeOffset? at = null)
        {
            var claim = (await journal.ClaimAsync(spec.Scope.Service, at ?? now, spec.AdmissionWindow, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
            var route = new DurableJobRoute(Digest, Job, spec.Scope.Service, new AllocationLimits { Pool = 16, PerTenant = 16 });
            var delivered = await journal.AdmitAsync(claim, route, JsonSerializer.SerializeToElement("payload"), at ?? now, Lease, ct);
            await Assert.That(delivered?.Status).IsEqualTo(AdmissionStatus.Accepted);
            return (await journal.ReadOccurrenceAsync(claim.Occurrence.Scope, claim.Occurrence.Id, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        }

        async Task WaitForDeadlineAsync(WorkflowOccurrenceReceipt receipt)
        {
            var remaining = receipt.Occurrence.AdmissionDeadline - DateTimeOffset.UtcNow + TimeSpan.FromMilliseconds(100);
            if (remaining > TimeSpan.Zero)
            {
                await Task.Delay(remaining, ct);
            }
        }

        async Task WaitForArchivedAsync(string id)
        {
            while (!await IsArchivedAsync(id))
            {
                await Task.Delay(10, ct);
            }
        }

        async Task<bool> IsArchivedAsync(string id) => await ReadScalarAsync(source, """
            SELECT archived FROM bifrost_schedule.occurrence WHERE id = $1
            """, id) is true;

        async Task<long> ArchivedCountAsync() => (long)((await ReadScalarAsync(source, """
            SELECT count(*) FROM bifrost_schedule.occurrence WHERE service = $1 AND archived
            """, spec.Scope.Service)) ?? throw new InvalidOperationException("Expected non-null value."));

        async Task ExecuteFixtureAsync(string sql, string id)
        {
            await using var command = source.CreateCommand(sql);
            PgParamBuilder.For(command.Parameters).Text(id);
            await Assert.That(await command.ExecuteNonQueryAsync(ct)).IsEqualTo(1);
        }
    }

    private sealed class RetentionLog : ILoggerProvider, ILogger
    {
        internal TaskCompletionSource Fenced { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel == LogLevel.Warning;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (eventId.Name == "LogRetentionRetry" && formatter(state, exception).Contains(nameof(RecoveryGateException), StringComparison.Ordinal))
            {
                this.Fenced.TrySetResult();
            }
        }

        public void Dispose() { }
    }
}
