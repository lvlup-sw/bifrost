using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Postgres;
using Bifrost.Services.Scheduling;

using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Bifrost.Durable.Tests;

// The schedule health check reports Degraded, with the schedule key, when an active calendar's due work waits past the
// allowed lag, whether the cursor was never reconciled or a materialized occurrence was never delivered.
public sealed partial class ScheduleJournalTests
{
    [Test]
    public async Task UndeliveredDueOccurrenceOlderThanTheLagIsDegradedWithItsScheduleKey()
    {
        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var now = DateTimeOffset.UtcNow;
        var schedule = EveryMinute(now, 1);
        var check = new PostgresScheduleHealthCheck(source, TimeSpan.FromSeconds(1), schedule.Scope.Service);
        await Assert.That((await check.CheckHealthAsync(new())).Status).IsEqualTo(HealthStatus.Healthy);

        await journal.RegisterAsync(schedule);
        var cursor = await check.CheckHealthAsync(new());
        await Assert.That(cursor.Status).IsEqualTo(HealthStatus.Degraded);
        await Assert.That(cursor.Data["kind"]).IsEqualTo("cursor");

        var state = (await journal.ReadScheduleAsync(schedule.Scope))!;
        await journal.ReconcileAsync(state.Wake!, now);
        var pending = await check.CheckHealthAsync(new());
        await Assert.That(pending.Status).IsEqualTo(HealthStatus.Degraded);
        await Assert.That(pending.Data["kind"]).IsEqualTo("occurrence");
        await Assert.That(pending.Data["schedule"]).IsEqualTo(schedule.Scope.Key);
        await Assert.That(pending.Data["tenant"]).IsEqualTo(schedule.Scope.Tenant);
        await Assert.That(pending.Description!).Contains(schedule.Scope.Key);

        var paused = (await journal.ReadScheduleAsync(schedule.Scope))!;
        await journal.ChangeLifecycleAsync(schedule.Scope, new(1, paused.Revision), ScheduleControl.Pause);
        await Assert.That((await check.CheckHealthAsync(new())).Status).IsEqualTo(HealthStatus.Healthy);
        await Assert.That((await new PostgresScheduleHealthCheck(source, TimeSpan.FromSeconds(1), $"svc-{Guid.NewGuid():N}")
            .CheckHealthAsync(new())).Status).IsEqualTo(HealthStatus.Healthy);
    }

    [Test]
    public async Task UnreadableJournalIsUnhealthy()
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=127.0.0.1;Port=1;Timeout=1;Database=none;Username=none");
        var result = await new PostgresScheduleHealthCheck(source, TimeSpan.FromSeconds(1), null).CheckHealthAsync(new());
        await Assert.That(result.Status).IsEqualTo(HealthStatus.Unhealthy);
    }
}
