using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

namespace Bifrost.Services.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed class LocalScheduleRetentionTests
{
    [Test]
    public async Task HostedRetentionCompactsConfirmedDeliveriesAndPreservesReplay()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(12)));
        var ct = timeout.Token;
        var anchor = DateTimeOffset.UnixEpoch;
        var interval = TimeSpan.FromMinutes(5);
        var clock = new FakeTimeProvider(anchor);
        var service = Service.Create("retention-proof");
        var schema = new Schema<string>("retention.input");
        var pool = service.Pool("reports");
        var job = service.Job("report", 1, schema, schema).In(pool).Handler("report.worker");
        service.Schedule("report-schedule", 1, job, CadenceDefinition.Every(TimeSpan.FromMinutes(1)))
            .Input("project.request", Project);
        var compiled = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var definition = compiled.Dispatcher.Schedules.Single();
        var scope = new ScheduleScope("retention-proof", "tenant", "report-schedule");
        var otherScope = scope with { Tenant = "other-tenant" };
        var typedJob = TypedJob<string, string>.From(job);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(typedJob, "report.worker", static (_, input, _) => ValueTask.FromResult(input)).Build();
        var bindings = new LocalScheduleBindings(compiled.Dispatcher,
            [LocalScheduleBinding.Create("report-schedule", "project.request", typedJob, Project)]);

        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton<TimeProvider>(clock);
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddBifrostLocalExecution(compiled, worker,
            new Dictionary<string, LocalPoolLimits> { [pool.Key] = new() { Pending = 32, PendingPerTenant = 16, Concurrency = 2 } }, schedules: bindings);
        builder.Services.AddBifrostLocalScheduleRetention(
            [new(scope, 1, TimeSpan.FromMinutes(14))], interval, batchSize: 1);

        var host = builder.Build();
        await using var owner = (IAsyncDisposable)host;
        var journal = host.Services.GetRequiredService<InMemoryWorkflowScheduleJournal>();
        var delivery = host.Services.GetRequiredService<LocalScheduleDelivery>();
        var schedule = new WorkflowSchedule(scope, definition, compiled.Digest, anchor, TimeSpan.Zero, TimeSpan.FromSeconds(10));
        await journal.RegisterAsync(schedule, ct);
        await journal.RegisterAsync(schedule with { Scope = otherScope }, ct);
        var initial = new ScheduleVersion(1, 0);
        var early = await journal.TriggerAsync(scope, initial, "early", anchor, ct);
        var foreign = await journal.TriggerAsync(otherScope, initial, "foreign", anchor, ct);
        await delivery.RunDueAsync(16, ct);
        for (int minute = 0; minute < 3; minute++)
        {
            clock.Advance(TimeSpan.FromMinutes(1));
            await delivery.RunDueAsync(16, ct);
        }

        var late = await journal.TriggerAsync(scope, initial, "late", clock.GetUtcNow(), ct);
        await delivery.RunDueAsync(16, ct);
        await journal.ChangeLifecycleAsync(scope, initial, ScheduleControl.Pause, ct);
        await journal.ChangeLifecycleAsync(otherScope, initial, ScheduleControl.Pause, ct);
        var history = (await journal.ReadHistoryAsync(scope, WorkflowOccurrenceStatus.Delivered, cancellationToken: ct)).Occurrences;
        var automatic = history.Where(receipt => receipt.Occurrence.Id != early.OccurrenceId && receipt.Occurrence.Id != late.OccurrenceId)
            .Select(receipt => receipt.Occurrence.Id).ToArray();
        await Assert.That(automatic.Length).IsEqualTo(3);
        var original = (await journal.ReadOccurrenceAsync(scope, early.OccurrenceId ?? throw new InvalidOperationException("Expected non-null value."), ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(original.WorkId.HasValue).IsTrue();

        clock.Advance(TimeSpan.FromMinutes(2));
        await host.StartAsync(ct);
        await WaitArchivedAsync(automatic[0]);
        await Assert.That(await IsHotAsync(scope, early.OccurrenceId ?? throw new InvalidOperationException("Expected non-null value."))).IsTrue();
        await Assert.That(await IsHotAsync(scope, automatic[1])).IsTrue();
        await Assert.That(await IsHotAsync(scope, late.OccurrenceId!)).IsTrue();
        await Assert.That(await IsHotAsync(otherScope, foreign.OccurrenceId!)).IsTrue();
        foreach (string id in new[] { automatic[1], early.OccurrenceId!, late.OccurrenceId! })
        {
            clock.Advance(interval);
            await WaitArchivedAsync(id);
        }

        await Assert.That(await IsHotAsync(scope, automatic[^1])).IsTrue();
        await Assert.That(await IsHotAsync(otherScope, foreign.OccurrenceId!)).IsTrue();
        await Assert.That(await journal.ReadOccurrenceAsync(scope, early.OccurrenceId!, ct)).IsEqualTo(original);
        await Assert.That(await journal.TriggerAsync(scope, initial, "early", clock.GetUtcNow(), ct))
            .IsEqualTo(new ManualScheduleResult(ManualScheduleOutcome.Duplicate, early.OccurrenceId));
        await Assert.That((await journal.ReadHistoryAsync(scope, WorkflowOccurrenceStatus.Delivered, cancellationToken: ct)).Occurrences)
            .IsEquivalentTo(history);
        await host.StopAsync(ct);

        async Task<bool> IsHotAsync(ScheduleScope ownerScope, string id) =>
            (await journal.ArchiveDeliveredAsync(ownerScope, [id], clock.GetUtcNow(), cancellationToken: ct)).Count != 0;

        async Task WaitArchivedAsync(string id)
        {
            while (await IsHotAsync(scope, id))
            {
                await Task.Delay(TimeSpan.FromMilliseconds(10), ct);
            }
        }
    }

    private static string Project(ScheduleOccurrence occurrence) => occurrence.Schedule;
}
