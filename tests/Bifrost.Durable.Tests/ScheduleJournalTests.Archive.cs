using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Text.Json;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;
using Bifrost.Testing;

using Wolverine;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    [Test]
    [NotInParallel]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ArchivedManualOccurrenceRetainsItsWorkAndRejectsASecondAdmission(bool postgres)
    {
        await using var source = DataSource();
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        var ct = timeout.Token;
        var scope = new ScheduleScope($"archive-{Guid.NewGuid():N}", "tenant-a", "report");
        var service = Service.Create(scope.Service);
        var schema = new Schema<string>("archive.input");
        var pool = service.Pool("archive");
        var job = service.Job("report", 1, schema, schema).In(pool).Handler("report.worker");
        service.Schedule(scope.Key, 1, job, CadenceDefinition.Once(DateTimeOffset.UnixEpoch.AddHours(1)))
            .Input("archive.request", ProjectArchiveOccurrence);
        var graph = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var workerOptions = new ExecutionHarness(ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow));
        var host = postgres ? DurableHost() : LocalHost();
        await using var owner = (IAsyncDisposable)host;
        if (postgres)
        {
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.Services.GetRequiredService<PostgresWorkflowScheduleJournal>().InitializeAsync(ct);
        }

        var journal = host.Services.GetRequiredService<IWorkflowScheduleJournal>();
        var operations = host.Services.GetRequiredService<IWorkflowScheduleOperations>();
        var history = host.Services.GetRequiredService<IWorkflowScheduleHistory>();
        var archive = host.Services.GetRequiredService<IWorkflowScheduleArchive>();
        await Assert.That(ReferenceEquals(archive, journal)).IsTrue();
        var observations = new ConcurrentQueue<(string Instrument, long Value, KeyValuePair<string, object?>[] Tags)>();
        var lag = new ConcurrentQueue<(double Seconds, int TagCount)>();
        string meter = postgres ? "Bifrost.Dispatch.PostgreSql" : "Bifrost.Scheduling";
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, owner) =>
            {
                if (instrument.Meter.Name == meter && instrument.Name is
                    "bifrost.scheduling.settlements" or "bifrost.scheduling.nominal_to_delivery" or "bifrost.scheduling.archived")
                {
                    owner.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        {
            observations.Enqueue((instrument.Name, value, tags.ToArray()));
            if (instrument.Name == "bifrost.scheduling.archived")
            {
                throw new ArchiveFixtureException();
            }
        });
        listener.SetMeasurementEventCallback<double>((_, seconds, tags, _) => lag.Enqueue((seconds, tags.Length)));
        listener.Start();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        workerOptions.Clock.SetUtcNow(now);
        var spec = new WorkflowSchedule(scope, graph.Dispatcher.Schedules.Single(), graph.Digest, now, TimeSpan.Zero, TimeSpan.FromSeconds(4));
        await Assert.That(await journal.RegisterAsync(spec, ct)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        var fire = await operations.TriggerAsync(scope, new(1, 0), "one", now, ct);
        var id = fire.OccurrenceId ?? throw new InvalidOperationException("Expected non-null value.");
        if (postgres)
        {
            var durable = host.Services.GetRequiredService<PostgresWorkflowScheduleJournal>();
            var lease = (await durable.ClaimAsync(scope.Service, now, Lease, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
            var receipt = await durable.AdmitAsync(lease, new(graph.Digest, new("report", 1), scope.Service, new() { Pool = 4, PerTenant = 4 }),
                JsonSerializer.SerializeToElement("report"), now, Lease, ct);
            await Assert.That(receipt?.Status).IsEqualTo(AdmissionStatus.Accepted);
        }
        else
        {
            await host.Services.GetRequiredService<LocalScheduleDelivery>().RunDueAsync(1, ct);
        }

        var original = (await operations.ReadOccurrenceAsync(scope, id, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(original.Status).IsEqualTo(WorkflowOccurrenceStatus.Delivered);
        await Assert.That(original.WorkId).IsNotNull();
        var settled = observations.Single();
        await Assert.That(settled.Instrument).IsEqualTo("bifrost.scheduling.settlements");
        await Assert.That(settled.Value).IsEqualTo(1L);
        await Assert.That(settled.Tags).IsEquivalentTo([new KeyValuePair<string, object?>("outcome", "Delivered")]);
        await Assert.That(lag.Single().Seconds).IsGreaterThanOrEqualTo(0d);
        await Assert.That(lag.Single().TagCount).IsEqualTo(0);
        var foreign = scope with { Tenant = "tenant-b" };
        await journal.RegisterAsync(spec with { Scope = foreign }, ct);
        var neighbor = (await operations.TriggerAsync(foreign, new(1, 0), "isolated", now, ct)).OccurrenceId ?? throw new InvalidOperationException("Expected non-null value.");
        var pending = (await operations.TriggerAsync(scope, new(1, 0), "pending", now, ct)).OccurrenceId ?? throw new InvalidOperationException("Expected non-null value.");
        string[] ids = [id, pending, neighbor];
        var deadline = original.Occurrence.AdmissionDeadline;
        await Assert.That(await archive.ArchiveDeliveredAsync(scope, ids, deadline.AddTicks(-10), cancellationToken: ct)).IsEmpty();
        if (postgres)
        {
            var remaining = deadline - DateTimeOffset.UtcNow + TimeSpan.FromMilliseconds(80);
            if (remaining > TimeSpan.Zero)
            {
                await Task.Delay(remaining, ct);
            }
        }
        else
        {
            await Assert.That(await archive.ArchiveDeliveredAsync(scope, ids, DateTimeOffset.MaxValue, cancellationToken: ct)).IsEmpty();
            workerOptions.Clock.SetUtcNow(deadline);
        }

        await Assert.That(await archive.ArchiveDeliveredAsync(scope, ids, deadline, cancellationToken: ct)).IsEquivalentTo([id]);
        if (postgres)
        {
            var failingArchive = new PostgresWorkflowScheduleJournal(source, observer: new ArchiveRollback());
            await Assert.ThrowsAsync<ArchiveFixtureException>(() =>
                failingArchive.ArchiveDeliveredAsync(scope, ids, deadline, dryRun: false, cancellationToken: ct).AsTask());
            await Assert.That(await ReadScalarAsync(source,
                "SELECT count(*) FROM bifrost_schedule.archived_occurrence WHERE id = $1", id)).IsEqualTo(0L);
            await Assert.That(await archive.ArchiveDeliveredAsync(scope, ids, deadline, cancellationToken: ct)).IsEquivalentTo([id]);
        }

        await Assert.That(observations.Count).IsEqualTo(1);
        var overlapping = await Task.WhenAll(
            archive.ArchiveDeliveredAsync(scope, ids, deadline, dryRun: false, cancellationToken: ct).AsTask(),
            archive.ArchiveDeliveredAsync(scope, ids, deadline, dryRun: false, cancellationToken: ct).AsTask());
        await Assert.That(overlapping.SelectMany(result => result)).IsEquivalentTo([id]);
        await Assert.That(await archive.ArchiveDeliveredAsync(scope, ids, deadline, dryRun: false, cancellationToken: ct)).IsEmpty();
        var archived = observations.Where(measurement => measurement.Instrument == "bifrost.scheduling.archived").Single();
        await Assert.That(archived.Value).IsEqualTo(1L);
        await Assert.That(archived.Tags).IsEmpty();

        if (postgres)
        {
            await Assert.That(await ReadScalarAsync(source, """
                SELECT count(*) FROM bifrost_schedule.occurrence live JOIN bifrost_schedule.archived_occurrence saved USING (id)
                WHERE live.id = $1 AND live.archived AND live.body = '{}'::jsonb AND live.work_id IS NOT NULL AND saved.body IS NOT NULL
                """, id)).IsEqualTo(1L);
            operations = new PostgresWorkflowScheduleJournal(source);
        }

        var restored = (await operations.ReadOccurrenceAsync(scope, id, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(restored.WorkId).IsEqualTo(original.WorkId);
        await Assert.That(JsonSerializer.Serialize(restored.Occurrence, ScheduleJsonContext.Default.WorkflowOccurrence))
            .IsEqualTo(JsonSerializer.Serialize(original.Occurrence, ScheduleJsonContext.Default.WorkflowOccurrence));
        await Assert.That((await history.ReadHistoryAsync(scope, WorkflowOccurrenceStatus.Delivered, cancellationToken: ct))
            .Occurrences.Single().Occurrence.Id).IsEqualTo(id);
        await Assert.That(await operations.ReadOccurrenceAsync(foreign, id, ct)).IsNull();
        await Assert.That(((await operations.ReadOccurrenceAsync(scope, pending, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Status).IsEqualTo(WorkflowOccurrenceStatus.Pending);

        var replacement = spec with { Definition = spec.Definition with { Generation = 2 } };
        await Assert.That(await operations.ReplaceAsync(new(1, 0), replacement, ct)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That(await operations.TriggerAsync(scope, new(1, 0), "one", deadline, ct))
            .IsEqualTo(new ManualScheduleResult(ManualScheduleOutcome.Duplicate, id));
        await Assert.That((await operations.TriggerAsync(scope, new(2, 0), "one", deadline, ct)).Outcome)
            .IsEqualTo(ManualScheduleOutcome.Conflict);
        await Assert.That(((await operations.ReadOccurrenceAsync(scope, id, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).WorkId).IsEqualTo(original.WorkId);

        IHost DurableHost()
        {
            string prefix = "archive_" + Guid.NewGuid().ToString("N");
            return Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                options.Discovery.DisableConventionalDiscovery();
                options.UseBifrostWorkflowPostgresql(AllocationConnectionString, new DurableWorkflowSchemas { Documents = prefix + "_doc", Messages = prefix + "_msg", Queues = prefix + "_queue" });
                options.Services.AddBifrostPostgresSchedules();
            }).Build();
        }

        IHost LocalHost()
        {
            var local = Host.CreateApplicationBuilder();
            local.Logging.ClearProviders();
            local.Services.AddSingleton<TimeProvider>(workerOptions.Clock);
            local.Services.AddBifrostHostProfile(HostProfile.Development);
            var typed = TypedJob<string, string>.From(job);
            var worker = new WorkerBindings(graph.Worker, graph.Digest)
                .Bind(typed, "report.worker", static (_, input, _) => ValueTask.FromResult(input)).Build();
            local.Services.AddBifrostLocalExecution(graph, worker,
                new Dictionary<string, LocalPoolLimits> { [pool.Key] = new() { Pending = 1, PendingPerTenant = 1, Concurrency = 1 } },
                schedules: new LocalScheduleBindings(graph.Dispatcher,
                    [LocalScheduleBinding.Create(scope.Key, "archive.request", typed, ProjectArchiveOccurrence)]));
            return local.Build();
        }
    }

    private sealed class ArchiveRollback : ITransactionObserver
    {
        public ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default) =>
            checkpoint.Write == "schedule-occurrence-archive" ? throw new ArchiveFixtureException() : ValueTask.CompletedTask;
    }

    private sealed class ArchiveFixtureException : InvalidOperationException;

    private static string ProjectArchiveOccurrence(ScheduleOccurrence occurrence) => occurrence.Schedule;
}
