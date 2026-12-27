using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Bifrost.Builders;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

using Wolverine;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RegisteredScheduleHistoryKeepsScopedReceiptsAcrossReplacementAndRemoval(bool postgres)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        var ct = timeout.Token;
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow.AddMinutes(10));
        var scope = new ScheduleScope($"history-{Guid.NewGuid():N}", "tenant-a", "report");
        var service = Service.Create(scope.Service);
        var schema = new Schema<string>("history.input");
        var pool = service.Pool("history");
        var job = service.Job("report", 1, schema, schema).In(pool).Handler("report.worker");
        service.Schedule(scope.Key, 1, job, CadenceDefinition.Once(now.AddHours(1))).Input("history.request", ProjectHistory);
        var graph = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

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
        await Assert.That(ReferenceEquals(journal, history)).IsTrue();
        await host.StartAsync(ct);
        try
        {
            var definition = graph.Dispatcher.Schedules.Single();
            var original = new WorkflowSchedule(scope, definition, graph.Digest, now, TimeSpan.Zero, TimeSpan.FromMinutes(5));
            await Assert.That(await journal.RegisterAsync(original, ct)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
            await Assert.That((await operations.TriggerAsync(scope, new(1, 0), "first", now, ct)).Outcome)
                .IsEqualTo(ManualScheduleOutcome.Accepted);
            await Assert.That((await operations.TriggerAsync(scope, new(1, 0), "second", now, ct)).Outcome)
                .IsEqualTo(ManualScheduleOutcome.Accepted);
            await Assert.That((await operations.TriggerAsync(scope, new(1, 0), "third", now.AddSeconds(1), ct)).Outcome)
                .IsEqualTo(ManualScheduleOutcome.Accepted);
            await SettleAsync(ScheduleSettlement.Rejected, now);
            await SettleAsync(ScheduleSettlement.Rejected, now);

            var inFlight = await journal.ClaimAsync(scope.Service, now.AddSeconds(1), Lease, ct);
            await Assert.That(inFlight?.Occurrence.Scope).IsEqualTo(scope);
            var newer = original with { Definition = definition with { Generation = 2 } };
            await Assert.That(await operations.ReplaceAsync(new(1, 0), newer, ct)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
            await Assert.That(await journal.SettleAsync(TestValue.Required(inFlight), ScheduleSettlement.Delivered, now.AddSeconds(1),
                cancellationToken: ct)).IsFalse();
            await Assert.That((await operations.TriggerAsync(scope, new(2, 0), "review", now.AddSeconds(2), ct)).Outcome)
                .IsEqualTo(ManualScheduleOutcome.Accepted);
            await SettleAsync(ScheduleSettlement.Reconcile, now.AddSeconds(2));
            await Assert.That((await operations.ChangeLifecycleAsync(scope, new(2, 0), ScheduleControl.Remove, ct)).Outcome)
                .IsEqualTo(ScheduleControlOutcome.Updated);
            await Assert.That(await operations.ReadScheduleAsync(scope, ct)).IsNull();

            var foreign = scope with { Tenant = "tenant-b" };
            await Assert.That(await journal.RegisterAsync(original with { Scope = foreign }, ct)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
            await Assert.That((await operations.TriggerAsync(foreign, new(1, 0), "first", now, ct)).Outcome)
                .IsEqualTo(ManualScheduleOutcome.Accepted);

            var first = await history.ReadHistoryAsync(scope, limit: 1, cancellationToken: ct);
            var firstReceipt = first.Occurrences.Single();
            await Assert.That(firstReceipt.Status).IsEqualTo(WorkflowOccurrenceStatus.Rejected);
            await Assert.That(firstReceipt.Reason).IsNull();
            await Assert.That(first.NextCursor?.OccurrenceId).IsEqualTo(firstReceipt.Occurrence.Id);
            var rest = await history.ReadHistoryAsync(scope, after: first.NextCursor, cancellationToken: ct);
            await Assert.That(rest.NextCursor).IsNull();
            await Assert.That(rest.Occurrences.Select(receipt => receipt.Status).SequenceEqual(
                [WorkflowOccurrenceStatus.Rejected, WorkflowOccurrenceStatus.Superseded, WorkflowOccurrenceStatus.NeedsReview])).IsTrue();
            await Assert.That(rest.Occurrences.All(receipt => receipt.Occurrence.Scope == scope)).IsTrue();
            await Assert.That(rest.Occurrences[0].Occurrence.NominalAt).IsEqualTo(firstReceipt.Occurrence.NominalAt);
            await Assert.That(string.CompareOrdinal(firstReceipt.Occurrence.Id, rest.Occurrences[0].Occurrence.Id)).IsLessThan(0);
            await Assert.That(rest.Occurrences[1].Occurrence.Generation).IsEqualTo(1L);
            await Assert.That(rest.Occurrences[2].Occurrence.Generation).IsEqualTo(2L);

            var reviews = await history.ReadHistoryAsync(scope, WorkflowOccurrenceStatus.Rejected, limit: 1, cancellationToken: ct);
            await Assert.That(reviews.Occurrences.Single().Occurrence.Id).IsEqualTo(firstReceipt.Occurrence.Id);
            var nextReview = (await history.ReadHistoryAsync(scope, WorkflowOccurrenceStatus.Rejected,
                reviews.NextCursor, 1, cancellationToken: ct)).Occurrences.Single();
            await Assert.That(nextReview.Occurrence.Id).IsEqualTo(rest.Occurrences[0].Occurrence.Id);
            await Assert.That(nextReview.Status).IsEqualTo(WorkflowOccurrenceStatus.Rejected);
            await Assert.That((await history.ReadHistoryAsync(foreign, cancellationToken: ct)).Occurrences.Single().Occurrence.Scope)
                .IsEqualTo(foreign);
            await Assert.That((await history.ReadHistoryAsync(scope with { Key = "unknown" }, cancellationToken: ct)).Occurrences).IsEmpty();
            await Assert.ThrowsAsync<ArgumentException>(() => history.ReadHistoryAsync(foreign, after: first.NextCursor, cancellationToken: ct).AsTask());
            await Assert.ThrowsAsync<ArgumentException>(() =>
                history.ReadHistoryAsync(scope, WorkflowOccurrenceStatus.NeedsReview, first.NextCursor, cancellationToken: ct).AsTask());
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => history.ReadHistoryAsync(scope, limit: 101, cancellationToken: ct).AsTask());
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }

        IHost LocalHost()
        {
            var local = Host.CreateApplicationBuilder();
            local.Logging.ClearProviders();
            local.Services.AddBifrostHostProfile(HostProfile.Development);
            var typedJob = TypedJob<string, string>.From(job);
            var worker = new WorkerBindings(graph.Worker, graph.Digest)
                .Bind(typedJob, "report.worker", static (_, input, _) => ValueTask.FromResult(input)).Build();
            local.Services.AddBifrostLocalExecution(graph, worker,
                new Dictionary<string, LocalPoolLimits> { [pool.Key] = new() { Pending = 1, PendingPerTenant = 1, Concurrency = 1 } },
                schedules: new LocalScheduleBindings(graph.Dispatcher,
                    [LocalScheduleBinding.Create(scope.Key, "history.request", typedJob, ProjectHistory)]));
            return local.Build();
        }

        IHost DurableHost()
        {
            string prefix = "history_" + Guid.NewGuid().ToString("N");
            return Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                options.Discovery.DisableConventionalDiscovery();
                options.UseBifrostWorkflowPostgresql(AllocationConnectionString, new DurableWorkflowSchemas { Documents = prefix + "_doc", Messages = prefix + "_msg", Queues = prefix + "_queue" });
                options.Services.AddBifrostPostgresSchedules();
            }).Build();
        }

        async Task SettleAsync(ScheduleSettlement settlement, DateTimeOffset at)
        {
            var claim = await journal.ClaimAsync(scope.Service, at, Lease, ct);
            await Assert.That(claim?.Occurrence.Scope).IsEqualTo(scope);
            await Assert.That(await journal.SettleAsync(TestValue.Required(claim), settlement, at, cancellationToken: ct)).IsTrue();
        }
    }

    private static string ProjectHistory(ScheduleOccurrence occurrence) => occurrence.Schedule;
}
