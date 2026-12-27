using Microsoft.Extensions.Time.Testing;

using Bifrost.Execution.Scheduling;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;
using Bifrost.Testing;

namespace Bifrost.Services.Tests;

public sealed class LocalSchedulerHarnessTests
{
    [Test]
    public async Task AdvancesDeliveryAndWaitsForHandlerCompletion()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(15)));
        var ct = timeout.Token;
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var schema = new Schema<string>("harness.input");
        var handle = new TypedJob<string, string>(new("report", 1), schema, schema);
        var pool = new PoolDefinition("reports", PoolOrdering.TenantRotation, 128, 1, 1, 128);
        var job = new JobDefinition(handle.Key, pool.Key, schema.Id, schema.Id, JobRecovery.Reconcile,
            null, null, new("report.worker", [schema.Id], schema.Id));
        var scheduleDefinition = new ScheduleDefinition("schedule", 1, job.Key, CadenceDefinition.Every(TimeSpan.FromMinutes(1)),
            "UTC", MissedOccurrencePolicy.Coalesce, null, new("project.request", [PlatformSchemas.Occurrence], schema.Id));
        var compiled = ServiceCompiler.Compile(new ServiceDefinition("harness-test", 1, [pool], [job], [], [scheduleDefinition], [], [], [])).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int completed = 0;
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(handle, "report.worker", async (_, input, _) =>
            {
                entered.TrySetResult();
                await release.Task.WaitAsync(ct);
                Interlocked.Increment(ref completed);
                return input;
            }).Build();
        var bindings = new LocalScheduleBindings(compiled.Dispatcher,
            [LocalScheduleBinding.Create("schedule", "project.request", handle, Project)]);
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest,
            new Dictionary<string, LocalPoolLimits> { [pool.Key] = new() { Pending = 128, PendingPerTenant = 128, Concurrency = 1 } },
            clock, schedules: bindings);
        var journal = new InMemoryWorkflowScheduleJournal(new WorkflowScheduleLimits { PendingPerTenant = 128, ManualSlotsPerService = 128 });
        var scope = new ScheduleScope("harness-test", "tenant", "schedule");
        var schedule = new WorkflowSchedule(scope, compiled.Dispatcher.Schedules.Single(), compiled.Digest,
            clock.GetUtcNow(), TimeSpan.Zero, TimeSpan.FromMinutes(5));
        await journal.RegisterAsync(schedule, ct);
        var delivery = new LocalScheduleDelivery(journal, dispatcher, bindings, clock);
        var harness = new LocalSchedulerHarness(delivery);
        var advancing = harness.AdvanceAsync(TimeSpan.FromMinutes(1), ct);
        try
        {
            await entered.Task.WaitAsync(ct);
            await Assert.That(advancing.IsCompleted).IsFalse();
            await Assert.ThrowsAsync<TimeoutException>(() => harness.WaitForIdleAsync(TimeSpan.FromMilliseconds(10), ct));
        }
        finally
        {
            release.TrySetResult();
        }

        await advancing;
        await Assert.That(completed).IsEqualTo(1);
        for (int id = 0; id < 80; ++id)
        {
            var trigger = await journal.TriggerAsync(scope, new(1, 0), $"manual-{id}", clock.GetUtcNow(), ct);
            await Assert.That(trigger.Outcome).IsEqualTo(ManualScheduleOutcome.Accepted);
        }

        await harness.FireDueJobsAsync(ct);
        await harness.WaitForIdleAsync(TimeSpan.FromSeconds(1), ct);
        await Assert.That(completed).IsEqualTo(81);
        await Assert.That(clock.GetUtcNow()).IsEqualTo(DateTimeOffset.UnixEpoch.AddMinutes(1));
    }

    private static string Project(ScheduleOccurrence occurrence) => occurrence.Schedule;
}
