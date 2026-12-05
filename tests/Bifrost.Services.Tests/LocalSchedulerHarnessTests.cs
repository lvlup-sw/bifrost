using Microsoft.Extensions.Time.Testing;

using Strategos.Builders;
using Strategos.Execution;
using Strategos.Execution.Scheduling;
using Strategos.Services.Compilation;
using Strategos.Services.Scheduling;
using Strategos.Testing;

namespace Strategos.Services.Tests;

public sealed class LocalSchedulerHarnessTests
{
    [Test]
    public async Task AdvancesDeliveryAndWaitsForHandlerCompletion()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = timeout.Token;
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var service = Service.Create("harness-test");
        var schema = new Schema<string>("harness.input");
        var pool = service.Pool("reports").PendingCapacity(128, 1, 128);
        var job = service.Job("report", 1, schema, schema).In(pool).Handler("report.worker");
        service.Schedule("schedule", 1, job, CadenceDefinition.Every(TimeSpan.FromMinutes(1)))
            .Input("project.request", Project);
        var compiled = ServiceCompiler.Compile(service.Build()).Service!;
        var handle = TypedJob<string, string>.From(job);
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
            new Dictionary<string, LocalPoolLimits> { [pool.Key] = new(128, 128, 1, TimeSpan.Zero) },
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
