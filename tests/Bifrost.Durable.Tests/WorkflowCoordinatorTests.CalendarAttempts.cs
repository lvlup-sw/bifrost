using System.Diagnostics;

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public Task CronTimeoutPinsRevision() => ExerciseCalendarAttemptsAsync(replace: true);

    [Test]
    public Task CalendarConfigCarriesRetry() => ExerciseCalendarAttemptsAsync(replace: false);

    [Bifrost.Conventions.LockWaitTimingControl]
    private static async Task ExerciseCalendarAttemptsAsync(bool replace)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        var key = "cron-" + Guid.NewGuid().ToString("N");
        var schema = "p" + Guid.NewGuid().ToString("N");
        var service = CompileRebindService(key, 3);
        var job = service.Worker.Jobs.Single().Key;
        var allocation = new AllocationLimits { Pool = 2, PerTenant = 2 };
        var bindings = RebindBindings(service, key, allocation);
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        var limits = NewSupervisorLimits() with { SpendLimit = 24 };
        var scope = new ScheduleScope(key, key, "invoice");
        var cron = service.Dispatcher.Schedules.Single() with { Cadence = CadenceDefinition.CronExpression("* * * * *") };
        var delay = TimeSpan.FromMilliseconds(400);
        var calendar = new WorkflowSchedule(scope, cron, service.Digest, DateTimeOffset.UtcNow.AddMinutes(-1))
        {
            Overlap = ScheduleOverlapPolicy.KeepOnePending,
            ExecutionTimeout = TimeSpan.FromSeconds(28),
            AttemptRetry = Retry.UpTo(2, delay),
        };
        var changed = calendar with
        {
            Definition = cron with { Generation = 2 },
            ExecutionTimeout = TimeSpan.FromMinutes(2),
        };
        SupervisedClaim original;
        Guid first;
        DateTimeOffset cutoff;
        await using (var fixture = await HostAsync())
        {
            await using var services = fixture.OpenEffectScope();
            var journal = services.ServiceProvider.GetRequiredService<PostgresWorkflowScheduleJournal>();
            await journal.InitializeAsync(ct);
            var incompatible = calendar with { Overlap = ScheduleOverlapPolicy.QueueAll };
            await Assert.That(async () => await journal.RegisterAsync(incompatible, ct)).Throws<ArgumentException>();
            await Assert.That(await journal.RegisterAsync(calendar, ct)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
            original = await LaunchAsync(fixture, journal, calendar);
            first = runner.OnlyLaunch();
            cutoff = runner.RequestFor(first).ExecutionDeadline;
            var state = (await journal.ReadScheduleAsync(scope, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
            var version = new ScheduleVersion(1, state.Revision);
            if (replace)
            {
                await Assert.That(await journal.ReplaceAsync(version, changed, ct)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
                await fixture.ExpireLeaseAsync(original);
            }
            else
            {
                var invalid = changed with { AttemptRetry = Retry.UpTo(4) };
                await VerifyExerciseCalendarAttemptsAsync(ct, journal, version, invalid);
                var unchanged = (await journal.ReadScheduleAsync(scope, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
                await Assert.That(unchanged.Schedule.Definition.Generation).IsEqualTo(1L);
                await Assert.That(unchanged.Schedule.AttemptRetry).IsEqualTo(calendar.AttemptRetry);
                var supervisor = fixture.Supervisor;
                runner.Fail(first);
                var started = Stopwatch.GetTimestamp();
                await Assert.That((await supervisor.AdvanceAsync(original, ct)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
                await supervisor.AdvanceAsync(original, ct);
                await Assert.That(runner.StartCount).IsEqualTo(1);
                await Task.Delay(delay, ct);
                var second = (await supervisor.AdvanceAsync(original, ct)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
                await Assert.That(Stopwatch.GetElapsedTime(started)).IsGreaterThanOrEqualTo(delay);
                await Assert.That(second).IsNotEqualTo(first);
                runner.Fail(second);
                await Assert.That((await supervisor.AdvanceAsync(original, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
                await Assert.That(runner.StartCount).IsEqualTo(2);
                var outcome = await fixture.FindOutcomeAsync(scope.Tenant, original.WorkId, 1);
                await Assert.That((outcome ?? throw new InvalidOperationException("Expected non-null value.")).Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Failed);
                return;
            }
        }

        await using var restarted = await HostAsync();
        await using var restartedScope = restarted.OpenEffectScope();
        var recovered = restartedScope.ServiceProvider.GetRequiredService<PostgresWorkflowScheduleJournal>();
        var replacement = restarted.Supervisor;
        runner.VerifyAuthority = replacement.VerifyLaunchAuthorityAsync;
        var takeover = (await replacement.ClaimAsync(original.Address, original.WorkId, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That((await replacement.AdvanceAsync(takeover, ct)).LaunchId).IsEqualTo(first);
        var stored = await restarted.ReadSupervisorLaunchAsync(first);
        await Assert.That(stored.GetProperty("Request").GetProperty("ExecutionDeadline").GetDateTimeOffset()).IsEqualTo(cutoff);
        runner.Succeed(first, 27);
        await Assert.That((await replacement.AdvanceAsync(takeover, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        var settled = await restarted.FindOutcomeAsync(scope.Tenant, original.WorkId, 1);
        await Assert.That((settled ?? throw new InvalidOperationException("Expected non-null value.")).Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
        var next = await LaunchAsync(restarted, recovered, changed);
        await Assert.That(next.Address.Generation).IsEqualTo(2L);
        await Assert.That(runner.StartCount).IsEqualTo(2);

        Task<Fixture> HostAsync() => Fixture.StartAsync(service: service, providerSchema: schema, physicalPool: key,
            allocationLimits: allocation, supervisedRunner: runner, supervisedLimits: limits,
            configureProducer: RebindProducer(service, bindings, new JobKeyV1(key, job.Name, job.Version)));

        async Task<SupervisedClaim> LaunchAsync(Fixture host, PostgresWorkflowScheduleJournal journal, WorkflowSchedule spec)
        {
            var wake = (await journal.ReadDueAsync(key, DateTimeOffset.UtcNow.AddMinutes(1), 1, ct)).Single();
            await Assert.That(await journal.ReconcileAsync(wake, wake.DueAt, ct)).IsEqualTo(1);
            var due = (await journal.ClaimAsync(key, DateTimeOffset.UtcNow, TimeSpan.FromMinutes(2), ct)) ?? throw new InvalidOperationException("Expected non-null value.");
            var admitted = await bindings.DeliverAsync(journal, due, DateTimeOffset.UtcNow, TimeSpan.FromSeconds(1), ct);
            var visit = ((await host.ReadVisitAsync(OccurrenceInvocation(due.Occurrence.Id))) ?? throw new InvalidOperationException("Expected non-null value.")).Visit.Intent;
            await Assert.That(visit.ExecutionTimeout).IsEqualTo(spec.ExecutionTimeout);
            await Assert.That(visit.AuthoredRetry).IsEqualTo(spec.AttemptRetry);
            var supervisor = host.Supervisor;
            runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
            var claim = (await supervisor.ClaimAsync(visit.Address, ((admitted ?? throw new InvalidOperationException("Expected non-null value.")).Receipt ?? throw new InvalidOperationException("Expected non-null value.")).WorkId, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
            var executionTimeout = TestValue.Required(spec.ExecutionTimeout);
            var duration = executionTimeout < limits.ExecutionTimeout ? executionTimeout : limits.ExecutionTimeout;
            var earliest = DateTimeOffset.UtcNow.Add(duration).AddMilliseconds(-1);
            var launch = TestValue.Required((await supervisor.AdvanceAsync(claim, ct)).LaunchId);
            var deadline = runner.RequestFor(launch).ExecutionDeadline;
            await Assert.That(deadline).IsGreaterThanOrEqualTo(earliest);
            await Assert.That(deadline).IsLessThanOrEqualTo(DateTimeOffset.UtcNow.Add(duration).AddMilliseconds(1));
            return claim;
        }

        static async ValueTask VerifyExerciseCalendarAttemptsAsync(
            CancellationToken ct,
            PostgresWorkflowScheduleJournal? journal,
            ScheduleVersion version,
            WorkflowSchedule? invalid)
        {
            await Assert.That(async () => await journal.ReplaceAsync(version, invalid, ct)).Throws<ArgumentException>();
        }
    }
}
