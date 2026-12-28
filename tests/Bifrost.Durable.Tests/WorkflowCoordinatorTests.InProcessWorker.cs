using System.Collections.Concurrent;
using System.Diagnostics;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task OneShotJobsUseTheSupervisorOnlyWhenTheirPoolRequiresIt()
    {
        foreach (bool idempotent in new[] { false, true })
        {
            var service = Compile(supervisedRetry: idempotent);
            var route = new DurableJobRoute(service.Digest, service.Worker.Jobs.Single().Key, "shared", new() { Pool = 2, PerTenant = 1 });
            var routes = new DurableDispatchRoutes([service.Dispatcher], [route]);
            await Assert.That(routes.PoolRequiresSupervision(route.Pool, null, false, null)).IsFalse();
            await Assert.That(routes.PoolRequiresSupervision(route.Pool, null, false, null, customEffectReconciler: true))
                .IsFalse();

            var reserved = new DurableDispatchRoutes([service.Dispatcher], [route with { LaunchSpend = 1 }]);
            await Assert.That(reserved.PoolRequiresSupervision(route.Pool, null, false, null, customEffectReconciler: true))
                .IsTrue();
        }
    }

    // Read the lease, cases and committed events independently of the journal response.
    [Test]
    public async Task OnlyTheSupervisedLeaseCanAuthorizeOneSendOrRecordItsReceipt()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(40)));
        var ct = timeout.Token;
        var seen = new TaskCompletionSource<JobAttemptContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        var finish = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true,
            effects: true, effectPlan: new SupervisorEffectPlan(), inProcessWorker: (input, attempt, token) =>
            {
                seen.TrySetResult(attempt);
                return new(finish.Task.WaitAsync(token));
            });
        var owner = await StartSupervisedAsync(fixture);
        try
        {
            var started = await fixture.Supervisor.AdvanceAsync(owner, ct);
            var attempt = await seen.Task.WaitAsync(ct);
            var claim = WorkflowEffectClaim.FromAttempt(attempt);
            await Assert.That(claim).IsEqualTo(new WorkflowEffectClaim(owner.Address, owner.WorkId, owner.LeaseId));
            await Assert.That(owner.LeaseId).IsNotEqualTo(started.LaunchId!.Value);
            var request = (await SqlSupervisorAndBatchStore.LoadLaunchAsync(fixture.Documents, started.LaunchId.Value, ct))!.Request;
            var handlers = fixture.Services.GetRequiredService<DurableWorkerHandlers>();
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await handlers.InvokeAsync(request, null, owner with { WorkId = Guid.NewGuid() }, ct));
            foreach (var other in new JobAttemptContext[]
            {
                new(attempt.Tenant, attempt.InvocationId, attempt.AttemptId, attempt.EffectId, attempt.Operation) { WorkId = attempt.WorkId },
                attempt with { Tenant = "another" },
                attempt with { InvocationId = Guid.NewGuid() },
                attempt with { WorkId = Guid.NewGuid() },
                attempt with { AttemptId = Guid.NewGuid() },
                attempt with { EffectId = Guid.NewGuid() },
            })
            {
                ProcessOther(other);
            }

            var intent = SupervisorEffectPlan.Create(attempt.EffectId, "first") with { ReplayWindow = TimeSpan.Zero };
            var journal = fixture.Effects;
            var frames = new List<int[]>();
            var wrong = claim with { LeaseId = attempt.AttemptId };
            await CheckAsync(wrong, await journal.AuthorizeExternalAsync(wrong, intent, ct), WorkflowEffectDisposition.Ineligible);
            var send = await journal.AuthorizeExternalAsync(claim, intent, ct);
            await CheckAsync(claim, send, WorkflowEffectDisposition.SendAuthorized);
            await CheckAsync(claim, await journal.AuthorizeExternalAsync(claim, intent, ct), WorkflowEffectDisposition.Existing);
            var second = SupervisorEffectPlan.Create(attempt.EffectId, "second");
            var another = await journal.AuthorizeExternalAsync(claim, second, ct);
            await CheckAsync(claim, another, WorkflowEffectDisposition.SendAuthorized);
            var known = another.Case!;
            await CheckAsync(claim, await journal.ObserveAsync(claim, known.Id, known.Revision, Applied(known), ct),
                WorkflowEffectDisposition.Recorded);
            await fixture.ExpireLeaseAsync(owner);
            var fresh = SupervisorEffectPlan.Create(attempt.EffectId, "after-expiry");
            await CheckAsync(claim, await journal.AuthorizeExternalAsync(claim, fresh, ct), WorkflowEffectDisposition.Ineligible);
            var uncertain = send.Case!;
            await CheckAsync(claim, await journal.ObserveAsync(claim, uncertain.Id, uncertain.Revision, Applied(uncertain), ct),
                WorkflowEffectDisposition.Ineligible);
            await Assert.That((await journal.FindAsync(claim.Address, uncertain.Id, ct))!.Observation).IsNull();
            if (RuntimeObservations.Directory is not null) RuntimeObservations.Save("supervised_effects", frames);

            async Task CheckAsync(WorkflowEffectClaim presented, WorkflowEffectResult result, WorkflowEffectDisposition expected)
            {
                await Assert.That(result.Disposition).IsEqualTo(expected);
                if (RuntimeObservations.Directory is null) return;

                await using var query = fixture.Database.CreateCommand("""
                    SELECT i.lease_id = $3, i.lease_expires_at > clock_timestamp(), count(DISTINCT c.case_id)::int,
                           count(e.case_id) FILTER (WHERE e.observation IS NULL)::int,
                           count(e.case_id) FILTER (WHERE e.observation IS NOT NULL)::int
                      FROM bifrost_allocation.intent AS i
                      LEFT JOIN bifrost_effects.review_case AS c ON c.tenant = i.tenant AND c.work_id = i.work_id
                      LEFT JOIN bifrost_effects.event AS e ON e.tenant = c.tenant AND e.case_id = c.case_id
                     WHERE i.tenant = $1 AND i.work_id = $2
                     GROUP BY i.lease_id, i.lease_expires_at
                    """);
                PgParamBuilder.For(query.Parameters)
                    .Text(owner.Address.Tenant)
                    .Uuid(owner.WorkId)
                    .Uuid(presented.LeaseId);
                await using var row = await query.ExecuteReaderAsync(ct);
                await Assert.That(await row.ReadAsync(ct)).IsTrue();
                frames.Add([row.GetBoolean(0) ? 1 : 0, row.GetBoolean(1) ? 1 : 0,
                    result.Disposition == WorkflowEffectDisposition.SendAuthorized ? 1 : 0,
                    result.Disposition == WorkflowEffectDisposition.Recorded ? 1 : 0,
                    row.GetInt32(2), row.GetInt32(3), row.GetInt32(4)]);
                await Assert.That(await row.ReadAsync(ct)).IsFalse();
            }
        }
        finally
        {
            finish.TrySetResult(27);
        }

        static void ProcessOther(JobAttemptContext? other)
        {
            Assert.Throws<InvalidOperationException>(() => WorkflowEffectClaim.FromAttempt(other));
        }
    }

    [Test]
    public async Task InProcessWorkerRunsSupervisedStepsBesideTheSupervisor()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(40)));
        var ct = timeout.Token;
        var seen = new TaskCompletionSource<JobAttemptContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            effectPlan: new FixtureRerunEffectPlan(), inProcessWorker: (input, attempt, _) =>
            {
                seen.TrySetResult(attempt);
                return ValueTask.FromResult(27);
            });
        var supervisor = fixture.Supervisor;
        var claim = await StartSupervisedAsync(fixture);
        var started = await supervisor.AdvanceAsync(claim, ct);
        var attempt = await seen.Task.WaitAsync(ct);
        await Assert.That(attempt.WorkId).IsEqualTo(claim.WorkId);
        await Assert.That(attempt.AttemptId).IsEqualTo(started.LaunchId ?? throw new InvalidOperationException("Expected non-null value."));

        var disposition = SupervisorDisposition.Waiting;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                disposition = (await supervisor.AdvanceAsync(claim, token)).Disposition;
                return disposition != SupervisorDisposition.Waiting;
            },
            TimeSpan.FromSeconds(40),
            ct);

        await Assert.That(disposition).IsEqualTo(SupervisorDisposition.Committed);
        var outcome = (await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
    }

    [Test]
    public async Task InProcessWorkerCancelsAStoppedStepAndReportsItStopped()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(40)));
        var ct = timeout.Token;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            effectPlan: new FixtureRerunEffectPlan(), inProcessWorker: async (input, _, token) =>
            {
                entered.TrySetResult();
                try
                {
                    await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
                    return input;
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    cancelled.TrySetResult();
                    throw;
                }
            });
        var claim = await StartSupervisedAsync(fixture);
        var launch = (await fixture.Supervisor.AdvanceAsync(claim, ct)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        await entered.Task.WaitAsync(ct);

        await using var scope = fixture.OpenEffectScope();
        var launcher = scope.ServiceProvider.GetRequiredService<InProcessWorkerLauncher>();
        var handed = new IsolatedWorkerLaunch(((await SqlSupervisorAndBatchStore.LoadLaunchAsync(fixture.Documents, launch, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Request);
        var retire = new IsolatedWorkerStop { Scope = new(claim.Address.Tenant, claim.Address.Scope) };
        await Assert.That((await launcher.LookupAsync(handed, ct)).State).IsEqualTo(IsolatedWorkerState.Running);
        var stopped = await launcher.StopAsync(handed, retire, ct);
        await cancelled.Task.WaitAsync(ct);
        await Assert.That(stopped.State).IsEqualTo(IsolatedWorkerState.Stopped);
        await Assert.That(stopped.ActualSpend).IsEqualTo(0L);
        await Assert.That((await launcher.LookupAsync(handed, ct)).State).IsEqualTo(IsolatedWorkerState.Stopped);
        var unknown = new IsolatedWorkerLaunch(handed.Request with { LaunchId = Guid.NewGuid() });
        await Assert.That((await launcher.StopAsync(unknown, retire, ct)).State).IsEqualTo(IsolatedWorkerState.Stopped);
    }

    [Test]
    public async Task InProcessWorkerOutputSurvivesARestartWithoutRunningTheHandlerAgain()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(40)));
        var ct = timeout.Token;
        int invocations = 0;
        await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            effectPlan: new FixtureRerunEffectPlan(), inProcessWorker: (input, _, _) =>
            {
                Interlocked.Increment(ref invocations);
                return ValueTask.FromResult(27);
            });
        var claim = await StartSupervisedAsync(fixture);
        var launchId = (await fixture.Supervisor.AdvanceAsync(claim, ct)).LaunchId
            ?? throw new InvalidOperationException("Expected non-null value.");
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token => await FindOutputAsync(fixture, launchId, token) is not null,
            TimeSpan.FromSeconds(40),
            ct);

        var launch = (await SqlSupervisorAndBatchStore.LoadLaunchAsync(fixture.Documents, launchId, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        using var restarted = new InProcessWorkerLauncher(fixture.Services.GetRequiredService<DurableWorkerHandlers>(),
            fixture.Services.GetRequiredService<IServiceScopeFactory>(), fixture.Documents);

        var seen = await restarted.LookupAsync(new IsolatedWorkerLaunch(launch.Request), ct);
        await Assert.That(seen.State).IsEqualTo(IsolatedWorkerState.Succeeded);
        await Assert.That(seen.Result.GetInt32()).IsEqualTo(27);
        await Assert.That(await restarted.VerifyAsync(launch.Request, seen.Artifact ?? throw new InvalidOperationException("Expected non-null value."), seen.Result, ct)).IsTrue();
        await Assert.That(await restarted.VerifyAsync(launch.Request with { EffectId = Guid.NewGuid() }, seen.Artifact!, seen.Result, ct)).IsFalse();
        await Assert.That(Volatile.Read(ref invocations)).IsEqualTo(1);
        await Assert.That((await restarted.LookupAsync(new IsolatedWorkerLaunch(launch.Request with { LaunchId = Guid.NewGuid() }), ct)).State)
            .IsEqualTo(IsolatedWorkerState.Missing);
    }

    // The listener is process-wide, so it shares a constraint key with the tracing suite, which captures spans by name alone.
    // A handler that cannot work now gives its attempt back: the launch reads as deferred, closes with every reservation
    // released and no attempt spent, and the step runs again on attempt 1 under the same effect identity.
    [Test]
    public async Task InProcessHandlerDeferralReleasesTheLaunchAndSpendsNoAttempt()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        var log = new HandlerFaultLog();
        var runs = new ConcurrentQueue<JobAttemptContext>();
        var limits = NewSupervisorLimits();
        await using var fixture = await Fixture.StartAsync(supervisedLimits: limits, terminalFirst: true, effects: true,
            effectPlan: new FixtureRerunEffectPlan(), configureProducer: services => services.AddSingleton<ILoggerProvider>(log),
            inProcessWorker: (_, attempt, _) =>
            {
                runs.Enqueue(attempt);
                return runs.Count == 1
                    ? throw new JobDeferredException(DateTimeOffset.UtcNow.AddMinutes(1), "classifier throttled")
                    : ValueTask.FromResult(27);
            });
        var supervisor = fixture.Supervisor;
        var claim = await StartSupervisedAsync(fixture);
        var first = (await supervisor.AdvanceAsync(claim, ct)).LaunchId!.Value;

        var deferred = SupervisorDisposition.Waiting;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                deferred = (await supervisor.AdvanceAsync(claim, token)).Disposition;
                return deferred != SupervisorDisposition.Waiting;
            },
            TimeSpan.FromSeconds(40),
            ct);

        await Assert.That(deferred).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        var stored = await fixture.ReadSupervisorLaunchAsync(first);
        await Assert.That(stored.GetProperty("Deferred").GetBoolean()).IsTrue();
        await Assert.That(stored.GetProperty("WaitReason").GetString()).IsEqualTo("classifier throttled");
        await Assert.That((await supervisor.ReadProviderOccupancyAsync(claim.Address.Tenant)).Total).IsEqualTo(0);
        {
            var budget = (await SqlSupervisorAndBatchStore.LoadBudgetAsync(fixture.Documents, limits.Budget, ct))!;
            await Assert.That((budget.Cpu, budget.Providers, budget.Spend)).IsEqualTo((0, 0, 0L));
        }

        claim = await ReclaimDeferredAsync(fixture, supervisor, claim, first);
        var second = (await supervisor.AdvanceAsync(claim, ct)).LaunchId!.Value;
        await Assert.That(second).IsNotEqualTo(first);
        var disposition = SupervisorDisposition.Waiting;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                disposition = (await supervisor.AdvanceAsync(claim, token)).Disposition;
                return disposition != SupervisorDisposition.Waiting;
            },
            TimeSpan.FromSeconds(40),
            ct);

        await Assert.That(disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1))!.Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.Succeeded);
        var relaunched = await fixture.ReadSupervisorLaunchAsync(second);
        await Assert.That(relaunched.GetProperty("DeferredLaunches").GetInt32()).IsEqualTo(1);
        var attempts = runs.ToArray();
        await Assert.That(attempts.Length).IsEqualTo(2);
        await Assert.That(attempts[1].EffectId).IsEqualTo(attempts[0].EffectId);
        await Assert.That(log.Faults.Count(fault => fault.Id.Id == 1210)).IsEqualTo(0);
    }

    [Test]
    [NotInParallel(nameof(DurableTracingTests))]
    public async Task InProcessHandlerFaultIsLoggedOnceAndRecordedOnTheLaunchSpan()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(40)));
        var ct = timeout.Token;
        var marker = "handler fault " + Guid.NewGuid().ToString("N");
        var log = new HandlerFaultLog();
        var spans = new ConcurrentQueue<Activity>();
        var faulted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == BifrostDurableTelemetry.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity =>
            {
                if (!(activity.OperationName == "bifrost.durable.in_process.execute" && activity.StatusDescription == nameof(InvalidOperationException)))
                {
                    return;
                }

                spans.Enqueue(activity);
                faulted.TrySetResult();
            },
        };
        ActivitySource.AddActivityListener(listener);
        await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            effectPlan: new FixtureRerunEffectPlan(), configureProducer: services => services.AddSingleton<ILoggerProvider>(log),
            inProcessWorker: (_, _, _) => throw new InvalidOperationException(marker));
        var claim = await StartSupervisedAsync(fixture);
        var launch = (await fixture.Supervisor.AdvanceAsync(claim, ct)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        await faulted.Task.WaitAsync(ct);

        var disposition = SupervisorDisposition.Waiting;
        while (disposition == SupervisorDisposition.Waiting)
        {
            await Task.Yield();
            disposition = (await fixture.Supervisor.AdvanceAsync(claim, ct)).Disposition;
        }

        var logged = log.Faults.Where(fault => fault.Exception?.Message == marker).ToArray();
        await Assert.That(logged.Length).IsEqualTo(1);
        await Assert.That(logged[0].Id.Id).IsEqualTo(1210);
        await Assert.That(logged[0].Message).Contains(launch.ToString());
        var span = spans.Single(activity => activity.GetTagItem("bifrost.launch.id")?.ToString() == launch.ToString());
        await Assert.That(span.Status).IsEqualTo(ActivityStatusCode.Error);
        await Assert.That(span.Events.Any(item => item.Name == "exception")).IsTrue();
    }

    private sealed class HandlerFaultLog : ILoggerProvider, ILogger
    {
        public ConcurrentQueue<(EventId Id, string Message, Exception? Exception)> Faults { get; } = new();

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Error;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= LogLevel.Error)
            {
                this.Faults.Enqueue((eventId, formatter(state, exception), exception));
            }
        }

        public void Dispose() { }
    }

    private static Task<InProcessLaunchOutputDocument?> FindOutputAsync(Fixture fixture, Guid launchId, CancellationToken ct) =>
        SqlSupervisorAndBatchStore.LoadLaunchOutputAsync(fixture.Documents, launchId, ct);

    [Test]
    public async Task InProcessWorkerReplacesOnlyAnUnregisteredDefaultLauncher()
    {
        var services = new ServiceCollection();
        services.AddBifrostInProcessWorker();
        services.AddBifrostInProcessWorker();
        await Assert.That(services.Count(service => service.ServiceType == typeof(IIsolatedWorkerLauncher))).IsEqualTo(1);

        var isolated = new ServiceCollection();
        isolated.AddSingleton<IIsolatedWorkerLauncher>(new SupervisorRunner());
        await Assert.That(() => isolated.AddBifrostInProcessWorker()).Throws<InvalidOperationException>();
    }
}
