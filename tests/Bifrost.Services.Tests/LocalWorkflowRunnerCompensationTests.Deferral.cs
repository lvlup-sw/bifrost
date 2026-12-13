using System.Collections.Concurrent;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

// A handler that throws JobDeferredException gives its attempt back: the local runner frees the pool place, waits until the
// requested time and dispatches the step again without counting an attempt, and fails the step when the time is past its deadline.
public sealed partial class LocalWorkflowRunnerCompensationTests
{
    [Test]
    public async Task DeferringHandlerRunsAgainAtItsRetryTimeWithoutSpendingAnAttempt()
    {
        var times = new ConcurrentQueue<DateTimeOffset>();
        var effects = new ConcurrentQueue<Guid>();
        DateTimeOffset retryAt = default;
        var result = await RunDeferringAsync((attempt, input) =>
        {
            times.Enqueue(DateTimeOffset.UtcNow);
            effects.Enqueue(attempt.EffectId);
            if (times.Count <= 2)
            {
                retryAt = DateTimeOffset.UtcNow.AddMilliseconds(150);
                throw new JobDeferredException(retryAt, "provider throttled");
            }

            return ValueTask.FromResult(input);
        });

        await Assert.That(result.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(result.State.Value).IsEqualTo(10);
        var runs = times.ToArray();
        await Assert.That(runs.Length).IsEqualTo(3);
        await Assert.That(runs[1] - runs[0]).IsGreaterThanOrEqualTo(TimeSpan.FromMilliseconds(140));
        await Assert.That(runs[2] - runs[1]).IsGreaterThanOrEqualTo(TimeSpan.FromMilliseconds(140));
        await Assert.That(effects.Distinct().Count()).IsEqualTo(1);
    }

    [Test]
    public async Task DeferralAtOrPastTheStepDeadlineFailsTheStep()
    {
        int runs = 0;
        var result = await RunDeferringAsync((_, _) =>
        {
            Interlocked.Increment(ref runs);
            throw new JobDeferredException(DateTimeOffset.UtcNow.AddHours(1), "provider throttled");
        });

        await Assert.That(result.Outcome).IsEqualTo(EdgeKind.Failure);
        await Assert.That(runs).IsEqualTo(1);
    }

    [Test]
    public async Task LocalHandlerRetryNeverRetriesADeferral()
    {
        int runs = 0;
        var result = await RunDeferringAsync((_, input) =>
        {
            return Interlocked.Increment(ref runs) == 1
                ? throw new JobDeferredException(DateTimeOffset.UtcNow, "provider throttled")
                : ValueTask.FromResult(input);
        }, new LocalHandlerRetry { MaximumAttempts = 5, Budget = TimeSpan.FromMinutes(1), Delay = TimeSpan.Zero, ShouldRetry = static _ => true });

        await Assert.That(result.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(runs).IsEqualTo(2);
    }

    [Test]
    public async Task JobDeferredExceptionRefusesAMissingOrOversizedReason()
    {
        var at = DateTimeOffset.UtcNow;
        await Assert.That(() => new JobDeferredException(at, null!)).Throws<ArgumentNullException>();
        await Assert.That(() => new JobDeferredException(at, "")).Throws<ArgumentException>();
        await Assert.That(() => new JobDeferredException(at, " ")).Throws<ArgumentException>();
        await Assert.That(() => new JobDeferredException(at, new string('r', JobDeferredException.MaxReasonLength + 1)))
            .Throws<ArgumentOutOfRangeException>();
        var longest = new JobDeferredException(at, new string('r', JobDeferredException.MaxReasonLength));
        await Assert.That(longest.Reason.Length).IsEqualTo(256);
        await Assert.That(longest.RetryAt).IsEqualTo(at);
        await Assert.That(new JobDeferredException(at, "r").Reason).IsEqualTo("r");
    }

    [Test]
    public async Task DeferralOfALongestOperationKeyDerivesAKeyWithinTheIdentifierLimit()
    {
        var keys = new ConcurrentQueue<string>();
        var result = await RunDeferringAsync((attempt, input) =>
        {
            keys.Enqueue(attempt.Operation.Value);
            return keys.Count == 1
                ? throw new JobDeferredException(DateTimeOffset.UtcNow, "provider throttled")
                : ValueTask.FromResult(input);
        }, longOperation: true);

        await Assert.That(result.Outcome).IsEqualTo(EdgeKind.Success);
        var seen = keys.ToArray();
        await Assert.That(seen.Length).IsEqualTo(2);
        await Assert.That(seen[0].Length).IsEqualTo(128);
        await Assert.That(seen[1].Length).IsLessThanOrEqualTo(128);
        await Assert.That(seen[1]).EndsWith(":attempt-1:deferred-1");
        await Assert.That(seen[1]).IsNotEqualTo(seen[0]);
    }

    [Test]
    public async Task DeferralBeyondOneTimerIntervalWaitsInPartsAndRunsAgain()
    {
        var clock = new JumpingClock();
        int runs = 0;
        var result = await RunDeferringAsync((_, input) =>
        {
            return Interlocked.Increment(ref runs) == 1
                ? throw new JobDeferredException(clock.GetUtcNow().AddDays(60), "provider throttled")
                : ValueTask.FromResult(input);
        }, farDeadline: true, clock: clock);

        await Assert.That(result.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(runs).IsEqualTo(2);
        await Assert.That(clock.Timers).IsGreaterThanOrEqualTo(2);
    }

    private static DateTimeOffset FarDeadline(SagaState _) => DateTimeOffset.UtcNow.AddDays(90);

    private static OperationKey LongOperation(SagaState _) => new(new string('k', 128));

    // A clock whose timers fire at once and move the clock forward by their due time, so a wait of weeks takes no real time.
    private sealed class JumpingClock : TimeProvider
    {
        private long ticks = DateTimeOffset.UtcNow.UtcTicks;
        private int timers;

        public int Timers => Volatile.Read(ref this.timers);

        public override DateTimeOffset GetUtcNow() => new(Interlocked.Read(ref this.ticks), TimeSpan.Zero);

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            Interlocked.Increment(ref this.timers);
            Interlocked.Add(ref this.ticks, dueTime.Ticks);
            return System.CreateTimer(callback, state, TimeSpan.Zero, Timeout.InfiniteTimeSpan);
        }
    }

    // One dispatch step whose deadline is ten minutes out and whose retry policy allows a single attempt, so any rerun after a
    // deferral is proof that the deferral did not count.
    private static async Task<LocalWorkflowRunResult<SagaState>> RunDeferringAsync(
        Func<JobAttemptContext, int, ValueTask<int>> handler,
        LocalHandlerRetry? handlerRetry = null,
        bool longOperation = false,
        bool farDeadline = false,
        TimeProvider? clock = null)
    {
        var svc = Service.Create("local-defer-svc");
        var pool = svc.Pool("main");
        var stateSchema = new Schema<SagaState>(StateSchemaId);
        var intSchema = new Schema<int>(IntSchemaId);
        var applyJob = svc.Job("apply", 1, intSchema, intSchema).In(pool).Handler("worker.apply");
        svc.Workflow("deferring", 1, stateSchema)
            .Dispatch(
                "reserve",
                applyJob,
                d =>
                {
                    d.Request("coord.req10", RequestTen).OnSuccess("coord.add.reserve", ApplyReserve);
                    if (farDeadline)
                    {
                        d.Deadline("coord.dl.far", FarDeadline);
                    }
                    else
                    {
                        d.Deadline("coord.dl", FutureDeadline);
                    }

                    if (longOperation)
                    {
                        d.Operation("coord.op.long", LongOperation);
                    }
                },
                static policy => policy.Retry(1, TimeSpan.Zero));

        var compiled = ServiceCompiler.Compile(svc.Build()).Service!;
        var typedApply = new TypedJob<int, int>(applyJob.Key, intSchema, intSchema);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .BindLocal(typedApply, "worker.apply", (attempt, input, _) => handler(attempt, input), handlerRetry)
            .Build();
        await using var dispatcher = new LocalDispatcher(
            compiled.Dispatcher,
            worker,
            compiled.Digest,
            new Dictionary<string, LocalPoolLimits>
            {
                ["main"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 1 },
            });
        var jobs = new LocalWorkflowJobs()
            .Bind(typedApply, LocalCompJsonContext.Default.Int32, LocalCompJsonContext.Default.Int32);
        var runner = new LocalWorkflowRunner(compiled, new TestContinuationBindings(), dispatcher, jobs, clock);
        return await runner.RunAsync(
            new VersionedKey("deferring", 1),
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "run-" + Guid.NewGuid().ToString("N") },
            new SagaState(0, []),
            LocalCompJsonContext.Default.SagaState);
    }
}
