using System.Collections.Immutable;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.Time.Testing;

namespace Bifrost.Services.Tests;

/// <summary>
/// Verifies in-process <see cref="LocalWorkflowRunner"/> execution of fixed and dynamic <see cref="NodeKind.Sleep"/>,
/// external <see cref="NodeKind.Signal"/> delivery, early FIFO signal buffering, timeout transitions, and
/// <see cref="JobAttemptContext.RunAsync{T}"/> per-step retry memoization.
/// </summary>
public sealed partial class LocalWorkflowSleepSignalMemoizationTests
{
    private const string StateSchemaId = "sleep.signal.state.v1";
    private const string IntSchemaId = "sleep.signal.int.v1";
    private const string SignalSchemaId = "sleep.signal.webhook.v1";

    public sealed record FlowState(int Total, string Status);

    public sealed record WebhookPayload(int Amount, string Source);

    [JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
    [JsonSerializable(typeof(FlowState))]
    [JsonSerializable(typeof(WebhookPayload))]
    [JsonSerializable(typeof(int))]
    [JsonSerializable(typeof(string))]
    internal sealed partial class SleepSignalTestJsonContext : JsonSerializerContext;

    [Test]
    public async Task FixedAndDynamicSleepAdvanceOnFakeTimeProviderAndConsumeBufferedAndActiveSignals()
    {
        var anchor = new DateTimeOffset(2026, 12, 7, 12, 0, 0, TimeSpan.Zero);
        var clock = new FakeTimeProvider(anchor);
        var svc = Service.Create("local-sleep-signal");
        var pool = svc.Pool("main");
        var stateSchema = new Schema<FlowState>(StateSchemaId);
        var intSchema = new Schema<int>(IntSchemaId);
        var signalSchema = new Schema<WebhookPayload>(SignalSchemaId);

        var job = svc.Job("charge", 1, intSchema, intSchema).In(pool).Handler("worker.charge");
        svc.Workflow("checkout", 1, stateSchema)
            .Sleep("fixed-cooldown", TimeSpan.FromMinutes(2), "await-first-signal")
            .Signal(
                "await-first-signal",
                "payment.webhook",
                signalSchema,
                "coord.apply-signal",
                ApplyWebhook,
                signaled: "dynamic-backoff",
                timedOut: "expired",
                onTimedOutBinding: "coord.on-timeout",
                onTimedOut: MarkTimedOut,
                policy: static p => p.Timeout(TimeSpan.FromMinutes(10)))
            .Sleep("dynamic-backoff", "coord.select-backoff", SelectBackoff, "await-second-signal")
            .Signal(
                "await-second-signal",
                "payment.webhook",
                signalSchema,
                "coord.apply-signal",
                ApplyWebhook,
                signaled: "charge-step",
                timedOut: "expired",
                onTimedOutBinding: "coord.on-timeout",
                onTimedOut: MarkTimedOut,
                policy: static p => p.Timeout(TimeSpan.FromMinutes(10)))
            .Dispatch(
                "charge-step",
                job,
                static d => d
                    .Request("coord.req", ProjectTotal)
                    .Deadline("coord.dl", SelectMaxDeadline)
                    .OnSuccess("coord.charged", ApplyCharged, "done"))
            .End("done")
            .End("expired");

        var compiled = ServiceCompiler.Compile(svc.Build()).Service!;
        var typedJob = new TypedJob<int, int>(job.Key, intSchema, intSchema);
        var workerBindings = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(typedJob, "worker.charge", static (_, amount, _) => ValueTask.FromResult(amount + 5));
        await using var dispatcher = new LocalDispatcher(
            compiled.Dispatcher,
            workerBindings.Build(),
            compiled.Digest,
            new Dictionary<string, LocalPoolLimits>
            {
                ["main"] = new() { Pending = 16, PendingPerTenant = 16, Concurrency = 4 },
            },
            clock);
        var jobs = new LocalWorkflowJobs()
            .Bind(typedJob, SleepSignalTestJsonContext.Default.Int32, SleepSignalTestJsonContext.Default.Int32);
        var timers = new TimerSignalingTimeProvider(clock);
        var runner = new LocalWorkflowRunner(compiled, new TestBindings(anchor), dispatcher, jobs, timers);

        var blankKey = await Assert.ThrowsAsync<ArgumentException>(async () =>
            await runner.DeliverSignalAsync(
                new LocalWorkflowScope { Tenant = "tenant-a", Scope = "order-1" },
                new WorkflowSignal { Name = "payment.webhook", DeliveryKey = " ", PayloadSchema = SignalSchemaId },
                new WebhookPayload(25, "early"),
                SleepSignalTestJsonContext.Default.WebhookPayload));
        await Assert.That(blankKey!.ParamName).IsEqualTo("signal");
        var noGeneration = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await runner.DeliverSignalAsync(
                new LocalWorkflowScope { Tenant = "tenant-a", Scope = "order-1", Generation = 0 },
                new WorkflowSignal { Name = "payment.webhook", DeliveryKey = "deliv-0", PayloadSchema = SignalSchemaId },
                new WebhookPayload(25, "early"),
                SleepSignalTestJsonContext.Default.WebhookPayload));
        await Assert.That(noGeneration!.ParamName).IsEqualTo("scope");
        var blankTenant = await Assert.ThrowsAsync<ArgumentException>(async () =>
            await runner.RunAsync(
                new VersionedKey("checkout", 1),
                new LocalWorkflowScope { Tenant = " ", Scope = "order-1" },
                new FlowState(10, "init"),
                SleepSignalTestJsonContext.Default.FlowState));
        await Assert.That(blankTenant!.ParamName).IsEqualTo("scope");

        var early = await runner.DeliverSignalAsync(
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "order-1" },
            new WorkflowSignal { Name = "payment.webhook", DeliveryKey = "deliv-1", PayloadSchema = SignalSchemaId },
            new WebhookPayload(25, "early"),
            SleepSignalTestJsonContext.Default.WebhookPayload);
        await Assert.That(early.Disposition).IsEqualTo(LocalSignalDeliveryDisposition.Buffered);

        var duplicateEarly = await runner.DeliverSignalAsync(
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "order-1" },
            new WorkflowSignal { Name = "payment.webhook", DeliveryKey = "deliv-1", PayloadSchema = SignalSchemaId },
            new WebhookPayload(25, "early"),
            SleepSignalTestJsonContext.Default.WebhookPayload);
        await Assert.That(duplicateEarly.Disposition).IsEqualTo(LocalSignalDeliveryDisposition.Duplicate);

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await runner.DeliverSignalAsync(
                new LocalWorkflowScope { Tenant = "tenant-a", Scope = "order-1" },
                new WorkflowSignal { Name = "payment.webhook", DeliveryKey = "deliv-1", PayloadSchema = SignalSchemaId },
                new WebhookPayload(999, "tampered"),
                SleepSignalTestJsonContext.Default.WebhookPayload));

        var runTask = runner.RunAsync(
            new VersionedKey("checkout", 1),
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "order-1" },
            new FlowState(10, "init"),
            SleepSignalTestJsonContext.Default.FlowState);

        await timers.WaitForArmedTimersAsync(1);
        await Assert.That(runTask.IsCompleted).IsFalse();

        clock.Advance(TimeSpan.FromMinutes(2));
        await timers.WaitForArmedTimersAsync(2);
        await Assert.That(runTask.IsCompleted).IsFalse();

        clock.Advance(TimeSpan.FromSeconds(35));
        await timers.WaitForArmedTimersAsync(3);
        await Assert.That(runTask.IsCompleted).IsFalse();

        var active = await runner.DeliverSignalAsync(
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "order-1" },
            new WorkflowSignal { Name = "payment.webhook", DeliveryKey = "deliv-2", PayloadSchema = SignalSchemaId },
            new WebhookPayload(40, "live"),
            SleepSignalTestJsonContext.Default.WebhookPayload);
        await Assert.That(active.Disposition).IsEqualTo(LocalSignalDeliveryDisposition.Consumed);

        var completed = await runTask;
        await Assert.That(completed.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(completed.State.Total).IsEqualTo(80);
        await Assert.That(completed.State.Status).IsEqualTo("charged");
    }

    [Test]
    public async Task SignalWaitExpiresAlongTimedOutEdgeWhenDeadlineElapses()
    {
        await using var dispatcher = CreateSignalDispatcher(out var clock, out var timers, out var runner);
        var runTask = runner.RunAsync(
            new VersionedKey("await-only", 1),
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "order-timeout" },
            new FlowState(7, "waiting"),
            SleepSignalTestJsonContext.Default.FlowState);

        await timers.WaitForArmedTimersAsync(1);
        await Assert.That(runTask.IsCompleted).IsFalse();

        clock.Advance(TimeSpan.FromMinutes(5));
        var timedOut = await runTask;
        await Assert.That(timedOut.Outcome).IsEqualTo(EdgeKind.TimedOut);
        await Assert.That(timedOut.State.Status).IsEqualTo("timed-out");
        await Assert.That(timedOut.State.Total).IsEqualTo(-7);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DispatcherJoinsAnActiveScheduledSignalWaitOnShutdown(bool abort)
    {
        await using var dispatcher = CreateSignalDispatcher(out _, out var timers, out var runner);
        var run = dispatcher.StartScheduledWorkflow(
            runner,
            new VersionedKey("await-only", 1),
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "scheduled" },
            JsonSerializer.SerializeToElement(new FlowState(7, "waiting"), SleepSignalTestJsonContext.Default.FlowState));
        await timers.WaitForArmedTimersAsync(1);
        await Assert.That(run.IsCompleted).IsFalse();
        var stopping = abort ? dispatcher.AbortAsync() : dispatcher.DisposeAsync().AsTask();
        await stopping.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(10)));
        await Assert.That(run.IsCompletedSuccessfully).IsTrue();
    }

    [Test]
    public async Task DispatcherSurfacesScheduledWorkflowFaultsDuringShutdown()
    {
        await Assert.That(async () =>
        {
            await using var dispatcher = CreateSignalDispatcher(out _, out _, out var runner);
            var run = dispatcher.StartScheduledWorkflow(
                runner,
                new VersionedKey("missing", 1),
                new LocalWorkflowScope { Tenant = "tenant-a", Scope = "scheduled" },
                JsonSerializer.SerializeToElement(new FlowState(7, "waiting"), SleepSignalTestJsonContext.Default.FlowState));
            await Assert.That(() => run.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(10)))).Throws<ArgumentException>();
        }).Throws<ArgumentException>();
    }

    private static LocalDispatcher CreateSignalDispatcher(
        out FakeTimeProvider clock, out TimerSignalingTimeProvider timers, out LocalWorkflowRunner runner)
    {
        var anchor = new DateTimeOffset(2026, 12, 7, 12, 0, 0, TimeSpan.Zero);
        clock = new FakeTimeProvider(anchor);
        var svc = Service.Create("local-signal-timeout");
        var pool = svc.Pool("main");
        var stateSchema = new Schema<FlowState>(StateSchemaId);
        var intSchema = new Schema<int>(IntSchemaId);
        var signalSchema = new Schema<WebhookPayload>(SignalSchemaId);

        var unusedJob = svc.Job("noop", 1, intSchema, intSchema).In(pool).Handler("worker.noop");
        svc.Workflow("await-only", 1, stateSchema)
            .Signal(
                "wait-signal",
                "approval.webhook",
                signalSchema,
                "coord.apply-signal",
                ApplyWebhook,
                signaled: "done",
                timedOut: null,
                onTimedOutBinding: "coord.on-timeout",
                onTimedOut: MarkTimedOut,
                policy: static p => p.Timeout(TimeSpan.FromMinutes(5)))
            .End("done");

        var compiled = ServiceCompiler.Compile(svc.Build()).Service!;
        var typedJob = new TypedJob<int, int>(unusedJob.Key, intSchema, intSchema);
        var workerBindings = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(typedJob, "worker.noop", static (_, v, _) => ValueTask.FromResult(v));
        var dispatcher = new LocalDispatcher(
            compiled.Dispatcher,
            workerBindings.Build(),
            compiled.Digest,
            new Dictionary<string, LocalPoolLimits>
            {
                ["main"] = new() { Pending = 8, PendingPerTenant = 8, Concurrency = 2 },
            },
            clock);
        timers = new TimerSignalingTimeProvider(clock);
        runner = new LocalWorkflowRunner(
            compiled,
            new TestBindings(anchor),
            dispatcher,
            new LocalWorkflowJobs().Bind(typedJob, SleepSignalTestJsonContext.Default.Int32, SleepSignalTestJsonContext.Default.Int32),
            timers);
        return dispatcher;
    }

    [Test]
    public async Task PolicyTimeoutDoesNotShortenAFixedSleep()
    {
        var svc = Service.Create("local-sleep-policy");
        var pool = svc.Pool("main");
        var intSchema = new Schema<int>(IntSchemaId);
        svc.Job("noop", 1, intSchema, intSchema).In(pool).Handler("worker.noop");
        svc.Workflow("cooldown", 1, new Schema<FlowState>(StateSchemaId))
            .Sleep("cool", TimeSpan.FromSeconds(30), "done", static p => p.Timeout(TimeSpan.FromSeconds(5)))
            .End("done");

        var compiled = ServiceCompiler.Compile(svc.Build()).Service!;
        var table = compiled.Transitions.Single(t => t.Key == new VersionedKey("cooldown", 1));
        await Assert.That(table.Nodes["cool"].Timeout).IsEqualTo(TimeSpan.FromSeconds(30));
    }

    [Test]
    public async Task UndeclaredSignalContractIsRejectedWithoutRecordingTheDelivery()
    {
        var anchor = new DateTimeOffset(2026, 12, 7, 12, 0, 0, TimeSpan.Zero);
        var clock = new FakeTimeProvider(anchor);
        var svc = Service.Create("local-signal-contract");
        var pool = svc.Pool("main");
        var intSchema = new Schema<int>(IntSchemaId);
        var unusedJob = svc.Job("noop", 1, intSchema, intSchema).In(pool).Handler("worker.noop");
        svc.Workflow("await-only", 1, new Schema<FlowState>(StateSchemaId))
            .Signal("wait-signal", "approval.webhook", new Schema<WebhookPayload>(SignalSchemaId), "coord.apply-signal", ApplyWebhook, signaled: "done")
            .End("done");

        var compiled = ServiceCompiler.Compile(svc.Build()).Service!;
        var typedJob = new TypedJob<int, int>(unusedJob.Key, intSchema, intSchema);
        await using var dispatcher = new LocalDispatcher(
            compiled.Dispatcher,
            new WorkerBindings(compiled.Worker, compiled.Digest).Bind(typedJob, "worker.noop", static (_, v, _) => ValueTask.FromResult(v)).Build(),
            compiled.Digest,
            new Dictionary<string, LocalPoolLimits> { ["main"] = new() { Pending = 8, PendingPerTenant = 8, Concurrency = 2 } },
            clock);
        var runner = new LocalWorkflowRunner(
            compiled,
            new TestBindings(anchor),
            dispatcher,
            new LocalWorkflowJobs().Bind(typedJob, SleepSignalTestJsonContext.Default.Int32, SleepSignalTestJsonContext.Default.Int32),
            clock);

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await runner.DeliverSignalAsync(
                new LocalWorkflowScope { Tenant = "tenant-a", Scope = "order-1" },
                new WorkflowSignal { Name = "approval.webhook", DeliveryKey = "deliv-1", PayloadSchema = IntSchemaId },
                5,
                SleepSignalTestJsonContext.Default.Int32));

        var valid = await runner.DeliverSignalAsync(
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "order-1" },
            new WorkflowSignal { Name = "approval.webhook", DeliveryKey = "deliv-1", PayloadSchema = SignalSchemaId },
            new WebhookPayload(5, "fixed"),
            SleepSignalTestJsonContext.Default.WebhookPayload);
        await Assert.That(valid.Disposition).IsEqualTo(LocalSignalDeliveryDisposition.Buffered);

        var completed = await runner.RunAsync(
            new VersionedKey("await-only", 1),
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "order-1" },
            new FlowState(1, "waiting"),
            SleepSignalTestJsonContext.Default.FlowState);
        await Assert.That(completed.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(completed.State.Total).IsEqualTo(6);
    }

    [Test]
    public async Task JobAttemptContextRunAsyncMemoizesCompletedSubStepsAcrossDispatchRetries()
    {
        var anchor = new DateTimeOffset(2026, 12, 7, 12, 0, 0, TimeSpan.Zero);
        var clock = new FakeTimeProvider(anchor);
        var svc = Service.Create("local-memo-svc");
        var pool = svc.Pool("main");
        var stateSchema = new Schema<FlowState>(StateSchemaId);
        var intSchema = new Schema<int>(IntSchemaId);

        var multiCallJob = svc.Job("multi-call", 1, intSchema, intSchema)
            .In(pool)
            .Recovery(JobRecovery.Idempotent)
            .Handler("worker.multi");

        svc.Workflow("memo-flow", 1, stateSchema)
            .Dispatch(
                "run-multi",
                multiCallJob,
                static d => d
                    .Request("coord.req", ProjectTotal)
                    .Deadline("coord.dl", SelectMaxDeadline)
                    .OnSuccess("coord.charged", ApplyCharged),
                static p => p.Retry(2, TimeSpan.Zero));

        var compiled = ServiceCompiler.Compile(svc.Build()).Service!;
        int stepOneExecutions = 0;
        int stepTwoExecutions = 0;

        var typedJob = new TypedJob<int, int>(multiCallJob.Key, intSchema, intSchema);
        var workerBindings = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(typedJob, "worker.multi", async (ctx, seed, ct) =>
            {
                int first = await ctx.RunAsync(
                    "llm-turn-1",
                    SleepSignalTestJsonContext.Default.Int32,
                    _ =>
                    {
                        int callNum = Interlocked.Increment(ref stepOneExecutions);
                        return ValueTask.FromResult(seed + (callNum * 100));
                    },
                    schemaId: IntSchemaId,
                    cancellationToken: ct);

                int second = await ctx.RunAsync(
                    "tool-turn-2",
                    SleepSignalTestJsonContext.Default.Int32,
                    _ =>
                    {
                        if (Interlocked.Increment(ref stepTwoExecutions) == 1)
                        {
                            throw new InvalidOperationException("Transient tool failure on attempt 1.");
                        }

                        return ValueTask.FromResult(first + 50);
                    },
                    schemaId: IntSchemaId,
                    cancellationToken: ct);

                return second;
            });

        await using var dispatcher = new LocalDispatcher(
            compiled.Dispatcher,
            workerBindings.Build(),
            compiled.Digest,
            new Dictionary<string, LocalPoolLimits>
            {
                ["main"] = new() { Pending = 8, PendingPerTenant = 8, Concurrency = 2 },
            },
            clock);
        var runner = new LocalWorkflowRunner(
            compiled,
            new TestBindings(anchor),
            dispatcher,
            new LocalWorkflowJobs().Bind(typedJob, SleepSignalTestJsonContext.Default.Int32, SleepSignalTestJsonContext.Default.Int32),
            clock);

        var result = await runner.RunAsync(
            new VersionedKey("memo-flow", 1),
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "memo-scope-1" },
            new FlowState(5, "start"),
            SleepSignalTestJsonContext.Default.FlowState);

        await Assert.That(result.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(stepOneExecutions).IsEqualTo(1);
        await Assert.That(stepTwoExecutions).IsEqualTo(2);
        await Assert.That(result.State.Total).IsEqualTo(155);
    }

    [Test]
    public async Task MultiMonthSleepAndSignalTimeoutSlicePastRuntimeTimerCeilingOnFakeClock()
    {
        var anchor = new DateTimeOffset(2026, 12, 7, 12, 0, 0, TimeSpan.Zero);
        var clock = new FakeTimeProvider(anchor);
        var timers = new TimerSignalingTimeProvider(clock);
        var svc = Service.Create("local-multi-month");
        var stateSchema = new Schema<FlowState>(StateSchemaId);
        var signalSchema = new Schema<WebhookPayload>(SignalSchemaId);

        svc.Workflow("long-wait", 1, stateSchema)
            .Sleep("long-sleep", TimeSpan.FromDays(60), "long-signal")
            .Signal(
                "long-signal",
                "payment.webhook",
                signalSchema,
                "coord.apply-signal",
                ApplyWebhook,
                signaled: "done",
                timedOut: "done",
                onTimedOutBinding: "coord.on-timeout",
                onTimedOut: MarkTimedOut,
                policy: static p => p.Timeout(TimeSpan.FromDays(60)))
            .End("done")
            .Entry("long-sleep");

        var compiled = ServiceCompiler.Compile(svc.Build()).Service!;
        var workerBindings = new WorkerBindings(compiled.Worker, compiled.Digest);
        await using var dispatcher = new LocalDispatcher(
            compiled.Dispatcher,
            workerBindings.Build(),
            compiled.Digest,
            new Dictionary<string, LocalPoolLimits>(),
            timers);
        var runner = new LocalWorkflowRunner(
            compiled,
            new TestBindings(anchor),
            dispatcher,
            new LocalWorkflowJobs(),
            timers);

        var runTask = runner.RunAsync(
            new VersionedKey("long-wait", 1),
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "long-wait-1" },
            new FlowState(7, "start"),
            SleepSignalTestJsonContext.Default.FlowState);

        await timers.WaitForArmedTimersAsync(1);
        clock.Advance(TimeSpan.FromDays(50));
        await timers.WaitForArmedTimersAsync(2);
        clock.Advance(TimeSpan.FromDays(15));
        await timers.WaitForArmedTimersAsync(3);
        clock.Advance(TimeSpan.FromDays(50));
        await timers.WaitForArmedTimersAsync(4);
        clock.Advance(TimeSpan.FromDays(15));

        var result = await runTask.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        await Assert.That(result.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(result.State).IsEqualTo(new FlowState(-7, "timed-out"));
    }

    private static FlowState ApplyWebhook(FlowState state, WebhookPayload payload) =>
        state with { Total = state.Total + payload.Amount, Status = $"signaled:{payload.Source}" };

    private static FlowState MarkTimedOut(FlowState state) =>
        state with { Total = -state.Total, Status = "timed-out" };

    private static TimeSpan SelectBackoff(FlowState state) =>
        TimeSpan.FromSeconds(state.Total);

    private static int ProjectTotal(FlowState state) => state.Total;

    private static DateTimeOffset SelectMaxDeadline(FlowState state) => DateTimeOffset.MaxValue;

    private static FlowState ApplyCharged(FlowState state, int result) =>
        state with { Total = result, Status = "charged" };

    // Reports when the runner has armed a timer, so a test advances fake time only once the wait is registered.
    private sealed class TimerSignalingTimeProvider(FakeTimeProvider inner) : TimeProvider
    {
        private readonly Lock gate = new();
        private readonly List<(int Count, TaskCompletionSource Ready)> waiters = [];
        private int armed;

        public override long TimestampFrequency => inner.TimestampFrequency;

        public override TimeZoneInfo LocalTimeZone => inner.LocalTimeZone;

        public override DateTimeOffset GetUtcNow() => inner.GetUtcNow();

        public override long GetTimestamp() => inner.GetTimestamp();

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new ObservedTimer(this, inner.CreateTimer(callback, state, dueTime, period));
            if (dueTime != Timeout.InfiniteTimeSpan)
            {
                this.Armed();
            }

            return timer;
        }

        public Task WaitForArmedTimersAsync(int count)
        {
            lock (this.gate)
            {
                if (this.armed >= count)
                {
                    return Task.CompletedTask;
                }

                var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                this.waiters.Add((count, ready));
                return ready.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
            }
        }

        private void Armed()
        {
            List<TaskCompletionSource> released = [];
            lock (this.gate)
            {
                this.armed++;
                for (int i = this.waiters.Count - 1; i >= 0; i--)
                {
                    if (!(this.waiters[i].Count <= this.armed))
                    {
                        continue;
                    }

                    released.Add(this.waiters[i].Ready);
                    this.waiters.RemoveAt(i);
                }
            }

            foreach (var ready in released)
            {
                ready.TrySetResult();
            }
        }

        private sealed class ObservedTimer(TimerSignalingTimeProvider owner, ITimer timer) : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                bool changed = timer.Change(dueTime, period);
                if (dueTime != Timeout.InfiniteTimeSpan)
                {
                    owner.Armed();
                }

                return changed;
            }

            public void Dispose() => timer.Dispose();

            public ValueTask DisposeAsync() => timer.DisposeAsync();
        }
    }

    private sealed class TestBindings(DateTimeOffset anchor) : IContinuationBindings
    {
        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments) =>
            binding.Id switch
            {
                "coord.apply-signal" => JsonSerializer.SerializeToElement(
                    ApplyWebhook(
                        arguments[0].Deserialize(SleepSignalTestJsonContext.Default.FlowState)!,
                        arguments[1].Deserialize(SleepSignalTestJsonContext.Default.WebhookPayload)!),
                    SleepSignalTestJsonContext.Default.FlowState),
                "coord.on-timeout" => JsonSerializer.SerializeToElement(
                    MarkTimedOut(arguments[0].Deserialize(SleepSignalTestJsonContext.Default.FlowState)!),
                    SleepSignalTestJsonContext.Default.FlowState),
                "coord.select-backoff" => JsonSerializer.SerializeToElement(
                    SelectBackoff(arguments[0].Deserialize(SleepSignalTestJsonContext.Default.FlowState)!).ToString("c", CultureInfo.InvariantCulture),
                    SleepSignalTestJsonContext.Default.String),
                "coord.req" => JsonSerializer.SerializeToElement(
                    arguments[0].Deserialize(SleepSignalTestJsonContext.Default.FlowState)!.Total,
                    SleepSignalTestJsonContext.Default.Int32),
                "coord.dl" => JsonSerializer.SerializeToElement(anchor.AddHours(1).ToString("O", CultureInfo.InvariantCulture), SleepSignalTestJsonContext.Default.String),
                "coord.charged" => JsonSerializer.SerializeToElement(
                    arguments[0].Deserialize(SleepSignalTestJsonContext.Default.FlowState)! with
                    {
                        Total = arguments[1].GetInt32(),
                        Status = "charged",
                    },
                    SleepSignalTestJsonContext.Default.FlowState),
                _ => throw new InvalidOperationException($"Unknown test binding '{binding.Id}'."),
            };
    }
}
