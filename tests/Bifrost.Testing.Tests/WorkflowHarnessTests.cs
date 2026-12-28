using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Tests.Shared;

namespace Bifrost.Testing.Tests;

public sealed class WorkflowHarnessTests
{
    private static readonly DateTimeOffset Start = DateTimeOffset.UnixEpoch;
    private static readonly WorkflowHandle<int> Reminder = new("billing", "reminder", 1, "invoice.v1");
    private static readonly TypedJob<string, int> Send = new(new("send", 1), new("request.v1"), new("receipt.v1"));
    private static readonly TypedJob<string, int> Other = new(new("secondary", 1), new("request.v1"), new("receipt.v1"));
    private static readonly WorkflowSignal<int> Payment = new("payment", new("payment.v1", 1));

    [Test]
    public async Task ZeroAndSingleStepBudgetsDoNotOvershootOrMisreportExactCompletion()
    {
        await using var harness = Create().Fake(Send, _ => 12);
        var zero = await harness.RunUntilIdleAsync(0);
        await Assert.That(zero.BudgetExhausted).IsTrue();
        await Assert.That(zero.Steps).IsEqualTo(0);
        await Assert.That(zero.NextTimer).IsNull();
        var first = await harness.RunUntilIdleAsync(1);
        await Assert.That(first.BudgetExhausted).IsTrue();
        await Assert.That(first.NextTimer).IsEqualTo(Start.AddDays(3));
        await Assert.That(harness.Invocations(Send)).IsEmpty();
        var second = await harness.RunUntilIdleAsync(1);
        await Assert.That(second.BudgetExhausted).IsTrue();
        await Assert.That(second.NextTimer).IsEqualTo(Start.AddDays(10));
        await Assert.That(harness.Invocations(Send).Single()).IsEqualTo("invoice-10");
        var last = await harness.RunUntilIdleAsync(1);
        await Assert.That(last.BudgetExhausted).IsFalse();
        await Assert.That(last.Steps).IsEqualTo(1);
        await Assert.That(last.NextTimer).IsNull();
        await Assert.That((last.Result ?? throw new InvalidOperationException("Expected non-null value.")).Outcome).IsEqualTo(EdgeKind.TimedOut);
        await Assert.That(last.Result.State).IsEqualTo(-12);
        await Assert.That((await harness.RunUntilIdleAsync(0)).BudgetExhausted).IsFalse();
    }

    [Test]
    public async Task VirtualAdvanceHonorsDeadlineAndPreservesAnUnspentTimerOnExhaustion()
    {
        await using var harness = Create().Fake(Send, _ => 12);
        var initial = await harness.AdvanceAsync(TimeSpan.FromDays(4), 1);
        await Assert.That(initial.BudgetExhausted).IsTrue();
        await Assert.That(harness.Clock.GetUtcNow()).IsEqualTo(Start);
        var before = await harness.AdvanceAsync(TimeSpan.FromDays(10) - TimeSpan.FromTicks(1), 1);
        await Assert.That(before.Result).IsNull();
        await Assert.That(before.BudgetExhausted).IsFalse();
        await Assert.That(harness.NextTimer).IsEqualTo(Start.AddDays(10));
        var atDeadline = await harness.AdvanceAsync(TimeSpan.FromTicks(1), 1);
        await Assert.That(TestValue.Required(atDeadline.Result).Outcome).IsEqualTo(EdgeKind.TimedOut);
        await Assert.That(await harness.SignalAsync(Payment, 12, "late")).IsEqualTo(WorkflowSignalDisposition.Ignored);
    }

    [Test]
    public async Task EarlyDuplicateAndConflictingInputReplayOnceWithoutRepeatingEffects()
    {
        int effects = 0;
        await using var harness = Create().Fake(Send, _ => 11 + ++effects);
        await Assert.That(await harness.SignalAsync(Payment, 5, "payment")).IsEqualTo(WorkflowSignalDisposition.Buffered);
        await Assert.That(await harness.SignalAsync(Payment, 5, "payment")).IsEqualTo(WorkflowSignalDisposition.Duplicate);
        await Assert.That(await harness.SignalAsync(Payment, 6, "payment")).IsEqualTo(WorkflowSignalDisposition.Conflict);
        var paid = await harness.RunUntilIdleAsync(2);
        await Assert.That((paid.Result ?? throw new InvalidOperationException("Expected non-null value.")).State).IsEqualTo(7);
        await Assert.That(paid.NextTimer).IsNull();
        await harness.RestartAsync();
        var recovered = await harness.RunUntilIdleAsync(0);
        await Assert.That(TestValue.Required(recovered.Result).State).IsEqualTo(7);
        await Assert.That(harness.Invocations(Send).Single()).IsEqualTo("invoice-10");
        await Assert.That(effects).IsEqualTo(1);
    }

    [Test]
    public async Task RestartDuringBackoffRetainsEmail()
    {
        var effects = 0;
        var attempts = 0;
        var metadata = (JsonTypeInfo<int>)JsonSerializerOptions.Web.GetTypeInfo(typeof(int));
        await using var harness = Create(backoff: true).Fake(Send, async (request, context, token) =>
        {
            await Task.Yield();
            var receipt = await context.RunAsync("email", metadata, _ => ValueTask.FromResult(14 + ++effects), cancellationToken: token);
            return ++attempts == 1 ? throw new InvalidOperationException("retry ledger") : receipt;
        });
        var pending = await harness.AdvanceAsync(TimeSpan.FromDays(3), 2);
        await Assert.That(pending.NextTimer).IsEqualTo(Start.AddDays(3).AddMinutes(1));
        await harness.RestartAsync();
        await harness.RestartAsync();
        var resumed = await harness.RunUntilIdleAsync(1);
        await Assert.That(effects).IsEqualTo(1);
        await Assert.That(attempts).IsEqualTo(2);
        await Assert.That(resumed.NextTimer).IsEqualTo(Start.AddDays(10).AddMinutes(1));
        await Assert.That(await harness.SignalAsync(Payment, 15, "paid")).IsEqualTo(WorkflowSignalDisposition.Consumed);
        await Assert.That(((await harness.RunUntilIdleAsync(0)).Result ?? throw new InvalidOperationException("Expected non-null value.")).State).IsEqualTo(0);
    }

    [Test]
    public async Task CompiledDependencyHasAPermit()
    {
        await using var harness = Create(dependency: "ledger").Fake(Send, _ => 12);
        await Assert.That(((await harness.RunUntilIdleAsync(3)).Result ?? throw new InvalidOperationException("Expected non-null value.")).State).IsEqualTo(-12);
    }

    [Test]
    public async Task RestartRetainsRetryInputsAndCanResumeWithANewPayment()
    {
        var effects = 0;
        var attempts = 0;
        var metadata = (JsonTypeInfo<int>)JsonSerializerOptions.Web.GetTypeInfo(typeof(int));
        await using var harness = Create().Fake(Send, async (request, context, token) =>
        {
            await Task.Yield();
            var receipt = await context.RunAsync("email", metadata, _ => ValueTask.FromResult(14 + ++effects), cancellationToken: token);
            return ++attempts == 1 ? throw new InvalidOperationException("retry ledger") : receipt;
        });
        var pending = await harness.AdvanceAsync(TimeSpan.FromDays(3), 2);
        await Assert.That(pending.NextTimer).IsEqualTo(Start.AddDays(10));
        await Assert.That(harness.Invocations(Send).SequenceEqual(["invoice-10", "invoice-10"])).IsTrue();
        await harness.RestartAsync();
        await Assert.That(harness.NextTimer).IsEqualTo(Start.AddDays(10));
        await Assert.That(await harness.SignalAsync(Payment, 15, "paid")).IsEqualTo(WorkflowSignalDisposition.Consumed);
        var completed = await harness.RunUntilIdleAsync(0);
        await Assert.That((completed.Result ?? throw new InvalidOperationException("Expected non-null value.")).State).IsEqualTo(0);
        await Assert.That(completed.NextTimer).IsNull();
        await Assert.That(harness.Invocations(Send).Length).IsEqualTo(2);
        await Assert.That(attempts).IsEqualTo(2);
        await Assert.That(effects).IsEqualTo(1);
    }

    [Test]
    [Arguments(LocalApprovalDecision.Approved, 1)]
    [Arguments(LocalApprovalDecision.Rejected, 0)]
    [Arguments(LocalApprovalDecision.TimedOut, 0)]
    public async Task ReviewWaitsForAnExplicitDecisionAndRetainsItOnRestart(LocalApprovalDecision decision, int attempts)
    {
        await using var harness = Create(review: true).Fake(Send, _ => 12);
        var review = await harness.RunUntilIdleAsync(1);
        await Assert.That((review.Approval ?? throw new InvalidOperationException("Expected non-null value.")).Grant).IsEqualTo("billing.review");
        await Assert.That(review.NextTimer).IsNull();
        await Assert.That(review.BudgetExhausted).IsFalse();
        await harness.DecideAsync(decision);
        await harness.RestartAsync();
        var completed = await harness.RunUntilIdleAsync(3);
        await Assert.That(completed.Approval).IsNull();
        await Assert.That((completed.Result ?? throw new InvalidOperationException("Expected non-null value.")).State).IsEqualTo(attempts == 1 ? -12 : 10);
        await Assert.That(harness.Invocations(Send).Length).IsEqualTo(attempts);
    }

    [Test]
    public async Task CancellingADriveDoesNotSkipTheOutstandingHandler()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var harness = Create().Fake(Send, (request, _, token) =>
        {
            entered.SetResult();
            return new ValueTask<int>(release.Task.WaitAsync(token));
        });
        using var cancellation = new CancellationTokenSource();
        var drive = harness.AdvanceAsync(TimeSpan.FromDays(3), 2, cancellation.Token);
        await entered.Task;
        await cancellation.CancelAsync();
        await Assert.That(async () => await drive.WaitAsync(CancellationToken.None)).Throws<OperationCanceledException>();
        await Assert.That(() => harness.RestartAsync()).Throws<InvalidOperationException>();
        await Assert.That(harness.Invocations(Send)).IsEmpty();
        release.SetResult(12);
        var completed = await harness.RunUntilIdleAsync(1);
        await Assert.That((completed.Result ?? throw new InvalidOperationException("Expected non-null value.")).State).IsEqualTo(-12);
        await harness.RestartAsync();
        await Assert.That(TestValue.Required((await harness.RunUntilIdleAsync(0)).Result).State).IsEqualTo(-12);
        await Assert.That(harness.Invocations(Send).Length).IsEqualTo(1);
    }

    [Test]
    public async Task InvalidBudgetsAndUnsolicitedDecisionsLeaveTheDriverUnstarted()
    {
        await using var harness = Create().Fake(Send, _ => 12);
        await Assert.That(() => harness.RunUntilIdleAsync(-1)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => harness.AdvanceAsync(TimeSpan.FromTicks(-1), 2)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => harness.DecideAsync(LocalApprovalDecision.Rejected)).Throws<InvalidOperationException>();
        var progress = await harness.RunUntilIdleAsync(0);
        await Assert.That(progress.BudgetExhausted).IsTrue();
        await Assert.That(harness.Clock.GetUtcNow()).IsEqualTo(Start);
        await Assert.That(harness.Invocations(Send)).IsEmpty();
    }

    [Test]
    public async Task SignalWithoutTimeoutNeedsExternalInputAndDoesNotConsumeSteps()
    {
        await using var harness = Create(timed: false).Fake(Send, _ => 12);
        var waiting = await harness.RunUntilIdleAsync(2);
        await Assert.That(waiting.BudgetExhausted).IsFalse();
        await Assert.That(waiting.NextTimer).IsNull();
        await Assert.That(waiting.Result).IsNull();
        await Assert.That(await harness.SignalAsync(Payment, 12, "paid")).IsEqualTo(WorkflowSignalDisposition.Consumed);
        await Assert.That(TestValue.Required((await harness.RunUntilIdleAsync(0)).Result).State).IsEqualTo(0);
    }

    [Test]
    public async Task InvalidTimerDoesNotLeaveADeadlineInTheWorkflowClock()
    {
        await using var harness = Create().Fake(Send, _ => 12);
        await Assert.That(() =>
        {
            using var timer = harness.Clock.CreateTimer(static _ => { }, null, TimeSpan.FromMilliseconds(-2), Timeout.InfiniteTimeSpan);
        }).Throws<ArgumentOutOfRangeException>();
        await Assert.That(harness.NextTimer).IsNull();
    }

    [Test]
    public async Task DisposalQuiescesAnInterruptedFakeWithoutRecordingFailure()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var harness = Create().Fake(Send, async (_, _, token) =>
        {
            entered.SetResult();
            try
            {
                await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
                return 1;
            }
            finally
            {
                stopped.SetResult();
            }
        });
        var drive = harness.RunUntilIdleAsync(2);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var queued = harness.RunUntilIdleAsync(1);
        await Task.WhenAll(harness.DisposeAsync().AsTask(), harness.DisposeAsync().AsTask()).WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(async () => await drive.WaitAsync(CancellationToken.None)).Throws<ObjectDisposedException>();
        await Assert.That(async () => await queued.WaitAsync(TimeSpan.FromSeconds(10))).Throws<ObjectDisposedException>();
        await Assert.That(stopped.Task.IsCompletedSuccessfully).IsTrue();
        await Assert.That(harness.Invocations(Send)).IsEmpty();
        await Assert.That(() => harness.RestartAsync()).Throws<ObjectDisposedException>();
    }

    [Test]
    public async Task DivergencePreservesTheOriginalReplayCursor()
    {
        var changed = false;
        var calls = 0;
        await using var harness = Create(project: () => changed).Fake(Send, _ => ++calls);
        await harness.RunUntilIdleAsync(3);
        changed = true;
        await Assert.That(() => harness.RestartAsync()).Throws<InvalidOperationException>();
        changed = false;
        await harness.RestartAsync();
        await Assert.That(((await harness.RunUntilIdleAsync(0)).Result ?? throw new InvalidOperationException("Expected non-null value.")).State).IsEqualTo(-1);
        await Assert.That(calls).IsEqualTo(1);
    }

    [Test]
    public async Task ExplicitPermitsArePositiveAndAgreeAcrossPools()
    {
        await using var harness = Create(dependency: "ledger", shared: true).Fake(Send, _ => 12).Fake(Other, _ => 13);
        await Assert.That(() => harness.WithDependencyLimit("ledger", 0)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => harness.WithDependencyLimit("other", 2)).Throws<ArgumentException>();
        harness.WithDependencyLimit("ledger", 2);
        await Assert.That(((await harness.RunUntilIdleAsync(3)).Result ?? throw new InvalidOperationException("Expected non-null value.")).State).IsEqualTo(-12);
        await Assert.That(() => harness.WithDependencyLimit("ledger", 1)).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task ReplayPreservesCompensationInvocationAndRollbackIdentity()
    {
        await using var harness = Create(shared: true, rollback: true)
            .Fake(Send, _ => 11)
            .Fake(Other, request => request.StartsWith("invoice-", StringComparison.Ordinal)
                ? throw new InvalidOperationException("declined") : 22);
        var original = await harness.RunUntilIdleAsync(2);
        await Assert.That((original.Result ?? throw new InvalidOperationException("Expected non-null value.")).RolledBack).IsTrue();
        var requests = harness.Invocations(Other);
        await Assert.That(requests.Length).IsEqualTo(2);
        await Assert.That(requests[1].Contains("11", StringComparison.Ordinal)).IsTrue();
        await harness.RestartAsync();
        await Assert.That(TestValue.Required((await harness.RunUntilIdleAsync(0)).Result).RolledBack).IsTrue();
        await Assert.That(harness.Invocations(Other).Length).IsEqualTo(2);
    }

    [Test]
    public async Task PausedForkCannotCancelAnOutstandingSiblingOnRestart()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cancel = new CancellationTokenSource();
        var attempts = 0;
        await using var harness = Create(backoff: true, shared: true, fork: _ => { })
            .Fake(Send, _ => ++attempts == 1 ? throw new InvalidOperationException("ledger unavailable") : 11)
            .Fake(Other, (_, _, token) =>
            {
                entered.TrySetResult();
                return new ValueTask<int>(release.Task.WaitAsync(token));
            });
        var drive = harness.RunUntilIdleAsync(1, cancel.Token);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(SpinWait.SpinUntil(() => harness.NextTimer is not null, TimeSpan.FromSeconds(10))).IsTrue();
        await cancel.CancelAsync();
        await Assert.That(async () => await drive.WaitAsync(CancellationToken.None)).Throws<OperationCanceledException>();
        await Assert.That(() => harness.RestartAsync()).Throws<InvalidOperationException>();
        release.SetResult(22);
        await harness.RunUntilIdleAsync(0);
        await harness.RestartAsync();
        await Assert.That(((await harness.RunUntilIdleAsync(1)).Result ?? throw new InvalidOperationException("Expected non-null value.")).State).IsEqualTo(33);
        await Assert.That(harness.Invocations(Other).Length).IsEqualTo(1);
        await Assert.That(attempts).IsEqualTo(2);
    }

    [Test]
    public async Task ShutdownReleasesTheIdleWaitWhileAForkArmIsInBackoff()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var harness = Create(backoff: true, shared: true, fork: _ => { })
            .Fake(Send, _ => throw new InvalidOperationException("ledger unavailable"))
            .Fake(Other, async (_, _, token) =>
            {
                entered.SetResult();
                try
                {
                    await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
                    return 22;
                }
                finally
                {
                    stopped.SetResult();
                }
            });
        var drive = harness.RunUntilIdleAsync(1);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(SpinWait.SpinUntil(() => harness.NextTimer is not null, TimeSpan.FromSeconds(10))).IsTrue();
        await harness.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(async () => await drive.WaitAsync(CancellationToken.None)).Throws<ObjectDisposedException>();
        await Assert.That(stopped.Task.IsCompletedSuccessfully).IsTrue();
        await Assert.That(harness.Invocations(Other)).IsEmpty();
    }

    [Test]
    public async Task ForkReplayDoesNotDependOnPoolCompletionOrder()
    {
        var rightDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var leftDone = new ManualResetEventSlim();
        var replay = false;
        var effects = 0;

        void Barrier(string binding)
        {
            if (binding == "right-result")
            {
                rightDone.TrySetResult();
            }
            else if (binding == "left-result" && replay)
            {
                leftDone.Set();
            }
            else if (binding == "right-request" && replay && !leftDone.Wait(TimeSpan.FromSeconds(5)))
            {
                throw new InvalidOperationException("The first replay arm did not finish.");
            }
        }

        await using var harness = Create(shared: true, fork: Barrier)
            .Fake(Send, async (_, _, token) =>
            {
                await rightDone.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
                Interlocked.Increment(ref effects);
                return 11;
            })
            .Fake(Other, _ =>
            {
                Interlocked.Increment(ref effects);
                return 22;
            });
        await Assert.That(((await harness.RunUntilIdleAsync(1)).Result ?? throw new InvalidOperationException("Expected non-null value.")).State).IsEqualTo(33);
        replay = true;
        await harness.RestartAsync();
        await Assert.That(TestValue.Required((await harness.RunUntilIdleAsync(0)).Result).State).IsEqualTo(33);
        await Assert.That(effects).IsEqualTo(2);
    }

    [Test]
    public async Task EquivalentTypedJobsReturnInvocationsAndRejectMismatches()
    {
        var registered = new TypedJob<string, int>(Send.Key, new("request.v1"), new("receipt.v1"));
        var equivalentHandle = new TypedJob<string, int>(Send.Key, new("request.v1"), new("receipt.v1"));
        int attempts = 0;

        await using var harness = Create(backoff: true).Fake(registered, (request, _, _) =>
            ++attempts == 1
                ? throw new InvalidOperationException("transient")
                : ValueTask.FromResult(12));

        var progress = await harness.RunUntilIdleAsync(32);
        await Assert.That((progress.Result ?? throw new InvalidOperationException("Expected non-null value.")).Outcome).IsEqualTo(EdgeKind.TimedOut);

        var control = harness.Invocations(registered);
        var equivalent = harness.Invocations(equivalentHandle);
        await Assert.That(control.Length).IsEqualTo(2);
        await Assert.That(equivalent.SequenceEqual(control)).IsTrue();

        var wrongName = new TypedJob<string, int>(new("other", 1), new("request.v1"), new("receipt.v1"));
        var wrongVersion = new TypedJob<string, int>(new("send", 2), new("request.v1"), new("receipt.v1"));
        var wrongInputSchema = new TypedJob<string, int>(Send.Key, new("request.v2"), new("receipt.v1"));
        var wrongOutputSchema = new TypedJob<string, int>(Send.Key, new("request.v1"), new("receipt.v2"));
        var wrongClrType = new TypedJob<int, int>(Send.Key, new("request.v1"), new("receipt.v1"));

        await Assert.That(() => harness.Invocations(wrongName)).Throws<ArgumentException>();
        await Assert.That(() => harness.Invocations(wrongVersion)).Throws<ArgumentException>();
        await Assert.That(() => harness.Invocations(wrongInputSchema)).Throws<ArgumentException>();
        await Assert.That(() => harness.Invocations(wrongOutputSchema)).Throws<ArgumentException>();
        await Assert.That(() => harness.Invocations(wrongClrType)).Throws<ArgumentException>();
    }

    [Test]
    public async Task CatalogWithUnrelatedCalendarRunsUnderVirtualTimeWithGeneratedOrExplicitBindings()
    {
        var schedule = new ScheduleDefinition(
            "daily-other",
            1,
            Other.Key,
            CadenceDefinition.Every(TimeSpan.FromHours(24)),
            "UTC",
            MissedOccurrencePolicy.Coalesce,
            null,
            new BindingReference("daily-input", [PlatformSchemas.Occurrence], "request.v1"));
        var scheduledServiceKey = "billing-scheduled-" + Guid.NewGuid().ToString("N");
        var compilation = ServiceCompiler.Compile(new ServiceDefinition(
            scheduledServiceKey,
            1,
            [new PoolDefinition("main", PoolOrdering.TenantRotation, 4, 1, 1, 4)],
            [
                new JobDefinition(Send.Key, "main", "request.v1", "receipt.v1", JobRecovery.Idempotent, null, null,
                    new("send", ["request.v1"], "receipt.v1")),
                new JobDefinition(Other.Key, "main", "request.v1", "receipt.v1", JobRecovery.Idempotent, null, null,
                    new("secondary", ["request.v1"], "receipt.v1")),
            ],
            [
                new(new("reminder", 1), "invoice.v1", "start",
                [
                    new NodeDefinition("start", NodeKind.Sleep, [new(EdgeKind.Next, "next", "send")], Timeout: TimeSpan.FromDays(3)),
                    new NodeDefinition("send", NodeKind.Dispatch,
                        [
                            new(EdgeKind.Success, "success", "done", new("sent", ["invoice.v1", "receipt.v1"], "invoice.v1")),
                            new(EdgeKind.Failure, "failure"), new(EdgeKind.Cancelled, "cancelled"),
                            new(EdgeKind.Superseded, "superseded"), new(EdgeKind.ReviewRequired, "review"),
                        ],
                        Dispatch: new(Send.Key, new("request", ["invoice.v1"], "request.v1"), null,
                            new("deadline", ["invoice.v1"], PlatformSchemas.Instant))),
                    new NodeDefinition("done", NodeKind.End, []),
                ]),
            ],
            [schedule],
            [],
            [],
            [])
        { NormalizationVersion = 2 });
        var service = compilation.Service ?? throw new InvalidOperationException(string.Join("\n", compilation.Diagnostics));
        var scheduledHandle = new WorkflowHandle<int>(scheduledServiceKey, "reminder", 1, "invoice.v1");
        var explicitBindings = new LocalScheduleBindings(
            service.Dispatcher,
            [LocalScheduleBinding.Create("daily-other", "daily-input", Other, _ => "daily-run")]);

        await using (var explicitHarness = new WorkflowHarness<int>(service, new Bindings(null, null), JsonSerializerOptions.Web, scheduledHandle, 10, Start)
            .WithSchedules(explicitBindings)
            .Fake(Send, _ => 42)
            .Fake(Other, _ => 99))
        {
            var result = await explicitHarness.RunUntilIdleAsync(16);
            await Assert.That((result.Result ?? throw new InvalidOperationException("Expected non-null value.")).Outcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(result.Result.State).IsEqualTo(42);
            await Assert.That(explicitHarness.Invocations(Send).Length).IsEqualTo(1);
            await Assert.That(explicitHarness.Invocations(Other)).IsEmpty();
        }

        LocalScheduleBindings.RegisterGenerated(scheduledServiceKey, (compiled, _) =>
            new LocalScheduleBindings(
                compiled.Dispatcher,
                [LocalScheduleBinding.Create("daily-other", "daily-input", Other, _ => "daily-run")]));

        await using (var generatedHarness = new WorkflowHarness<int>(service, new Bindings(null, null), JsonSerializerOptions.Web, scheduledHandle, 10, Start)
            .Fake(Send, _ => 42)
            .Fake(Other, _ => 99))
        {
            var result = await generatedHarness.RunUntilIdleAsync(16);
            await Assert.That(TestValue.Required(result.Result).Outcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(result.Result.State).IsEqualTo(42);
            await Assert.That(generatedHarness.Invocations(Other)).IsEmpty();
        }

        await using (var missingFakeHarness = new WorkflowHarness<int>(service, new Bindings(null, null), JsonSerializerOptions.Web, scheduledHandle, 10, Start)
            .Fake(Send, _ => 42))
        {
            await Assert.That(async () => await missingFakeHarness.RunUntilIdleAsync(4)).Throws<InvalidOperationException>();
        }
    }

    private static WorkflowHarness<int> Create(bool review = false, bool timed = true, bool backoff = false, string? dependency = null, Func<bool>? project = null, bool shared = false, Action<string>? fork = null, bool rollback = false)
    {
        var entry = review
            ? new NodeDefinition("start", NodeKind.Approval,
                [new(EdgeKind.Approved, "approved", "send"), new(EdgeKind.Rejected, "rejected", "done")], ApprovalGrant: "billing.review")
            : new NodeDefinition("start", NodeKind.Sleep, [new(EdgeKind.Next, "next", "send")], Timeout: TimeSpan.FromDays(3));
        var send = new NodeDefinition("send", NodeKind.Dispatch,
            [
                new(EdgeKind.Success, "success", "wait", new("sent", ["invoice.v1", "receipt.v1"], "invoice.v1")),
                new(EdgeKind.Failure, "failure"), new(EdgeKind.Cancelled, "cancelled"),
                new(EdgeKind.Superseded, "superseded"), new(EdgeKind.ReviewRequired, "review"),
            ],
            Dispatch: new(Send.Key, new("request", ["invoice.v1"], "request.v1"), null,
                new("deadline", ["invoice.v1"], PlatformSchemas.Instant)), Retry: new(2, backoff ? TimeSpan.FromMinutes(1) : TimeSpan.Zero));
        var wait = new NodeDefinition("wait", NodeKind.Signal,
            [
                new(EdgeKind.Signaled, "paid", "done", new("pay", ["invoice.v1", "payment.v1"], "invoice.v1")),
                new(EdgeKind.TimedOut, "expired", null, new("expire", ["invoice.v1"], "invoice.v1")),
            ], Timeout: timed ? TimeSpan.FromDays(7) : null) { Signal = new(Payment.Name, Payment.Contract.Schema) };
        var pool = new PoolDefinition("main", PoolOrdering.TenantRotation, 4, 1, 1, 4);
        var job = new JobDefinition(Send.Key, "main", "request.v1", "receipt.v1", JobRecovery.Idempotent, dependency, null,
            new("send", ["request.v1"], "receipt.v1"));
        NodeDefinition Arm(string name, VersionedKey key) => new(name, NodeKind.Dispatch,
            [
                new(EdgeKind.Success, "success", "join", new(name + "-result", ["invoice.v1", "receipt.v1"], "invoice.v1")),
                new(EdgeKind.Failure, "failure"), new(EdgeKind.Cancelled, "cancelled"),
                new(EdgeKind.Superseded, "superseded"), new(EdgeKind.ReviewRequired, "review"),
            ], Dispatch: new(key, new(name + "-request", ["invoice.v1"], "request.v1"), null,
                new("deadline", ["invoice.v1"], PlatformSchemas.Instant)),
            Retry: backoff ? new(2, TimeSpan.FromMinutes(1)) : null);
        ImmutableArray<NodeDefinition> nodes = fork is null ? [entry, send, wait, new("done", NodeKind.End, [])] :
            [
                new("start", NodeKind.Fork, [new(EdgeKind.Next, "left", "left"), new(EdgeKind.Next, "right", "right")]),
                Arm("left", Send.Key), Arm("right", Other.Key),
                new("join", NodeKind.Join, [new(EdgeKind.Next, "next")],
                    Function: new("merge", ["invoice.v1", PlatformSchemas.JoinArms], "invoice.v1"), JoinSources: ["left", "right"]),
            ];
        if (rollback)
        {
            var undo = new CompensationDefinition("undo")
            {
                Dispatch = new(Other.Key, new("undo-request", ["invoice.v1", PlatformSchemas.Compensation], "request.v1")),
            };
            nodes =
            [
                entry,
                send with { Compensation = undo, Edges = send.Edges.SetItem(0, send.Edges[0] with { Target = "next" }) },
                send with
                {
                    Key = "next",
                    Retry = null,
                    Dispatch = TestValue.Required(send.Dispatch) with { Job = Other.Key },
                    Edges = send.Edges.SetItem(0, send.Edges[0] with { Target = null }),
                },
            ];
        }

        var compilation = ServiceCompiler.Compile(new ServiceDefinition("billing", 1,
            shared ? [pool, pool with { Key = "other" }] : [pool],
            shared ? [job, job with { Key = Other.Key, Pool = "other", Handler = new("secondary", ["request.v1"], "receipt.v1") }] : [job],
            [new(new("reminder", 1), "invoice.v1", "start", nodes)],
            [], [], [], []) { NormalizationVersion = 2 });
        var service = compilation.Service ?? throw new InvalidOperationException(string.Join("\n", compilation.Diagnostics));
        return new WorkflowHarness<int>(service, new Bindings(project, fork), JsonSerializerOptions.Web, Reminder, 10, Start).AddSignal(Payment);
    }

    private sealed class Bindings(Func<bool>? project, Action<string>? fork) : IContinuationBindings
    {
        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments)
        {
            fork?.Invoke(binding.Id);
            return binding.Id switch
            {
                "undo-request" => JsonSerializer.SerializeToElement($"{arguments[0].GetInt32()}-{arguments[1].GetRawText()}"),
                "merge" => JsonSerializer.SerializeToElement(arguments[1].EnumerateArray().Sum(arm => arm.GetProperty("state").GetInt32())),
                "left-result" or "right-result" => arguments[1],
                "left-request" or "right-request" or "request" => JsonSerializer.SerializeToElement(project?.Invoke() == true ? "changed" : $"invoice-{arguments[0].GetInt32()}"),
                "deadline" => JsonSerializer.SerializeToElement(Start.AddDays(30)),
                "sent" => arguments[1],
                "pay" => JsonSerializer.SerializeToElement(arguments[0].GetInt32() - arguments[1].GetInt32()),
                "expire" => JsonSerializer.SerializeToElement(-arguments[0].GetInt32()),
                _ => throw new InvalidOperationException(binding.Id),
            };
        }
    }
}
