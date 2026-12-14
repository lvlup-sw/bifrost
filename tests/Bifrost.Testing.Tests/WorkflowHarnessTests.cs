using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Testing.Tests;

public sealed class WorkflowHarnessTests
{
    private static readonly DateTimeOffset Start = DateTimeOffset.UnixEpoch;
    private static readonly WorkflowHandle<int> Reminder = new("billing", "reminder", 1, "invoice.v1");
    private static readonly TypedJob<string, int> Send = new(new("send", 1), new("request.v1"), new("receipt.v1"));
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
        await Assert.That(last.Result!.Outcome).IsEqualTo(EdgeKind.TimedOut);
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
        await Assert.That(atDeadline.Result!.Outcome).IsEqualTo(EdgeKind.TimedOut);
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
        await Assert.That(paid.Result!.State).IsEqualTo(7);
        await Assert.That(paid.NextTimer).IsNull();
        await harness.RestartAsync();
        var recovered = await harness.RunUntilIdleAsync(0);
        await Assert.That(recovered.Result!.State).IsEqualTo(7);
        await Assert.That(harness.Invocations(Send).Single()).IsEqualTo("invoice-10");
        await Assert.That(effects).IsEqualTo(1);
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
        await Assert.That(completed.Result!.State).IsEqualTo(0);
        await Assert.That(completed.NextTimer).IsNull();
        await Assert.That(harness.Invocations(Send).Length).IsEqualTo(2);
        await Assert.That(attempts).IsEqualTo(2);
        await Assert.That(effects).IsEqualTo(1);
    }

    [Test]
    [Arguments(LocalApprovalDecision.Approved, 1)]
    [Arguments(LocalApprovalDecision.Rejected, 0)]
    public async Task ReviewWaitsForAnExplicitDecisionAndRetainsItOnRestart(LocalApprovalDecision decision, int attempts)
    {
        await using var harness = Create(review: true).Fake(Send, _ => 12);
        var review = await harness.RunUntilIdleAsync(1);
        await Assert.That(review.Approval!.Grant).IsEqualTo("billing.review");
        await Assert.That(review.NextTimer).IsNull();
        await Assert.That(review.BudgetExhausted).IsFalse();
        await harness.DecideAsync(decision);
        await harness.RestartAsync();
        var completed = await harness.RunUntilIdleAsync(3);
        await Assert.That(completed.Approval).IsNull();
        await Assert.That(completed.Result!.State).IsEqualTo(attempts == 1 ? -12 : 10);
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
        release.SetResult(12);
        var completed = await harness.RunUntilIdleAsync(1);
        await Assert.That(completed.Result!.State).IsEqualTo(-12);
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
        await Assert.That((await harness.RunUntilIdleAsync(0)).Result!.State).IsEqualTo(0);
    }

    private static WorkflowHarness<int> Create(bool review = false, bool timed = true)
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
                new("deadline", ["invoice.v1"], PlatformSchemas.Instant)), Retry: new(2, TimeSpan.Zero));
        var wait = new NodeDefinition("wait", NodeKind.Signal,
            [
                new(EdgeKind.Signaled, "paid", "done", new("pay", ["invoice.v1", "payment.v1"], "invoice.v1")),
                new(EdgeKind.TimedOut, "expired", null, new("expire", ["invoice.v1"], "invoice.v1")),
            ], Timeout: timed ? TimeSpan.FromDays(7) : null) { Signal = new(Payment.Name, Payment.Contract.Schema) };
        var compilation = ServiceCompiler.Compile(new ServiceDefinition("billing", 1,
            [new("main", PoolOrdering.TenantRotation, 4, 1, 1, 4)],
            [new(Send.Key, "main", "request.v1", "receipt.v1", JobRecovery.Idempotent, null, null, new("send", ["request.v1"], "receipt.v1"))],
            [new(new("reminder", 1), "invoice.v1", "start", [entry, send, wait, new("done", NodeKind.End, [])])],
            [], [], [], []) { NormalizationVersion = 2 });
        var service = compilation.Service ?? throw new InvalidOperationException(string.Join("\n", compilation.Diagnostics));
        return new WorkflowHarness<int>(service, new Bindings(), JsonSerializerOptions.Web, Reminder, 10, Start).AddSignal(Payment);
    }

    private sealed class Bindings : IContinuationBindings
    {
        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments) =>
            binding.Id switch
            {
                "request" => JsonSerializer.SerializeToElement($"invoice-{arguments[0].GetInt32()}"),
                "deadline" => JsonSerializer.SerializeToElement(Start.AddDays(30)),
                "sent" => arguments[1],
                "pay" => JsonSerializer.SerializeToElement(arguments[0].GetInt32() - arguments[1].GetInt32()),
                "expire" => JsonSerializer.SerializeToElement(-arguments[0].GetInt32()),
                _ => throw new InvalidOperationException(binding.Id),
            };
    }
}
