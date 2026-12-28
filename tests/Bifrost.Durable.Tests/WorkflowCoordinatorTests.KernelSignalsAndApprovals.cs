// =============================================================================
// <copyright file="WorkflowCoordinatorTests.KernelSignalsAndApprovals.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Wolverine;

#pragma warning disable BF113 // These fixtures deliberately leave review-required dispatches suspended without a reducer.

namespace Bifrost.Durable.Tests;

internal sealed record KernelSignalApprovalOrder(
    int Value,
    DateTimeOffset Deadline,
    long OrderScore = 0,
    string Status = "new");

[Service("kernel-signals-approvals-proof")]
[IncludesWorkflow<FluentThreeSignalFifoWorkflow>]
[IncludesWorkflow<ImperativeThreeSignalFifoWorkflow>]
[IncludesWorkflow<FluentActiveSignalWorkflow>]
[IncludesWorkflow<ImperativeActiveSignalWorkflow>]
[IncludesWorkflow<FluentSignalTimeoutWorkflow>]
[IncludesWorkflow<ImperativeSignalTimeoutWorkflow>]
[IncludesWorkflow<FluentApprovalGateWorkflow>]
[IncludesWorkflow<ImperativeApprovalGateWorkflow>]
[IncludesWorkflow<FluentApprovalTimeoutWorkflow>]
[IncludesWorkflow<ImperativeApprovalTimeoutWorkflow>]
[IncludesWorkflow<FluentStartAtApprovalWorkflow>]
internal static partial class KernelSignalsApprovalsCatalog
{
    public static Pool SignalPool { get; } = new("signal-approval-pool");

    public static WorkflowSignal<int> PaymentStep { get; } =
        new("payment.step", new("durable.value", 1));

    public static Job<int, int> Prepare { get; } = new("prepare", 1)
    {
        InputSchema = "durable.value",
        ResultSchema = "durable.value",
        Pool = SignalPool,
        HandlerKey = "kernelsig.prepare",
        Recovery = JobRecovery.Idempotent,
    };

    public static Job<int, int> Settle { get; } = new("settle", 1)
    {
        InputSchema = "durable.value",
        ResultSchema = "durable.value",
        Pool = SignalPool,
        HandlerKey = "kernelsig.settle",
        Recovery = JobRecovery.Idempotent,
    };
}

[Workflow("fluent-three-signal-fifo", 1, "kernel.sigapp.order.v1")]
internal sealed class FluentThreeSignalFifoWorkflow : Workflow<KernelSignalApprovalOrder>
{
    public override WorkflowPlan<KernelSignalApprovalOrder> Flow =>
    [
        Dispatch(
            "hold-prepare",
            KernelSignalsApprovalsCatalog.Prepare,
            static s => s.Value,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Status = "prepared" },
            onFailure: static (s, _) => s with { Status = "prepare-failed" },
            ifFailed: Finish("prepare-fail")),
        AwaitSignal(
            "sig-step-1",
            KernelSignalsApprovalsCatalog.PaymentStep,
            static (s, p) => s with { Value = s.Value + p, OrderScore = s.OrderScore * 100 + p, Status = "sig1" }),
        AwaitSignal(
            "sig-step-2",
            KernelSignalsApprovalsCatalog.PaymentStep,
            static (s, p) => s with { Value = s.Value + p, OrderScore = s.OrderScore * 100 + p, Status = "sig2" }),
        AwaitSignal(
            "sig-step-3",
            KernelSignalsApprovalsCatalog.PaymentStep,
            static (s, p) => s with { Value = s.Value + p, OrderScore = s.OrderScore * 100 + p, Status = "sig3" }),
        Dispatch(
            "settle-step",
            KernelSignalsApprovalsCatalog.Settle,
            static s => s.Value,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Status = "settled" },
            onFailure: static (s, _) => s with { Status = "settle-failed" },
            ifFailed: Finish("settle-fail")),
        Finish("done"),
    ];
}

internal sealed class ImperativeThreeSignalFifoWorkflow : IWorkflow<KernelSignalApprovalOrder>
{
    [DurableBody("imperative-three-signal-fifo", 1, "kernel.sigapp.order.v1")]
    private static async WorkflowTask<KernelSignalApprovalOrder> ExecuteAsync(
        WorkflowContext<KernelSignalApprovalOrder> workflow,
        KernelSignalApprovalOrder state)
    {
        var prep = await workflow.DispatchOutcomeAsync(
            "hold-prepare",
            KernelSignalsApprovalsCatalog.Prepare,
            state.Value,
            state.Deadline);
        switch (prep)
        {
            case DispatchOutcome<int>.Succeeded ok:
                state = state with { Value = ok.Result, Status = "prepared" };
                break;
            case DispatchOutcome<int>.Failed:
                return workflow.Finish("prepare-fail", state with { Status = "prepare-failed" });
        }

        var s1 = await workflow.WaitForSignalAsync("sig-step-1", KernelSignalsApprovalsCatalog.PaymentStep);
        if (s1.Received)
        {
            state = state with { Value = state.Value + s1.Value, OrderScore = state.OrderScore * 100 + s1.Value, Status = "sig1" };
        }
        else
        {
            return workflow.Finish("sig1-miss", state);
        }

        var s2 = await workflow.WaitForSignalAsync("sig-step-2", KernelSignalsApprovalsCatalog.PaymentStep);
        if (s2.Received)
        {
            state = state with { Value = state.Value + s2.Value, OrderScore = state.OrderScore * 100 + s2.Value, Status = "sig2" };
        }
        else
        {
            return workflow.Finish("sig2-miss", state);
        }

        var s3 = await workflow.WaitForSignalAsync("sig-step-3", KernelSignalsApprovalsCatalog.PaymentStep);
        if (s3.Received)
        {
            state = state with { Value = state.Value + s3.Value, OrderScore = state.OrderScore * 100 + s3.Value, Status = "sig3" };
        }
        else
        {
            return workflow.Finish("sig3-miss", state);
        }

        var settled = await workflow.DispatchOutcomeAsync(
            "settle-step",
            KernelSignalsApprovalsCatalog.Settle,
            state.Value,
            state.Deadline);
        switch (settled)
        {
            case DispatchOutcome<int>.Succeeded ok:
                state = state with { Value = ok.Result, Status = "settled" };
                break;
            case DispatchOutcome<int>.Failed:
                return workflow.Finish("settle-fail", state with { Status = "settle-failed" });
        }

        return workflow.Finish("done", state);
    }
}

[Workflow("fluent-active-signal", 1, "kernel.sigapp.order.v1")]
internal sealed class FluentActiveSignalWorkflow : Workflow<KernelSignalApprovalOrder>
{
    public override WorkflowPlan<KernelSignalApprovalOrder> Flow =>
    [
        Step("warmup", static s => s with { Value = s.Value + 5, Status = "waiting-signal" }),
        AwaitSignal(
            "await-payment",
            KernelSignalsApprovalsCatalog.PaymentStep,
            static (s, p) => s with { Value = s.Value + p, OrderScore = p, Status = "signaled" },
            timeout: TimeSpan.FromSeconds(15),
            onTimedOut: static s => s with { Value = s.Value - 1, OrderScore = -1, Status = "timed-out" },
            ifTimedOut: Finish("signal-timed-out")),
        Dispatch(
            "settle-after-signal",
            KernelSignalsApprovalsCatalog.Settle,
            static s => s.Value,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Status = "settled" },
            onFailure: static (s, _) => s with { Status = "settle-failed" },
            ifFailed: Finish("settle-fail")),
        Finish("done"),
    ];
}

internal sealed class ImperativeActiveSignalWorkflow : IWorkflow<KernelSignalApprovalOrder>
{
    [DurableBody("imperative-active-signal", 1, "kernel.sigapp.order.v1")]
    private static async WorkflowTask<KernelSignalApprovalOrder> ExecuteAsync(
        WorkflowContext<KernelSignalApprovalOrder> workflow,
        KernelSignalApprovalOrder state)
    {
        state = workflow.Step("warmup", state with { Value = state.Value + 5, Status = "waiting-signal" });
        var outcome = await workflow.WaitForSignalAsync(
            "await-payment",
            KernelSignalsApprovalsCatalog.PaymentStep,
            timeout: TimeSpan.FromSeconds(15));
        if (outcome.Received)
        {
            state = state with
            {
                Value = state.Value + outcome.Value,
                OrderScore = outcome.Value,
                Status = "signaled",
            };
        }
        else
        {
            return workflow.Finish(
                "signal-timed-out",
                state with { Value = state.Value - 1, OrderScore = -1, Status = "timed-out" });
        }

        var settled = await workflow.DispatchOutcomeAsync(
            "settle-after-signal",
            KernelSignalsApprovalsCatalog.Settle,
            state.Value,
            state.Deadline);
        switch (settled)
        {
            case DispatchOutcome<int>.Succeeded ok:
                state = state with { Value = ok.Result, Status = "settled" };
                break;
            case DispatchOutcome<int>.Failed:
                return workflow.Finish("settle-fail", state with { Status = "settle-failed" });
        }

        return workflow.Finish("done", state);
    }
}

[Workflow("fluent-signal-timeout", 1, "kernel.sigapp.order.v1")]
internal sealed class FluentSignalTimeoutWorkflow : Workflow<KernelSignalApprovalOrder>
{
    public override WorkflowPlan<KernelSignalApprovalOrder> Flow =>
    [
        Step("warmup", static s => s with { Value = s.Value + 5, Status = "waiting-signal" }),
        AwaitSignal(
            "await-payment",
            KernelSignalsApprovalsCatalog.PaymentStep,
            static (s, p) => s with { Value = s.Value + p, OrderScore = p, Status = "signaled" },
            timeout: TimeSpan.FromMilliseconds(140),
            onTimedOut: static s => s with { Value = s.Value - 1, OrderScore = -1, Status = "timed-out" },
            ifTimedOut: Finish("signal-timed-out")),
        Dispatch(
            "settle-after-signal",
            KernelSignalsApprovalsCatalog.Settle,
            static s => s.Value,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Status = "settled" },
            onFailure: static (s, _) => s with { Status = "settle-failed" },
            ifFailed: Finish("settle-fail")),
        Finish("done"),
    ];
}

internal sealed class ImperativeSignalTimeoutWorkflow : IWorkflow<KernelSignalApprovalOrder>
{
    [DurableBody("imperative-signal-timeout", 1, "kernel.sigapp.order.v1")]
    private static async WorkflowTask<KernelSignalApprovalOrder> ExecuteAsync(
        WorkflowContext<KernelSignalApprovalOrder> workflow,
        KernelSignalApprovalOrder state)
    {
        state = workflow.Step("warmup", state with { Value = state.Value + 5, Status = "waiting-signal" });
        var outcome = await workflow.WaitForSignalAsync(
            "await-payment",
            KernelSignalsApprovalsCatalog.PaymentStep,
            timeout: TimeSpan.FromMilliseconds(140));
        if (outcome.Received)
        {
            state = state with
            {
                Value = state.Value + outcome.Value,
                OrderScore = outcome.Value,
                Status = "signaled",
            };
        }
        else
        {
            return workflow.Finish(
                "signal-timed-out",
                state with { Value = state.Value - 1, OrderScore = -1, Status = "timed-out" });
        }

        var settled = await workflow.DispatchOutcomeAsync(
            "settle-after-signal",
            KernelSignalsApprovalsCatalog.Settle,
            state.Value,
            state.Deadline);
        switch (settled)
        {
            case DispatchOutcome<int>.Succeeded ok:
                state = state with { Value = ok.Result, Status = "settled" };
                break;
            case DispatchOutcome<int>.Failed:
                return workflow.Finish("settle-fail", state with { Status = "settle-failed" });
        }

        return workflow.Finish("done", state);
    }
}

[Workflow("fluent-approval-gate", 1, "kernel.sigapp.order.v1")]
internal sealed class FluentApprovalGateWorkflow : Workflow<KernelSignalApprovalOrder>
{
    public override WorkflowPlan<KernelSignalApprovalOrder> Flow =>
    [
        Dispatch(
            "prepare-step",
            KernelSignalsApprovalsCatalog.Prepare,
            static s => s.Value,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Status = "awaiting-approval" },
            onFailure: static (s, _) => s with { Status = "prepare-failed" },
            ifFailed: Finish("prepare-fail")),
        Approve(
            "manager-review",
            "orders.approve",
            timeout: TimeSpan.FromSeconds(15),
            onRejectedOrTimedOut: Finish("rejected-or-expired")),
        Step("mark-approved", static s => s with { Value = s.Value + 100, OrderScore = 1, Status = "approved" }),
        Dispatch(
            "settle-step",
            KernelSignalsApprovalsCatalog.Settle,
            static s => s.Value,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Status = "settled" },
            onFailure: static (s, _) => s with { Status = "settle-failed" },
            ifFailed: Finish("settle-fail")),
        Finish("done"),
    ];
}

internal sealed class ImperativeApprovalGateWorkflow : IWorkflow<KernelSignalApprovalOrder>
{
    [DurableBody("imperative-approval-gate", 1, "kernel.sigapp.order.v1")]
    private static async WorkflowTask<KernelSignalApprovalOrder> ExecuteAsync(
        WorkflowContext<KernelSignalApprovalOrder> workflow,
        KernelSignalApprovalOrder state)
    {
        var prep = await workflow.DispatchOutcomeAsync(
            "prepare-step",
            KernelSignalsApprovalsCatalog.Prepare,
            state.Value,
            state.Deadline);
        switch (prep)
        {
            case DispatchOutcome<int>.Succeeded ok:
                state = state with { Value = ok.Result, Status = "awaiting-approval" };
                break;
            case DispatchOutcome<int>.Failed:
                return workflow.Finish("prepare-fail", state with { Status = "prepare-failed" });
        }

        if (await workflow.ApproveAsync(
            "manager-review",
            "orders.approve",
            timeout: TimeSpan.FromSeconds(15)))
        {
            state = workflow.Step(
                "mark-approved",
                state with { Value = state.Value + 100, OrderScore = 1, Status = "approved" });
        }
        else
        {
            return workflow.Finish("rejected-or-expired", state);
        }

        var settled = await workflow.DispatchOutcomeAsync(
            "settle-step",
            KernelSignalsApprovalsCatalog.Settle,
            state.Value,
            state.Deadline);
        switch (settled)
        {
            case DispatchOutcome<int>.Succeeded ok:
                state = state with { Value = ok.Result, Status = "settled" };
                break;
            case DispatchOutcome<int>.Failed:
                return workflow.Finish("settle-fail", state with { Status = "settle-failed" });
        }

        return workflow.Finish("done", state);
    }
}

[Workflow("fluent-approval-timeout", 1, "kernel.sigapp.order.v1")]
internal sealed class FluentApprovalTimeoutWorkflow : Workflow<KernelSignalApprovalOrder>
{
    public override WorkflowPlan<KernelSignalApprovalOrder> Flow =>
    [
        Dispatch(
            "prepare-step",
            KernelSignalsApprovalsCatalog.Prepare,
            static s => s.Value,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Status = "awaiting-approval" },
            onFailure: static (s, _) => s with { Status = "prepare-failed" },
            ifFailed: Finish("prepare-fail")),
        Approve(
            "manager-review",
            "orders.approve",
            timeout: TimeSpan.FromMilliseconds(160),
            onRejectedOrTimedOut: Finish("rejected-or-expired")),
        Step("mark-approved", static s => s with { Value = s.Value + 100, OrderScore = 1, Status = "approved" }),
        Finish("done"),
    ];
}

internal sealed class ImperativeApprovalTimeoutWorkflow : IWorkflow<KernelSignalApprovalOrder>
{
    [DurableBody("imperative-approval-timeout", 1, "kernel.sigapp.order.v1")]
    private static async WorkflowTask<KernelSignalApprovalOrder> ExecuteAsync(
        WorkflowContext<KernelSignalApprovalOrder> workflow,
        KernelSignalApprovalOrder state)
    {
        var prep = await workflow.DispatchOutcomeAsync(
            "prepare-step",
            KernelSignalsApprovalsCatalog.Prepare,
            state.Value,
            state.Deadline);
        switch (prep)
        {
            case DispatchOutcome<int>.Succeeded ok:
                state = state with { Value = ok.Result, Status = "awaiting-approval" };
                break;
            case DispatchOutcome<int>.Failed:
                return workflow.Finish("prepare-fail", state with { Status = "prepare-failed" });
        }

        if (await workflow.ApproveAsync(
            "manager-review",
            "orders.approve",
            timeout: TimeSpan.FromMilliseconds(160)))
        {
            state = workflow.Step(
                "mark-approved",
                state with { Value = state.Value + 100, OrderScore = 1, Status = "approved" });
        }
        else
        {
            return workflow.Finish("rejected-or-expired", state);
        }

        return workflow.Finish("done", state);
    }
}

[Workflow("fluent-start-at-approval", 1, "kernel.sigapp.order.v1")]
internal sealed class FluentStartAtApprovalWorkflow : Workflow<KernelSignalApprovalOrder>
{
    public override WorkflowPlan<KernelSignalApprovalOrder> Flow =>
    [
        Approve(
            "entry-review",
            "orders.approve",
            onRejectedOrTimedOut: Finish("entry-rejected")),
        Step("entry-approved", static s => s with { Value = s.Value + 50, OrderScore = 7, Status = "settled" }),
        Finish("done"),
    ];
}

public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// Fluent and imperative workflows buffer the same three early signals in arrival order.
    /// </summary>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task KernelThreeSignalEarlyBufferingConsumesStrictFifoAndRejectsPayloadConflictsWithDifferentialParity(bool imperative)
    {
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        string workflowKey = imperative ? "imperative-three-signal-fifo" : "fluent-three-signal-fifo";
        var peerKey = (imperative ? "fluent" : "imperative") + workflowKey[workflowKey.IndexOf('-')..];
        var peer = await RunThreeSignalFifoArmAsync(peerKey, deadline, useWorkflowKernel: true);
        var kernelObs = await RunThreeSignalFifoArmAsync(workflowKey, deadline, useWorkflowKernel: true);

        await Assert.That(kernelObs.FirstSignalDisposition).IsEqualTo(WorkflowSignalDisposition.Buffered);
        await Assert.That(kernelObs.DuplicateDisposition).IsEqualTo(WorkflowSignalDisposition.Duplicate);
        await Assert.That(kernelObs.ConflictDisposition).IsEqualTo(WorkflowSignalDisposition.Conflict);
        await Assert.That(kernelObs.Completion).IsEqualTo(peer.Completion);
        await Assert.That(kernelObs.Snapshot).IsEqualTo(peer.Snapshot);
        await Assert.That(kernelObs.Snapshot.State.OrderScore).IsEqualTo(102030L);
        await Assert.That(kernelObs.Snapshot.State.Value).IsEqualTo(175);
        await Assert.That(kernelObs.Snapshot.State.Status).IsEqualTo("settled");
        await Assert.That(kernelObs.Revision).IsEqualTo(peer.Revision);
        await Assert.That(kernelObs.TerminalOutcome).IsEqualTo(peer.TerminalOutcome);
        await Assert.That(kernelObs.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelObs.AllocatorIntentCount).IsEqualTo(0L);
    }

    [Test]
    [Arguments(true, true)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(false, false)]
    public async Task KernelActiveSignalWaitAndTimeoutArbitrateIdenticallyAcrossFluentAndImperativeWorkflows(
        bool imperative,
        bool deliverBeforeTimeout)
    {
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        string workflowKey = deliverBeforeTimeout
            ? (imperative ? "imperative-active-signal" : "fluent-active-signal")
            : (imperative ? "imperative-signal-timeout" : "fluent-signal-timeout");
        var peerKey = (imperative ? "fluent" : "imperative") + workflowKey[workflowKey.IndexOf('-')..];
        var peer = await RunActiveSignalOrTimeoutArmAsync(peerKey, deliverBeforeTimeout, deadline, useWorkflowKernel: true);
        var kernelObs = await RunActiveSignalOrTimeoutArmAsync(workflowKey, deliverBeforeTimeout, deadline, useWorkflowKernel: true);

        await Assert.That(kernelObs.Completion).IsEqualTo(peer.Completion);
        await Assert.That(kernelObs.Snapshot).IsEqualTo(peer.Snapshot);
        await Assert.That(kernelObs.Revision).IsEqualTo(peer.Revision);
        await Assert.That(kernelObs.TerminalOutcome).IsEqualTo(peer.TerminalOutcome);
        await Assert.That(kernelObs.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelObs.AllocatorIntentCount).IsEqualTo(0L);

        if (deliverBeforeTimeout)
        {
            await Assert.That(kernelObs.SignalDisposition).IsEqualTo(WorkflowSignalDisposition.Consumed);
            await Assert.That(kernelObs.Snapshot.State.OrderScore).IsEqualTo(40L);
            await Assert.That(kernelObs.Snapshot.State.Value).IsEqualTo(155);
        }
        else
        {
            await Assert.That(kernelObs.Snapshot.State.OrderScore).IsEqualTo(-1L);
            await Assert.That(kernelObs.Snapshot.State.Status).IsEqualTo("timed-out");
        }
    }

    [Test]
    [Arguments(true, "approve")]
    [Arguments(true, "reject")]
    [Arguments(true, "timeout")]
    [Arguments(false, "approve")]
    [Arguments(false, "reject")]
    [Arguments(false, "timeout")]
    public async Task KernelApprovalEnforcesRbacGrantsSupportsDecisionAndTimeoutParityWithZeroMartenDocuments(
        bool imperative,
        string mode)
    {
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        bool isTimeout = string.Equals(mode, "timeout", StringComparison.Ordinal);
        string workflowKey = isTimeout
            ? (imperative ? "imperative-approval-timeout" : "fluent-approval-timeout")
            : (imperative ? "imperative-approval-gate" : "fluent-approval-gate");
        var peerKey = (imperative ? "fluent" : "imperative") + workflowKey[workflowKey.IndexOf('-')..];
        var peer = await RunApprovalGateArmAsync(peerKey, mode, deadline, useWorkflowKernel: true);
        var kernelObs = await RunApprovalGateArmAsync(workflowKey, mode, deadline, useWorkflowKernel: true);

        if (!isTimeout)
        {
            await Assert.That(kernelObs.PendingApprovalObserved).IsTrue();
            await Assert.That(kernelObs.UnauthorizedRejected).IsTrue();
        }

        await Assert.That(kernelObs.Completion).IsEqualTo(peer.Completion);
        await Assert.That(kernelObs.Snapshot).IsEqualTo(peer.Snapshot);
        await Assert.That(kernelObs.Revision).IsEqualTo(peer.Revision);
        await Assert.That(kernelObs.TerminalOutcome).IsEqualTo(peer.TerminalOutcome);
        string expectedStatus = mode switch { "approve" => "Approved", "reject" => "Rejected", _ => "TimedOut" };
        foreach (var observed in new[] { kernelObs, peer })
        {
            await Assert.That(observed.ResolvedApprovalStatus).IsEqualTo(expectedStatus);
            await Assert.That(observed.Snapshot.State.OrderScore).IsEqualTo(mode == "approve" ? 1L : 0L);
            await Assert.That(observed.Snapshot.State.Value).IsEqualTo(mode == "approve" ? 315 : 15);
            await Assert.That(observed.Snapshot.State.Status).IsEqualTo(mode == "approve" ? "settled" : "awaiting-approval");
        }

        await Assert.That(kernelObs.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelObs.AllocatorIntentCount).IsEqualTo(0L);
    }

    [Test]
    public async Task KernelStartDirectlyAtApprovalOpensPendingTicketAndCompletesWithoutDispatch()
    {
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        var kernelObs = await RunStartAtApprovalArmAsync(deadline, useWorkflowKernel: true);
        await Assert.That(kernelObs.Completion).IsEqualTo(new WorkflowCompletion<KernelSignalApprovalOrder>.Succeeded(kernelObs.Snapshot.State));
        await Assert.That(kernelObs.Snapshot.Completion).IsEqualTo(kernelObs.Completion);
        await Assert.That(kernelObs.Revision).IsEqualTo(2L);
        await Assert.That(kernelObs.Snapshot.State.OrderScore).IsEqualTo(7L);
        await Assert.That(kernelObs.Snapshot.State.Value).IsEqualTo(60);
        await Assert.That(kernelObs.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelObs.AllocatorIntentCount).IsEqualTo(0L);
    }

    private static async Task<ThreeSignalFifoObservation> RunThreeSignalFifoArmAsync(
        string workflowKey,
        DateTimeOffset deadline,
        bool useWorkflowKernel)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = cts.Token;
        string prefix = "ksf" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-ksf-" + Guid.NewGuid().ToString("N")[..8];
        string scopeKey = "scope-ksf-1";
        string poolName = "sigpool-" + Guid.NewGuid().ToString("N")[..8];
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);

        var prepareEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releasePrepare = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        using var host = BuildSignalApprovalHost(
            source,
            prefix,
            tenant,
            poolName,
            useWorkflowKernel,
            async (_, value, _, token) =>
            {
                prepareEntered.TrySetResult();
                await releasePrepare.Task.WaitAsync(token);
                return value + 5;
            },
            static (_, value, _, _) => ValueTask.FromResult(value + 100));
        try
        {
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);
            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var handle = new WorkflowHandle<KernelSignalApprovalOrder>(
                "kernel-signals-approvals-proof",
                workflowKey,
                1,
                "kernel.sigapp.order.v1");

            var initial = new KernelSignalApprovalOrder(10, deadline);
            var started = (WorkflowStartResult<KernelSignalApprovalOrder>.Accepted)await runs.StartAsync(
                handle,
                initial,
                scopeKey,
                ct);

            await prepareEntered.Task.WaitAsync(ct);

            var d1 = await started.Run.SignalAsync(KernelSignalsApprovalsCatalog.PaymentStep, 10, "k1", ct);
            _ = await started.Run.SignalAsync(KernelSignalsApprovalsCatalog.PaymentStep, 20, "k2", ct);
            _ = await started.Run.SignalAsync(KernelSignalsApprovalsCatalog.PaymentStep, 30, "k3", ct);
            var dup = await started.Run.SignalAsync(KernelSignalsApprovalsCatalog.PaymentStep, 20, "k2", ct);
            var conflict = await started.Run.SignalAsync(KernelSignalsApprovalsCatalog.PaymentStep, 999, "k2", ct);

            releasePrepare.TrySetResult();

            var completion = await started.Run.WaitForCompletionAsync(ct);
            var snapshot = await started.Run.GetSnapshotAsync(ct);
            var (terminalOutcome, revision, _, martenDocs, _) =
                await InspectRunStorageAsync(host, source, prefix, tenant, started.Receipt, useWorkflowKernel, ct);
            long intentRows = await CountTenantAllocatorIntentsAsync(source, tenant, ct);

            await host.StopAsync(ct);

            return new ThreeSignalFifoObservation(
                d1,
                dup,
                conflict,
                completion,
                snapshot,
                terminalOutcome,
                revision,
                martenDocs,
                intentRows);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    private static async Task<ActiveSignalOrTimeoutObservation> RunActiveSignalOrTimeoutArmAsync(
        string workflowKey,
        bool deliverBeforeTimeout,
        DateTimeOffset deadline,
        bool useWorkflowKernel)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = cts.Token;
        string prefix = "kst" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-kst-" + Guid.NewGuid().ToString("N")[..8];
        string scopeKey = "scope-kst-1";
        string poolName = "sigwait-" + Guid.NewGuid().ToString("N")[..8];
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);

        using var host = BuildSignalApprovalHost(
            source,
            prefix,
            tenant,
            poolName,
            useWorkflowKernel,
            static (_, value, _, _) => ValueTask.FromResult(value + 5),
            static (_, value, _, _) => ValueTask.FromResult(value + 100));
        try
        {
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);
            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var inspection = scope.ServiceProvider.GetRequiredService<IWorkflowInspectionSource>();
            var handle = new WorkflowHandle<KernelSignalApprovalOrder>(
                "kernel-signals-approvals-proof",
                workflowKey,
                1,
                "kernel.sigapp.order.v1");

            var initial = new KernelSignalApprovalOrder(10, deadline);
            var started = (WorkflowStartResult<KernelSignalApprovalOrder>.Accepted)await runs.StartAsync(
                handle,
                initial,
                scopeKey,
                ct);

            WorkflowSignalDisposition? disposition = null;
            if (deliverBeforeTimeout)
            {
                await WaitForRunWaitingNodeAsync(inspection, tenant, workflowKey, started.Receipt.Scope, "await-payment", ct);
                disposition = await started.Run.SignalAsync(KernelSignalsApprovalsCatalog.PaymentStep, 40, "live-k1", ct);
            }

            var completion = await started.Run.WaitForCompletionAsync(ct);
            var snapshot = await started.Run.GetSnapshotAsync(ct);
            var (terminalOutcome, revision, _, martenDocs, _) =
                await InspectRunStorageAsync(host, source, prefix, tenant, started.Receipt, useWorkflowKernel, ct);
            long intentRows = await CountTenantAllocatorIntentsAsync(source, tenant, ct);

            await host.StopAsync(ct);

            return new ActiveSignalOrTimeoutObservation(
                disposition,
                completion,
                snapshot,
                terminalOutcome,
                revision,
                martenDocs,
                intentRows);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    private static async Task<ApprovalGateObservation> RunApprovalGateArmAsync(
        string workflowKey,
        string mode,
        DateTimeOffset deadline,
        bool useWorkflowKernel)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = cts.Token;
        string prefix = "kap" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-kap-" + Guid.NewGuid().ToString("N")[..8];
        string scopeKey = "scope-kap-1";
        string poolName = "apppool-" + Guid.NewGuid().ToString("N")[..8];
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);

        using var host = BuildSignalApprovalHost(
            source,
            prefix,
            tenant,
            poolName,
            useWorkflowKernel,
            static (_, value, _, _) => ValueTask.FromResult(value + 5),
            static (_, value, _, _) => ValueTask.FromResult(value + 200));
        try
        {
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);
            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var inspection = scope.ServiceProvider.GetRequiredService<IWorkflowInspectionSource>();
            var handle = new WorkflowHandle<KernelSignalApprovalOrder>(
                "kernel-signals-approvals-proof",
                workflowKey,
                1,
                "kernel.sigapp.order.v1");

            var initial = new KernelSignalApprovalOrder(10, deadline);
            var started = (WorkflowStartResult<KernelSignalApprovalOrder>.Accepted)await runs.StartAsync(
                handle,
                initial,
                scopeKey,
                ct);

            bool pendingObserved = false;
            bool unauthorizedRejected = false;
            Guid? cursorId = null;

            if (!string.Equals(mode, "timeout", StringComparison.Ordinal))
            {
                var pending = await WaitForPendingApprovalAsync(inspection, tenant, started.Receipt.Scope, ct);
                pendingObserved = pending.NodeKey == "manager-review";
                cursorId = pending.CursorId;
                try
                {
                    _ = await inspection.DecideApprovalAsync(
                        pending.CursorId,
                        Guid.NewGuid(),
                        "viewer-user",
                        approved: true,
                        new HashSet<string>(StringComparer.Ordinal) { "orders.viewer" },
                        ct);
                }
                catch (UnauthorizedAccessException)
                {
                    unauthorizedRejected = true;
                }

                await CheckEqualsAsync(mode, ct, inspection, pending);
            }

            var completion = await started.Run.WaitForCompletionAsync(ct);
            var snapshot = await started.Run.GetSnapshotAsync(ct);

            string? resolvedStatus = null;
            if (cursorId is { } knownId)
            {
                resolvedStatus = (await inspection.FindApprovalAsync(knownId, ct))?.Status;
            }
            else
            {
                var allForTenant = await inspection.ReadApprovalsForTenantAsync(tenant, includeResolved: true, maxApprovals: 16, ct);
                ProcessAllForTenant(started, allForTenant, ref resolvedStatus);
            }

            var (terminalOutcome, revision, _, martenDocs, _) =
                await InspectRunStorageAsync(host, source, prefix, tenant, started.Receipt, useWorkflowKernel, ct);
            long intentRows = await CountTenantAllocatorIntentsAsync(source, tenant, ct);

            await host.StopAsync(ct);

            return new ApprovalGateObservation(
                PendingApprovalObserved: pendingObserved,
                UnauthorizedRejected: unauthorizedRejected,
                Completion: completion,
                Snapshot: snapshot,
                TerminalOutcome: terminalOutcome,
                Revision: revision,
                ResolvedApprovalStatus: resolvedStatus,
                MartenDocumentCount: martenDocs,
                AllocatorIntentCount: intentRows);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }

        static void ProcessAllForTenant(
            WorkflowStartResult<KernelSignalApprovalOrder>.Accepted started,
            IReadOnlyList<WorkflowInspectedApproval> allForTenant,
            ref string? resolvedStatus)
        {
            foreach (var item in allForTenant)
            {
                if (!string.Equals(item.Scope, started.Receipt.Scope, StringComparison.Ordinal))
                {
                    continue;
                }

                resolvedStatus = item.Status;
                break;
            }
        }

        static async ValueTask CheckEqualsAsync(
            string mode,
            CancellationToken ct,
            IWorkflowInspectionSource inspection,
            WorkflowInspectedApproval pending)
        {
            if (string.Equals(mode, "approve", StringComparison.Ordinal))
            {
                _ = await inspection.DecideApprovalAsync(
                    pending.CursorId,
                    Guid.NewGuid(),
                    "manager-user",
                    approved: true,
                    new HashSet<string>(StringComparer.Ordinal) { "orders.approve" },
                    ct);
            }
            else
            {
                _ = await inspection.DecideApprovalAsync(
                    pending.CursorId,
                    Guid.NewGuid(),
                    "manager-user",
                    approved: false,
                    new HashSet<string>(StringComparer.Ordinal) { "orders.approve" },
                    ct);
            }
        }
    }

    private static async Task<StartAtApprovalObservation> RunStartAtApprovalArmAsync(
        DateTimeOffset deadline,
        bool useWorkflowKernel)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = cts.Token;
        string prefix = "ksa" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-ksa-" + Guid.NewGuid().ToString("N")[..8];
        string scopeKey = "scope-ksa-1";
        string poolName = "startapp-" + Guid.NewGuid().ToString("N")[..8];
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);

        using var host = BuildSignalApprovalHost(
            source,
            prefix,
            tenant,
            poolName,
            useWorkflowKernel,
            static (_, value, _, _) => ValueTask.FromResult(value),
            static (_, value, _, _) => ValueTask.FromResult(value));
        try
        {
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);
            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var inspection = scope.ServiceProvider.GetRequiredService<IWorkflowInspectionSource>();
            var handle = new WorkflowHandle<KernelSignalApprovalOrder>(
                "kernel-signals-approvals-proof",
                "fluent-start-at-approval",
                1,
                "kernel.sigapp.order.v1");

            var initial = new KernelSignalApprovalOrder(10, deadline);
            var started = (WorkflowStartResult<KernelSignalApprovalOrder>.Accepted)await runs.StartAsync(
                handle,
                initial,
                scopeKey,
                ct);

            var pending = await WaitForPendingApprovalAsync(inspection, tenant, started.Receipt.Scope, ct);
            _ = await inspection.DecideApprovalAsync(
                pending.CursorId,
                Guid.NewGuid(),
                "manager-user",
                approved: true,
                new HashSet<string>(StringComparer.Ordinal) { "orders.approve" },
                ct);

            var completion = await started.Run.WaitForCompletionAsync(ct);
            var snapshot = await started.Run.GetSnapshotAsync(ct);
            var (_, revision, _, martenDocs, _) =
                await InspectRunStorageAsync(host, source, prefix, tenant, started.Receipt, useWorkflowKernel, ct);
            long intentRows = await CountTenantAllocatorIntentsAsync(source, tenant, ct);

            await host.StopAsync(ct);

            return new StartAtApprovalObservation(
                completion,
                snapshot,
                revision,
                martenDocs,
                intentRows);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    private static IHost BuildSignalApprovalHost(
        NpgsqlDataSource source,
        string prefix,
        string tenant,
        string poolName,
        bool useWorkflowKernel,
        Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>> prepareHandler,
        Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>> settleHandler,
        Action<IServiceCollection>? services = null)
    {
        var service = KernelSignalsApprovalsCatalog.CompiledService;
        var serializers = JsonSerializerOptions.Web;
        var schemas = new DurableWorkflowSchemas
        {
            Documents = prefix + "doc",
            Messages = prefix + "msg",
            Queues = prefix + "queue",
        };
        var deployment = new WorkflowDeployment
        {
            Bindings = new KernelSignalsApprovalsCatalogContinuationBindings(serializers).Activate(service.Coordinator, Digest(Schema)),
            Workers = Deployment(service).Workers,
            Settings = JsonSerializer.SerializeToElement(new { }),
            Capabilities = [],
        };

        var routes = new DurableDispatchRoutes(
            [service.Dispatcher],
            [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(
                service.Digest,
                job.Key,
                poolName,
                new() { Pool = 8, PerTenant = 4 })
            {
                Pending = new() { Pool = 32, PerTenant = 16 },
            })]);

        return Host.CreateDefaultBuilder()
            .ConfigureLogging(logging => logging.ClearProviders())
            .UseWolverine(options =>
            {
                services?.Invoke(options.Services);
                options.Services.AddSingleton<IDurableWorkflowStartPolicy, KernelTestAllowAllStartPolicy>();
                options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
                options.Services.AddSingleton<IDurableResultReader>(new FixtureBindings(service.Coordinator));
                options.Services.AddSingleton<IRemoteWorkflowVisitAccess>(new RemoteVisitAccess());
                options.Services.AddBifrostDurableRemoteJobAdmission();
                options.Services.AddWorkflowHistory();
                options.Services.AddSingleton<IWorkerEffectPlan>(new FixtureRerunEffectPlan());
                options.Services.AddBifrostJournalWorkerEffectReconciliation();
                options.Services.AddBifrostEffectReview<FixtureEffectReviewAccess>();
                options.Services.AddBifrostWorkflowEffects(
                    [new(tenant, EffectDestination, TimeSpan.FromMinutes(10), new FixtureEffectVerifier())]);

                options.Services.AddBifrost(service, serializers)
                    .UsePostgres(options, source, schemas)
                    .AddAllRoles<RunGrants>(
                        deployment,
                        routes,
                        NewSupervisorLimits(),
                        new() { Interval = TimeSpan.FromMilliseconds(20), MaxOwned = 8, ScanBatch = 16 })
                    .Bind(KernelSignalsApprovalsCatalog.Jobs.PrepareV1, prepareHandler)
                    .Bind(KernelSignalsApprovalsCatalog.Jobs.SettleV1, settleHandler);
            })
            .Build();
    }

    private static async Task WaitForRunWaitingNodeAsync(
        IWorkflowInspectionSource inspection,
        string tenant,
        string workflowKey,
        string scopeKey,
        string expectedNode,
        CancellationToken ct)
    {
        var wf = new VersionedKey(workflowKey, 1);
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                var list = await inspection.ReadWorkflowRunsForTenantAsync(tenant, wf, 32, token);
                foreach (var item in list)
                {
                    if (string.Equals(item.Scope, scopeKey, StringComparison.Ordinal) &&
                        string.Equals(item.NextNode, expectedNode, StringComparison.Ordinal))
                    {
                        return true;
                    }
                }

                return false;
            },
            TimeSpan.FromMinutes(1),
            ct);
    }

    private static async Task<WorkflowInspectedApproval> WaitForPendingApprovalAsync(
        IWorkflowInspectionSource inspection,
        string tenant,
        string scopeKey,
        CancellationToken ct)
    {
        WorkflowInspectedApproval? found = null;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                var approvals = await inspection.ReadApprovalsForTenantAsync(tenant, includeResolved: false, maxApprovals: 32, token);
                foreach (var item in approvals)
                {
                    if (!(string.Equals(item.Scope, scopeKey, StringComparison.Ordinal) &&
                        string.Equals(item.Status, "Pending", StringComparison.Ordinal)))
                    {
                        continue;
                    }

                    found = item;
                    return true;
                }

                return false;
            },
            TimeSpan.FromMinutes(1),
            ct);
        return found ?? throw new InvalidOperationException("Approval ticket did not appear before deadline.");
    }

    private static async Task<long> CountTenantAllocatorIntentsAsync(
        NpgsqlDataSource source,
        string tenant,
        CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = $1",
            conn);
        PgParamBuilder.For(cmd.Parameters).Text(tenant);
        return (long)((await cmd.ExecuteScalarAsync(ct)) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private sealed record ThreeSignalFifoObservation(
        WorkflowSignalDisposition FirstSignalDisposition,
        WorkflowSignalDisposition DuplicateDisposition,
        WorkflowSignalDisposition ConflictDisposition,
        WorkflowCompletion<KernelSignalApprovalOrder> Completion,
        WorkflowSnapshot<KernelSignalApprovalOrder> Snapshot,
        EdgeKind? TerminalOutcome,
        long Revision,
        int MartenDocumentCount,
        long AllocatorIntentCount);

    private sealed record ActiveSignalOrTimeoutObservation(
        WorkflowSignalDisposition? SignalDisposition,
        WorkflowCompletion<KernelSignalApprovalOrder> Completion,
        WorkflowSnapshot<KernelSignalApprovalOrder> Snapshot,
        EdgeKind? TerminalOutcome,
        long Revision,
        int MartenDocumentCount,
        long AllocatorIntentCount);

    private sealed record ApprovalGateObservation(
        bool PendingApprovalObserved,
        bool UnauthorizedRejected,
        WorkflowCompletion<KernelSignalApprovalOrder> Completion,
        WorkflowSnapshot<KernelSignalApprovalOrder> Snapshot,
        EdgeKind? TerminalOutcome,
        long Revision,
        string? ResolvedApprovalStatus,
        int MartenDocumentCount,
        long AllocatorIntentCount);

    private sealed record StartAtApprovalObservation(
        WorkflowCompletion<KernelSignalApprovalOrder> Completion,
        WorkflowSnapshot<KernelSignalApprovalOrder> Snapshot,
        long Revision,
        int MartenDocumentCount,
        long AllocatorIntentCount);
}
