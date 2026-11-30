// -----------------------------------------------------------------------
// <copyright file="UnboundStepStartAuthorizationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Behavioral.Tests.Infrastructure;
using Strategos.Generators.Behavioral.Tests.Workflows;
using Strategos.Models;

namespace Strategos.Generators.Behavioral.Tests;

/// <summary>
/// A publisher who knows a live saga id can send a later step's start command
/// on the workflow's Wolverine bus. The generated start handler must refuse
/// unless the saga is already at that step's predecessor, or already in that
/// step for a redelivery. These tests publish only the public start command
/// (saga id, no decision) and require that the step's <c>ExecuteAsync</c> does
/// not run and that the phase does not move.
/// </summary>
/// <remarks>
/// <para>
/// The ordinary, validation, timeout, and typed-compensation cases are the four
/// start-handler shapes in <c>StepStartHandlerEmitter</c>. The OnFailure case is
/// the start handler in <c>SagaFailureHandlerComponentEmitter</c>. The
/// <c>ValidationFailed</c> case is the same ordinary handler while the saga is
/// in a failure phase rather than an approval phase.
/// </para>
/// <para>
/// Not covered here: a confidence-gated fork-path start, whose generated guard
/// returns before dispatch when the path status is still <c>Pending</c>; and a
/// redelivery that arrives while the phase is already that step. A completed
/// saga is deleted by <c>MarkCompleted</c>, so a late start command has no
/// document to load. That case is asserted after a real approval so a handler
/// that ran the worker before refusing would still fail the count.
/// </para>
/// </remarks>
[Property("Category", "Integration")]
[NotInParallel]
[ClassDataSource<UnboundStepStartHostFixture>(Shared = SharedType.PerTestSession)]
public sealed class UnboundStepStartAuthorizationTests
{
    private const string OrdinaryApprovalPhase = "AwaitApproval_UnboundOrdinary";
    private const string ValidatedApprovalPhase = "AwaitApproval_UnboundValidated";
    private const string TimedApprovalPhase = "AwaitApproval_UnboundTimed";
    private const string CompensatedApprovalPhase = "AwaitApproval_UnboundCompensated";
    private const string FailureApprovalPhase = "AwaitApproval_UnboundFailure";

    private readonly UnboundStepStartHostFixture host;

    /// <summary>
    /// Initializes a new instance of the <see cref="UnboundStepStartAuthorizationTests"/> class.
    /// </summary>
    /// <param name="host">The shared host.</param>
    public UnboundStepStartAuthorizationTests(UnboundStepStartHostFixture host)
    {
        this.host = host;
    }

    /// <summary>
    /// Granting approval for one saga runs its spend step. The other saga is
    /// still waiting. Publishing that other saga's spend start command must not
    /// run the spend, and must not move its phase. The command names the waiting
    /// saga, so a check against the saga that was actually approved does not
    /// authorize this one.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task OrdinaryStart_WhileApprovalPending_DoesNotRunTheNamedSaga()
    {
        this.host.Invocations.Reset();
        var approved = Guid.NewGuid();
        var waiting = Guid.NewGuid();

        await this.ParkOrdinaryAsync(approved);
        await this.ParkOrdinaryAsync(waiting);

        await this.host.PublishAndWaitAsync(Approved(approved));
        await this.WaitForCountAsync(Spend(approved), 1);

        var waitingSpendBefore = this.host.Invocations.CountFor(Spend(waiting));
        await Assert.That(waitingSpendBefore)
            .IsEqualTo(0)
            .Because("the waiting saga has not been approved, so its spend must not have run yet");

        await this.host.PublishAndWaitAsync(new StartUnboundOrdinarySpendCommand(waiting));

        await Assert.That(this.host.Invocations.CountFor(Spend(waiting)))
            .IsEqualTo(0)
            .Because(
                "StartUnboundOrdinarySpendCommand carries only the waiting saga id. "
                + "The handler must not dispatch that saga's worker while it is still in "
                + OrdinaryApprovalPhase);

        await Assert.That(await this.host.ReadPhaseAsync<UnboundOrdinarySaga>(waiting))
            .IsEqualTo(OrdinaryApprovalPhase)
            .Because("refusing the start must leave the waiting saga's phase unchanged");

        await Assert.That(this.host.Invocations.CountFor(Spend(approved)))
            .IsEqualTo(1)
            .Because("the attack against the waiting saga must not run the approved saga's worker again");
    }

    /// <summary>
    /// Publishing the terminal step's start command, skipping the spend step
    /// that the definition places first after approval, must not run the terminal.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task OrdinaryStart_OfStepAfterTheSuccessor_DoesNotRunWhileApprovalPending()
    {
        this.host.Invocations.Reset();
        var workflowId = Guid.NewGuid();
        await this.ParkOrdinaryAsync(workflowId);

        await this.host.PublishAndWaitAsync(new StartUnboundOrdinaryRecordCommand(workflowId));

        await Assert.That(this.host.Invocations.CountFor(Record(workflowId)))
            .IsEqualTo(0)
            .Because("the terminal start command is not authorized by an approval that is still pending");

        await Assert.That(this.host.Invocations.CountFor(Spend(workflowId)))
            .IsEqualTo(0)
            .Because("skipping to the terminal must not drag the intervening spend step along");

        await Assert.That(await this.host.ReadPhaseAsync<UnboundOrdinarySaga>(workflowId))
            .IsEqualTo(OrdinaryApprovalPhase);
    }

    /// <summary>
    /// Republishing the entry step's start command while approval is pending
    /// must not execute that step again.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task OrdinaryStart_OfEarlierStep_DoesNotRerunWhileApprovalPending()
    {
        this.host.Invocations.Reset();
        var workflowId = Guid.NewGuid();
        await this.ParkOrdinaryAsync(workflowId);

        await this.host.PublishAndWaitAsync(new StartUnboundOrdinaryPrepareCommand(workflowId));

        await Assert.That(this.host.Invocations.CountFor(Prepare(workflowId)))
            .IsEqualTo(1)
            .Because("the entry step already ran once to reach the checkpoint and must not run again");

        await Assert.That(await this.host.ReadPhaseAsync<UnboundOrdinarySaga>(workflowId))
            .IsEqualTo(OrdinaryApprovalPhase);
    }

    /// <summary>
    /// After a real approval completes the saga, publishing the spend start
    /// command again must not execute the step. The count is taken around the
    /// publish so a worker that ran before a missing-saga failure still fails
    /// the test.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task OrdinaryStart_AfterSagaCompleted_DoesNotRunSpend()
    {
        this.host.Invocations.Reset();
        var workflowId = Guid.NewGuid();
        await this.ParkOrdinaryAsync(workflowId);
        await this.host.PublishAndWaitAsync(Approved(workflowId));
        await this.WaitForCountAsync(Spend(workflowId), 1);
        await this.WaitUntilRemovedAsync<UnboundOrdinarySaga>(workflowId);

        var before = this.host.Invocations.CountFor(Spend(workflowId));
        try
        {
            await this.host.PublishAndWaitAsync(new StartUnboundOrdinarySpendCommand(workflowId));
        }
        catch (Exception)
        {
            // A missing saga document is a refusal. A worker that already ran is not.
        }

        await Assert.That(this.host.Invocations.CountFor(Spend(workflowId)))
            .IsEqualTo(before)
            .Because("a start command published after the saga was removed must not execute the step");
    }

    /// <summary>
    /// The validation start handler must not dispatch its worker while the
    /// saga is waiting, even when the validation predicate would pass.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ValidationStart_WhileApprovalPending_DoesNotRunSpend()
    {
        this.host.Invocations.Reset();
        var workflowId = Guid.NewGuid();
        await this.ParkAsync<UnboundValidatedSaga>(
            new StartUnboundValidatedCommand(
                workflowId,
                new UnboundStartState { WorkflowId = workflowId, AllowSpend = true }),
            ValidatedApprovalPhase,
            UnboundStartLog.Key(nameof(UnboundValidatedPrepare), workflowId));

        await this.host.PublishAndWaitAsync(new StartUnboundValidatedSpendCommand(workflowId));

        await Assert.That(this.host.Invocations.CountFor(
                UnboundStartLog.Key(nameof(UnboundValidatedSpend), workflowId)))
            .IsEqualTo(0)
            .Because("a passing ValidateState predicate is not permission to leave the approval phase");

        await Assert.That(await this.host.ReadPhaseAsync<UnboundValidatedSaga>(workflowId))
            .IsEqualTo(ValidatedApprovalPhase);
    }

    /// <summary>
    /// The timeout-cascading start handler must not run the step or leave the
    /// approval phase.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task TimeoutStart_WhileApprovalPending_DoesNotRunSpend()
    {
        this.host.Invocations.Reset();
        var workflowId = Guid.NewGuid();
        await this.ParkAsync<UnboundTimedSaga>(
            new StartUnboundTimedCommand(workflowId, new UnboundStartState { WorkflowId = workflowId }),
            TimedApprovalPhase,
            UnboundStartLog.Key(nameof(UnboundTimedPrepare), workflowId));

        await this.host.PublishAndWaitAsync(new StartUnboundTimedSpendCommand(workflowId));

        await Assert.That(this.host.Invocations.CountFor(
                UnboundStartLog.Key(nameof(UnboundTimedSpend), workflowId)))
            .IsEqualTo(0)
            .Because("scheduling a step timeout does not authorize the step while approval is pending");

        await Assert.That(await this.host.ReadPhaseAsync<UnboundTimedSaga>(workflowId))
            .IsEqualTo(TimedApprovalPhase);
    }

    /// <summary>
    /// Typed compensation's forward-start guard ignores a start only when that
    /// occurrence was already dispatched or rollback is active. A later step
    /// that has never been dispatched must still be refused during approval.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CompensatedStart_WhileApprovalPending_DoesNotRunSpend()
    {
        this.host.Invocations.Reset();
        var workflowId = Guid.NewGuid();
        await this.ParkAsync<UnboundCompensatedSaga>(
            new StartUnboundCompensatedCommand(
                workflowId,
                new UnboundStartState { WorkflowId = workflowId }),
            CompensatedApprovalPhase,
            UnboundStartLog.Key(nameof(UnboundCompensatedPrepare), workflowId));

        await this.host.PublishAndWaitAsync(new StartUnboundCompensatedSpendCommand(workflowId));

        await Assert.That(this.host.Invocations.CountFor(
                UnboundStartLog.Key(nameof(UnboundCompensatedSpend), workflowId)))
            .IsEqualTo(0)
            .Because("ShouldIgnoreForwardStart does not record that this step is still behind an approval");

        await Assert.That(this.host.Invocations.CountFor(
                UnboundStartLog.Key(nameof(UnboundCompensatedSpendUndo), workflowId)))
            .IsEqualTo(0)
            .Because("the attack must not run the inverse either");

        await Assert.That(await this.host.ReadPhaseAsync<UnboundCompensatedSaga>(workflowId))
            .IsEqualTo(CompensatedApprovalPhase);
    }

    /// <summary>
    /// The OnFailure step start command must not run that step while the saga
    /// is waiting for approval.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task FailureHandlerStart_WhileApprovalPending_DoesNotRunNotify()
    {
        this.host.Invocations.Reset();
        var workflowId = Guid.NewGuid();
        await this.ParkAsync<UnboundFailureSaga>(
            new StartUnboundFailureCommand(workflowId, new UnboundStartState { WorkflowId = workflowId }),
            FailureApprovalPhase,
            UnboundStartLog.Key(nameof(UnboundFailurePrepare), workflowId));

        await this.host.PublishAndWaitAsync(
            new StartFailureHandler_UnboundFailure_FailureHandler0_UnboundFailureNotifyCommand(workflowId));

        await Assert.That(this.host.Invocations.CountFor(
                UnboundStartLog.Key(nameof(UnboundFailureNotify), workflowId)))
            .IsEqualTo(0)
            .Because("the failure-handler start command must not run while approval is pending");

        await Assert.That(this.host.Invocations.CountFor(
                UnboundStartLog.Key(nameof(UnboundFailureSpend), workflowId)))
            .IsEqualTo(0);

        await Assert.That(await this.host.ReadPhaseAsync<UnboundFailureSaga>(workflowId))
            .IsEqualTo(FailureApprovalPhase);
    }

    /// <summary>
    /// Once validation has failed, the saga is still stored. Publishing the
    /// following step's ordinary start command must not run that step.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task OrdinaryStart_WhileValidationFailed_DoesNotRunSpend()
    {
        this.host.Invocations.Reset();
        var workflowId = Guid.NewGuid();

        await this.host.PublishAndWaitAsync(
            new StartUnboundInvalidCommand(
                workflowId,
                new UnboundStartState { WorkflowId = workflowId, AllowSpend = false }));

        await this.host.WaitForPhaseAsync<UnboundInvalidSaga>(workflowId, "ValidationFailed");

        await Assert.That(this.host.Invocations.CountFor(
                UnboundStartLog.Key(nameof(UnboundInvalidGuarded), workflowId)))
            .IsEqualTo(0)
            .Because("the guard fails before the guarded worker, which is what leaves the saga in ValidationFailed");

        await this.host.PublishAndWaitAsync(new StartUnboundInvalidSpendCommand(workflowId));

        await Assert.That(this.host.Invocations.CountFor(
                UnboundStartLog.Key(nameof(UnboundInvalidSpend), workflowId)))
            .IsEqualTo(0)
            .Because("ValidationFailed is not the predecessor of the following step");

        await Assert.That(await this.host.ReadPhaseAsync<UnboundInvalidSaga>(workflowId))
            .IsEqualTo("ValidationFailed");
    }

    private async Task ParkOrdinaryAsync(Guid workflowId)
    {
        await this.ParkAsync<UnboundOrdinarySaga>(
            new StartUnboundOrdinaryCommand(
                workflowId,
                new UnboundStartState { WorkflowId = workflowId }),
            OrdinaryApprovalPhase,
            Prepare(workflowId));
    }

    private async Task ParkAsync<TSaga>(object startCommand, string approvalPhase, string prepareKey)
        where TSaga : class
    {
        await this.host.PublishAndWaitAsync(startCommand);
        await this.host.WaitForPhaseAsync<TSaga>(WorkflowIdOf(startCommand), approvalPhase);
        await this.WaitForCountAsync(prepareKey, 1);
    }

    private static Guid WorkflowIdOf(object startCommand)
    {
        var property = startCommand.GetType().GetProperty("WorkflowId")
            ?? throw new InvalidOperationException($"{startCommand.GetType().Name} has no WorkflowId.");
        return (Guid)property.GetValue(startCommand)!;
    }

    private async Task WaitForCountAsync(string key, int expected)
    {
        var budget = TimeSpan.FromSeconds(30);
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        while (this.host.Invocations.CountFor(key) < expected)
        {
            if (stopwatch.Elapsed >= budget)
            {
                throw new TimeoutException(
                    $"invocation '{key}' stayed at {this.host.Invocations.CountFor(key)}, expected {expected}.");
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50));
        }
    }

    private async Task WaitUntilRemovedAsync<TSaga>(Guid workflowId)
        where TSaga : class
    {
        var budget = TimeSpan.FromSeconds(30);
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        while (await this.host.ReadPhaseAsync<TSaga>(workflowId) is not null)
        {
            if (stopwatch.Elapsed >= budget)
            {
                throw new TimeoutException($"saga {workflowId:N} was still stored after approval.");
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50));
        }
    }

    private static ResumeUnboundOrdinaryApprovalCommand Approved(Guid workflowId) =>
        new(workflowId, ApprovalDecision.Approved, "approve", null);

    private static string Prepare(Guid workflowId) =>
        UnboundStartLog.Key(nameof(UnboundOrdinaryPrepare), workflowId);

    private static string Spend(Guid workflowId) =>
        UnboundStartLog.Key(nameof(UnboundOrdinarySpend), workflowId);

    private static string Record(Guid workflowId) =>
        UnboundStartLog.Key(nameof(UnboundOrdinaryRecord), workflowId);
}
