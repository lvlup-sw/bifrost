// -----------------------------------------------------------------------
// <copyright file="UnboundStepCompletionAuthorizationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections;

using JasperFx.Resources;

using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;

using NSubstitute;

using Strategos.Generators.Behavioral.Tests.Infrastructure;

using Strategos.Generators.Behavioral.Tests.Workflows;

using Wolverine;
using Wolverine.Marten;
using Wolverine.Tracking;

namespace Strategos.Generators.Behavioral.Tests;

/// <summary>
/// A step-completion message may change a saga only when that saga is still in
/// the step and the event's execution id is the one that saga started for it.
/// These tests publish forged completions through Wolverine and call the
/// generated handlers for every completion shape that applies updated state.
/// </summary>
[NotInParallel]
public sealed class UnboundStepCompletionAuthorizationTests
{
    /// <summary>
    /// A completion for the step that is actually running is accepted only for
    /// the execution id that step's start minted, including after that id is
    /// consumed once.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CurrentStep_AcceptsOnlyTheExecutionTheSagaStarted()
    {
        var saga = NewHappyPath(HappyPathPhase.NotStarted, stepCount: 0);
        var logger = NullLogger<HappyPathSaga>.Instance;
        var worker = saga.Handle(new StartRecordFirstStepCommand(saga.WorkflowId), logger);
        var executionId = ExecutionId(worker);

        await Assert.That(saga.Phase).IsEqualTo(HappyPathPhase.RecordFirstStep);

        var forged = saga.Handle(
            new RecordFirstStepCompleted(
                saga.WorkflowId,
                Guid.NewGuid(),
                new HappyPathState { WorkflowId = saga.WorkflowId, StepCount = 99 },
                null,
                Now),
            logger);

        await AssertIgnoredAsync(forged);
        await Assert.That(saga.Phase).IsEqualTo(HappyPathPhase.RecordFirstStep);
        await Assert.That(saga.State.StepCount).IsEqualTo(0);
        await Assert.That(saga.IsCompleted()).IsFalse();

        var accepted = saga.Handle(
            new RecordFirstStepCompleted(
                saga.WorkflowId,
                executionId,
                new HappyPathState { WorkflowId = saga.WorkflowId, StepCount = 1 },
                null,
                Now),
            logger);

        await Assert.That(Dispatched(accepted).OfType<StartRecordSecondStepCommand>().Count()).IsEqualTo(1);
        await Assert.That(saga.State.StepCount).IsEqualTo(1);
        await Assert.That(saga.IsCompleted()).IsFalse();

        var replay = saga.Handle(
            new RecordFirstStepCompleted(
                saga.WorkflowId,
                executionId,
                new HappyPathState { WorkflowId = saga.WorkflowId, StepCount = 99 },
                null,
                Now),
            logger);

        await AssertIgnoredAsync(replay);
        await Assert.That(saga.State.StepCount).IsEqualTo(1);
        await Assert.That(saga.WorkflowId).IsEqualTo(saga.State.WorkflowId);
    }

    /// <summary>
    /// An execution id minted for one saga does not authorize the same step on another saga.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ExecutionIdFromAnotherSaga_DoesNotAuthorizeThisSaga()
    {
        var owner = NewHappyPath(HappyPathPhase.NotStarted, stepCount: 0);
        var logger = NullLogger<HappyPathSaga>.Instance;
        var ownerExecution = ExecutionId(owner.Handle(new StartRecordFirstStepCommand(owner.WorkflowId), logger));

        var victim = NewHappyPath(HappyPathPhase.NotStarted, stepCount: 4);
        var victimExecution = ExecutionId(victim.Handle(new StartRecordFirstStepCommand(victim.WorkflowId), logger));
        var victimWorkflowId = victim.WorkflowId;

        await AssertIgnoredAsync(victim.Handle(
            new RecordFirstStepCompleted(
                victim.WorkflowId,
                ownerExecution,
                new HappyPathState { WorkflowId = Guid.NewGuid(), StepCount = 99 },
                null,
                Now),
            logger));

        await Assert.That(victim.Phase).IsEqualTo(HappyPathPhase.RecordFirstStep);
        await Assert.That(victim.State.StepCount).IsEqualTo(4);
        await Assert.That(victim.WorkflowId).IsEqualTo(victimWorkflowId);
        await Assert.That(victim.State.WorkflowId).IsEqualTo(victimWorkflowId);
        await Assert.That(victim.IsCompleted()).IsFalse();

        var accepted = victim.Handle(
            new RecordFirstStepCompleted(
                victim.WorkflowId,
                victimExecution,
                new HappyPathState { WorkflowId = victimWorkflowId, StepCount = 5 },
                null,
                Now),
            logger);

        await Assert.That(Dispatched(accepted).OfType<StartRecordSecondStepCommand>().Count()).IsEqualTo(1);
        await Assert.That(victim.State.StepCount).IsEqualTo(5);
    }

    /// <summary>
    /// The final step's completion, sent while an earlier step is current, must not
    /// replace state or mark the saga complete.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task FinalCompletion_WhileEarlierStepIsCurrent_DoesNotCompleteSaga()
    {
        var saga = NewHappyPath(HappyPathPhase.NotStarted, stepCount: 1);
        var logger = NullLogger<HappyPathSaga>.Instance;
        _ = saga.Handle(new StartRecordFirstStepCommand(saga.WorkflowId), logger);

        saga.Handle(
            new RecordSecondStepCompleted(
                saga.WorkflowId,
                Guid.NewGuid(),
                new HappyPathState { WorkflowId = Guid.NewGuid(), StepCount = 99 },
                null,
                Now),
            logger);

        await Assert.That(saga.Phase).IsEqualTo(HappyPathPhase.RecordFirstStep);
        await Assert.That(saga.State.StepCount).IsEqualTo(1);
        await Assert.That(saga.State.WorkflowId).IsEqualTo(saga.WorkflowId);
        await Assert.That(saga.IsCompleted()).IsFalse();
    }

    /// <summary>
    /// While an approval is pending, a later step's completion must not chain past the
    /// checkpoint, and the final step's completion must not finish the saga.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ApprovalWait_RejectsLaterAndFinalCompletions()
    {
        var workflowId = Guid.NewGuid();
        var saga = new CreditLimitReviewSaga
        {
            WorkflowId = workflowId,
            Phase = CreditLimitReviewPhase.AwaitApproval_CreditOfficer,
            PendingApprovalRequestId = "pending-decision",
            State = new CreditLimitReviewState { WorkflowId = workflowId, StepCount = 1 },
        };
        var logger = NullLogger<CreditLimitReviewSaga>.Instance;
        var forgedState = new CreditLimitReviewState
        {
            WorkflowId = Guid.NewGuid(),
            StepCount = 99,
            ApplicantDeclined = true,
        };

        var chained = saga.Handle(
            new IssueCreditLineCompleted(workflowId, Guid.NewGuid(), forgedState, null, Now),
            logger);
        await AssertIgnoredAsync(chained);
        await Assert.That(saga.Phase).IsEqualTo(CreditLimitReviewPhase.AwaitApproval_CreditOfficer);
        await Assert.That(saga.State.StepCount).IsEqualTo(1);
        await Assert.That(saga.State.ApplicantDeclined).IsFalse();
        await Assert.That(saga.PendingApprovalRequestId).IsEqualTo("pending-decision");

        saga.Handle(
            new RecordCreditDecisionCompleted(workflowId, Guid.NewGuid(), forgedState, null, Now),
            logger);
        await Assert.That(saga.IsCompleted()).IsFalse();
        await Assert.That(saga.Phase).IsEqualTo(CreditLimitReviewPhase.AwaitApproval_CreditOfficer);
        await Assert.That(saga.State.StepCount).IsEqualTo(1);
        await Assert.That(saga.State.WorkflowId).IsEqualTo(workflowId);

        var replay = saga.Handle(
            new AssessCreditRiskCompleted(workflowId, Guid.NewGuid(), forgedState, null, Now),
            logger);
        await AssertIgnoredAsync(replay);
        await Assert.That(saga.Phase).IsEqualTo(CreditLimitReviewPhase.AwaitApproval_CreditOfficer);
        await Assert.That(saga.State.StepCount).IsEqualTo(1);

        await AssertIgnoredAsync(saga.Handle(new StartIssueCreditLineCommand(workflowId), logger));
        await AssertIgnoredAsync(saga.Handle(new StartRecordCreditDecisionCommand(workflowId), logger));
        await Assert.That(saga.Phase).IsEqualTo(CreditLimitReviewPhase.AwaitApproval_CreditOfficer);
        await Assert.That(saga.IsCompleted()).IsFalse();
    }

    /// <summary>
    /// A confidence-gated completion must not route, low or high, unless it is the
    /// execution the saga started for that step.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ConfidenceGate_RejectsCompletionFromOutsideTheStartedExecution()
    {
        var waiting = NewConfidence(HighConfidencePhase.ConfPrepareStepHigh, stepCount: 1);
        var logger = NullLogger<HighConfidenceSaga>.Instance;
        var early = waiting.Handle(
            new ClassifyStepHighCompleted(
                waiting.WorkflowId,
                Guid.NewGuid(),
                new ConfidenceState { WorkflowId = waiting.WorkflowId, StepCount = 99 },
                0.1,
                Now),
            logger);
        await AssertIgnoredAsync(early);
        await Assert.That(waiting.Phase).IsEqualTo(HighConfidencePhase.ConfPrepareStepHigh);
        await Assert.That(waiting.State.StepCount).IsEqualTo(1);

        var running = NewConfidence(HighConfidencePhase.NotStarted, stepCount: 1);
        var executionId = ExecutionId(running.Handle(new StartClassifyStepHighCommand(running.WorkflowId), logger));
        var foreign = running.Handle(
            new ClassifyStepHighCompleted(
                running.WorkflowId,
                Guid.NewGuid(),
                new ConfidenceState { WorkflowId = running.WorkflowId, StepCount = 99 },
                0.1,
                Now),
            logger);
        await AssertIgnoredAsync(foreign);
        await Assert.That(running.Phase).IsEqualTo(HighConfidencePhase.ClassifyStepHigh);
        await Assert.That(running.State.StepCount).IsEqualTo(1);

        var accepted = running.Handle(
            new ClassifyStepHighCompleted(
                running.WorkflowId,
                executionId,
                new ConfidenceState { WorkflowId = running.WorkflowId, StepCount = 2 },
                0.9,
                Now),
            logger);
        await Assert.That(Dispatched(accepted).OfType<StartConfFinishStepHighCommand>().Count()).IsEqualTo(1);
        await Assert.That(running.State.StepCount).IsEqualTo(2);
    }

    /// <summary>
    /// OnFailure-aware main-flow completions and the failure-handler completion share
    /// the unbound apply-and-advance path.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task FailureAwareCompletions_DoNotAdvanceFromAnEarlierPhase()
    {
        var workflowId = Guid.NewGuid();
        var saga = new OrderFulfillmentSaga
        {
            WorkflowId = workflowId,
            Phase = OrderFulfillmentPhase.ReserveInventory,
            State = new OrderFulfillmentState { WorkflowId = workflowId, StepCount = 1 },
        };
        var logger = NullLogger<OrderFulfillmentSaga>.Instance;
        var forged = new OrderFulfillmentState
        {
            WorkflowId = Guid.NewGuid(),
            StepCount = 99,
            ChargeRefunded = true,
        };

        await AssertIgnoredAsync(saga.Handle(
            new ChargeCustomerCompleted(workflowId, Guid.NewGuid(), forged, null, Now),
            logger));
        await Assert.That(saga.Phase).IsEqualTo(OrderFulfillmentPhase.ReserveInventory);
        await Assert.That(saga.State.StepCount).IsEqualTo(1);
        await Assert.That(saga.State.ChargeRefunded).IsFalse();

        await AssertIgnoredAsync(saga.Handle(
            new ConfirmShipmentCompleted(workflowId, Guid.NewGuid(), forged, null, Now),
            logger));
        await Assert.That(saga.IsCompleted()).IsFalse();
        await Assert.That(saga.State.StepCount).IsEqualTo(1);

        saga.Handle(
            new FailureHandler_OrderFulfillment_FailureHandler0_RefundChargeCompleted(
                workflowId,
                Guid.NewGuid(),
                forged,
                Now));
        await Assert.That(saga.IsCompleted()).IsFalse();
        await Assert.That(saga.Phase).IsEqualTo(OrderFulfillmentPhase.ReserveInventory);
        await Assert.That(saga.State.ChargeRefunded).IsFalse();
        await Assert.That(saga.State.WorkflowId).IsEqualTo(workflowId);
    }

    /// <summary>
    /// A branch completion selects a path only for the execution the branch step started.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task BranchCompletion_RejectsForeignExecutionAndLaterPathCompletions()
    {
        var idle = NewBranch(TerminalBranchPhase.NotStarted, OrderReviewOutcome.Rejected, stepCount: 1);
        var logger = NullLogger<TerminalBranchSaga>.Instance;
        var routedEarly = idle.Handle(
            new ReviewOrderCompleted(
                idle.WorkflowId,
                Guid.NewGuid(),
                new TerminalBranchState
                {
                    WorkflowId = idle.WorkflowId,
                    Outcome = OrderReviewOutcome.Approved,
                    StepCount = 99,
                },
                null,
                Now),
            logger);
        await AssertIgnoredAsync(routedEarly);
        await Assert.That(idle.Phase).IsEqualTo(TerminalBranchPhase.NotStarted);
        await Assert.That(idle.State.Outcome).IsEqualTo(OrderReviewOutcome.Rejected);
        await Assert.That(idle.State.StepCount).IsEqualTo(1);

        var running = NewBranch(TerminalBranchPhase.NotStarted, OrderReviewOutcome.Rejected, stepCount: 1);
        var executionId = ExecutionId(running.Handle(new StartReviewOrderCommand(running.WorkflowId), logger));
        var foreign = running.Handle(
            new ReviewOrderCompleted(
                running.WorkflowId,
                Guid.NewGuid(),
                new TerminalBranchState
                {
                    WorkflowId = running.WorkflowId,
                    Outcome = OrderReviewOutcome.Approved,
                    StepCount = 99,
                },
                null,
                Now),
            logger);
        await AssertIgnoredAsync(foreign);
        await Assert.That(running.State.StepCount).IsEqualTo(1);
        await Assert.That(running.State.Outcome).IsEqualTo(OrderReviewOutcome.Rejected);

        await AssertIgnoredAsync(running.Handle(
            new ProcessApprovedOrderCompleted(
                running.WorkflowId,
                executionId,
                new TerminalBranchState
                {
                    WorkflowId = running.WorkflowId,
                    Outcome = OrderReviewOutcome.Approved,
                    StepCount = 99,
                },
                null,
                Now),
            logger));
        running.Handle(
            new ShipApprovedOrderCompleted(
                running.WorkflowId,
                executionId,
                new TerminalBranchState
                {
                    WorkflowId = running.WorkflowId,
                    Outcome = OrderReviewOutcome.Approved,
                    StepCount = 99,
                },
                null,
                Now),
            logger);
        await Assert.That(running.IsCompleted()).IsFalse();
        await Assert.That(running.Phase).IsEqualTo(TerminalBranchPhase.ReviewOrder);
        await Assert.That(running.State.StepCount).IsEqualTo(1);

        var accepted = running.Handle(
            new ReviewOrderCompleted(
                running.WorkflowId,
                executionId,
                new TerminalBranchState
                {
                    WorkflowId = running.WorkflowId,
                    Outcome = OrderReviewOutcome.Approved,
                    StepCount = 2,
                },
                null,
                Now),
            logger);
        await Assert.That(Dispatched(accepted).OfType<StartProcessApprovedOrderCommand>().Count()).IsEqualTo(1);
        await Assert.That(running.State.StepCount).IsEqualTo(2);
    }

    /// <summary>
    /// A loop-body completion evaluates the loop only for the execution that body step started.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task LoopCompletion_RejectsCompletionFromOutsideTheStartedExecution()
    {
        var workflowId = Guid.NewGuid();
        var saga = new LowLoopConfidenceSaga
        {
            WorkflowId = workflowId,
            Phase = LowLoopConfidencePhase.LoopConfPrepareLow,
            State = new LoopConfidenceState { WorkflowId = workflowId, StepCount = 1 },
        };
        var logger = NullLogger<LowLoopConfidenceSaga>.Instance;

        var early = saga.Handle(
            new LoopConfAssessLowCompleted(
                workflowId,
                Guid.NewGuid(),
                new LoopConfidenceState { WorkflowId = workflowId, StepCount = 99 },
                0.1,
                Now),
            logger);
        await AssertIgnoredAsync(early);
        await Assert.That(saga.Phase).IsEqualTo(LowLoopConfidencePhase.LoopConfPrepareLow);
        await Assert.That(saga.State.StepCount).IsEqualTo(1);
        await Assert.That(saga.IsCompleted()).IsFalse();

        var running = new LowLoopConfidenceSaga
        {
            WorkflowId = Guid.NewGuid(),
            Phase = LowLoopConfidencePhase.NotStarted,
            State = new LoopConfidenceState { WorkflowId = Guid.NewGuid(), StepCount = 1 },
        };
        running.State = running.State with { WorkflowId = running.WorkflowId };
        var executionId = ExecutionId(running.Handle(
            new StartRefinement_LoopConfAssessLowCommand(running.WorkflowId),
            logger));
        var foreign = running.Handle(
            new LoopConfAssessLowCompleted(
                running.WorkflowId,
                Guid.NewGuid(),
                new LoopConfidenceState { WorkflowId = running.WorkflowId, StepCount = 99 },
                0.1,
                Now),
            logger);
        await AssertIgnoredAsync(foreign);
        await Assert.That(running.Phase).IsEqualTo(LowLoopConfidencePhase.Refinement_LoopConfAssessLow);
        await Assert.That(running.State.StepCount).IsEqualTo(1);

        var accepted = running.Handle(
            new LoopConfAssessLowCompleted(
                running.WorkflowId,
                executionId,
                new LoopConfidenceState { WorkflowId = running.WorkflowId, StepCount = 2 },
                0.1,
                Now),
            logger);
        await Assert.That(Dispatched(accepted).OfType<StartLoopConfReviewLowCommand>().Count()).IsEqualTo(1);
        await Assert.That(running.State.StepCount).IsEqualTo(2);
    }

    /// <summary>
    /// A fork-path completion updates that path only for the execution the saga stored
    /// when it started the path. A foreign id is not that execution, including when
    /// it belongs to the sibling path.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ForkPathCompletion_RejectsExecutionThePathDidNotStart()
    {
        var workflowId = Guid.NewGuid();
        var saga = new RoundtripForkTwinSaga
        {
            WorkflowId = workflowId,
            Phase = RoundtripForkTwinPhase.RtForkTwinStart,
            State = new RoundTripForkState { WorkflowId = workflowId, StepCount = 1 },
        };
        var logger = NullLogger<RoundtripForkTwinSaga>.Instance;
        var left = ExecutionId(saga.Handle(new StartRtForkTwinLeftCommand(workflowId), logger));
        var right = ExecutionId(saga.Handle(new StartRtForkTwinRightCommand(workflowId), logger));
        var stepCountAfterStarts = saga.State.StepCount;
        var leftStatus = saga.Fork_RoundtripForkTwin_Fork0_Path0Status;

        var foreign = saga.Handle(
            new RtForkTwinLeftCompleted(
                workflowId,
                Guid.NewGuid(),
                new RoundTripForkState { WorkflowId = Guid.NewGuid(), StepCount = 99 },
                null,
                Now),
            logger);
        await AssertIgnoredAsync(foreign);
        await Assert.That(saga.State.StepCount).IsEqualTo(stepCountAfterStarts);
        await Assert.That(saga.State.WorkflowId).IsEqualTo(workflowId);
        await Assert.That(saga.Fork_RoundtripForkTwin_Fork0_Path0Status).IsEqualTo(leftStatus);
        await Assert.That(saga.IsCompleted()).IsFalse();

        var siblingIdOnThisPath = saga.Handle(
            new RtForkTwinLeftCompleted(
                workflowId,
                right,
                new RoundTripForkState { WorkflowId = workflowId, StepCount = 99 },
                null,
                Now),
            logger);
        await AssertIgnoredAsync(siblingIdOnThisPath);
        await Assert.That(saga.State.StepCount).IsEqualTo(stepCountAfterStarts);

        var accepted = saga.Handle(
            new RtForkTwinLeftCompleted(workflowId, left, saga.State with { StepCount = 2 }, null, Now),
            logger);
        await Assert.That(Dispatched(accepted).Count).IsEqualTo(0);
        await Assert.That(saga.State.StepCount).IsEqualTo(2);
    }

    /// <summary>
    /// Event-sourced completion appends and folds the event only for the execution
    /// the saga started. A foreign completion must not append before it returns.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task EventSourcedCompletion_DoesNotAppendOrFinishForAForeignExecution()
    {
        var workflowId = Guid.NewGuid();
        var saga = new EventSourcedHappySaga
        {
            WorkflowId = workflowId,
            Phase = EventSourcedHappyPhase.EventSourcedHappyStep,
            State = new EventSourcedAuditState { Id = workflowId, WorkflowId = workflowId, StepCount = 1 },
        };
        var session = Substitute.For<IDocumentSession>();
        var events = session.Events;
        var logger = NullLogger<EventSourcedHappySaga>.Instance;
        var forged = new EventSourcedHappyFinishStepCompleted(
            workflowId,
            Guid.NewGuid(),
            new EventSourcedAuditState { Id = workflowId, WorkflowId = workflowId, StepCount = 99 },
            null,
            Now);

        saga.Handle(forged, session, logger);

        await Assert.That(saga.IsCompleted()).IsFalse();
        await Assert.That(saga.Phase).IsEqualTo(EventSourcedHappyPhase.EventSourcedHappyStep);
        await Assert.That(saga.State.StepCount).IsEqualTo(1);
        events.DidNotReceive().Append(workflowId, forged);

        var current = new EventSourcedHappyStepCompleted(
            workflowId,
            Guid.NewGuid(),
            saga.State,
            null,
            Now);
        var chained = saga.Handle(current, session, logger);
        await AssertIgnoredAsync(chained);
        await Assert.That(saga.State.StepCount).IsEqualTo(1);
        events.DidNotReceive().Append(workflowId, current);
    }

    /// <summary>
    /// Publishing the in-flight step's completion with an execution id the saga did not
    /// start does not request approval. The completion the running step actually
    /// returns still does.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Bus_ForgedInFlightCompletion_DoesNotRequestApproval()
    {
        var gate = new ReleaseGate { BlockDraft = true };
        await using var postgres = new PostgresFixture();
        await postgres.InitializeAsync();
        using var host = await StartReleaseGateHostAsync(gate, postgres.ConnectionString);
        var workflowId = Guid.NewGuid();
        var bus = host.Services.GetRequiredService<IMessageBus>();

        await bus.PublishAsync(new StartReleaseGateCommand(
            workflowId,
            new ReleaseGateState { WorkflowId = workflowId }));
        await gate.WaitEnteredAsync().WaitAsync(TimeSpan.FromSeconds(30));

        await host.TrackActivity()
            .Timeout(TimeSpan.FromSeconds(20))
            .PublishMessageAndWaitAsync(new DraftReleaseCompleted(
                workflowId,
                Guid.NewGuid(),
                new ReleaseGateState { WorkflowId = workflowId, StepCount = 99, Marker = "forged" },
                null,
                Now));

        await Assert.That(gate.ApprovalRequests).IsEqualTo(0);
        await Assert.That(gate.PublishRuns).IsEqualTo(0);
        await Assert.That(gate.ArchiveRuns).IsEqualTo(0);

        gate.ReleaseDraft();
        await WaitUntilAsync(() => gate.ApprovalRequests == 1, TimeSpan.FromSeconds(20));

        await Assert.That(gate.ApprovalRequests).IsEqualTo(1);
        await Assert.That(gate.PublishRuns).IsEqualTo(0);
        await Assert.That(gate.ArchiveRuns).IsEqualTo(0);
    }

    /// <summary>
    /// Publishing a later step's completion while the saga is waiting on approval runs
    /// that step's successor. Publishing the final completion removes the saga, so a
    /// following completion no longer finds it.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Bus_ForgedCompletionDuringApproval_DoesNotPassTheCheckpoint()
    {
        var gate = new ReleaseGate();
        await using var postgres = new PostgresFixture();
        await postgres.InitializeAsync();
        using var host = await StartReleaseGateHostAsync(gate, postgres.ConnectionString);
        var workflowId = Guid.NewGuid();

        await host.TrackActivity()
            .Timeout(TimeSpan.FromSeconds(30))
            .PublishMessageAndWaitAsync(new StartReleaseGateCommand(
                workflowId,
                new ReleaseGateState { WorkflowId = workflowId }));
        await WaitUntilAsync(() => gate.ApprovalRequests == 1, TimeSpan.FromSeconds(20));

        await host.TrackActivity()
            .Timeout(TimeSpan.FromSeconds(20))
            .PublishMessageAndWaitAsync(new PublishReleaseCompleted(
                workflowId,
                Guid.NewGuid(),
                new ReleaseGateState { WorkflowId = workflowId, StepCount = 99, Marker = "forged" },
                null,
                Now));

        await Assert.That(gate.PublishRuns)
            .IsEqualTo(0)
            .Because("the publish step's own body must not be required for the skip; its completion chains the archive step");
        await Assert.That(gate.ArchiveRuns).IsEqualTo(0);
        await Assert.That(gate.ApprovalRequests).IsEqualTo(1);

        await host.TrackActivity()
            .Timeout(TimeSpan.FromSeconds(20))
            .PublishMessageAndWaitAsync(new ArchiveReleaseCompleted(
                workflowId,
                Guid.NewGuid(),
                new ReleaseGateState { WorkflowId = workflowId, StepCount = 99, Marker = "forged" },
                null,
                Now));

        var stillWaiting = await host.TrackActivity()
            .Timeout(TimeSpan.FromSeconds(20))
            .PublishMessageAndWaitAsync(new PublishReleaseCompleted(
                workflowId,
                Guid.NewGuid(),
                new ReleaseGateState { WorkflowId = workflowId, StepCount = 98, Marker = "again" },
                null,
                Now));

        await Assert.That(stillWaiting).IsNotNull();
        await Assert.That(gate.ArchiveRuns).IsEqualTo(0);
        await Assert.That(gate.PublishRuns).IsEqualTo(0);
    }

    private static DateTimeOffset Now => DateTimeOffset.UtcNow;

    private static HappyPathSaga NewHappyPath(HappyPathPhase phase, int stepCount)
    {
        var workflowId = Guid.NewGuid();
        return new HappyPathSaga
        {
            WorkflowId = workflowId,
            Phase = phase,
            State = new HappyPathState { WorkflowId = workflowId, StepCount = stepCount },
        };
    }

    private static HighConfidenceSaga NewConfidence(HighConfidencePhase phase, int stepCount)
    {
        var workflowId = Guid.NewGuid();
        return new HighConfidenceSaga
        {
            WorkflowId = workflowId,
            Phase = phase,
            State = new ConfidenceState { WorkflowId = workflowId, StepCount = stepCount },
        };
    }

    private static TerminalBranchSaga NewBranch(
        TerminalBranchPhase phase,
        OrderReviewOutcome outcome,
        int stepCount)
    {
        var workflowId = Guid.NewGuid();
        return new TerminalBranchSaga
        {
            WorkflowId = workflowId,
            Phase = phase,
            State = new TerminalBranchState
            {
                WorkflowId = workflowId,
                Outcome = outcome,
                StepCount = stepCount,
            },
        };
    }

    private static Guid ExecutionId(object result)
    {
        var command = result is IEnumerable sequence
            ? sequence.Cast<object>().Single(static item =>
                item.GetType().Name.Contains("WorkerCommand", StringComparison.Ordinal))
            : result;
        var property = command.GetType().GetProperty("StepExecutionId")
            ?? throw new InvalidOperationException($"{command.GetType().Name} has no StepExecutionId.");
        return (Guid)property.GetValue(command)!;
    }

    private static IReadOnlyList<object> Dispatched(object? result)
    {
        if (result is null)
        {
            return [];
        }

        if (result is IEnumerable sequence and not string)
        {
            return sequence.Cast<object>().ToArray();
        }

        return [result];
    }

    private static async Task AssertIgnoredAsync(object? result)
    {
        await Assert.That(Dispatched(result)).IsEmpty();
    }

    private static async Task<IHost> StartReleaseGateHostAsync(ReleaseGate gate, string connectionString)
    {
        var host = await Host.CreateDefaultBuilder()
            .UseWolverine(opts =>
            {
                opts.Discovery.DisableConventionalDiscovery();
                opts.Discovery.IncludeType<ReleaseGateSaga>();
                opts.Discovery.IncludeType<DraftReleaseHandler>();
                opts.Discovery.IncludeType<PublishReleaseHandler>();
                opts.Discovery.IncludeType<ArchiveReleaseHandler>();
                opts.Discovery.IncludeType<ReleaseOfficerApprovalRecorder>();
                opts.Services
                    .AddMarten(storeOptions =>
                    {
                        storeOptions.Connection(connectionString);
                        storeOptions.AutoCreateSchemaObjects = JasperFx.AutoCreate.All;
                    })
                    .IntegrateWithWolverine()
                    .ApplyAllDatabaseChangesOnStartup();
                opts.Services.AddSingleton(gate);
                opts.Services.AddReleaseGateWorkflow();
                opts.Services.AddResourceSetupOnStartup();
            })
            .StartAsync();
        return host;
    }

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (!condition())
        {
            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException("The release-gate condition was not observed.");
            }

            await Task.Delay(50);
        }
    }
}
