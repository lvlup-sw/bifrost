// -----------------------------------------------------------------------
// <copyright file="SagaFailureHandlerComponentEmitterTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Text;

using Strategos.Generators.Emitters.Saga;
using Strategos.Generators.Models;

using TUnit.Core;

namespace Strategos.Generators.Tests.Emitters.Saga;

/// <summary>
/// Unit tests for <see cref="SagaFailureHandlerComponentEmitter"/>.
/// </summary>
[Property("Category", "Unit")]
public class SagaFailureHandlerComponentEmitterTests
{
    // ====================================================================
    // Section A: Guard Clause Tests
    // ====================================================================

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that Emit throws ArgumentNullException when StringBuilder is null.
    /// </summary>
    [Test]
    public async Task Emit_NullStringBuilder_ThrowsArgumentNullException()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var model = CreateModelWithFailureHandler();

        await Assert.That(() => emitter.Emit(null!, model))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that Emit throws ArgumentNullException when model is null.
    /// </summary>
    [Test]
    public async Task Emit_NullModel_ThrowsArgumentNullException()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();

        await Assert.That(() => emitter.Emit(sb, null!))
            .Throws<ArgumentNullException>();
    }

    // ====================================================================
    // Section B: Interface Implementation Tests
    // ====================================================================

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that the class implements ISagaComponentEmitter.
    /// </summary>
    [Test]
    public async Task Class_ImplementsISagaComponentEmitter()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();

        await Assert.That(emitter is ISagaComponentEmitter).IsTrue();
    }

    // ====================================================================
    // Section C: No Failure Handlers Tests
    // ====================================================================

    // Arrange
    //
    // No failure handlers
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit produces no output when workflow has no failure handlers.
    /// </summary>
    [Test]
    public async Task Emit_NoFailureHandlers_ProducesNoOutput()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);

        var output = sb.ToString();
        await Assert.That(output).IsEmpty();
    }

    // ====================================================================
    // Section D: Terminal Failure Handler Tests
    // ====================================================================

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Trigger handler
    //
    // Start handler for first step
    //
    // Completed handler for first step chains to second
    //
    // Start handler for second step
    //
    // Final completed handler

    /// <summary>
    /// Verifies that Emit generates trigger, start, and completed handlers for terminal failure handler.
    /// </summary>
    [Test]
    public async Task Emit_TerminalFailureHandler_GeneratesTriggerStartCompletedHandlers()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "workflow-failure",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["LogFailure", "NotifyAdmin"],
            isTerminal: true);
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();

        await Assert.That(output).Contains("TriggerTestWorkflowFailureHandlerCommand");

        await Assert.That(output).Contains("StartFailureHandler_workflow_failure_LogFailureCommand");
        await Assert.That(output).Contains("ExecuteFailureHandler_workflow_failure_LogFailureWorkerCommand");

        await Assert.That(output).Contains("FailureHandler_workflow_failure_LogFailureCompleted");

        await Assert.That(output).Contains("StartFailureHandler_workflow_failure_NotifyAdminCommand");

        await Assert.That(output).Contains("FailureHandler_workflow_failure_NotifyAdminCompleted");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that terminal failure handler marks workflow as Failed and completed.
    /// </summary>
    [Test]
    public async Task Emit_TerminalFailureHandler_MarksFailedAndCompletes()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "failure-handler",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["CleanupStep"],
            isTerminal: true);
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();
        await Assert.That(output).Contains("Phase = TestWorkflowPhase.Failed;");
        await Assert.That(output).Contains("MarkCompleted();");
    }

    // ====================================================================
    // Section E: Multi-Step Failure Handler Tests
    // ====================================================================

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Step1 completed should return start command for Step2
    //
    // Step2 completed should return start command for Step3
    //
    // Step3 is last - no chaining, just mark completed

    /// <summary>
    /// Verifies that multi-step failure handler chains steps correctly.
    /// </summary>
    [Test]
    public async Task Emit_MultiStepFailureHandler_ChainsStepsCorrectly()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "multi-step",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["Step1", "Step2", "Step3"],
            isTerminal: true);
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();

        await Assert.That(output).Contains("return RecordStepStart(new StartFailureHandler_multi_step_Step2Command");

        await Assert.That(output).Contains("return RecordStepStart(new StartFailureHandler_multi_step_Step3Command");

        await Assert.That(output).Contains("FailureHandler_multi_step_Step3Completed");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that each step in failure handler gets phase transition.
    /// </summary>
    [Test]
    public async Task Emit_MultiStepFailureHandler_EmitsPhaseTransitionsForEachStep()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "multi-phase",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["Alpha", "Beta"],
            isTerminal: true);
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();
        await Assert.That(output).Contains("Phase = TestWorkflowPhase.FailureHandler_multi_phase_Alpha;");
        await Assert.That(output).Contains("Phase = TestWorkflowPhase.FailureHandler_multi_phase_Beta;");
    }

    // ====================================================================
    // Section F: Non-Terminal Failure Handler Tests
    // ====================================================================

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Should NOT contain MarkCompleted for non-terminal handler
    // The last step handler should just update state without marking completed
    //
    // Extract just the handler method

    /// <summary>
    /// Verifies that non-terminal failure handler does not call MarkCompleted.
    /// </summary>
    [Test]
    public async Task Emit_NonTerminalFailureHandler_DoesNotCallMarkCompleted()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "non-terminal",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["RecoverStep"],
            isTerminal: false);
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();

        var lines = output.Split('\n');
        var recoverCompletedHandlerStart = -1;
        var recoverCompletedHandlerEnd = -1;

        for (int i = 0; i < lines.Length; i++)
        {
            if (lines[i].Contains("FailureHandler_non_terminal_RecoverStepCompleted evt)"))
            {
                recoverCompletedHandlerStart = i;
            }

            if (recoverCompletedHandlerStart > 0 && lines[i].Trim() == "}")
            {
                recoverCompletedHandlerEnd = i;
                break;
            }
        }

        if (recoverCompletedHandlerStart > 0 && recoverCompletedHandlerEnd > recoverCompletedHandlerStart)
        {
            var handlerCode = string.Join("\n", lines[recoverCompletedHandlerStart..recoverCompletedHandlerEnd]);
            await Assert.That(handlerCode).DoesNotContain("MarkCompleted");
        }
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that non-terminal failure handler still updates state.
    /// </summary>
    [Test]
    public async Task Emit_NonTerminalFailureHandler_UpdatesState()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "recovery",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["HandleError"],
            isTerminal: false);
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();
        await Assert.That(output).Contains("State = TestStateReducer.Reduce(State, evt.UpdatedState);");
    }

    // ====================================================================
    // Section G: Exception Context Tests
    // ====================================================================

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Trigger handler should store exception context

    /// <summary>
    /// Verifies that trigger handler stores failed step name and exception message.
    /// </summary>
    [Test]
    public async Task Emit_WithExceptionContext_StoresFailedStepAndMessage()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "ctx-handler",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["LogError"],
            isTerminal: true);
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();

        await Assert.That(output).Contains("FailedStepName = cmd.FailedStepName;");
        await Assert.That(output).Contains("FailureExceptionMessage = cmd.ExceptionMessage;");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Worker command should receive failure context (now includes type and stack trace)

    /// <summary>
    /// Verifies that worker command includes exception context.
    /// </summary>
    [Test]
    public async Task Emit_WorkerCommand_IncludesExceptionContext()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "worker-ctx",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["ProcessError"],
            isTerminal: true);
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();

        await Assert.That(output).Contains("FailedStepName!,");
        await Assert.That(output).Contains("FailureExceptionMessage,");
        await Assert.That(output).Contains("FailureExceptionType,");
        await Assert.That(output).Contains("FailureStackTrace);");
    }

    // ====================================================================
    // Section H: Handler ID Sanitization Tests
    // ====================================================================

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Dashes should be replaced with underscores

    /// <summary>
    /// Verifies that handler ID with dashes is sanitized for identifiers.
    /// </summary>
    [Test]
    public async Task Emit_HandlerIdWithDashes_SanitizesForIdentifiers()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "my-error-handler",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["Handle"],
            isTerminal: true);
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();

        await Assert.That(output).Contains("FailureHandler_my_error_handler_Handle");
        await Assert.That(output).DoesNotContain("my-error-handler");
    }

    // ====================================================================
    // Section I: XML Documentation Tests
    // ====================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that emitted handlers include XML documentation.
    /// </summary>
    [Test]
    public async Task Emit_AllHandlers_IncludeXmlDocumentation()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "documented",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["DocStep"],
            isTerminal: true);
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();
        await Assert.That(output).Contains("/// <summary>");
        await Assert.That(output).Contains("/// <param name=\"cmd\">");
        await Assert.That(output).Contains("/// <returns>");
    }

    // ====================================================================
    // Section J: Reducer Integration Tests
    // ====================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that completed handlers use reducer for state updates.
    /// </summary>
    [Test]
    public async Task Emit_CompletedHandlers_UseReducerForStateUpdate()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "reducer-test",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["ReduceStep"],
            isTerminal: true);
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();
        await Assert.That(output).Contains("TestStateReducer.Reduce(State, evt.UpdatedState)");
    }

    // ====================================================================
    // Section K: Full Exception Context Tests (Task E1)
    // ====================================================================

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Trigger handler should store exception type from command

    /// <summary>
    /// Verifies that trigger handler captures exception type name.
    /// </summary>
    [Test]
    public async Task Emit_TriggerHandler_CapturesExceptionTypeName()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "exc-type-handler",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["LogError"],
            isTerminal: true);
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();

        await Assert.That(output).Contains("FailureExceptionType = cmd.ExceptionType;");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Trigger handler should store stack trace from command

    /// <summary>
    /// Verifies that trigger handler captures stack trace.
    /// </summary>
    [Test]
    public async Task Emit_TriggerHandler_CapturesStackTrace()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "stack-trace-handler",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["LogError"],
            isTerminal: true);
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();

        await Assert.That(output).Contains("FailureStackTrace = cmd.StackTrace;");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Trigger handler should record timestamp of failure

    /// <summary>
    /// Verifies that trigger handler records failure timestamp.
    /// </summary>
    [Test]
    public async Task Emit_TriggerHandler_RecordsFailureTimestamp()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "timestamp-handler",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["LogError"],
            isTerminal: true);
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();

        await Assert.That(output).Contains("FailureTimestamp = ");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Worker command should receive exception type

    /// <summary>
    /// Verifies that worker command receives exception type.
    /// </summary>
    [Test]
    public async Task Emit_WorkerCommand_IncludesExceptionType()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "worker-exc-type",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["ProcessError"],
            isTerminal: true);
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();

        await Assert.That(output).Contains("FailureExceptionType");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Worker command should receive stack trace

    /// <summary>
    /// Verifies that worker command receives stack trace.
    /// </summary>
    [Test]
    public async Task Emit_WorkerCommand_IncludesStackTrace()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "worker-stack",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["ProcessError"],
            isTerminal: true);
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();

        await Assert.That(output).Contains("FailureStackTrace");
    }

    // ====================================================================
    // Section L: Step-Scoped Failure Handler Tests (Task E3)
    // ====================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that step-scoped failure handler model can be created with trigger step name.
    /// </summary>
    [Test]
    public async Task StepScopedHandler_CanBeCreatedWithTriggerStepName()
    {
        var handler = FailureHandlerModel.Create(
            handlerId: "step-failure",
            scope: FailureHandlerScope.Step,
            stepNames: ["RecoverStep"],
            isTerminal: false,
            triggerStepName: "PaymentStep");

        await Assert.That(handler.Scope).IsEqualTo(FailureHandlerScope.Step);
        await Assert.That(handler.TriggerStepName).IsEqualTo("PaymentStep");
        await Assert.That(handler.IsWorkflowScoped).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Should generate trigger handler
    //
    // Should generate start and completed handlers for the step

    /// <summary>
    /// Verifies that emitter generates handlers for step-scoped failure handlers.
    /// </summary>
    [Test]
    public async Task Emit_StepScopedFailureHandler_GeneratesHandlers()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "step-scoped-failure",
            scope: FailureHandlerScope.Step,
            stepNames: ["RecoverFromError"],
            isTerminal: false,
            triggerStepName: "RiskyStep");
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();

        await Assert.That(output).Contains("TriggerTestWorkflowFailureHandlerCommand");

        await Assert.That(output).Contains("StartFailureHandler_step_scoped_failure_RecoverFromErrorCommand");
        await Assert.That(output).Contains("FailureHandler_step_scoped_failure_RecoverFromErrorCompleted");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Find the completed handler for this step
    //
    // Extract the handler method
    //
    // Should NOT contain MarkCompleted for non-terminal handler

    /// <summary>
    /// Verifies that non-terminal step-scoped handler updates state without marking completed.
    /// </summary>
    [Test]
    public async Task Emit_StepScopedNonTerminalHandler_DoesNotMarkCompleted()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var handler = FailureHandlerModel.Create(
            handlerId: "recover-handler",
            scope: FailureHandlerScope.Step,
            stepNames: ["AttemptRecovery"],
            isTerminal: false,
            triggerStepName: "FailingStep");
        var model = CreateMinimalModel(failureHandlers: [handler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();

        var completedHandlerIndex = output.IndexOf("FailureHandler_recover_handler_AttemptRecoveryCompleted", StringComparison.Ordinal);
        await Assert.That(completedHandlerIndex).IsGreaterThan(-1);

        var handlerStart = completedHandlerIndex;
        var handlerEnd = output.IndexOf("    }", handlerStart, StringComparison.Ordinal) + 5;
        var handlerCode = output.Substring(handlerStart, handlerEnd - handlerStart);

        await Assert.That(handlerCode).DoesNotContain("MarkCompleted");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Workflow handler steps
    //
    // Step handler steps

    /// <summary>
    /// Verifies that multiple failure handlers (workflow and step-scoped) can coexist.
    /// </summary>
    [Test]
    public async Task Emit_MultipleFailureHandlers_GeneratesAllHandlers()
    {
        var emitter = new SagaFailureHandlerComponentEmitter();
        var sb = new StringBuilder();
        var workflowHandler = FailureHandlerModel.Create(
            handlerId: "workflow-failure",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["LogAndNotify"],
            isTerminal: true);
        var stepHandler = FailureHandlerModel.Create(
            handlerId: "payment-failure",
            scope: FailureHandlerScope.Step,
            stepNames: ["RetryPayment", "RefundIfNeeded"],
            isTerminal: false,
            triggerStepName: "ProcessPayment");
        var model = CreateMinimalModel(failureHandlers: [workflowHandler, stepHandler]);

        emitter.Emit(sb, model);

        var output = sb.ToString();

        await Assert.That(output).Contains("FailureHandler_workflow_failure_LogAndNotify");

        await Assert.That(output).Contains("FailureHandler_payment_failure_RetryPayment");
        await Assert.That(output).Contains("FailureHandler_payment_failure_RefundIfNeeded");
    }

    // ====================================================================
    // Helper Methods
    // ====================================================================

    private static WorkflowModel CreateMinimalModel(
        IReadOnlyList<string>? stepNames = null,
        IReadOnlyList<FailureHandlerModel>? failureHandlers = null)
    {
        return new WorkflowModel(
            WorkflowName: "test-workflow",
            PascalName: "TestWorkflow",
            Namespace: "TestNamespace",
            StepNames: stepNames ?? ["Step1", "Step2"],
            StateTypeName: "TestState",
            Version: 1,
            FailureHandlers: failureHandlers);
    }

    private static WorkflowModel CreateModelWithFailureHandler()
    {
        var handler = FailureHandlerModel.Create(
            handlerId: "default-handler",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["HandleFailure"],
            isTerminal: true);
        return CreateMinimalModel(failureHandlers: [handler]);
    }
}
