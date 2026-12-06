// -----------------------------------------------------------------------
// <copyright file="StepCompletedHandlerEmitterTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Text;

using Strategos.Generators.Emitters.Saga;
using Strategos.Generators.Models;

namespace Strategos.Generators.Tests.Emitters.Saga;

/// <summary>
/// Unit tests for the <see cref="StepCompletedHandlerEmitter"/> class.
/// </summary>
[Property("Category", "Unit")]
public class StepCompletedHandlerEmitterTests
{
    // =============================================================================
    // A. Guard Tests
    // =============================================================================

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that EmitHandler throws for null StringBuilder.
    /// </summary>
    [Test]
    public async Task EmitHandler_NullStringBuilder_ThrowsArgumentNullException()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var model = CreateMinimalModel();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        await Assert.That(() => emitter.EmitHandler(null!, model, "ValidateStep", context))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that EmitHandler throws for null model.
    /// </summary>
    [Test]
    public async Task EmitHandler_NullModel_ThrowsArgumentNullException()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        await Assert.That(() => emitter.EmitHandler(sb, null!, "ValidateStep", context))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that EmitHandler throws for null stepName.
    /// </summary>
    [Test]
    public async Task EmitHandler_NullStepName_ThrowsArgumentNullException()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        await Assert.That(() => emitter.EmitHandler(sb, model, null!, context))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that EmitHandler throws for null context.
    /// </summary>
    [Test]
    public async Task EmitHandler_NullContext_ThrowsArgumentNullException()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        await Assert.That(() => emitter.EmitHandler(sb, model, "ValidateStep", null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // B. Non-Final Step Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert - Now uses IEnumerable<object> with yield return pattern and ILogger injection

    /// <summary>
    /// Verifies that EmitHandler generates handler returning next step command.
    /// </summary>
    [Test]
    public async Task EmitHandler_NonFinalStep_GeneratesReturnType()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("public IEnumerable<object> Handle(");
        await Assert.That(result).Contains("ILogger<TestWorkflowSaga> logger)");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Signature now has ILogger method injection

    /// <summary>
    /// Verifies that EmitHandler generates handler accepting completed event.
    /// </summary>
    [Test]
    public async Task EmitHandler_NonFinalStep_AcceptsCompletedEvent()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("ValidateStepCompleted evt,");
        await Assert.That(result).Contains("ILogger<TestWorkflowSaga> logger)");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitHandler generates guard clause.
    /// </summary>
    [Test]
    public async Task EmitHandler_NonFinalStep_GeneratesGuardClause()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("ArgumentNullException.ThrowIfNull(evt, nameof(evt))");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitHandler applies reducer when state type exists.
    /// </summary>
    [Test]
    public async Task EmitHandler_WithStateType_AppliesReducer()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("State = TestStateReducer.Reduce(State, evt.UpdatedState)");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Now uses yield return pattern

    /// <summary>
    /// Verifies that EmitHandler returns next step command.
    /// </summary>
    [Test]
    public async Task EmitHandler_NonFinalStep_ReturnsNextCommand()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("yield return RecordStepStart(new StartProcessStepCommand(WorkflowId))");
    }

    // =============================================================================
    // C. Final Step Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitHandler generates void handler for final step.
    /// </summary>
    [Test]
    public async Task EmitHandler_FinalStep_GeneratesVoidHandler()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var context = CreateContext(isLastStep: true, nextStepName: null);

        emitter.EmitHandler(sb, model, "FinalStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("public void Handle(");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitHandler sets completed phase for final step.
    /// </summary>
    [Test]
    public async Task EmitHandler_FinalStep_SetsCompletedPhase()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var context = CreateContext(isLastStep: true, nextStepName: null);

        emitter.EmitHandler(sb, model, "FinalStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("Phase = TestWorkflowPhase.Completed");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitHandler calls MarkCompleted for final step.
    /// </summary>
    [Test]
    public async Task EmitHandler_FinalStep_CallsMarkCompleted()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var context = CreateContext(isLastStep: true, nextStepName: null);

        emitter.EmitHandler(sb, model, "FinalStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("MarkCompleted();");
    }

    /// <summary>A final step enters OnFailure when its reducer returns Failed.</summary>
    [Test]
    public async Task EmitHandler_FinalStepWithFailureHandler_RoutesBeforeCompletingSaga()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateModelWithFailureHandlers();
        var context = CreateContext(isLastStep: true, nextStepName: null);

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();
        var failureRoute = result.IndexOf(
            "yield return new TriggerTestWorkflowFailureHandlerCommand(",
            StringComparison.Ordinal);
        var completion = result.IndexOf(
            "Phase = TestWorkflowPhase.Completed;",
            StringComparison.Ordinal);

        await Assert.That(result).Contains("public IEnumerable<object> Handle(");
        await Assert.That(result).Contains("\"ValidateStep\"");
        await Assert.That(result).Contains("\"StateTransitionFailure\"");
        await Assert.That(failureRoute).IsGreaterThan(-1);
        await Assert.That(completion).IsGreaterThan(failureRoute);
    }

    // =============================================================================
    // D. No State Type Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitHandler does NOT apply reducer when no state type.
    /// </summary>
    [Test]
    public async Task EmitHandler_NoStateType_DoesNotApplyReducer()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = new WorkflowModel(
            WorkflowName: "test-workflow",
            PascalName: "TestWorkflow",
            Namespace: "Test",
            StepNames: ["ValidateStep", "ProcessStep"],
            StateTypeName: null,
            Loops: null);
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).DoesNotContain("Reducer.Reduce");
    }

    // =============================================================================
    // E. XML Documentation Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitHandler generates XML documentation.
    /// </summary>
    [Test]
    public async Task EmitHandler_ValidInput_GeneratesXmlDocumentation()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("/// <summary>");
        await Assert.That(result).Contains("/// </summary>");
        await Assert.That(result).Contains("/// <param name=\"evt\">");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitHandler generates returns documentation for non-final step.
    /// </summary>
    [Test]
    public async Task EmitHandler_NonFinalStep_GeneratesReturnsDoc()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("/// <returns>");
    }

    // =============================================================================
    // E. Approval Step Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert - Now uses IEnumerable<object> with ILogger method injection

    /// <summary>
    /// Verifies that EmitHandler generates IEnumerable return type for steps with approval.
    /// </summary>
    /// <remarks>
    /// Returns IEnumerable to support cascading events and ILogger method injection.
    /// </remarks>
    [Test]
    public async Task EmitHandler_StepWithApproval_GeneratesEnumerableReturn()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var approval = ApprovalModel.Create("PostValidation", "LegalReviewer", "ValidateStep");
        var context = CreateContextWithApproval(approval, "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("public IEnumerable<object> Handle(");
        await Assert.That(result).Contains("ILogger<TestWorkflowSaga> logger)");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitHandler generates approval phase transition.
    /// </summary>
    [Test]
    public async Task EmitHandler_StepWithApproval_SetsApprovalPhase()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var approval = ApprovalModel.Create("PostValidation", "LegalReviewer", "ValidateStep");
        var context = CreateContextWithApproval(approval, "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("Phase = TestWorkflowPhase.AwaitApproval_PostValidation;");
    }

    // Arrange
    //
    // Act
    //
    // Assert - reducer type is derived from StateTypeName ("TestState" → "TestStateReducer")

    /// <summary>
    /// Verifies that EmitHandler applies reducer for steps with approval.
    /// </summary>
    [Test]
    public async Task EmitHandler_StepWithApproval_AppliesReducer()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var approval = ApprovalModel.Create("PostValidation", "LegalReviewer", "ValidateStep");
        var context = CreateContextWithApproval(approval, "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("State = TestStateReducer.Reduce(State, evt.UpdatedState);");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitHandler does NOT return next step command for steps with approval.
    /// </summary>
    [Test]
    public async Task EmitHandler_StepWithApproval_DoesNotReturnNextStepCommand()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var approval = ApprovalModel.Create("PostValidation", "LegalReviewer", "ValidateStep");
        var context = CreateContextWithApproval(approval, "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).DoesNotContain("return new StartProcessStepCommand");
    }

    // =============================================================================
    // F. Phase 2 - Approval Request Event Emission Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitHandler emits RequestApprovalEvent for steps with approval.
    /// </summary>
    [Test]
    public async Task EmitHandler_StepWithApproval_EmitsRequestApprovalEvent()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var approval = ApprovalModel.Create("PostValidation", "LegalReviewer", "ValidateStep");
        var context = CreateContextWithApproval(approval, "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("RequestPostValidationApprovalEvent");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Now uses yield return pattern

    /// <summary>
    /// Verifies that EmitHandler yields RequestApprovalEvent for steps with approval.
    /// </summary>
    [Test]
    public async Task EmitHandler_StepWithApproval_YieldsRequestApprovalEvent()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var approval = ApprovalModel.Create("PostValidation", "LegalReviewer", "ValidateStep");
        var context = CreateContextWithApproval(approval, "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("yield return new RequestPostValidationApprovalEvent");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Now uses IEnumerable<object> with ILogger method injection

    /// <summary>
    /// Verifies that EmitHandler returns IEnumerable for steps with approval (to support cascading and logging).
    /// </summary>
    [Test]
    public async Task EmitHandler_StepWithApproval_ReturnsEnumerableType()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var approval = ApprovalModel.Create("PostValidation", "LegalReviewer", "ValidateStep");
        var context = CreateContextWithApproval(approval, "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("public IEnumerable<object> Handle(");
        await Assert.That(result).Contains("ILogger<TestWorkflowSaga> logger)");
    }

    // =============================================================================
    // G. Phase-Aware Routing Tests (Failure Handling)
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert - Uses IEnumerable<object> with ILogger method injection

    /// <summary>
    /// Verifies that EmitHandler generates IEnumerable return type when failure handlers exist.
    /// </summary>
    /// <remarks>
    /// When a workflow has failure handlers, the step completed handler uses IEnumerable
    /// to support polymorphic routing with yield return to either the next step or the failure trigger.
    /// </remarks>
    [Test]
    public async Task EmitHandler_WithFailureHandlers_GeneratesEnumerableReturnType()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateModelWithFailureHandlers();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("public IEnumerable<object> Handle(");
        await Assert.That(result).Contains("ILogger<TestWorkflowSaga> logger)");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Must check Phase for failure routing

    /// <summary>
    /// Verifies that EmitHandler generates phase check when failure handlers exist.
    /// </summary>
    /// <remarks>
    /// After applying the reducer, the handler must check if State.Phase == Failed
    /// to route through the unified failure trigger instead of the next step.
    /// </remarks>
    [Test]
    public async Task EmitHandler_WithFailureHandlers_GeneratesPhaseCheck()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateModelWithFailureHandlers();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("Phase == TestWorkflowPhase.Failed");
    }

    // Arrange
    //
    // Act
    //
    // Assert - enters the unified trigger so failure context is audited before
    // the trigger handler starts the dedicated recovery role.

    /// <summary>
    /// Verifies that EmitHandler routes through the unified trigger when phase is Failed.
    /// </summary>
    [Test]
    public async Task EmitHandler_WithFailureHandlers_RoutesThroughFailureTrigger()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateModelWithFailureHandlers();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains(
            "yield return new TriggerTestWorkflowFailureHandlerCommand(");
        await Assert.That(result).Contains("\"ValidateStep\"");
        await Assert.That(result).Contains("\"StateTransitionFailure\"");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Now uses yield return pattern

    /// <summary>
    /// Verifies that EmitHandler still routes to next step when phase is not Failed.
    /// </summary>
    [Test]
    public async Task EmitHandler_WithFailureHandlers_RoutesToNextStepWhenNotFailed()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateModelWithFailureHandlers();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("yield return RecordStepStart(new StartProcessStepCommand(WorkflowId))");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Must have proper if structure

    /// <summary>
    /// Verifies that EmitHandler generates complete conditional structure.
    /// </summary>
    /// <remarks>
    /// The generated code should have an if-else structure:
    /// if (Phase == Failed) return the unified failure trigger
    /// else return StartNextStepCommand.
    /// </remarks>
    [Test]
    public async Task EmitHandler_WithFailureHandlers_GeneratesConditionalStructure()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateModelWithFailureHandlers();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("if (Phase == TestWorkflowPhase.Failed)");
    }

    // Arrange
    //
    // No failure handlers
    //
    // Act
    //
    // Assert - Should NOT have phase check

    /// <summary>
    /// Verifies that EmitHandler without failure handlers retains original behavior.
    /// </summary>
    /// <remarks>
    /// Workflows without failure handlers should not have phase checking logic.
    /// </remarks>
    [Test]
    public async Task EmitHandler_WithoutFailureHandlers_DoesNotGeneratePhaseCheck()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).DoesNotContain("Phase == TestWorkflowPhase.Failed");
    }

    // Arrange
    //
    // No failure handlers
    //
    // Act
    //
    // Assert - Now uses IEnumerable<object> with ILogger method injection

    /// <summary>
    /// Verifies that EmitHandler without failure handlers returns IEnumerable.
    /// </summary>
    [Test]
    public async Task EmitHandler_WithoutFailureHandlers_ReturnsEnumerableType()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("public IEnumerable<object> Handle(");
        await Assert.That(result).Contains("ILogger<TestWorkflowSaga> logger)");
    }

    // Arrange
    //
    // Use state type without "WorkflowState" suffix - these have Phase property
    //
    // Act
    //
    // Assert - Must synchronize Phase from State after reducer

    /// <summary>
    /// Verifies that EmitHandler synchronizes saga Phase from State.Phase after reducer
    /// for state types that have Phase property (not ending in "WorkflowState").
    /// </summary>
    /// <remarks>
    /// This is critical for failure routing to work correctly. The saga's Phase property
    /// must be synchronized from State.Phase after the reducer is applied, otherwise
    /// the Phase check will always use the step-start phase (e.g., FetchPortfolioStep)
    /// rather than the step-returned phase (e.g., Failed).
    /// </remarks>
    [Test]
    public async Task EmitHandler_WithFailureHandlers_SynchronizesPhasaFromState()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateModelWithFailureHandlers();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).Contains("Phase = State.Phase;");
    }

    // Arrange
    //
    // Use state type WITH "WorkflowState" suffix - these don't have Phase property
    //
    // Act
    //
    // Assert - Should NOT have phase sync for WorkflowState types

    /// <summary>
    /// Verifies that EmitHandler does NOT synchronize Phase for WorkflowState types
    /// (which don't have Phase property).
    /// </summary>
    [Test]
    public async Task EmitHandler_WithWorkflowStateSuffix_DoesNotSyncPhase()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateModelWithFailureHandlersAndWorkflowState();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        await Assert.That(result).DoesNotContain("Phase = State.Phase;");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Phase sync must come before phase check

    /// <summary>
    /// Verifies that Phase synchronization occurs BEFORE the phase check.
    /// </summary>
    /// <remarks>
    /// The order matters: reducer → phase sync → phase check.
    /// If the phase check happens before sync, failure routing won't work.
    /// </remarks>
    [Test]
    public async Task EmitHandler_WithFailureHandlers_PhaseSyncOccursBeforePhaseCheck()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var sb = new StringBuilder();
        var model = CreateModelWithFailureHandlers();
        var context = CreateContext(isLastStep: false, nextStepName: "ProcessStep");

        emitter.EmitHandler(sb, model, "ValidateStep", context);
        var result = sb.ToString();

        var phaseSyncIndex = result.IndexOf("Phase = State.Phase;", StringComparison.Ordinal);
        var phaseCheckIndex = result.IndexOf("Phase == TestWorkflowPhase.Failed", StringComparison.Ordinal);

        await Assert.That(phaseSyncIndex).IsGreaterThanOrEqualTo(0);
        await Assert.That(phaseCheckIndex).IsGreaterThanOrEqualTo(0);
        await Assert.That(phaseSyncIndex).IsLessThan(phaseCheckIndex);
    }

    /// <summary>Typed rollback observes reducer failure without requiring an OnFailure chain.</summary>
    [Test]
    public async Task EmitHandler_WithTypedCompensation_RoutesReducedFailureBeforeEverySuccessorShape()
    {
        var emitter = new StepCompletedHandlerEmitter();
        var model = CreateTypedCompensationModel();
        var step = model.Steps!.Single(candidate => candidate.StepName == "ValidateStep");
        var approval = ApprovalModel.Create("PostValidation", "LegalReviewer", "ValidateStep");
        var contexts = new[]
        {
            CreateContext(isLastStep: false, nextStepName: "ProcessStep") with { StepModel = step },
            CreateContext(isLastStep: true, nextStepName: null) with { StepModel = step },
            CreateContextWithApproval(approval, "ProcessStep") with { StepModel = step },
        };
        var forbiddenSuccessors = new[]
        {
            "yield return RecordStepStart(new StartProcessStepCommand(WorkflowId))",
            "Phase = TestWorkflowPhase.Completed;",
            "yield return new RequestPostValidationApprovalEvent(",
        };

        for (var index = 0; index < contexts.Length; index++)
        {
            var sb = new StringBuilder();
            emitter.EmitHandler(sb, model, "ValidateStep", contexts[index]);
            var result = sb.ToString();
            var failureRoute = result.IndexOf("StateTransitionFailure", StringComparison.Ordinal);
            var successor = result.IndexOf(forbiddenSuccessors[index], StringComparison.Ordinal);

            await Assert.That(result).Contains("Phase = State.Phase;");
            await Assert.That(result).Contains("Phase == TestWorkflowPhase.Failed");
            await Assert.That(failureRoute).IsGreaterThan(-1);
            await Assert.That(successor).IsGreaterThan(failureRoute);
        }

        var lowConfidenceStep = StepModel.Create("ReviewStep", "TestNamespace.ReviewStep");
        var confidenceStep = step with
        {
            Confidence = new ConfidenceModel(
                0.8,
                "ReviewStep",
                lowConfidenceStep,
                new LowConfidenceHandlerChainModel([lowConfidenceStep])),
        };
        var confidenceModel = model with
        {
            Steps = [confidenceStep, StepModel.Create("ProcessStep", "TestNamespace.ProcessStep")],
        };
        var confidenceContext = CreateContext(isLastStep: false, nextStepName: "ProcessStep") with
        {
            StepModel = confidenceStep,
        };
        var confidenceSource = new StringBuilder();
        emitter.EmitHandler(confidenceSource, confidenceModel, "ValidateStep", confidenceContext);
        var confidenceResult = confidenceSource.ToString();
        var confidenceFailure = confidenceResult.IndexOf("StateTransitionFailure", StringComparison.Ordinal);
        var confidenceGate = confidenceResult.IndexOf("if (evt.Confidence", StringComparison.Ordinal);

        await Assert.That(confidenceFailure).IsGreaterThan(-1);
        await Assert.That(confidenceGate).IsGreaterThan(confidenceFailure);
    }

    // =============================================================================
    // Helper Methods
    // =============================================================================

    private static WorkflowModel CreateMinimalModel()
    {
        return new WorkflowModel(
            WorkflowName: "test-workflow",
            PascalName: "TestWorkflow",
            Namespace: "TestNamespace",
            StepNames: ["ValidateStep", "ProcessStep"],
            StateTypeName: "TestState",
            Loops: null);
    }

    // This model represents a state type that carries a Phase property, so
    // the saga syncs Phase = State.Phase (the route-1 OnFailure path). The
    // emitter only emits that sync when StateHasPhaseProperty is true (#140).
    private static WorkflowModel CreateModelWithFailureHandlers()
    {
        var failureHandler = FailureHandlerModel.Create(
            handlerId: "workflow-failure",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["FailedStep"],
            isTerminal: true);

        return new WorkflowModel(
            WorkflowName: "test-workflow",
            PascalName: "TestWorkflow",
            Namespace: "TestNamespace",
            StepNames: ["ValidateStep", "ProcessStep", "CompleteStep", "FailedStep"],
            StateTypeName: "TestState",
            Loops: null,
            FailureHandlers: [failureHandler])
        {
            StateHasPhaseProperty = true,
        };
    }

    private static WorkflowModel CreateTypedCompensationModel()
    {
        var inverse = new WorkflowActionReferenceModel("orders", "Order", "undo-validate");
        var step = StepModel.Create(
            "ValidateStep",
            "TestNamespace.ValidateStep",
            compensation: new CompensationModel(
                "TestNamespace.UndoValidateStep",
                InverseAction: inverse,
                InverseActionResolution: WorkflowActionReferenceResolution.Resolved),
            action: new WorkflowActionReferenceModel("orders", "Order", "validate"));

        return new WorkflowModel(
            WorkflowName: "test-workflow",
            PascalName: "TestWorkflow",
            Namespace: "TestNamespace",
            StepNames: ["ValidateStep", "ProcessStep"],
            StateTypeName: "TestState",
            Steps: [step, StepModel.Create("ProcessStep", "TestNamespace.ProcessStep")])
        {
            StateHasPhaseProperty = true,
        };
    }

    // Ends in "WorkflowState" - no Phase property
    private static WorkflowModel CreateModelWithFailureHandlersAndWorkflowState()
    {
        var failureHandler = FailureHandlerModel.Create(
            handlerId: "workflow-failure",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["FailedStep"],
            isTerminal: true);

        return new WorkflowModel(
            WorkflowName: "test-workflow",
            PascalName: "TestWorkflow",
            Namespace: "TestNamespace",
            StepNames: ["ValidateStep", "ProcessStep", "CompleteStep", "FailedStep"],
            StateTypeName: "TestWorkflowState",
            Loops: null,
            FailureHandlers: [failureHandler]);
    }

    private static HandlerContext CreateContext(bool isLastStep, string? nextStepName)
    {
        return new HandlerContext(
            StepIndex: 0,
            IsLastStep: isLastStep,
            IsTerminalStep: false,
            NextStepName: nextStepName,
            StepModel: null,
            LoopsAtStep: null,
            BranchAtStep: null,
            ApprovalAtStep: null,
            ForkAtStep: null,
            ForkPathEnding: null,
            JoinForkAtStep: null,
            IsForkPathStep: false);
    }

    private static HandlerContext CreateContextWithApproval(ApprovalModel approval, string? nextStepName)
    {
        return new HandlerContext(
            StepIndex: 0,
            IsLastStep: false,
            IsTerminalStep: false,
            NextStepName: nextStepName,
            StepModel: null,
            LoopsAtStep: null,
            BranchAtStep: null,
            ApprovalAtStep: approval,
            ForkAtStep: null,
            ForkPathEnding: null,
            JoinForkAtStep: null,
            IsForkPathStep: false);
    }
}
