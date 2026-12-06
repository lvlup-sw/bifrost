// -----------------------------------------------------------------------
// <copyright file="EventsEmitterUnitTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Emitters;
using Strategos.Generators.Models;

namespace Strategos.Generators.Tests.Emitters;

/// <summary>
/// Unit tests for the <see cref="EventsEmitter"/> class.
/// </summary>
/// <remarks>
/// These tests verify event generation in isolation, independent of the source generator.
/// </remarks>
[Property("Category", "Unit")]
public class EventsEmitterUnitTests
{
    // =============================================================================
    // A. Event Interface Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the emitter generates a workflow-specific event interface.
    /// </summary>
    [Test]
    public async Task Emit_LinearWorkflow_GeneratesEventInterface()
    {
        var model = CreateTestModel();

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("public partial interface IProcessOrderEvent");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the event interface extends IProgressEvent.
    /// </summary>
    [Test]
    public async Task Emit_EventInterface_ExtendsIProgressEvent()
    {
        var model = CreateTestModel();

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("IProcessOrderEvent : IProgressEvent");
    }

    // =============================================================================
    // B. Workflow Started Event Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the emitter generates a Started event for the workflow.
    /// </summary>
    [Test]
    public async Task Emit_LinearWorkflow_GeneratesStartedEvent()
    {
        var model = CreateTestModel();

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("public sealed partial record ProcessOrderStarted");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Check the Started event specifically doesn't have SagaIdentity
    // The Started event record should NOT have [property: SagaIdentity]

    /// <summary>
    /// Verifies that the Started event does NOT have SagaIdentity attribute.
    /// Per design: Started events are published during saga creation.
    /// </summary>
    [Test]
    public async Task Emit_StartedEvent_NoSagaIdentityAttribute()
    {
        var model = CreateTestModel();

        var source = EventsEmitter.Emit(model);

        var startedIndex = source.IndexOf("ProcessOrderStarted", StringComparison.Ordinal);
        var startedSection = startedIndex >= 0 ? source.Substring(startedIndex, Math.Min(200, source.Length - startedIndex)) : "";
        await Assert.That(startedSection).DoesNotContain("[property: SagaIdentity]");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Started event has required parameters.
    /// </summary>
    [Test]
    public async Task Emit_StartedEvent_HasRequiredParameters()
    {
        var model = CreateTestModel();

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("Guid WorkflowId");
        await Assert.That(source).Contains("OrderState InitialState");
        await Assert.That(source).Contains("DateTimeOffset Timestamp");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Started event implements the workflow event interface.
    /// </summary>
    [Test]
    public async Task Emit_StartedEvent_ImplementsWorkflowInterface()
    {
        var model = CreateTestModel();

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("ProcessOrderStarted(");
        await Assert.That(source).Contains(") : IProcessOrderEvent");
    }

    // =============================================================================
    // C. Step Completed Event Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the emitter generates Completed events for each step.
    /// </summary>
    [Test]
    public async Task Emit_LinearWorkflow_GeneratesStepCompletedEvents()
    {
        var model = CreateTestModel();

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("public sealed partial record ValidateOrderCompleted");
        await Assert.That(source).Contains("public sealed partial record ProcessPaymentCompleted");
        await Assert.That(source).Contains("public sealed partial record SendConfirmationCompleted");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Step completed events should have [property: SagaIdentity]

    /// <summary>
    /// Verifies that Step Completed events have [property: SagaIdentity] on WorkflowId.
    /// Per design: Step completed events route back to the saga.
    /// </summary>
    [Test]
    public async Task Emit_StepCompletedEvent_HasSagaIdentityAttribute()
    {
        var model = CreateTestModel();

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("[property: SagaIdentity] Guid WorkflowId");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Step Completed events have UpdatedState parameter with full state.
    /// </summary>
    [Test]
    public async Task Emit_StepCompletedEvent_HasUpdatedStateParameter()
    {
        var model = CreateTestModel();

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("OrderState UpdatedState");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Step Completed events have Confidence parameter.
    /// </summary>
    [Test]
    public async Task Emit_StepCompletedEvent_HasConfidenceParameter()
    {
        var model = CreateTestModel();

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("double? Confidence");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Step Completed events have StepExecutionId parameter.
    /// </summary>
    [Test]
    public async Task Emit_StepCompletedEvent_HasStepExecutionIdParameter()
    {
        var model = CreateTestModel();

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("Guid StepExecutionId");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that loop-prefixed step names generate properly named Completed events.
    /// </summary>
    [Test]
    public async Task Emit_LoopWorkflow_GeneratesPrefixedEvents()
    {
        var model = new WorkflowModel(
            WorkflowName: "iterative-refinement",
            PascalName: "IterativeRefinement",
            Namespace: "TestNamespace",
            StepNames: ["ValidateInput", "Refinement_CritiqueStep", "Refinement_RefineStep", "PublishResult"],
            StateTypeName: "RefinementState");

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("Refinement_CritiqueStepCompleted");
        await Assert.That(source).Contains("Refinement_RefineStepCompleted");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Step Completed events implement the workflow event interface.
    /// </summary>
    [Test]
    public async Task Emit_StepCompletedEvent_ImplementsWorkflowInterface()
    {
        var model = CreateTestModel();

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("ValidateOrderCompleted(");
        await Assert.That(source).Contains(") : IProcessOrderEvent;");
    }

    // =============================================================================
    // D. Header and Attributes Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the auto-generated header is included.
    /// </summary>
    [Test]
    public async Task Emit_WithValidModel_IncludesAutoGeneratedHeader()
    {
        var model = CreateTestModel();

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("// <auto-generated/>");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that nullable enable directive is included.
    /// </summary>
    [Test]
    public async Task Emit_WithValidModel_IncludesNullableEnable()
    {
        var model = CreateTestModel();

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("#nullable enable");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the emitter uses the correct namespace.
    /// </summary>
    [Test]
    public async Task Emit_Events_UsesCorrectNamespace()
    {
        var model = CreateTestModel();

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("namespace TestNamespace;");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Strategos.Agents.Abstractions namespace is imported for IProgressEvent.
    /// </summary>
    [Test]
    public async Task Emit_Events_ImportsProgressEventNamespace()
    {
        var model = CreateTestModel();

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("using Strategos.Agents.Abstractions;");
    }

    // =============================================================================
    // D. Guard Clause Tests
    // =============================================================================

    // Arrange & Act & Assert

    /// <summary>
    /// Verifies that null model throws ArgumentNullException.
    /// </summary>
    [Test]
    public async Task Emit_WithNullModel_ThrowsArgumentNullException()
    {
        await Assert.That(() => EventsEmitter.Emit(null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // E. ValidationFailed Event Tests (Milestone 9 - Guard Logic Injection)
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ValidationFailed event is generated when workflow has validation guards.
    /// </summary>
    [Test]
    public async Task Emit_WorkflowWithValidation_GeneratesValidationFailedEvent()
    {
        var steps = new List<StepModel>
        {
            new("ValidateOrder", "TestNamespace.ValidateOrder"),
            new("ProcessPayment", "TestNamespace.ProcessPayment", ValidationPredicate: "state.Total > 0", ValidationErrorMessage: "Total must be positive"),
        };

        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ValidateOrder", "ProcessPayment"],
            StateTypeName: "OrderState",
            Steps: steps);

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("public sealed partial record ProcessOrderValidationFailed");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ValidationFailed event is NOT generated when workflow has no validation.
    /// </summary>
    [Test]
    public async Task Emit_WorkflowWithoutValidation_DoesNotGenerateValidationFailedEvent()
    {
        var steps = new List<StepModel>
        {
            new("ValidateOrder", "TestNamespace.ValidateOrder"),
            new("ProcessPayment", "TestNamespace.ProcessPayment"),
        };

        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ValidateOrder", "ProcessPayment"],
            StateTypeName: "OrderState",
            Steps: steps);

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).DoesNotContain("ValidationFailed");
    }

    // Arrange
    //
    // Act
    //
    // Assert - ValidationFailed event should have WorkflowId, StepName, ErrorMessage, Timestamp

    /// <summary>
    /// Verifies that ValidationFailed event has correct parameters.
    /// </summary>
    [Test]
    public async Task Emit_ValidationFailedEvent_HasCorrectParameters()
    {
        var steps = new List<StepModel>
        {
            new("ValidateOrder", "TestNamespace.ValidateOrder"),
            new("ProcessPayment", "TestNamespace.ProcessPayment", ValidationPredicate: "state.Total > 0", ValidationErrorMessage: "Total must be positive"),
        };

        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ValidateOrder", "ProcessPayment"],
            StateTypeName: "OrderState",
            Steps: steps);

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("[property: SagaIdentity] Guid WorkflowId");
        await Assert.That(source).Contains("string StepName");
        await Assert.That(source).Contains("string ErrorMessage");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ValidationFailed event implements the workflow event interface.
    /// </summary>
    [Test]
    public async Task Emit_ValidationFailedEvent_ImplementsWorkflowInterface()
    {
        var steps = new List<StepModel>
        {
            new("ProcessPayment", "TestNamespace.ProcessPayment", ValidationPredicate: "state.Total > 0", ValidationErrorMessage: "Total must be positive"),
        };

        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ProcessPayment"],
            StateTypeName: "OrderState",
            Steps: steps);

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("ProcessOrderValidationFailed(");
        await Assert.That(source).Contains(") : IProcessOrderEvent;");
    }

    // =============================================================================
    // F. Approval Step Completed Event Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Completed event is generated for approval rejection steps.
    /// </summary>
    [Test]
    public async Task Emit_WithRejectionSteps_GeneratesCompletedEvent()
    {
        var rejectionSteps = new List<StepModel>
        {
            StepModel.Create("TerminateStep", "TestNamespace.Steps.TerminateStep"),
        };
        var approval = ApprovalModel.Create(
            approvalPointName: "ManagerReview",
            approverTypeName: "TestNamespace.ManagerApprover",
            precedingStepName: "ValidateOrder",
            rejectionSteps: rejectionSteps);
        var model = CreateTestModelWithApproval(approval);

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("TerminateStepCompleted");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Completed event is generated for approval escalation steps.
    /// </summary>
    [Test]
    public async Task Emit_WithEscalationSteps_GeneratesCompletedEvent()
    {
        var escalationSteps = new List<StepModel>
        {
            StepModel.Create("AutoFailStep", "TestNamespace.Steps.AutoFailStep"),
        };
        var approval = ApprovalModel.Create(
            approvalPointName: "ManagerReview",
            approverTypeName: "TestNamespace.ManagerApprover",
            precedingStepName: "ValidateOrder",
            escalationSteps: escalationSteps);
        var model = CreateTestModelWithApproval(approval);

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("AutoFailStepCompleted");
    }

    // =============================================================================
    // G. WorkflowFailed Event Tests (Task E2 - Failure Event Enhancement)
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WorkflowFailed event is generated when workflow has failure handlers.
    /// </summary>
    [Test]
    public async Task Emit_WorkflowWithFailureHandlers_GeneratesWorkflowFailedEvent()
    {
        var handler = FailureHandlerModel.Create(
            handlerId: "default-failure",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["LogFailure"],
            isTerminal: true);
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ValidateOrder", "ProcessPayment"],
            StateTypeName: "OrderState",
            FailureHandlers: [handler]);

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("public sealed partial record ProcessOrderFailed");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WorkflowFailed event has FailedStepName property.
    /// </summary>
    [Test]
    public async Task Emit_WorkflowFailedEvent_HasFailedStepNameProperty()
    {
        var handler = FailureHandlerModel.Create(
            handlerId: "default-failure",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["LogFailure"],
            isTerminal: true);
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ValidateOrder", "ProcessPayment"],
            StateTypeName: "OrderState",
            FailureHandlers: [handler]);

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("string FailedStepName");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WorkflowFailed event has ExceptionType property.
    /// </summary>
    [Test]
    public async Task Emit_WorkflowFailedEvent_HasExceptionTypeProperty()
    {
        var handler = FailureHandlerModel.Create(
            handlerId: "default-failure",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["LogFailure"],
            isTerminal: true);
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ValidateOrder", "ProcessPayment"],
            StateTypeName: "OrderState",
            FailureHandlers: [handler]);

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("string? ExceptionType");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WorkflowFailed event has ExceptionMessage property.
    /// </summary>
    [Test]
    public async Task Emit_WorkflowFailedEvent_HasExceptionMessageProperty()
    {
        var handler = FailureHandlerModel.Create(
            handlerId: "default-failure",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["LogFailure"],
            isTerminal: true);
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ValidateOrder", "ProcessPayment"],
            StateTypeName: "OrderState",
            FailureHandlers: [handler]);

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("string? ExceptionMessage");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WorkflowFailed event has StackTrace property.
    /// </summary>
    [Test]
    public async Task Emit_WorkflowFailedEvent_HasStackTraceProperty()
    {
        var handler = FailureHandlerModel.Create(
            handlerId: "default-failure",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["LogFailure"],
            isTerminal: true);
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ValidateOrder", "ProcessPayment"],
            StateTypeName: "OrderState",
            FailureHandlers: [handler]);

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).Contains("string? StackTrace");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Check that the Failed event section contains Timestamp

    /// <summary>
    /// Verifies that WorkflowFailed event has Timestamp property.
    /// </summary>
    [Test]
    public async Task Emit_WorkflowFailedEvent_HasTimestampProperty()
    {
        var handler = FailureHandlerModel.Create(
            handlerId: "default-failure",
            scope: FailureHandlerScope.Workflow,
            stepNames: ["LogFailure"],
            isTerminal: true);
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ValidateOrder", "ProcessPayment"],
            StateTypeName: "OrderState",
            FailureHandlers: [handler]);

        var source = EventsEmitter.Emit(model);

        var failedEventIndex = source.IndexOf("ProcessOrderFailed", StringComparison.Ordinal);
        if (failedEventIndex > 0)
        {
            var failedEventSection = source.Substring(failedEventIndex, Math.Min(500, source.Length - failedEventIndex));
            await Assert.That(failedEventSection).Contains("DateTimeOffset Timestamp");
        }
        else
        {
            await Assert.That(source).Contains("DateTimeOffset Timestamp");
        }
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WorkflowFailed event is NOT generated when workflow has no failure handlers.
    /// </summary>
    [Test]
    public async Task Emit_WorkflowWithoutFailureHandlers_DoesNotGenerateWorkflowFailedEvent()
    {
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ValidateOrder", "ProcessPayment"],
            StateTypeName: "OrderState");

        var source = EventsEmitter.Emit(model);

        await Assert.That(source).DoesNotContain("ProcessOrderFailed");
    }

    // =============================================================================
    // G. Path-qualified fork completed events (T1b / Option B)
    // =============================================================================

    /// <summary>
    /// Fork-path instances that share a type publish <c>{PhaseName}Completed</c>,
    /// matching <c>Start{PhaseName}Command</c>. The type-level event is omitted.
    /// </summary>
    [Test]
    public async Task Emit_SharedTypeForkPathEnds_EmitsPhaseNamedCompletedEvents()
    {
        var source = EventsEmitter.Emit(ForkPathMessageFixtures.SharedTypeInstanceNamed());

        await Assert.That(source).Contains("public sealed partial record TechnicalCompleted");
        await Assert.That(source).Contains("public sealed partial record FundamentalCompleted");
        await Assert.That(source).Contains("public sealed partial record PrepareStepCompleted");
        await Assert.That(source).Contains("public sealed partial record SynthesizeStepCompleted");
        await Assert.That(source).DoesNotContain("public sealed partial record AnalyzeStepCompleted");
    }

    /// <summary>
    /// When two path-ends share a phase name, completed events are path-qualified.
    /// </summary>
    [Test]
    public async Task Emit_SharedPhaseNameForkPathEnds_EmitsPathQualifiedCompletedEvents()
    {
        var source = EventsEmitter.Emit(ForkPathMessageFixtures.SharedPhaseName());

        await Assert.That(source).Contains("public sealed partial record Path0_AnalyzeStepCompleted");
        await Assert.That(source).Contains("public sealed partial record Path1_AnalyzeStepCompleted");
        await Assert.That(source).DoesNotContain("public sealed partial record AnalyzeStepCompleted");
    }

    /// <summary>
    /// Unique-type fork paths keep <c>{StepType}Completed</c>.
    /// </summary>
    [Test]
    public async Task Emit_UniqueTypeForkPaths_KeepsStepTypeCompletedEvents()
    {
        var source = EventsEmitter.Emit(ForkPathMessageFixtures.UniqueTypes());

        await Assert.That(source).Contains("public sealed partial record TechnicalAnalyzeStepCompleted");
        await Assert.That(source).Contains("public sealed partial record FundamentalAnalyzeStepCompleted");
        await Assert.That(source).DoesNotContain("public sealed partial record Path0_");
    }

    /// <summary>
    /// Shared-type interiors also publish phase-named completed events.
    /// </summary>
    [Test]
    public async Task Emit_SharedTypeForkInteriors_EmitsPhaseNamedCompletedEvents()
    {
        var source = EventsEmitter.Emit(ForkPathMessageFixtures.SharedTypeInteriors());

        await Assert.That(source).Contains("public sealed partial record TechnicalIntakeCompleted");
        await Assert.That(source).Contains("public sealed partial record FundamentalIntakeCompleted");
        await Assert.That(source).Contains("public sealed partial record TechReportCompleted");
        await Assert.That(source).Contains("public sealed partial record FundReportCompleted");
        await Assert.That(source).DoesNotContain("public sealed partial record AnalyzeStepCompleted");
        await Assert.That(source).DoesNotContain("public sealed partial record ReportStepCompleted");
    }

    // =============================================================================
    // Helper Methods
    // =============================================================================

    private static WorkflowModel CreateTestModel()
    {
        return new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ValidateOrder", "ProcessPayment", "SendConfirmation"],
            StateTypeName: "OrderState");
    }

    private static WorkflowModel CreateTestModelWithApproval(ApprovalModel approval)
    {
        return new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ValidateOrder", "ProcessPayment", "SendConfirmation"],
            StateTypeName: "OrderState",
            ApprovalPoints: [approval]);
    }
}
