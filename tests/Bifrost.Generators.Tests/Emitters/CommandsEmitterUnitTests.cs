// -----------------------------------------------------------------------
// <copyright file="CommandsEmitterUnitTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Emitters;
using Strategos.Generators.Models;

namespace Strategos.Generators.Tests.Emitters;

/// <summary>
/// Unit tests for the <see cref="CommandsEmitter"/> class.
/// </summary>
/// <remarks>
/// These tests verify command generation in isolation, independent of the source generator.
/// </remarks>
[Property("Category", "Unit")]
public class CommandsEmitterUnitTests
{
    // =============================================================================
    // A. Start Command Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the emitter generates a Start command record.
    /// </summary>
    [Test]
    public async Task Emit_LinearWorkflow_GeneratesStartCommand()
    {
        var model = CreateTestModel();

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("public sealed partial record StartProcessOrderCommand");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Start command has a WorkflowId parameter.
    /// </summary>
    [Test]
    public async Task Emit_StartCommand_HasWorkflowIdParameter()
    {
        var model = CreateTestModel();

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("Guid WorkflowId");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Start command has an InitialState parameter with the state type.
    /// </summary>
    [Test]
    public async Task Emit_StartCommand_HasInitialStateParameter()
    {
        var model = CreateTestModel();

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("OrderState InitialState");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Verify SagaIdentity is not on StartProcessOrderCommand (workflow start)
    // Only step commands get SagaIdentity for saga routing

    /// <summary>
    /// Verifies that the Start workflow command does NOT have SagaIdentity attribute.
    /// Per design: Start commands create sagas via Start() method, not routing.
    /// Step commands (StartValidateOrderCommand) DO have SagaIdentity for routing.
    /// </summary>
    [Test]
    public async Task Emit_StartCommand_NoSagaIdentityAttribute()
    {
        var model = CreateTestModel();

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("StartProcessOrderCommand(");
        await Assert.That(source).Contains($"StartProcessOrderCommand({Environment.NewLine}    Guid WorkflowId,");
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
    public async Task Emit_Commands_UsesCorrectNamespace()
    {
        var model = CreateTestModel();

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("namespace TestNamespace;");
    }

    // =============================================================================
    // B. Execute Command Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the emitter generates Execute commands for each step.
    /// </summary>
    [Test]
    public async Task Emit_LinearWorkflow_GeneratesExecuteCommandPerStep()
    {
        var model = CreateTestModel();

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("public sealed partial record ExecuteValidateOrderCommand");
        await Assert.That(source).Contains("public sealed partial record ExecuteProcessPaymentCommand");
        await Assert.That(source).Contains("public sealed partial record ExecuteSendConfirmationCommand");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Check that the Execute command pattern contains both required parameters
    // Each Execute command should have (Guid WorkflowId, Guid StepExecutionId)

    /// <summary>
    /// Verifies that Execute commands have WorkflowId and StepExecutionId parameters.
    /// </summary>
    [Test]
    public async Task Emit_ExecuteCommand_HasRequiredParameters()
    {
        var model = CreateTestModel();

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("ExecuteValidateOrderCommand(");
        await Assert.That(source).Contains("Guid StepExecutionId");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Step commands should have [property: Wolverine.Persistence.Sagas.SagaIdentity]

    /// <summary>
    /// Verifies that step commands HAVE SagaIdentity attribute for saga routing.
    /// Per design: Step commands (Start{Step}, Execute{Step}, Execute{Step}Worker) need
    /// SagaIdentity so Wolverine can correlate them back to the saga instance.
    /// </summary>
    [Test]
    public async Task Emit_StepCommands_HaveSagaIdentityAttribute()
    {
        var model = CreateTestModel();

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("[property: Wolverine.Persistence.Sagas.SagaIdentity] Guid WorkflowId);");
        await Assert.That(source).Contains("[property: Wolverine.Persistence.Sagas.SagaIdentity] Guid WorkflowId,");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that loop-prefixed step names generate properly named Execute commands.
    /// </summary>
    [Test]
    public async Task Emit_LoopWorkflow_GeneratesPrefixedCommands()
    {
        var model = new WorkflowModel(
            WorkflowName: "iterative-refinement",
            PascalName: "IterativeRefinement",
            Namespace: "TestNamespace",
            StepNames: ["ValidateInput", "Refinement_CritiqueStep", "Refinement_RefineStep", "PublishResult"],
            StateTypeName: "RefinementState");

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("ExecuteRefinement_CritiqueStepCommand");
        await Assert.That(source).Contains("ExecuteRefinement_RefineStepCommand");
    }

    // =============================================================================
    // C. Header and Attributes Tests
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

        var source = CommandsEmitter.Emit(model);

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

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("#nullable enable");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that XML documentation is included for the Start command.
    /// </summary>
    [Test]
    public async Task Emit_StartCommand_IncludesXmlDocumentation()
    {
        var model = CreateTestModel();

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("/// <summary>");
        await Assert.That(source).Contains("Start the process-order workflow");
    }

    // =============================================================================
    // C. Guard Clause Tests
    // =============================================================================

    // Arrange & Act & Assert

    /// <summary>
    /// Verifies that null model throws ArgumentNullException.
    /// </summary>
    [Test]
    public async Task Emit_WithNullModel_ThrowsArgumentNullException()
    {
        await Assert.That(() => CommandsEmitter.Emit(null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // D. Start Step Command Tests (Message Tripling - Milestone 8b)
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the emitter generates a StartStep command for each step.
    /// This is the lightweight internal routing command (Saga → Saga).
    /// </summary>
    [Test]
    public async Task Emit_GeneratesStartStepCommand_PerStep()
    {
        var model = CreateTestModel();

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("public sealed partial record StartValidateOrderCommand");
        await Assert.That(source).Contains("public sealed partial record StartProcessPaymentCommand");
        await Assert.That(source).Contains("public sealed partial record StartSendConfirmationCommand");
    }

    // Arrange
    //
    // Act
    //
    // Assert - StartStepCommand should only have WorkflowId (with SagaIdentity), not State
    //
    // The line should end with just WorkflowId (with SagaIdentity attribute)

    /// <summary>
    /// Verifies that StartStep commands only have WorkflowId (lightweight) with SagaIdentity.
    /// </summary>
    [Test]
    public async Task Emit_StartStepCommand_HasWorkflowIdOnly()
    {
        var model = CreateTestModel();

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("StartValidateOrderCommand(");
        await Assert.That(source).Contains($"StartValidateOrderCommand({Environment.NewLine}    [property: Wolverine.Persistence.Sagas.SagaIdentity] Guid WorkflowId);");
    }

    // =============================================================================
    // E. Execute Worker Command Tests (Message Tripling - Milestone 8b)
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the emitter generates an ExecuteWorker command for each step.
    /// This is the worker dispatch command (Saga → Worker) that includes state.
    /// </summary>
    [Test]
    public async Task Emit_GeneratesExecuteWorkerCommand_PerStep()
    {
        var model = CreateTestModel();

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("public sealed partial record ExecuteValidateOrderWorkerCommand");
        await Assert.That(source).Contains("public sealed partial record ExecuteProcessPaymentWorkerCommand");
        await Assert.That(source).Contains("public sealed partial record ExecuteSendConfirmationWorkerCommand");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Worker command should have State parameter with correct type

    /// <summary>
    /// Verifies that ExecuteWorker commands include the State parameter.
    /// </summary>
    [Test]
    public async Task Emit_WorkerCommand_IncludesStateParameter()
    {
        var model = CreateTestModel();

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("ExecuteValidateOrderWorkerCommand(");
        await Assert.That(source).Contains("OrderState State");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExecuteWorker commands have StepExecutionId.
    /// </summary>
    [Test]
    public async Task Emit_WorkerCommand_HasStepExecutionId()
    {
        var model = CreateTestModel();

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("ExecuteValidateOrderWorkerCommand(");
        await Assert.That(source).Contains("Guid StepExecutionId");
    }

    // =============================================================================
    // F. Approval Command Tests (Phase 2 - Enhanced Commands)
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Resume command uses ApprovalDecision enum instead of bool.
    /// </summary>
    [Test]
    public async Task EmitResumeApprovalCommand_IncludesApprovalDecision()
    {
        var approval = ApprovalModel.Create(
            approvalPointName: "ManagerReview",
            approverTypeName: "TestNamespace.ManagerApprover",
            precedingStepName: "ValidateOrder");
        var model = CreateTestModelWithApproval(approval);

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("Strategos.Models.ApprovalDecision Decision");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Resume command includes SelectedOptionId parameter.
    /// </summary>
    [Test]
    public async Task EmitResumeApprovalCommand_IncludesSelectedOptionId()
    {
        var approval = ApprovalModel.Create(
            approvalPointName: "ManagerReview",
            approverTypeName: "TestNamespace.ManagerApprover",
            precedingStepName: "ValidateOrder");
        var model = CreateTestModelWithApproval(approval);

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("string? SelectedOptionId");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Resume command includes Instructions parameter.
    /// </summary>
    [Test]
    public async Task EmitResumeApprovalCommand_IncludesInstructions()
    {
        var approval = ApprovalModel.Create(
            approvalPointName: "ManagerReview",
            approverTypeName: "TestNamespace.ManagerApprover",
            precedingStepName: "ValidateOrder");
        var model = CreateTestModelWithApproval(approval);

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("string? Instructions");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that timeout command is generated when approval has escalation configured.
    /// </summary>
    [Test]
    public async Task Emit_WithEscalation_GeneratesTimeoutCommand()
    {
        var escalationSteps = new List<StepModel>
        {
            StepModel.Create("NotifyEscalation", "TestNamespace.Steps.NotifyEscalation")
        };
        var approval = ApprovalModel.Create(
            approvalPointName: "ManagerReview",
            approverTypeName: "TestNamespace.ManagerApprover",
            precedingStepName: "ValidateOrder",
            escalationSteps: escalationSteps);
        var model = CreateTestModelWithApproval(approval);

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("ManagerReviewApprovalTimeoutCommand");
        await Assert.That(source).Contains("string ApprovalRequestId");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Request event is generated for approval points.
    /// </summary>
    [Test]
    public async Task Emit_WithApproval_GeneratesRequestApprovalEvent()
    {
        var approval = ApprovalModel.Create(
            approvalPointName: "ManagerReview",
            approverTypeName: "TestNamespace.ManagerApprover",
            precedingStepName: "ValidateOrder");
        var model = CreateTestModelWithApproval(approval);

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("RequestManagerReviewApprovalEvent");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that SetPendingApproval command is generated for approval points.
    /// </summary>
    [Test]
    public async Task Emit_WithApproval_GeneratesSetPendingApprovalCommand()
    {
        var approval = ApprovalModel.Create(
            approvalPointName: "ManagerReview",
            approverTypeName: "TestNamespace.ManagerApprover",
            precedingStepName: "ValidateOrder");
        var model = CreateTestModelWithApproval(approval);

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("SetManagerReviewPendingApprovalCommand");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Both approval commands should be generated

    /// <summary>
    /// Verifies that nested approval commands are generated for escalation chains.
    /// </summary>
    [Test]
    public async Task Emit_WithNestedApproval_GeneratesEscalationResumeCommand()
    {
        var nestedApproval = ApprovalModel.Create(
            approvalPointName: "DirectorReview",
            approverTypeName: "TestNamespace.DirectorApprover",
            precedingStepName: "ManagerReview");
        var approval = ApprovalModel.Create(
            approvalPointName: "ManagerReview",
            approverTypeName: "TestNamespace.ManagerApprover",
            precedingStepName: "ValidateOrder",
            nestedEscalationApprovals: [nestedApproval]);
        var model = CreateTestModelWithApproval(approval);

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("ResumeManagerReviewApprovalCommand");
        await Assert.That(source).Contains("ResumeDirectorReviewApprovalCommand");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Worker command is generated for approval rejection steps.
    /// </summary>
    [Test]
    public async Task Emit_WithRejectionSteps_GeneratesWorkerCommand()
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

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("ExecuteTerminateStepWorkerCommand");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Worker command is generated for approval escalation steps.
    /// </summary>
    [Test]
    public async Task Emit_WithEscalationSteps_GeneratesWorkerCommand()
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

        var source = CommandsEmitter.Emit(model);

        await Assert.That(source).Contains("ExecuteAutoFailStepWorkerCommand");
    }

    // =============================================================================
    // G. Path-qualified fork worker commands (T1b / Option B)
    // =============================================================================

    /// <summary>
    /// Shared-type fork path-ends emit <c>Execute{PhaseName}WorkerCommand</c> and
    /// keep <c>Start{PhaseName}Command</c>. The type-level worker command is omitted.
    /// </summary>
    [Test]
    public async Task Emit_SharedTypeForkPathEnds_EmitsPhaseNamedWorkerCommands()
    {
        var source = CommandsEmitter.Emit(ForkPathMessageFixtures.SharedTypeInstanceNamed());

        await Assert.That(source).Contains("public sealed partial record ExecuteTechnicalWorkerCommand");
        await Assert.That(source).Contains("public sealed partial record ExecuteFundamentalWorkerCommand");
        await Assert.That(source).Contains("public sealed partial record StartTechnicalCommand");
        await Assert.That(source).Contains("public sealed partial record StartFundamentalCommand");
        await Assert.That(source).Contains("public sealed partial record ExecutePrepareStepWorkerCommand");
        await Assert.That(source).DoesNotContain("public sealed partial record ExecuteAnalyzeStepWorkerCommand");
    }

    /// <summary>
    /// Colliding phase names emit path-qualified start and worker commands.
    /// </summary>
    [Test]
    public async Task Emit_SharedPhaseNameForkPathEnds_EmitsPathQualifiedCommands()
    {
        var source = CommandsEmitter.Emit(ForkPathMessageFixtures.SharedPhaseName());

        await Assert.That(source).Contains("public sealed partial record ExecutePath0_AnalyzeStepWorkerCommand");
        await Assert.That(source).Contains("public sealed partial record ExecutePath1_AnalyzeStepWorkerCommand");
        await Assert.That(source).Contains("public sealed partial record StartPath0_AnalyzeStepCommand");
        await Assert.That(source).Contains("public sealed partial record StartPath1_AnalyzeStepCommand");
        await Assert.That(source).DoesNotContain("public sealed partial record ExecuteAnalyzeStepWorkerCommand");
    }

    /// <summary>
    /// Unique-type fork paths keep <c>Execute{StepType}WorkerCommand</c>.
    /// </summary>
    [Test]
    public async Task Emit_UniqueTypeForkPaths_KeepsStepTypeWorkerCommands()
    {
        var source = CommandsEmitter.Emit(ForkPathMessageFixtures.UniqueTypes());

        await Assert.That(source).Contains("public sealed partial record ExecuteTechnicalAnalyzeStepWorkerCommand");
        await Assert.That(source).Contains("public sealed partial record ExecuteFundamentalAnalyzeStepWorkerCommand");
        await Assert.That(source).DoesNotContain("ExecutePath0_");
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
