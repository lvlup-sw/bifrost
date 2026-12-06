// -----------------------------------------------------------------------
// <copyright file="SagaEmitterOrchestrationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Emitters;
using Strategos.Generators.Emitters.Saga;
using Strategos.Generators.Models;

using TUnit.Core;

namespace Strategos.Generators.Tests.Emitters.Saga;

/// <summary>
/// Tests verifying the orchestration of saga component emitters.
/// </summary>
/// <remarks>
/// These tests ensure that when SagaEmitter composes all component emitters,
/// the output sections appear in the correct order.
/// </remarks>
[Property("Category", "Integration")]
public class SagaEmitterOrchestrationTests
{
    // ====================================================================
    // Section A: Component Order Tests
    // ====================================================================

    // Arrange
    //
    // Act
    //
    // Assert
    // Properties section should contain WorkflowId and State

    /// <summary>
    /// Verifies that properties are emitted first in the saga class body.
    /// </summary>
    [Test]
    public async Task Emit_LinearWorkflow_PropertiesEmittedFirst()
    {
        var model = CreateMinimalModel();

        var output = SagaEmitter.Emit(model);

        var classBodyStart = output.IndexOf("{", output.IndexOf("class", StringComparison.Ordinal));
        var workflowIdIndex = output.IndexOf("WorkflowId", classBodyStart);
        var stateIndex = output.IndexOf("State", classBodyStart);

        await Assert.That(workflowIdIndex).IsGreaterThan(classBodyStart);
        await Assert.That(stateIndex).IsGreaterThan(classBodyStart);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // The Start method is a static factory method with tuple return type

    /// <summary>
    /// Verifies that loop conditions are emitted after properties but before handlers.
    /// </summary>
    [Test]
    public async Task Emit_WorkflowWithLoop_LoopConditionsEmittedAfterProperties()
    {
        var loop = CreateLoop("Refinement");
        var model = CreateMinimalModel(loops: [loop]);

        var output = SagaEmitter.Emit(model);

        var phasePropertyIndex = output.IndexOf("Phase", StringComparison.Ordinal);
        var loopConditionIndex = output.IndexOf("ShouldExitRefinementLoop", StringComparison.Ordinal);

        var startMethodIndex = output.IndexOf("public static (", StringComparison.Ordinal);

        await Assert.That(loopConditionIndex).IsGreaterThan(phasePropertyIndex);
        await Assert.That(loopConditionIndex).IsLessThan(startMethodIndex);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    // The Start method is a static factory method with tuple return type
    //
    // Find the StartAnalyzeCommand that appears INSIDE a handler (Handle method)
    // Skip the first one that appears in the Start method return type
    // Handler signature now includes ILogger method injection with line breaks

    /// <summary>
    /// Verifies that Start method is emitted before step handlers.
    /// </summary>
    [Test]
    public async Task Emit_LinearWorkflow_StartMethodEmittedBeforeStepHandlers()
    {
        var model = CreateMinimalModel(stepNames: ["Analyze", "Process"]);

        var output = SagaEmitter.Emit(model);

        var startMethodIndex = output.IndexOf("public static (", StringComparison.Ordinal);

        var handleMethodIndex = output.IndexOf("public ExecuteAnalyzeWorkerCommand? Handle(", StringComparison.Ordinal);

        await Assert.That(startMethodIndex).IsGreaterThan(0);
        await Assert.That(handleMethodIndex).IsGreaterThan(startMethodIndex);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that step handlers are emitted before NotFound handlers.
    /// </summary>
    [Test]
    public async Task Emit_LinearWorkflow_StepHandlersEmittedBeforeNotFound()
    {
        var model = CreateMinimalModel(stepNames: ["First", "Last"]);

        var output = SagaEmitter.Emit(model);

        var lastStepHandlerIndex = output.IndexOf("LastCompleted", StringComparison.Ordinal);
        var notFoundIndex = output.IndexOf("NotFound", StringComparison.Ordinal);

        await Assert.That(lastStepHandlerIndex).IsLessThan(notFoundIndex);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that NotFound handlers are emitted last.
    /// </summary>
    [Test]
    public async Task Emit_LinearWorkflow_NotFoundHandlersEmittedLast()
    {
        var model = CreateMinimalModel();

        var output = SagaEmitter.Emit(model);

        var notFoundIndex = output.IndexOf("NotFound", StringComparison.Ordinal);
        var closingBraceIndex = output.LastIndexOf("}", StringComparison.Ordinal);

        await Assert.That(notFoundIndex).IsGreaterThan(0);
        await Assert.That(notFoundIndex).IsLessThan(closingBraceIndex);
    }

    // ====================================================================
    // Section B: Complex Workflow Tests
    // ====================================================================

    // Arrange
    //
    // Act
    //
    // Assert
    // Properties
    //
    // Loop condition
    //
    // Start method (static factory with tuple return)
    //
    // Step handlers
    //
    // NotFound handlers

    /// <summary>
    /// Verifies that all components are emitted for workflows with loops.
    /// </summary>
    [Test]
    public async Task Emit_WorkflowWithLoops_AllComponentsEmitted()
    {
        var loop = CreateLoop("Refinement", lastBodyStepName: "Refine");
        var model = CreateMinimalModel(
            stepNames: ["Analyze", "Refine", "Complete"],
            loops: [loop]);

        var output = SagaEmitter.Emit(model);

        await Assert.That(output).Contains("WorkflowId");
        await Assert.That(output).Contains("State");
        await Assert.That(output).Contains("Phase");

        await Assert.That(output).Contains("ShouldExitRefinementLoop");
        await Assert.That(output).Contains("RefinementIterationCount");

        await Assert.That(output).Contains("public static (");

        await Assert.That(output).Contains("StartAnalyzeCommand");
        await Assert.That(output).Contains("StartRefineCommand");
        await Assert.That(output).Contains("StartCompleteCommand");

        await Assert.That(output).Contains("NotFound");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    // Properties
    //
    // Start method (static factory with tuple return)
    //
    // Branch routing
    //
    // NotFound handlers

    /// <summary>
    /// Verifies that all components are emitted for workflows with branches.
    /// </summary>
    [Test]
    public async Task Emit_WorkflowWithBranches_AllComponentsEmitted()
    {
        var branchCase = BranchCaseModel.Create(
            caseValueLiteral: "OrderStatus.Approved",
            branchPathPrefix: "Approved",
            stepNames: ["Approved_Process"],
            isTerminal: false);
        var branch = BranchModel.Create(
            branchId: "Status",
            previousStepName: "Validate",
            discriminatorPropertyPath: "Status",
            discriminatorTypeName: "OrderStatus",
            isEnumDiscriminator: true,
            isMethodDiscriminator: false,
            rejoinStepName: "Complete",
            cases: [branchCase]);
        var model = CreateMinimalModel(
            stepNames: ["Validate", "Approved_Process", "Complete"],
            branches: [branch]);

        var output = SagaEmitter.Emit(model);

        await Assert.That(output).Contains("WorkflowId");
        await Assert.That(output).Contains("State");

        await Assert.That(output).Contains("public static (");

        await Assert.That(output).Contains("State.Status switch");
        await Assert.That(output).Contains("OrderStatus.Approved");

        await Assert.That(output).Contains("NotFound");
    }

    // ====================================================================
    // Section C: Interface Verification Tests
    // ====================================================================

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that SagaPropertiesEmitter implements ISagaComponentEmitter.
    /// </summary>
    [Test]
    public async Task SagaPropertiesEmitter_ImplementsISagaComponentEmitter()
    {
        var emitter = new SagaPropertiesEmitter();

        await Assert.That(emitter is ISagaComponentEmitter).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that SagaLoopConditionsEmitter implements ISagaComponentEmitter.
    /// </summary>
    [Test]
    public async Task SagaLoopConditionsEmitter_ImplementsISagaComponentEmitter()
    {
        var emitter = new SagaLoopConditionsEmitter();

        await Assert.That(emitter is ISagaComponentEmitter).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that SagaStartMethodEmitter implements ISagaComponentEmitter.
    /// </summary>
    [Test]
    public async Task SagaStartMethodEmitter_ImplementsISagaComponentEmitter()
    {
        var emitter = new SagaStartMethodEmitter();

        await Assert.That(emitter is ISagaComponentEmitter).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that SagaStepHandlersEmitter implements ISagaComponentEmitter.
    /// </summary>
    [Test]
    public async Task SagaStepHandlersEmitter_ImplementsISagaComponentEmitter()
    {
        var emitter = new SagaStepHandlersEmitter();

        await Assert.That(emitter is ISagaComponentEmitter).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that SagaNotFoundHandlersEmitter implements ISagaComponentEmitter.
    /// </summary>
    [Test]
    public async Task SagaNotFoundHandlersEmitter_ImplementsISagaComponentEmitter()
    {
        var emitter = new SagaNotFoundHandlersEmitter();

        await Assert.That(emitter is ISagaComponentEmitter).IsTrue();
    }

    // ====================================================================
    // Helper Methods
    // ====================================================================

    private static WorkflowModel CreateMinimalModel(
        IReadOnlyList<string>? stepNames = null,
        IReadOnlyList<LoopModel>? loops = null,
        IReadOnlyList<BranchModel>? branches = null)
    {
        return new WorkflowModel(
            WorkflowName: "test-workflow",
            PascalName: "TestWorkflow",
            Namespace: "TestNamespace",
            StepNames: stepNames ?? ["Step1", "Step2"],
            StateTypeName: "TestState",
            Version: 1,
            Loops: loops,
            Branches: branches,
            Steps: null);
    }

    private static LoopModel CreateLoop(
        string loopName,
        string? lastBodyStepName = null)
    {
        var lastName = lastBodyStepName ?? $"{loopName}_End";
        return LoopModel.Create(
            loopName: loopName,
            conditionId: $"TestWorkflow-{loopName}",
            maxIterations: 5,
            bodySteps:
            [
                StepModel.Create($"{loopName}_Start", $"TestNamespace.{loopName}_Start"),
                StepModel.Create(lastName, $"TestNamespace.{lastName}"),
            ],
            continuationStepName: "Complete",
            parentLoopName: null);
    }
}
