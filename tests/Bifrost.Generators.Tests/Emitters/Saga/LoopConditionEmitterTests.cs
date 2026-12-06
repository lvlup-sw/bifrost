// -----------------------------------------------------------------------
// <copyright file="LoopConditionEmitterTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Text;

using Strategos.Generators.Emitters.Saga;
using Strategos.Generators.Models;

namespace Strategos.Generators.Tests.Emitters.Saga;

/// <summary>
/// Unit tests for the <see cref="LoopConditionEmitter"/> class.
/// </summary>
[Property("Category", "Unit")]
public class LoopConditionEmitterTests
{
    // =============================================================================
    // A. Guard Tests
    // =============================================================================

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that EmitConditionMethod throws for null StringBuilder.
    /// </summary>
    [Test]
    public async Task EmitConditionMethod_NullStringBuilder_ThrowsArgumentNullException()
    {
        var emitter = new LoopConditionEmitter();
        var model = CreateModel();
        var loop = CreateLoop("Refinement");

        await Assert.That(() => emitter.EmitConditionMethod(null!, model, loop))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that EmitConditionMethod throws for null model.
    /// </summary>
    [Test]
    public async Task EmitConditionMethod_NullModel_ThrowsArgumentNullException()
    {
        var emitter = new LoopConditionEmitter();
        var sb = new StringBuilder();
        var loop = CreateLoop("Refinement");

        await Assert.That(() => emitter.EmitConditionMethod(sb, null!, loop))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that EmitConditionMethod throws for null loop.
    /// </summary>
    [Test]
    public async Task EmitConditionMethod_NullLoop_ThrowsArgumentNullException()
    {
        var emitter = new LoopConditionEmitter();
        var sb = new StringBuilder();
        var model = CreateModel();

        await Assert.That(() => emitter.EmitConditionMethod(sb, model, null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // B. Method Signature Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitConditionMethod generates protected virtual method.
    /// </summary>
    [Test]
    public async Task EmitConditionMethod_ValidLoop_GeneratesProtectedVirtualMethod()
    {
        var emitter = new LoopConditionEmitter();
        var sb = new StringBuilder();
        var model = CreateModel();
        var loop = CreateLoop("Refinement");

        emitter.EmitConditionMethod(sb, model, loop);
        var result = sb.ToString();

        await Assert.That(result).Contains("protected virtual bool ShouldExitRefinementLoop()");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that method name includes loop name.
    /// </summary>
    [Test]
    public async Task EmitConditionMethod_ValidLoop_MethodNameIncludesLoopName()
    {
        var emitter = new LoopConditionEmitter();
        var sb = new StringBuilder();
        var model = CreateModel();
        var loop = CreateLoop("Processing");

        emitter.EmitConditionMethod(sb, model, loop);
        var result = sb.ToString();

        await Assert.That(result).Contains("ShouldExitProcessingLoop");
    }

    // =============================================================================
    // C. Method Body Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitConditionMethod generates registry call.
    /// </summary>
    [Test]
    public async Task EmitConditionMethod_ValidLoop_GeneratesRegistryCall()
    {
        var emitter = new LoopConditionEmitter();
        var sb = new StringBuilder();
        var model = CreateModel();
        var loop = CreateLoop("Refinement");

        emitter.EmitConditionMethod(sb, model, loop);
        var result = sb.ToString();

        await Assert.That(result).Contains("WorkflowConditionRegistry.Evaluate<TestState>(\"TestWorkflow-Refinement\", State)");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitConditionMethod generates registry reference comment.
    /// </summary>
    [Test]
    public async Task EmitConditionMethod_ValidLoop_GeneratesRegistryComment()
    {
        var emitter = new LoopConditionEmitter();
        var sb = new StringBuilder();
        var model = CreateModel();
        var loop = CreateLoop("Refinement");

        emitter.EmitConditionMethod(sb, model, loop);
        var result = sb.ToString();

        await Assert.That(result).Contains("WorkflowConditionRegistry");
    }

    // =============================================================================
    // D. XML Documentation Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitConditionMethod generates XML documentation.
    /// </summary>
    [Test]
    public async Task EmitConditionMethod_ValidLoop_GeneratesXmlDocumentation()
    {
        var emitter = new LoopConditionEmitter();
        var sb = new StringBuilder();
        var model = CreateModel();
        var loop = CreateLoop("Refinement");

        emitter.EmitConditionMethod(sb, model, loop);
        var result = sb.ToString();

        await Assert.That(result).Contains("/// <summary>");
        await Assert.That(result).Contains("/// </summary>");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitConditionMethod generates remarks with condition ID.
    /// </summary>
    [Test]
    public async Task EmitConditionMethod_ValidLoop_GeneratesRemarksWithConditionId()
    {
        var emitter = new LoopConditionEmitter();
        var sb = new StringBuilder();
        var model = CreateModel();
        var loop = CreateLoop("Refinement");

        emitter.EmitConditionMethod(sb, model, loop);
        var result = sb.ToString();

        await Assert.That(result).Contains("Condition ID:");
        await Assert.That(result).Contains("TestWorkflow-Refinement");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EmitConditionMethod generates returns documentation.
    /// </summary>
    [Test]
    public async Task EmitConditionMethod_ValidLoop_GeneratesReturnsDoc()
    {
        var emitter = new LoopConditionEmitter();
        var sb = new StringBuilder();
        var model = CreateModel();
        var loop = CreateLoop("Refinement");

        emitter.EmitConditionMethod(sb, model, loop);
        var result = sb.ToString();

        await Assert.That(result).Contains("/// <returns>");
    }

    // =============================================================================
    // E. Nested Loop Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert - Should use hierarchical method name (ShouldExitOuterInnerLoop)
    //
    // Should NOT use just the inner loop name (ShouldExitInnerLoop)

    /// <summary>
    /// Verifies that nested loops use hierarchical method names.
    /// For a loop with ParentLoopName="Outer" and LoopName="Inner",
    /// the method should be "ShouldExitOuterInnerLoop", not "ShouldExitInnerLoop".
    /// </summary>
    [Test]
    public async Task EmitConditionMethod_NestedLoop_UsesHierarchicalMethodName()
    {
        var emitter = new LoopConditionEmitter();
        var sb = new StringBuilder();
        var model = CreateModel();
        var nestedLoop = LoopModel.Create(
            loopName: "Inner",
            conditionId: "TestWorkflow-Outer-Inner",
            maxIterations: 3,
            bodySteps: [StepModel.Create("Outer_Inner_InnerStep", "TestNamespace.Outer_Inner_InnerStep")],
            parentLoopName: "Outer");

        emitter.EmitConditionMethod(sb, model, nestedLoop);
        var result = sb.ToString();

        await Assert.That(result).Contains("protected virtual bool ShouldExitOuterInnerLoop()");
        await Assert.That(result).DoesNotContain("ShouldExitInnerLoop()");
    }

    // =============================================================================
    // Helper Methods
    // =============================================================================

    private static WorkflowModel CreateModel()
    {
        return new WorkflowModel(
            WorkflowName: "TestWorkflow",
            PascalName: "TestWorkflow",
            Namespace: "Test.Namespace",
            StepNames: ["Step1", "Step2"],
            StateTypeName: "TestState",
            Version: 1,
            Steps: null,
            Loops: null,
            Branches: null,
            FailureHandlers: null,
            Forks: null);
    }

    private static LoopModel CreateLoop(string loopName)
    {
        return LoopModel.Create(
            loopName: loopName,
            conditionId: $"TestWorkflow-{loopName}",
            maxIterations: 5,
            bodySteps:
            [
                StepModel.Create($"{loopName}_Start", $"TestNamespace.{loopName}_Start"),
                StepModel.Create($"{loopName}_End", $"TestNamespace.{loopName}_End"),
            ]);
    }
}
