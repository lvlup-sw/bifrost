// -----------------------------------------------------------------------
// <copyright file="SagaPropertiesEmitterTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Text;

using Strategos.Generators.Emitters.Saga;
using Strategos.Generators.Models;

namespace Strategos.Generators.Tests.Emitters.Saga;

/// <summary>
/// Unit tests for the <see cref="SagaPropertiesEmitter"/> class.
/// </summary>
[Property("Category", "Unit")]
public class SagaPropertiesEmitterTests
{
    // =============================================================================
    // A. Guard Tests
    // =============================================================================

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that Emit throws for null StringBuilder.
    /// </summary>
    [Test]
    public async Task Emit_NullStringBuilder_ThrowsArgumentNullException()
    {
        var emitter = new SagaPropertiesEmitter();
        var model = CreateMinimalModel();

        await Assert.That(() => emitter.Emit(null!, model))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that Emit throws for null model.
    /// </summary>
    [Test]
    public async Task Emit_NullModel_ThrowsArgumentNullException()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();

        await Assert.That(() => emitter.Emit(sb, null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // B. WorkflowId Property Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates WorkflowId property.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_GeneratesWorkflowIdProperty()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("public Guid WorkflowId { get; set; }");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WorkflowId has SagaIdentity attribute.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_WorkflowIdHasSagaIdentityAttribute()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("[SagaIdentity]");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    // Fully qualified [JasperFx.Identity] (the Marten document-identity
    // attribute) to avoid a CS0616 collision with the Strategos.Identity
    // namespace in consumers that reference Strategos.Identity.Abstractions.

    /// <summary>
    /// Verifies that WorkflowId has Identity attribute.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_WorkflowIdHasIdentityAttribute()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("[JasperFx.Identity]");
    }

    // =============================================================================
    // C. Revisioning (no Version property) Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that no Version property is emitted at all: revisioning is carried
    /// by <c>JasperFx.IRevisioned</c> over the inherited <c>Saga.Version</c> (int).
    /// </summary>
    /// <remarks>
    /// The old emit was <c>[Version] public new long Version</c>. That shadow hid
    /// the base int property, satisfied Marten's document mapping, and failed
    /// Wolverine's <c>MartenPersistenceFrameProvider.DetermineUpdateFrame</c>
    /// interface test, so <c>UpdateRevision</c> was never emitted and concurrent
    /// saga transitions were last-write-wins.
    /// </remarks>
    [Test]
    public async Task Emit_ValidModel_EmitsNoVersionShadowProperty()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).DoesNotContain("new long Version");
        await Assert.That(result).DoesNotContain("[Version]");
    }

    // =============================================================================
    // D. Phase Property Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates Phase property with correct enum type.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_GeneratesPhaseProperty()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("public TestWorkflowPhase Phase { get; set; }");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Phase property has NotStarted default.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_PhaseHasNotStartedDefault()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("TestWorkflowPhase.NotStarted");
    }

    // =============================================================================
    // E. State Property Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates State property when StateTypeName is specified.
    /// </summary>
    [Test]
    public async Task Emit_WithStateType_GeneratesStateProperty()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel(stateTypeName: "OrderState");

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("public OrderState State { get; set; }");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit does NOT generate State property when no StateTypeName.
    /// </summary>
    [Test]
    public async Task Emit_WithoutStateType_DoesNotGenerateStateProperty()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel(stateTypeName: null);

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).DoesNotContain("State { get; set; }");
    }

    // =============================================================================
    // F. Loop Iteration Count Property Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates iteration count property for loops.
    /// </summary>
    [Test]
    public async Task Emit_WithLoops_GeneratesIterationCountProperty()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();
        var loop = LoopModel.Create(
            loopName: "Refinement",
            conditionId: "TestWorkflow-Refinement",
            maxIterations: 5,
            bodySteps:
            [
                StepModel.Create("Refinement_Analyze", "TestNamespace.Refinement_Analyze"),
                StepModel.Create("Refinement_Refine", "TestNamespace.Refinement_Refine"),
            ]);
        var model = CreateMinimalModel(loops: [loop]);

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("public int RefinementIterationCount { get; set; }");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit does NOT generate iteration count when no loops.
    /// </summary>
    [Test]
    public async Task Emit_WithoutLoops_DoesNotGenerateIterationCountProperty()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel(loops: null);

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).DoesNotContain("IterationCount");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Should use hierarchical property name (OuterInnerIterationCount)
    //
    // Should NOT use just the inner loop name (InnerIterationCount)

    /// <summary>
    /// Verifies that nested loops use hierarchical iteration property names.
    /// For a loop with ParentLoopName="Outer" and LoopName="Inner",
    /// the property should be "OuterInnerIterationCount", not "InnerIterationCount".
    /// </summary>
    [Test]
    public async Task Emit_NestedLoop_UsesHierarchicalIterationPropertyName()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();
        var nestedLoop = LoopModel.Create(
            loopName: "Inner",
            conditionId: "TestWorkflow-Outer-Inner",
            maxIterations: 3,
            bodySteps: [StepModel.Create("Outer_Inner_InnerStep", "TestNamespace.Outer_Inner_InnerStep")],
            parentLoopName: "Outer");
        var model = CreateMinimalModel(loops: [nestedLoop]);

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("public int OuterInnerIterationCount { get; set; }");
        await Assert.That(result).DoesNotContain("public int InnerIterationCount { get; set; }");
    }

    // =============================================================================
    // G. StartedAt Property Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates StartedAt property.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_GeneratesStartedAtProperty()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("public DateTimeOffset StartedAt { get; set; }");
    }

    // =============================================================================
    // H. XML Documentation Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates XML documentation for properties.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_GeneratesXmlDocumentation()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("/// <summary>");
        await Assert.That(result).Contains("/// </summary>");
    }

    // =============================================================================
    // I. Interface Implementation Tests
    // =============================================================================

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that SagaPropertiesEmitter implements ISagaComponentEmitter.
    /// </summary>
    [Test]
    public async Task Class_ImplementsISagaComponentEmitter()
    {
        var emitter = new SagaPropertiesEmitter();

        ISagaComponentEmitter componentEmitter = emitter;
        await Assert.That(componentEmitter).IsNotNull();
    }

    // =============================================================================
    // J. Approval State Tracking Properties Tests (Phase 2)
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates PendingApprovalRequestId property when approvals exist.
    /// </summary>
    [Test]
    public async Task Emit_WithApprovalPoints_GeneratesPendingApprovalRequestIdProperty()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();
        var approval = ApprovalModel.Create(
            approvalPointName: "ManagerReview",
            approverTypeName: "TestNamespace.ManagerApprover",
            precedingStepName: "ValidateStep");
        var model = CreateMinimalModel(approvalPoints: [approval]);

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("public string? PendingApprovalRequestId { get; set; }");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates ApprovalInstructions property when approvals exist.
    /// </summary>
    [Test]
    public async Task Emit_WithApprovalPoints_GeneratesApprovalInstructionsProperty()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();
        var approval = ApprovalModel.Create(
            approvalPointName: "ManagerReview",
            approverTypeName: "TestNamespace.ManagerApprover",
            precedingStepName: "ValidateStep");
        var model = CreateMinimalModel(approvalPoints: [approval]);

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("public string? ApprovalInstructions { get; set; }");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that approval properties are NOT generated when no approvals exist.
    /// </summary>
    [Test]
    public async Task Emit_WithoutApprovalPoints_DoesNotGenerateApprovalProperties()
    {
        var emitter = new SagaPropertiesEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel(approvalPoints: null);

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).DoesNotContain("PendingApprovalRequestId");
        await Assert.That(result).DoesNotContain("ApprovalInstructions");
    }

    // =============================================================================
    // Helper Methods
    // =============================================================================

    private static WorkflowModel CreateMinimalModel(
        string? stateTypeName = "TestState",
        IReadOnlyList<LoopModel>? loops = null,
        IReadOnlyList<ApprovalModel>? approvalPoints = null)
    {
        return new WorkflowModel(
            WorkflowName: "test-workflow",
            PascalName: "TestWorkflow",
            Namespace: "TestNamespace",
            StepNames: ["ValidateStep", "ProcessStep"],
            StateTypeName: stateTypeName,
            Loops: loops,
            ApprovalPoints: approvalPoints);
    }
}
