// -----------------------------------------------------------------------
// <copyright file="SagaStartMethodEmitterTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Text;

using Strategos.Generators.Emitters.Saga;
using Strategos.Generators.Models;

namespace Strategos.Generators.Tests.Emitters.Saga;

/// <summary>
/// Unit tests for the <see cref="SagaStartMethodEmitter"/> class.
/// </summary>
[Property("Category", "Unit")]
public class SagaStartMethodEmitterTests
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
        var emitter = new SagaStartMethodEmitter();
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
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();

        await Assert.That(() => emitter.Emit(sb, null!))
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
    /// Verifies that Emit generates static Start method.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_GeneratesStaticStartMethod()
    {
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("public static (");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates correct return type with saga and command.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_GeneratesCorrectReturnType()
    {
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("TestWorkflowSaga Saga, StartValidateStepCommand Command");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates Start method name.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_GeneratesStartMethodName()
    {
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains(") Start(");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates correct command parameter.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_GeneratesCommandParameter()
    {
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("StartTestWorkflowCommand command");
    }

    // =============================================================================
    // C. Guard Clause Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates guard clause for command parameter.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_GeneratesGuardClause()
    {
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("ArgumentNullException.ThrowIfNull(command, nameof(command))");
    }

    // =============================================================================
    // D. Saga Initialization Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates saga instantiation.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_GeneratesSagaInstantiation()
    {
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("var saga = new TestWorkflowSaga");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit sets WorkflowId from command.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_SetsWorkflowIdFromCommand()
    {
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("WorkflowId = command.WorkflowId");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit sets Phase to NotStarted.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_SetsPhaseToNotStarted()
    {
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("Phase = TestWorkflowPhase.NotStarted");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit sets StartedAt to UtcNow.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_SetsStartedAtToUtcNow()
    {
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("StartedAt = DateTimeOffset.UtcNow");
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
    /// Verifies that Emit initializes State when StateTypeName is specified.
    /// </summary>
    [Test]
    public async Task Emit_WithStateType_InitializesState()
    {
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel(stateTypeName: "OrderState");

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("State = command.InitialState");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit does NOT initialize State when no StateTypeName.
    /// </summary>
    [Test]
    public async Task Emit_WithoutStateType_DoesNotInitializeState()
    {
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel(stateTypeName: null);

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).DoesNotContain("State = command.InitialState");
    }

    // =============================================================================
    // F. First Step Command Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates first step command.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_GeneratesFirstStepCommand()
    {
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("var stepCommand = saga.RecordStepStart(new StartValidateStepCommand(command.WorkflowId))");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates return statement.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_GeneratesReturnStatement()
    {
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("return (saga, stepCommand);");
    }

    // =============================================================================
    // G. XML Documentation Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates XML documentation.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_GeneratesXmlDocumentation()
    {
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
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
    /// Verifies that Emit generates param documentation.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_GeneratesParamDocumentation()
    {
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("/// <param name=\"command\">");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Emit generates returns documentation.
    /// </summary>
    [Test]
    public async Task Emit_ValidModel_GeneratesReturnsDocumentation()
    {
        var emitter = new SagaStartMethodEmitter();
        var sb = new StringBuilder();
        var model = CreateMinimalModel();

        emitter.Emit(sb, model);
        var result = sb.ToString();

        await Assert.That(result).Contains("/// <returns>");
    }

    // =============================================================================
    // H. Interface Implementation Tests
    // =============================================================================

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that SagaStartMethodEmitter implements ISagaComponentEmitter.
    /// </summary>
    [Test]
    public async Task Class_ImplementsISagaComponentEmitter()
    {
        var emitter = new SagaStartMethodEmitter();

        ISagaComponentEmitter componentEmitter = emitter;
        await Assert.That(componentEmitter).IsNotNull();
    }

    // =============================================================================
    // Helper Methods
    // =============================================================================

    private static WorkflowModel CreateMinimalModel(string? stateTypeName = "TestState")
    {
        return new WorkflowModel(
            WorkflowName: "test-workflow",
            PascalName: "TestWorkflow",
            Namespace: "TestNamespace",
            StepNames: ["ValidateStep", "ProcessStep"],
            StateTypeName: stateTypeName,
            Loops: null);
    }
}
