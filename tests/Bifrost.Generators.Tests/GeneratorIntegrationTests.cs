// -----------------------------------------------------------------------
// <copyright file="GeneratorIntegrationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Tests.Fixtures;

namespace Strategos.Generators.Tests;

/// <summary>
/// Integration tests for the <see cref="WorkflowIncrementalGenerator"/>.
/// </summary>
[Property("Category", "Integration")]
public class GeneratorIntegrationTests
{
    // =============================================================================
    // A. Attribute Detection Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generator produces output when a class has the [Workflow] attribute.
    /// </summary>
    [Test]
    public async Task Generator_ClassWithWorkflowAttribute_ProducesOutput()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.ClassWithWorkflowAttribute);

        await Assert.That(result.GeneratedTrees).HasCount().GreaterThanOrEqualTo(1);
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generator produces no output when no [Workflow] attribute is present.
    /// </summary>
    [Test]
    public async Task Generator_ClassWithoutAttribute_ProducesNothing()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.ClassWithoutWorkflowAttribute);

        await Assert.That(result.GeneratedTrees).IsEmpty();
    }

    // Arrange & Act
    //
    // Assert - The enum should be named based on the workflow name "process-order" -> "ProcessOrderPhase"

    /// <summary>
    /// Verifies that the generator extracts the workflow name from the attribute.
    /// </summary>
    [Test]
    public async Task Generator_ExtractsWorkflowName_FromAttribute()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.ClassWithWorkflowAttribute);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "Phase.g.cs");

        await Assert.That(generatedSource).Contains("ProcessOrderPhase");
    }

    // Arrange & Act
    //
    // Assert - The generated code should use the same namespace

    /// <summary>
    /// Verifies that the generator extracts the namespace from the declaration.
    /// </summary>
    [Test]
    public async Task Generator_ExtractsNamespace_FromDeclaration()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.ClassWithWorkflowAttribute);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "Phase.g.cs");

        await Assert.That(generatedSource).Contains("namespace TestNamespace");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generator works with structs as well as classes.
    /// </summary>
    [Test]
    public async Task Generator_StructWithWorkflowAttribute_ProducesOutput()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.StructWithWorkflowAttribute);

        await Assert.That(result.GeneratedTrees).HasCount().GreaterThanOrEqualTo(1);
    }

    // Arrange & Act
    //
    // Assert - Should have no error-level diagnostics

    /// <summary>
    /// Verifies that no diagnostics (errors) are produced for valid input.
    /// </summary>
    [Test]
    public async Task Generator_ValidWorkflow_ProducesNoDiagnostics()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.ClassWithWorkflowAttribute);

        var errors = result.Diagnostics
            .Where(d => d.Severity == DiagnosticSeverity.Error)
            .ToList();
        await Assert.That(errors).IsEmpty();
    }

    // =============================================================================
    // B. Commands Generation Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generator produces a Commands file for linear workflows.
    /// </summary>
    [Test]
    public async Task Generator_LinearWorkflow_GeneratesCommandsFile()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var commandsSource = GeneratorTestHelper.GetGeneratedSource(result, "Commands.g.cs");

        await Assert.That(commandsSource).IsNotNull().And.IsNotEmpty();
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Commands file contains the Start command.
    /// </summary>
    [Test]
    public async Task Generator_LinearWorkflow_CommandsFile_ContainsStartCommand()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var commandsSource = GeneratorTestHelper.GetGeneratedSource(result, "Commands.g.cs");

        await Assert.That(commandsSource).Contains("StartProcessOrderCommand");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Commands file contains Execute commands for each step.
    /// </summary>
    [Test]
    public async Task Generator_LinearWorkflow_CommandsFile_ContainsExecuteCommands()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var commandsSource = GeneratorTestHelper.GetGeneratedSource(result, "Commands.g.cs");

        await Assert.That(commandsSource).Contains("ExecuteValidateOrderCommand");
        await Assert.That(commandsSource).Contains("ExecuteProcessPaymentCommand");
        await Assert.That(commandsSource).Contains("ExecuteSendConfirmationCommand");
    }

    // =============================================================================
    // C. Events Generation Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generator produces an Events file for linear workflows.
    /// </summary>
    [Test]
    public async Task Generator_LinearWorkflow_GeneratesEventsFile()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var eventsSource = GeneratorTestHelper.GetGeneratedSource(result, "Events.g.cs");

        await Assert.That(eventsSource).IsNotNull().And.IsNotEmpty();
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Events file contains the workflow event interface.
    /// </summary>
    [Test]
    public async Task Generator_LinearWorkflow_EventsFile_ContainsEventInterface()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var eventsSource = GeneratorTestHelper.GetGeneratedSource(result, "Events.g.cs");

        await Assert.That(eventsSource).Contains("IProcessOrderEvent");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Events file contains step completed events with SagaIdentity.
    /// </summary>
    [Test]
    public async Task Generator_LinearWorkflow_EventsFile_ContainsSagaIdentity()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var eventsSource = GeneratorTestHelper.GetGeneratedSource(result, "Events.g.cs");

        await Assert.That(eventsSource).Contains("[property: SagaIdentity]");
    }

    // =============================================================================
    // D. Transitions Generation Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generator produces a Transitions file for linear workflows.
    /// </summary>
    [Test]
    public async Task Generator_LinearWorkflow_GeneratesTransitionsFile()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var transitionsSource = GeneratorTestHelper.GetGeneratedSource(result, "Transitions.g.cs");

        await Assert.That(transitionsSource).IsNotNull().And.IsNotEmpty();
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Transitions file contains the ValidTransitions dictionary.
    /// </summary>
    [Test]
    public async Task Generator_LinearWorkflow_TransitionsFile_ContainsValidTransitions()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var transitionsSource = GeneratorTestHelper.GetGeneratedSource(result, "Transitions.g.cs");

        await Assert.That(transitionsSource).Contains("ValidTransitions");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Transitions file contains the IsValidTransition helper method.
    /// </summary>
    [Test]
    public async Task Generator_LinearWorkflow_TransitionsFile_ContainsIsValidTransition()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var transitionsSource = GeneratorTestHelper.GetGeneratedSource(result, "Transitions.g.cs");

        await Assert.That(transitionsSource).Contains("IsValidTransition");
    }

    // =============================================================================
    // E. Versioning Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generator produces output for a versioned workflow.
    /// </summary>
    [Test]
    public async Task Generator_VersionedWorkflowV2_ProducesOutput()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.VersionedWorkflowV2);

        await Assert.That(result.GeneratedTrees).HasCount().GreaterThanOrEqualTo(1);
    }

    // Arrange & Act
    //
    // Assert - Should have no error-level diagnostics

    /// <summary>
    /// Verifies that versioned workflows produce no error diagnostics.
    /// </summary>
    [Test]
    public async Task Generator_VersionedWorkflow_ProducesNoDiagnostics()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.VersionedWorkflowV2);

        var errors = result.Diagnostics
            .Where(d => d.Severity == DiagnosticSeverity.Error)
            .ToList();
        await Assert.That(errors).IsEmpty();
    }

    // Arrange & Act
    //
    // Assert - Phase enum should NOT have version suffix

    /// <summary>
    /// Verifies that versioned workflows generate correct Phase enum name.
    /// </summary>
    [Test]
    public async Task Generator_VersionedWorkflow_GeneratesPhaseEnumWithoutVersionSuffix()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.VersionedWorkflowV2);
        var phaseSource = GeneratorTestHelper.GetGeneratedSource(result, "Phase.g.cs");

        await Assert.That(phaseSource).Contains("ProcessOrderPhase");
        await Assert.That(phaseSource).DoesNotContain("ProcessOrderPhaseV2");
    }

    // =============================================================================
    // F. Mermaid Diagram Generation Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generator produces a Mermaid diagram file for linear workflows.
    /// </summary>
    [Test]
    public async Task Generator_LinearWorkflow_GeneratesMermaidDiagram()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var diagramTree = result.GeneratedTrees.FirstOrDefault(t =>
            t.FilePath.Contains("Diagram", StringComparison.OrdinalIgnoreCase));
        var diagramSource = diagramTree?.GetText().ToString() ?? string.Empty;

        await Assert.That(diagramSource).IsNotNull().And.IsNotEmpty();
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Mermaid diagram file has the correct hint name pattern.
    /// </summary>
    [Test]
    public async Task Generator_LinearWorkflow_MermaidFileHasCorrectName()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var hasFile = result.GeneratedTrees.Any(t =>
            t.FilePath.Contains("ProcessOrderDiagram", StringComparison.OrdinalIgnoreCase));

        await Assert.That(hasFile).IsTrue();
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Mermaid diagram contains the stateDiagram-v2 header.
    /// </summary>
    [Test]
    public async Task Generator_LinearWorkflow_MermaidDiagramContainsHeader()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var diagramTree = result.GeneratedTrees.FirstOrDefault(t =>
            t.FilePath.Contains("Diagram", StringComparison.OrdinalIgnoreCase));
        var diagramSource = diagramTree?.GetText().ToString() ?? string.Empty;

        await Assert.That(diagramSource).Contains("stateDiagram-v2");
    }

    // =============================================================================
    // G. Complex Workflow Mermaid Diagram Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generator produces a Mermaid diagram with loop notes for loop workflows.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithLoop_GeneratesLoopDiagram()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithLoop);
        var diagramTree = result.GeneratedTrees.FirstOrDefault(t =>
            t.FilePath.Contains("Diagram", StringComparison.OrdinalIgnoreCase));
        var diagramSource = diagramTree?.GetText().ToString() ?? string.Empty;

        await Assert.That(diagramSource).Contains("note right of");
        await Assert.That(diagramSource).Contains("Loop:");
        await Assert.That(diagramSource).Contains(": continue");
        await Assert.That(diagramSource).Contains(": exit");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generator produces a Mermaid diagram with branch choices for branch workflows.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithBranch_GeneratesBranchDiagram()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithEnumBranch);
        var diagramTree = result.GeneratedTrees.FirstOrDefault(t =>
            t.FilePath.Contains("Diagram", StringComparison.OrdinalIgnoreCase));
        var diagramSource = diagramTree?.GetText().ToString() ?? string.Empty;

        await Assert.That(diagramSource).Contains("<<choice>>");
        await Assert.That(diagramSource).Contains("BranchBy");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generator produces a Mermaid diagram with fork and join states for fork
    /// workflows, rather than drawing the parallel paths as a sequence.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithFork_GeneratesParallelDiagram()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithFork);
        var diagramTree = result.GeneratedTrees.FirstOrDefault(t =>
            t.FilePath.Contains("Diagram", StringComparison.OrdinalIgnoreCase));
        var diagramSource = diagramTree?.GetText().ToString() ?? string.Empty;

        await Assert.That(diagramSource).Contains("<<fork>>");
        await Assert.That(diagramSource).Contains("<<join>>");
        await Assert.That(diagramSource).DoesNotContain("ProcessPayment --> ReserveInventory");
    }

    // =============================================================================
    // H. All Artifacts Generation Test
    // =============================================================================

    // Arrange & Act
    //
    // Assert - Phase, Commands, Events, Transitions, Saga, Handlers, Extensions, Diagram = 8 files

    /// <summary>
    /// Verifies that the generator produces all eight artifact files for linear workflows.
    /// </summary>
    [Test]
    public async Task Generator_LinearWorkflow_GeneratesEightArtifacts()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);

        await Assert.That(result.GeneratedTrees).HasCount().EqualTo(8);
    }

    // =============================================================================
    // I. Fork/Join Workflow Tests (Milestone 15 - Parallel Execution)
    // =============================================================================

    // Arrange & Act
    //
    // Assert - Phase, Commands, Events, Transitions, Saga, Handlers, Extensions, Diagram = 8 files

    /// <summary>
    /// Verifies that the generator produces all artifacts for fork workflows.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithFork_GeneratesAllArtifacts()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithFork);

        await Assert.That(result.GeneratedTrees).HasCount().EqualTo(8);
    }

    // Arrange & Act
    //
    // Assert - Should have Forking_ phase

    /// <summary>
    /// Verifies that the generator produces Forking phase for fork workflows.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithFork_GeneratesForkingPhase()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithFork);
        var phaseSource = GeneratorTestHelper.GetGeneratedSource(result, "Phase.g.cs");

        await Assert.That(phaseSource).Contains("Forking_");
    }

    // Arrange & Act
    //
    // Assert - Should have Joining_ phase

    /// <summary>
    /// Verifies that the generator produces Joining phase for fork workflows.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithFork_GeneratesJoiningPhase()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithFork);
        var phaseSource = GeneratorTestHelper.GetGeneratedSource(result, "Phase.g.cs");

        await Assert.That(phaseSource).Contains("Joining_");
    }

    // Arrange & Act
    //
    // Assert - Should have DispatchFork command

    /// <summary>
    /// Verifies that the generator produces dispatch command for fork workflows.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithFork_GeneratesDispatchCommand()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithFork);
        var commandsSource = GeneratorTestHelper.GetGeneratedSource(result, "Commands.g.cs");

        await Assert.That(commandsSource).Contains("DispatchFork_");
    }

    // Arrange & Act
    //
    // Assert - Should have JoinFork command

    /// <summary>
    /// Verifies that the generator produces join command for fork workflows.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithFork_GeneratesJoinCommand()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithFork);
        var commandsSource = GeneratorTestHelper.GetGeneratedSource(result, "Commands.g.cs");

        await Assert.That(commandsSource).Contains("JoinFork_");
    }

    // Arrange & Act
    //
    // Assert - Should have path status properties (Path0 and Path1)

    /// <summary>
    /// Verifies that the generator produces path status properties in saga.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithFork_GeneratesPathStatusProperties()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithFork);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "Saga.g.cs");

        await Assert.That(sagaSource).Contains("Path0Status");
        await Assert.That(sagaSource).Contains("Path1Status");
    }

    // Arrange & Act
    //
    // Assert - Should have path state properties (Path0 and Path1)

    /// <summary>
    /// Verifies that the generator produces path state properties in saga.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithFork_GeneratesPathStateProperties()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithFork);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "Saga.g.cs");

        await Assert.That(sagaSource).Contains("Path0State");
        await Assert.That(sagaSource).Contains("Path1State");
    }

    // Arrange & Act
    //
    // Assert - Should have no error-level diagnostics

    /// <summary>
    /// Verifies that fork workflows produce no error diagnostics.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithFork_ProducesNoDiagnostics()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithFork);

        var errors = result.Diagnostics
            .Where(d => d.Severity == DiagnosticSeverity.Error)
            .ToList();
        await Assert.That(errors).IsEmpty();
    }

    // Arrange & Act
    //
    // Assert - Should have three path status properties

    /// <summary>
    /// Verifies that the generator produces three path status properties for three-path fork.
    /// </summary>
    [Test]
    public async Task Generator_ForkWithThreePaths_GeneratesThreePathStatusProperties()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithThreePathFork);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "Saga.g.cs");

        await Assert.That(sagaSource).Contains("Path0Status");
        await Assert.That(sagaSource).Contains("Path1Status");
        await Assert.That(sagaSource).Contains("Path2Status");
    }

    // Arrange & Act
    //
    // Assert - Should have CheckJoinReady method

    /// <summary>
    /// Verifies that the generator produces join readiness check for fork workflows.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithFork_GeneratesJoinReadinessCheck()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithFork);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "Saga.g.cs");

        await Assert.That(sagaSource).Contains("CheckJoinReady_");
    }

    // Arrange & Act
    //
    // Assert - Should dispatch parallel path start commands using yield return pattern

    /// <summary>
    /// Verifies that the generator produces fork dispatch handler.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithFork_GeneratesDispatchHandler()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithFork);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "Saga.g.cs");

        await Assert.That(sagaSource).Contains("yield return RecordStepStart(new Start");
    }

    // Arrange & Act
    //
    // Assert - Should have step completed events for fork path steps

    /// <summary>
    /// Verifies that the generator produces fork path completed events.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithFork_GeneratesPathCompletedEvents()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithFork);
        var eventsSource = GeneratorTestHelper.GetGeneratedSource(result, "Events.g.cs");

        await Assert.That(eventsSource).Contains("ProcessPaymentCompleted");
        await Assert.That(eventsSource).Contains("ReserveInventoryCompleted");
    }

    // Arrange & Act
    //
    // Assert - Should use ForkPathStatus enum

    /// <summary>
    /// Verifies that the generator produces ForkPathStatus usage in saga.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithFork_UsesForkPathStatusEnum()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithFork);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "Saga.g.cs");

        await Assert.That(sagaSource).Contains("ForkPathStatus");
    }

    // =============================================================================
    // J. OnFailure Handler Tests (Milestone 16 - Failure Handlers)
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generator produces output for a workflow with OnFailure handler.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithOnFailure_ProducesOutput()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithOnFailure);

        await Assert.That(result.GeneratedTrees).HasCount().GreaterThanOrEqualTo(1);
    }

    // Arrange & Act
    //
    // Assert - Should have no error-level diagnostics

    /// <summary>
    /// Verifies that the generator produces no error diagnostics for workflow with OnFailure.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithOnFailure_ProducesNoDiagnostics()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithOnFailure);

        var errors = result.Diagnostics
            .Where(d => d.Severity == DiagnosticSeverity.Error)
            .ToList();
        await Assert.That(errors).IsEmpty();
    }

    // Arrange & Act
    //
    // Assert - Should have failure handler phases

    /// <summary>
    /// Verifies that the generator includes failure handler phases in the phase enum.
    /// This test will fail until Sprint 2 is complete.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithOnFailure_GeneratesFailureHandlerPhases()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithOnFailure);
        var phaseSource = GeneratorTestHelper.GetGeneratedSource(result, "Phase.g.cs");

        await Assert.That(phaseSource).Contains("FailureHandler_");
        await Assert.That(phaseSource).Contains("LogFailure");
        await Assert.That(phaseSource).Contains("NotifyAdmin");
    }

    // Arrange & Act
    //
    // Assert - Should have trigger failure handler command

    /// <summary>
    /// Verifies that the generator produces trigger command for failure handler.
    /// This test will fail until Sprint 3 is complete.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithOnFailure_GeneratesTriggerCommand()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithOnFailure);
        var commandsSource = GeneratorTestHelper.GetGeneratedSource(result, "Commands.g.cs");

        await Assert.That(commandsSource).Contains("TriggerFailureHandlingTestFailureHandlerCommand");
    }

    // Arrange & Act
    //
    // Assert - Should have failure handler step commands

    /// <summary>
    /// Verifies that the generator produces failure handler step commands.
    /// This test will fail until Sprint 3 is complete.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithOnFailure_GeneratesFailureHandlerStepCommands()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithOnFailure);
        var commandsSource = GeneratorTestHelper.GetGeneratedSource(result, "Commands.g.cs");

        await Assert.That(commandsSource).Contains("StartFailureHandler_");
        await Assert.That(commandsSource).Contains("ExecuteFailureHandler_");
    }

    // Arrange & Act
    //
    // Assert - Should have failure handler step completed events

    /// <summary>
    /// Verifies that the generator produces failure handler completed events.
    /// This test will fail until Sprint 4 is complete.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithOnFailure_GeneratesFailureHandlerEvents()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithOnFailure);
        var eventsSource = GeneratorTestHelper.GetGeneratedSource(result, "Events.g.cs");

        await Assert.That(eventsSource).Contains("FailureHandler_");
        await Assert.That(eventsSource).Contains("Completed");
    }

    // Arrange & Act
    //
    // Assert - Should have failure tracking properties

    /// <summary>
    /// Verifies that the saga includes failure tracking properties.
    /// This test will fail until Sprint 5 is complete.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithOnFailure_GeneratesFailureTrackingProperties()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithOnFailure);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "Saga.g.cs");

        await Assert.That(sagaSource).Contains("FailedStepName");
        await Assert.That(sagaSource).Contains("FailureExceptionMessage");
    }

    // Arrange & Act
    //
    // Assert - Should have trigger handler that stores exception context

    /// <summary>
    /// Verifies that the saga includes failure handler trigger handler.
    /// This test will fail until Sprint 6 is complete.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithOnFailure_GeneratesTriggerHandler()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithOnFailure);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "Saga.g.cs");

        await Assert.That(sagaSource).Contains("Handle(TriggerFailureHandlingTestFailureHandlerCommand");
    }

    // =============================================================================
    // L. Instance Name Tests (Phase 2 - Step Reuse Support)
    // =============================================================================

    // Arrange & Act
    //
    // Assert - Should generate 8 files

    /// <summary>
    /// Verifies that workflows with instance names generate all artifacts.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithInstanceNames_GeneratesAllArtifacts()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithInstanceNames);

        await Assert.That(result.GeneratedTrees).HasCount().EqualTo(8);
    }

    // Arrange & Act
    //
    // Assert - Should have instance names as phases, not step type name
    //
    // The raw step type name should NOT appear as a phase (it would be duplicate)
    // Note: AnalyzeStep may appear in comments but should not be a separate phase value

    /// <summary>
    /// Verifies that phase enum uses instance names (EffectiveName) instead of step type names.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithInstanceNames_UsesInstanceNamesForPhases()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithInstanceNames);
        var phaseSource = GeneratorTestHelper.GetGeneratedSource(result, "Phase.g.cs");

        await Assert.That(phaseSource).Contains("Technical,");
        await Assert.That(phaseSource).Contains("Fundamental,");
    }

    // Arrange & Act
    //
    // Assert - Should have ONE AnalyzeStepHandler (deduped by step type)
    //
    // Should NOT have instance-name-based handlers

    /// <summary>
    /// Verifies that worker handlers are deduplicated by step TYPE, not instance name.
    /// One handler class per step type, shared across all instances.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithInstanceNames_DeduplicatesHandlersByStepType()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithInstanceNames);
        var handlersSource = GeneratorTestHelper.GetGeneratedSource(result, "Handlers.g.cs");

        await Assert.That(handlersSource).Contains("AnalyzeStepHandler");

        await Assert.That(handlersSource).DoesNotContain("TechnicalHandler");
        await Assert.That(handlersSource).DoesNotContain("FundamentalHandler");
    }

    // Arrange & Act
    //
    // Assert - Worker commands use step TYPE name
    //
    // Should NOT have instance-name-based worker commands

    /// <summary>
    /// Verifies that commands use step TYPE name, not instance name.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithInstanceNames_UsesStepTypeForCommands()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithInstanceNames);
        var commandsSource = GeneratorTestHelper.GetGeneratedSource(result, "Commands.g.cs");

        await Assert.That(commandsSource).Contains("ExecuteAnalyzeStepWorkerCommand");

        await Assert.That(commandsSource).DoesNotContain("ExecuteTechnicalWorkerCommand");
        await Assert.That(commandsSource).DoesNotContain("ExecuteFundamentalWorkerCommand");
    }

    // Arrange & Act
    //
    // Assert - Completed events use step TYPE name
    //
    // Should NOT have instance-name-based events

    /// <summary>
    /// Verifies that events use step TYPE name, not instance name.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithInstanceNames_UsesStepTypeForEvents()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithInstanceNames);
        var eventsSource = GeneratorTestHelper.GetGeneratedSource(result, "Events.g.cs");

        await Assert.That(eventsSource).Contains("AnalyzeStepCompleted");

        await Assert.That(eventsSource).DoesNotContain("TechnicalCompleted");
        await Assert.That(eventsSource).DoesNotContain("FundamentalCompleted");
    }

    // Arrange & Act
    //
    // Assert - Should have no error diagnostics

    /// <summary>
    /// Verifies that the generator produces no errors for workflows with instance names.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithInstanceNames_ProducesNoErrors()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithInstanceNames);

        var errors = result.Diagnostics.Where(d => d.Severity == DiagnosticSeverity.Error).ToList();
        await Assert.That(errors).IsEmpty();
    }

    // =============================================================================
    // M. Performance Optimization Tests (A.11 - HashSet Contains)
    // =============================================================================

    // Arrange & Act
    // Using the WorkflowWithFork source which has fork paths with multiple steps
    //
    // Assert - All step names from fork paths are included in Phase enum
    //
    // Assert - All step commands are generated for unique steps
    //
    // Assert - No duplicate phases (each step appears once)

    /// <summary>
    /// Verifies that workflows with many steps from multiple sources (forks, failure handlers)
    /// correctly include all unique step names in generated artifacts.
    /// This test ensures the HashSet optimization for Contains checks preserves correctness.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithForkAndOnFailure_IncludesAllStepNames()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithFork);
        var phaseSource = GeneratorTestHelper.GetGeneratedSource(result, "Phase.g.cs");
        var commandsSource = GeneratorTestHelper.GetGeneratedSource(result, "Commands.g.cs");

        await Assert.That(phaseSource).Contains("ValidateOrder");
        await Assert.That(phaseSource).Contains("ProcessPayment");
        await Assert.That(phaseSource).Contains("ReserveInventory");
        await Assert.That(phaseSource).Contains("SynthesizeResults");
        await Assert.That(phaseSource).Contains("SendConfirmation");

        await Assert.That(commandsSource).Contains("ExecuteValidateOrderCommand");
        await Assert.That(commandsSource).Contains("ExecuteProcessPaymentCommand");
        await Assert.That(commandsSource).Contains("ExecuteReserveInventoryCommand");
        await Assert.That(commandsSource).Contains("ExecuteSynthesizeResultsCommand");
        await Assert.That(commandsSource).Contains("ExecuteSendConfirmationCommand");

        var phaseCount = phaseSource.Split('\n').Count(line => line.Contains("ValidateOrder") && line.Contains(","));
        await Assert.That(phaseCount).IsEqualTo(1);
    }

    // =============================================================================
    // N. Performance Optimization Tests (A.12 - List Pre-allocation)
    // =============================================================================

    // Arrange & Act
    //
    // Assert - All main workflow steps are present
    //
    // Assert - Failure handler steps are present
    //
    // Assert - Commands are generated for failure handler steps
    //
    // Assert - No errors

    /// <summary>
    /// Verifies that workflows with failure handlers and forks generate all artifacts correctly.
    /// This test ensures the list pre-allocation optimization preserves correctness when
    /// multiple sources contribute step names.
    /// </summary>
    [Test]
    public async Task Generator_WorkflowWithOnFailure_PreallocatesAndIncludesAllSteps()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithOnFailure);
        var phaseSource = GeneratorTestHelper.GetGeneratedSource(result, "Phase.g.cs");
        var commandsSource = GeneratorTestHelper.GetGeneratedSource(result, "Commands.g.cs");

        await Assert.That(phaseSource).Contains("ValidateInput");
        await Assert.That(phaseSource).Contains("ProcessData");
        await Assert.That(phaseSource).Contains("SaveResult");

        await Assert.That(phaseSource).Contains("LogFailure");
        await Assert.That(phaseSource).Contains("NotifyAdmin");

        await Assert.That(commandsSource).Contains("ExecuteLogFailureCommand");
        await Assert.That(commandsSource).Contains("ExecuteNotifyAdminCommand");

        var errors = result.Diagnostics
            .Where(d => d.Severity == DiagnosticSeverity.Error)
            .ToList();
        await Assert.That(errors).IsEmpty();
    }
}
