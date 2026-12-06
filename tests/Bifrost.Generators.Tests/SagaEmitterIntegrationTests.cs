// -----------------------------------------------------------------------
// <copyright file="SagaEmitterIntegrationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Tests.Fixtures;

namespace Strategos.Generators.Tests;

/// <summary>
/// Integration tests for the SagaEmitter functionality.
/// </summary>
[Property("Category", "Integration")]
public class SagaEmitterIntegrationTests
{
    // =============================================================================
    // A. Saga File Generation Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generator produces a Saga file for linear workflows.
    /// </summary>
    [Test]
    public async Task Generator_LinearWorkflow_GeneratesSagaFile()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).IsNotNull().And.IsNotEmpty();
    }

    // =============================================================================
    // B. Saga Structure Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the saga extends Wolverine's Saga base class.
    /// </summary>
    [Test]
    public async Task Generator_Saga_ExtendsSagaBaseClass()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains(": Saga");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the saga has the SagaIdentity attribute on WorkflowId.
    /// </summary>
    [Test]
    public async Task Generator_Saga_HasSagaIdentityAttribute()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("[SagaIdentity]");
    }

    // Arrange & Act
    //
    // Assert
    // Fully qualified [JasperFx.Identity] (the Marten document-identity
    // attribute) to avoid CS0616: the short [Identity] form collides with
    // the Strategos.Identity namespace in consumers that reference
    // Strategos.Identity.Abstractions.

    /// <summary>
    /// Verifies that the saga has the Identity attribute for Marten.
    /// </summary>
    [Test]
    public async Task Generator_Saga_HasMartenIdentityAttribute()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("[JasperFx.Identity]");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that optimistic concurrency comes from the <c>JasperFx.IRevisioned</c>
    /// interface rather than a <c>[Version]</c>-attributed shadow property.
    /// </summary>
    /// <remarks>
    /// Marten's default VersionedPolicy maps any document implementing
    /// <c>IRevisioned</c> to numeric revisions over the inherited <c>Saga.Version</c>,
    /// so no attribute is required; the attribute alone was invisible to Wolverine's
    /// <c>MartenPersistenceFrameProvider.DetermineUpdateFrame</c> interface test.
    /// </remarks>
    [Test]
    public async Task Generator_Saga_DerivesConcurrencyFromIRevisioned_NotAVersionAttribute()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("JasperFx.IRevisioned");
        await Assert.That(sagaSource).DoesNotContain("[Version]");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the saga has a Phase property using the generated enum.
    /// </summary>
    [Test]
    public async Task Generator_Saga_HasPhaseProperty()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("ProcessOrderPhase Phase");
    }

    // =============================================================================
    // C. Start Method Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the saga has a static Start method.
    /// </summary>
    [Test]
    public async Task Generator_Saga_HasStaticStartMethod()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("public static");
        await Assert.That(sagaSource).Contains("Start(");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Start method accepts the StartCommand.
    /// </summary>
    [Test]
    public async Task Generator_Saga_StartMethodAcceptsStartCommand()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("StartProcessOrderCommand command");
    }

    // Arrange & Act
    //
    // Assert - Should return tuple with saga and first step's start command (two-phase pattern)

    /// <summary>
    /// Verifies that the Start method returns a tuple with saga and cascade command.
    /// </summary>
    [Test]
    public async Task Generator_Saga_StartMethodReturnsTuple()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("(ProcessOrderSaga Saga, StartValidateOrderCommand");
    }

    // =============================================================================
    // D. Step Handler Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert - Handle method exists for first step's completed event (with ILogger method injection)

    /// <summary>
    /// Verifies that the saga has Handle methods for step completed events.
    /// </summary>
    [Test]
    public async Task Generator_Saga_HasHandleMethodForFirstStep()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("ValidateOrderCompleted evt,");
        await Assert.That(sagaSource).Contains("ILogger<ProcessOrderSaga> logger)");
    }

    // Arrange & Act
    //
    // Assert - ValidateOrder completed handler should return StartProcessPayment command (two-phase)

    /// <summary>
    /// Verifies that the middle step handler returns the next step command.
    /// </summary>
    [Test]
    public async Task Generator_Saga_MiddleStepHandlerReturnsNextCommand()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("StartProcessPaymentCommand");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the final step handler calls MarkCompleted.
    /// </summary>
    [Test]
    public async Task Generator_Saga_FinalStepHandlerCallsMarkCompleted()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("MarkCompleted()");
    }

    // =============================================================================
    // E. NotFound Handler Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the saga has NotFound handlers for commands.
    /// </summary>
    [Test]
    public async Task Generator_Saga_HasNotFoundHandlers()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("public static void NotFound(");
    }

    // =============================================================================
    // F. Versioning Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert - Version 2 should have V2 suffix

    /// <summary>
    /// Verifies that versioned workflows generate versioned saga class names.
    /// </summary>
    [Test]
    public async Task Generator_VersionedWorkflow_GeneratesVersionedSagaName()
    {
        const string versionedWorkflow = """
            using Strategos.Abstractions;
            using Strategos.Attributes;
            using Strategos.Builders;
            using Strategos.Definitions;
            using Strategos.Steps;

            namespace TestNamespace;

            public record OrderStateV2 : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
            }

            public class ValidateOrderV2 : IWorkflowStep<OrderStateV2>
            {
                public Task<StepResult<OrderStateV2>> ExecuteAsync(
                    OrderStateV2 state, StepContext context, CancellationToken ct)
                    => Task.FromResult(StepResult<OrderStateV2>.FromState(state));
            }

            public class ProcessOrderV2 : IWorkflowStep<OrderStateV2>
            {
                public Task<StepResult<OrderStateV2>> ExecuteAsync(
                    OrderStateV2 state, StepContext context, CancellationToken ct)
                    => Task.FromResult(StepResult<OrderStateV2>.FromState(state));
            }

            [Workflow("process-order", version: 2)]
            public static partial class ProcessOrderWorkflowV2
            {
                public static WorkflowDefinition<OrderStateV2> Definition => Workflow<OrderStateV2>
                    .Create("process-order")
                    .StartWith<ValidateOrderV2>()
                    .Finally<ProcessOrderV2>();
            }
            """;

        var result = GeneratorTestHelper.RunGenerator(versionedWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSagaV2.g.cs");

        await Assert.That(sagaSource).Contains("ProcessOrderSagaV2");
    }

    // =============================================================================
    // G. State Property Tests (Milestone 8b - Full Saga Integration)
    // =============================================================================

    // Arrange & Act
    //
    // Assert - Should have State property with correct type

    /// <summary>
    /// Verifies that the saga has a State property with the correct state type.
    /// </summary>
    [Test]
    public async Task Generator_Saga_HasStateProperty_WithCorrectType()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("OrderState State { get; set; }");
    }

    // Arrange & Act
    //
    // Assert - Should have default initialization

    /// <summary>
    /// Verifies that the State property has a default initialization.
    /// </summary>
    [Test]
    public async Task Generator_Saga_StateProperty_HasDefaultInitialization()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("State { get; set; } = default!");
    }

    // Arrange & Act
    //
    // Assert - Start method should assign State from command

    /// <summary>
    /// Verifies that the Start method initializes State from the command's InitialState.
    /// </summary>
    [Test]
    public async Task Generator_Saga_Start_InitializesStateFromCommand()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("State = command.InitialState");
    }

    // =============================================================================
    // H. Two-Phase Handler Tests (Milestone 8b - Message Tripling)
    // =============================================================================

    // Arrange & Act
    //
    // Assert - Start should return StartValidateOrderCommand (not Execute)

    /// <summary>
    /// Verifies that the Start method returns StartStepCommand instead of ExecuteCommand.
    /// </summary>
    [Test]
    public async Task Generator_Saga_StartMethod_ReturnsStartStepCommand()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("StartValidateOrderCommand Command)");
    }

    // Arrange & Act
    //
    // Assert - Should have Handle method for StartStepCommand (with ILogger method injection)

    /// <summary>
    /// Verifies that the saga has handlers for StartStep commands.
    /// </summary>
    [Test]
    public async Task Generator_Saga_HasHandleStartStepMethod()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("Handle(");
        await Assert.That(sagaSource).Contains("StartValidateOrderCommand command,");
        await Assert.That(sagaSource).Contains("ILogger<ProcessOrderSaga> logger)");
    }

    // Arrange & Act
    //
    // Assert - Handler should set Phase

    /// <summary>
    /// Verifies that StartStep handler transitions the phase.
    /// </summary>
    [Test]
    public async Task Generator_Saga_HandleStartStep_TransitionsPhase()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("Phase = ProcessOrderPhase.ValidateOrder");
    }

    // Arrange & Act
    //
    // Assert - Should return ExecuteWorkerCommand

    /// <summary>
    /// Verifies that StartStep handler returns ExecuteWorkerCommand with state.
    /// </summary>
    [Test]
    public async Task Generator_Saga_HandleStartStep_ReturnsWorkerCommand()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("ExecuteValidateOrderWorkerCommand");
    }

    // Arrange & Act
    //
    // Assert - Worker command should receive State

    /// <summary>
    /// Verifies that StartStep handler passes current state to worker command.
    /// </summary>
    [Test]
    public async Task Generator_Saga_HandleStartStep_PassesCurrentState()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("State)");
    }

    // =============================================================================
    // I. Reducer Integration Tests (Milestone 8b)
    // =============================================================================

    // Arrange & Act
    //
    // Assert - Should call reducer

    /// <summary>
    /// Verifies that step completion handler applies the reducer.
    /// </summary>
    [Test]
    public async Task Generator_Saga_HandleCompleted_AppliesReducer()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("OrderStateReducer.Reduce(");
    }

    // Arrange & Act
    //
    // Assert - Should assign result of reducer to State

    /// <summary>
    /// Verifies that step completion handler assigns reduced state.
    /// </summary>
    [Test]
    public async Task Generator_Saga_HandleCompleted_AssignsReducedState()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("State = OrderStateReducer.Reduce(State, evt.UpdatedState)");
    }

    // Arrange & Act
    //
    // Assert - ValidateOrderCompleted should return StartProcessPaymentCommand

    /// <summary>
    /// Verifies that step completion handler returns StartNextStepCommand.
    /// </summary>
    [Test]
    public async Task Generator_Saga_HandleCompleted_ReturnsStartNextCommand()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("StartProcessPaymentCommand");
    }

    // =============================================================================
    // J. Loop Support Tests (Milestone 8c - Branch/Loop Saga Support)
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that workflow with loop generates saga file.
    /// </summary>
    [Test]
    public async Task Generator_LoopWorkflow_GeneratesSagaFile()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithLoop);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "IterativeRefinementSaga.g.cs");

        await Assert.That(sagaSource).IsNotNull().And.IsNotEmpty();
    }

    // Arrange & Act
    //
    // Assert - Should have iteration count property for "Refinement" loop

    /// <summary>
    /// Verifies that saga has iteration count property for each loop.
    /// </summary>
    [Test]
    public async Task Generator_LoopWorkflow_Saga_HasIterationCountProperty()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithLoop);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "IterativeRefinementSaga.g.cs");

        await Assert.That(sagaSource).Contains("RefinementIterationCount");
    }

    // Arrange & Act
    //
    // Assert - Should be int type

    /// <summary>
    /// Verifies that iteration count property has correct type.
    /// </summary>
    [Test]
    public async Task Generator_LoopWorkflow_Saga_IterationCountPropertyIsInt()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithLoop);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "IterativeRefinementSaga.g.cs");

        await Assert.That(sagaSource).Contains("int RefinementIterationCount");
    }

    // Arrange & Act
    //
    // Assert - RefineStepCompleted handler should check loop condition
    // The handler should reference the condition evaluation (via registry or generated method)

    /// <summary>
    /// Verifies that last loop step handler has condition evaluation.
    /// </summary>
    [Test]
    public async Task Generator_LoopWorkflow_Saga_LastLoopStepHandler_HasConditionCheck()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithLoop);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "IterativeRefinementSaga.g.cs");

        await Assert.That(sagaSource).Contains("ShouldExitRefinementLoop");
    }

    // Arrange & Act
    //
    // Assert - Should increment the iteration count

    /// <summary>
    /// Verifies that loop continuation increments iteration count.
    /// </summary>
    [Test]
    public async Task Generator_LoopWorkflow_Saga_LoopContinuation_IncrementsIterationCount()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithLoop);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "IterativeRefinementSaga.g.cs");

        await Assert.That(sagaSource).Contains("RefinementIterationCount++");
    }

    // Arrange & Act
    //
    // Assert - Continuation should return StartCritiqueStepCommand (first loop body step)

    /// <summary>
    /// Verifies that loop continuation returns start command for first loop body step.
    /// </summary>
    [Test]
    public async Task Generator_LoopWorkflow_Saga_LoopContinuation_ReturnsFirstLoopStepCommand()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithLoop);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "IterativeRefinementSaga.g.cs");

        await Assert.That(sagaSource).Contains("StartRefinement_CritiqueStepCommand");
    }

    // Arrange & Act
    //
    // Assert - Loop exit should return StartPublishResultCommand (continuation step)

    /// <summary>
    /// Verifies that loop exit returns continuation step command.
    /// </summary>
    [Test]
    public async Task Generator_LoopWorkflow_Saga_LoopExit_ReturnsContinuationStepCommand()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithLoop);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "IterativeRefinementSaga.g.cs");

        await Assert.That(sagaSource).Contains("StartPublishResultCommand");
    }

    // Arrange & Act
    //
    // Assert - Should check against max iterations (5 in the test source)

    /// <summary>
    /// Verifies that max iteration guard is present.
    /// </summary>
    [Test]
    public async Task Generator_LoopWorkflow_Saga_HasMaxIterationGuard()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithLoop);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "IterativeRefinementSaga.g.cs");

        await Assert.That(sagaSource).Contains("RefinementIterationCount >= 5");
    }

    // =============================================================================
    // K. Branch Support Tests (Milestone 8c - Branch/Loop Saga Support)
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that workflow with branch generates saga file.
    /// </summary>
    [Test]
    public async Task Generator_BranchWorkflow_GeneratesSagaFile()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithEnumBranch);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessClaimSaga.g.cs");

        await Assert.That(sagaSource).IsNotNull().And.IsNotEmpty();
    }

    // Arrange & Act
    //
    // Assert - After ValidateClaim completes, should have branch routing logic
    // The handler should evaluate the discriminator (State.Type) and route to appropriate path

    /// <summary>
    /// Verifies that saga has branch routing handler for the step before branch.
    /// </summary>
    [Test]
    public async Task Generator_BranchWorkflow_Saga_HasBranchRoutingHandler()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithEnumBranch);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessClaimSaga.g.cs");

        await Assert.That(sagaSource).Contains("ValidateClaimCompleted");
    }

    // Arrange & Act
    //
    // Assert - Should evaluate the discriminator (State.Type in this case)

    /// <summary>
    /// Verifies that branch routing evaluates discriminator.
    /// </summary>
    [Test]
    public async Task Generator_BranchWorkflow_Saga_BranchRoutingEvaluatesDiscriminator()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithEnumBranch);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessClaimSaga.g.cs");

        await Assert.That(sagaSource).Contains("State.Type");
    }

    // Arrange & Act
    //
    // Assert - Should have cases for Auto and Home claim types

    /// <summary>
    /// Verifies that branch routing has case for each branch path.
    /// </summary>
    [Test]
    public async Task Generator_BranchWorkflow_Saga_HasCasesForEachPath()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithEnumBranch);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessClaimSaga.g.cs");

        await Assert.That(sagaSource).Contains("ClaimType.Auto");
        await Assert.That(sagaSource).Contains("ClaimType.Home");
    }

    // Arrange & Act
    //
    // Assert - Should return start commands for branch path steps

    /// <summary>
    /// Verifies that branch routing returns correct start command for each case.
    /// </summary>
    [Test]
    public async Task Generator_BranchWorkflow_Saga_CasesReturnCorrectStartCommands()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithEnumBranch);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessClaimSaga.g.cs");

        await Assert.That(sagaSource).Contains("StartProcessAutoClaimCommand");
        await Assert.That(sagaSource).Contains("StartProcessHomeClaimCommand");
    }

    // Arrange & Act
    //
    // Assert - Branch path completions should lead to rejoin step (CompleteClaim)

    /// <summary>
    /// Verifies that branch paths complete to rejoin step.
    /// </summary>
    [Test]
    public async Task Generator_BranchWorkflow_Saga_BranchPathsLeadToRejoin()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithEnumBranch);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessClaimSaga.g.cs");

        await Assert.That(sagaSource).Contains("StartCompleteClaimCommand");
    }

    // Arrange & Act
    //
    // Assert - Should have default/otherwise handling (ProcessLifeClaim in this workflow)

    /// <summary>
    /// Verifies that otherwise case is handled.
    /// </summary>
    [Test]
    public async Task Generator_BranchWorkflow_Saga_HasOtherwiseCase()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithEnumBranch);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessClaimSaga.g.cs");

        await Assert.That(sagaSource).Contains("StartProcessLifeClaimCommand");
    }

    // =============================================================================
    // L. Validation Guard Tests (Milestone 9 - Guard Logic Injection)
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that workflow with validation generates saga file.
    /// </summary>
    [Test]
    public async Task Generator_ValidationWorkflow_GeneratesSagaFile()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithValidation);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessPaymentSaga.g.cs");

        await Assert.That(sagaSource).IsNotNull().And.IsNotEmpty();
    }

    // Arrange & Act
    //
    // Assert - ProcessPayment has validation, so its StartStep handler should return IEnumerable<object>
    // and include ILogger method injection

    /// <summary>
    /// Verifies that step with validation has handler returning IEnumerable for yield support.
    /// </summary>
    [Test]
    public async Task Generator_ValidationWorkflow_Saga_HandleStartStep_ReturnsEnumerable()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithValidation);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessPaymentSaga.g.cs");

        await Assert.That(sagaSource).Contains("IEnumerable<object> Handle(");
        await Assert.That(sagaSource).Contains("StartProcessPaymentCommand command,");
        await Assert.That(sagaSource).Contains("ILogger<ProcessPaymentSaga> logger)");
    }

    // Arrange & Act
    //
    // Assert - ValidatePayment has no validation, should return normal worker command type
    // and include ILogger method injection

    /// <summary>
    /// Verifies that step without validation has normal handler (no IEnumerable).
    /// </summary>
    [Test]
    public async Task Generator_ValidationWorkflow_Saga_HandleStartStep_WithoutValidation_ReturnsWorkerCommand()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithValidation);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessPaymentSaga.g.cs");

        await Assert.That(sagaSource).Contains("ExecuteValidatePaymentWorkerCommand? Handle(");
        await Assert.That(sagaSource).Contains("StartValidatePaymentCommand command,");
        await Assert.That(sagaSource).Contains("ILogger<ProcessPaymentSaga> logger)");
    }

    // Arrange & Act
    //
    // Assert - Should have validation predicate check (Total > 0)

    /// <summary>
    /// Verifies that validation guard checks the predicate before dispatching.
    /// </summary>
    [Test]
    public async Task Generator_ValidationWorkflow_Saga_HasValidationGuard()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithValidation);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessPaymentSaga.g.cs");

        await Assert.That(sagaSource).Contains("State.Total > 0");
    }

    // Arrange & Act
    //
    // Assert - Should yield ValidationFailed event on failure

    /// <summary>
    /// Verifies that validation failure yields ValidationFailed event.
    /// </summary>
    [Test]
    public async Task Generator_ValidationWorkflow_Saga_ValidationFailure_YieldsValidationFailedEvent()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithValidation);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessPaymentSaga.g.cs");

        await Assert.That(sagaSource).Contains("yield return new ProcessPaymentValidationFailed");
    }

    // Arrange & Act
    //
    // Assert - Should transition to ValidationFailed phase

    /// <summary>
    /// Verifies that validation failure transitions to ValidationFailed phase.
    /// </summary>
    [Test]
    public async Task Generator_ValidationWorkflow_Saga_ValidationFailure_TransitionsPhase()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithValidation);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessPaymentSaga.g.cs");

        await Assert.That(sagaSource).Contains("Phase = ProcessPaymentPhase.ValidationFailed");
    }

    // Arrange & Act
    //
    // Assert - Should use yield break instead of throwing

    /// <summary>
    /// Verifies that validation failure uses yield break (not exception).
    /// </summary>
    [Test]
    public async Task Generator_ValidationWorkflow_Saga_ValidationFailure_UsesYieldBreak()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithValidation);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessPaymentSaga.g.cs");

        await Assert.That(sagaSource).Contains("yield break");
    }

    // Arrange & Act
    //
    // Assert - On validation success, should yield the worker command

    /// <summary>
    /// Verifies that validation success yields the worker command.
    /// </summary>
    [Test]
    public async Task Generator_ValidationWorkflow_Saga_ValidationSuccess_YieldsWorkerCommand()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithValidation);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessPaymentSaga.g.cs");

        await Assert.That(sagaSource).Contains("yield return new ExecuteProcessPaymentWorkerCommand");
    }

    // Arrange & Act
    //
    // Assert - ValidationFailed event should include step name and error message

    /// <summary>
    /// Verifies that ValidationFailed event includes step name and error message.
    /// </summary>
    [Test]
    public async Task Generator_ValidationWorkflow_Saga_ValidationFailedEvent_IncludesStepNameAndMessage()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.WorkflowWithValidation);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessPaymentSaga.g.cs");

        await Assert.That(sagaSource).Contains("\"ProcessPayment\"");
        await Assert.That(sagaSource).Contains("\"Total must be positive\"");
    }
}
