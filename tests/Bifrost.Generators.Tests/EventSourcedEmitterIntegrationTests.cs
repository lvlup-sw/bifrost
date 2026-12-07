// -----------------------------------------------------------------------
// <copyright file="EventSourcedEmitterIntegrationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Tests.Fixtures;

namespace Strategos.Generators.Tests;

/// <summary>
/// Integration tests for event-sourced persistence mode code generation.
/// </summary>
[Property("Category", "Integration")]
public class EventSourcedEmitterIntegrationTests
{
    /// <summary>
    /// Source code for a simple event-sourced workflow.
    /// </summary>
    private const string EventSourcedLinearWorkflow = """
        using Strategos.Abstractions;
        using Strategos.Attributes;
        using Strategos.Builders;
        using Strategos.Definitions;
        using Strategos.Steps;

        namespace TestNamespace;

        public record OrderState : IWorkflowState
        {
            public Guid WorkflowId { get; init; }
        }

        public class ValidateOrder : IWorkflowStep<OrderState>
        {
            public Task<StepResult<OrderState>> ExecuteAsync(
                OrderState state, StepContext context, CancellationToken ct)
                => Task.FromResult(StepResult<OrderState>.FromState(state));
        }

        public class ProcessPayment : IWorkflowStep<OrderState>
        {
            public Task<StepResult<OrderState>> ExecuteAsync(
                OrderState state, StepContext context, CancellationToken ct)
                => Task.FromResult(StepResult<OrderState>.FromState(state));
        }

        public class SendConfirmation : IWorkflowStep<OrderState>
        {
            public Task<StepResult<OrderState>> ExecuteAsync(
                OrderState state, StepContext context, CancellationToken ct)
                => Task.FromResult(StepResult<OrderState>.FromState(state));
        }

        [Workflow("process-order", Persistence = PersistenceMode.EventSourced)]
        public static partial class ProcessOrderWorkflow
        {
            public static WorkflowDefinition<OrderState> Definition => Workflow<OrderState>
                .Create("process-order")
                .StartWith<ValidateOrder>()
                .Then<ProcessPayment>()
                .Finally<SendConfirmation>();
        }
        """;

    // =============================================================================
    // A. Saga Generation — Event-Sourced Mode
    // =============================================================================

    /// <summary>
    /// Verifies that event-sourced saga includes IDocumentSession using.
    /// </summary>
    [Test]
    public async Task EventSourced_Saga_IncludesMartenUsing()
    {
        var result = GeneratorTestHelper.RunGenerator(EventSourcedLinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("using Marten;");
    }

    /// <summary>
    /// Verifies that event-sourced handlers include IDocumentSession parameter.
    /// </summary>
    [Test]
    public async Task EventSourced_Saga_HandlersIncludeDocumentSessionParameter()
    {
        var result = GeneratorTestHelper.RunGenerator(EventSourcedLinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("IDocumentSession session,");
    }

    /// <summary>
    /// Verifies that event-sourced handlers include session null guard.
    /// </summary>
    [Test]
    public async Task EventSourced_Saga_HandlersIncludeSessionNullGuard()
    {
        var result = GeneratorTestHelper.RunGenerator(EventSourcedLinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("ArgumentNullException.ThrowIfNull(session, nameof(session));");
    }

    /// <summary>
    /// Verifies that event-sourced handlers append events to the stream.
    /// </summary>
    [Test]
    public async Task EventSourced_Saga_HandlersAppendEventsToStream()
    {
        var result = GeneratorTestHelper.RunGenerator(EventSourcedLinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("session.Events.Append(WorkflowId, evt);");
    }

    /// <summary>
    /// Verifies that event-sourced handlers call State.ApplyEvent instead of Reducer.
    /// </summary>
    [Test]
    public async Task EventSourced_Saga_HandlersCallApplyEventInsteadOfReducer()
    {
        var result = GeneratorTestHelper.RunGenerator(EventSourcedLinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("State = State.ApplyEvent(evt);");
        await Assert.That(sagaSource).DoesNotContain("Reduce(State, evt.UpdatedState)");
    }

    /// <summary>
    /// Verifies that event-sourced saga still extends Saga base class.
    /// </summary>
    [Test]
    public async Task EventSourced_Saga_StillExtendsSagaBaseClass()
    {
        var result = GeneratorTestHelper.RunGenerator(EventSourcedLinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains(": Saga");
    }

    /// <summary>
    /// Verifies that event-sourced saga still calls MarkCompleted for final step.
    /// </summary>
    [Test]
    public async Task EventSourced_Saga_FinalStepCallsMarkCompleted()
    {
        var result = GeneratorTestHelper.RunGenerator(EventSourcedLinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("MarkCompleted();");
    }

    // =============================================================================
    // B. Extensions Generation — Snapshot Configuration
    // =============================================================================

    /// <summary>
    /// Verifies that event-sourced extensions include Marten snapshot configuration.
    /// </summary>
    [Test]
    public async Task EventSourced_Extensions_IncludesSnapshotConfiguration()
    {
        var result = GeneratorTestHelper.RunGenerator(EventSourcedLinearWorkflow);
        var extSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderExtensions.g.cs");

        await Assert.That(extSource).Contains("Snapshot<OrderState>");
    }

    /// <summary>
    /// Verifies that event-sourced extensions include Marten usings.
    /// </summary>
    [Test]
    public async Task EventSourced_Extensions_IncludesMartenUsings()
    {
        var result = GeneratorTestHelper.RunGenerator(EventSourcedLinearWorkflow);
        var extSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderExtensions.g.cs");

        await Assert.That(extSource).Contains("using Marten;");
        await Assert.That(extSource).Contains("using Marten.Events.Projections;");
    }

    // =============================================================================
    // B2. Non-Linear Workflow — Loop Coverage
    // =============================================================================

    /// <summary>
    /// Source code for an event-sourced workflow with a loop.
    /// Exercises LoopCompletedHandlerEmitter event-sourced path.
    /// </summary>
    private const string EventSourcedLoopWorkflow = """
        using Strategos.Abstractions;
        using Strategos.Attributes;
        using Strategos.Builders;
        using Strategos.Definitions;
        using Strategos.Steps;

        namespace TestNamespace;

        public record RefinementState : IWorkflowState
        {
            public Guid WorkflowId { get; init; }
            public decimal QualityScore { get; init; }
        }

        public class ValidateInput : IWorkflowStep<RefinementState>
        {
            public Task<StepResult<RefinementState>> ExecuteAsync(
                RefinementState state, StepContext context, CancellationToken ct)
                => Task.FromResult(StepResult<RefinementState>.FromState(state));
        }

        public class CritiqueStep : IWorkflowStep<RefinementState>
        {
            public Task<StepResult<RefinementState>> ExecuteAsync(
                RefinementState state, StepContext context, CancellationToken ct)
                => Task.FromResult(StepResult<RefinementState>.FromState(state));
        }

        public class RefineStep : IWorkflowStep<RefinementState>
        {
            public Task<StepResult<RefinementState>> ExecuteAsync(
                RefinementState state, StepContext context, CancellationToken ct)
                => Task.FromResult(StepResult<RefinementState>.FromState(state));
        }

        public class PublishResult : IWorkflowStep<RefinementState>
        {
            public Task<StepResult<RefinementState>> ExecuteAsync(
                RefinementState state, StepContext context, CancellationToken ct)
                => Task.FromResult(StepResult<RefinementState>.FromState(state));
        }

        [Workflow("iterative-refinement", Persistence = PersistenceMode.EventSourced)]
        public static partial class IterativeRefinementWorkflow
        {
            public static WorkflowDefinition<RefinementState> Definition => Workflow<RefinementState>
                .Create("iterative-refinement")
                .StartWith<ValidateInput>()
                .RepeatUntil(
                    state => state.QualityScore >= 0.9m,
                    "Refinement",
                    loop => loop
                        .Then<CritiqueStep>()
                        .Then<RefineStep>(),
                    maxIterations: 5)
                .Finally<PublishResult>();
        }
        """;

    /// <summary>
    /// Verifies that event-sourced loop workflow generates ApplyEvent in loop handler.
    /// </summary>
    [Test]
    public async Task EventSourced_LoopWorkflow_HandlersUseApplyEvent()
    {
        var result = GeneratorTestHelper.RunGenerator(EventSourcedLoopWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "IterativeRefinementSaga.g.cs");

        await Assert.That(sagaSource).Contains("session.Events.Append(WorkflowId, evt);");
        await Assert.That(sagaSource).Contains("State = State.ApplyEvent(evt);");
        await Assert.That(sagaSource).Contains("IDocumentSession session,");
        await Assert.That(sagaSource).DoesNotContain("Reduce(State, evt.UpdatedState)");
    }

    /// <summary>
    /// Verifies that event-sourced loop workflow generates snapshot config.
    /// </summary>
    [Test]
    public async Task EventSourced_LoopWorkflow_ExtensionsIncludeSnapshot()
    {
        var result = GeneratorTestHelper.RunGenerator(EventSourcedLoopWorkflow);
        var extSource = GeneratorTestHelper.GetGeneratedSource(result, "IterativeRefinementExtensions.g.cs");

        await Assert.That(extSource).Contains("Snapshot<RefinementState>");
    }

    // =============================================================================
    // C. XML Documentation
    // =============================================================================

    /// <summary>
    /// Verifies that event-sourced handlers include session param XML doc.
    /// </summary>
    [Test]
    public async Task EventSourced_Saga_HandlersIncludeSessionXmlDoc()
    {
        var result = GeneratorTestHelper.RunGenerator(EventSourcedLinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("<param name=\"session\">");
    }

    // =============================================================================
    // D. Validation Diagnostics
    // =============================================================================

    /// <summary>
    /// Verifies that event-sourced mode without state type emits a diagnostic.
    /// </summary>
    [Test]
    public async Task EventSourced_WithoutStateType_EmitsDiagnostic()
    {
        const string source = """
            using Strategos.Attributes;

            namespace TestNamespace;

            [Workflow("no-state", Persistence = PersistenceMode.EventSourced)]
            public static partial class NoStateWorkflow
            {
            }
            """;

        var result = GeneratorTestHelper.RunGenerator(source);
        var diagnostics = result.Diagnostics;

        await Assert.That(diagnostics).HasCount().GreaterThanOrEqualTo(1);
        await Assert.That(diagnostics.Any(d => d.Id == "AGWF016")).IsTrue();
    }

    // =============================================================================
    // E. Default Mode (SagaDocument) — Backward Compatibility
    // =============================================================================

    /// <summary>
    /// Verifies that default mode does NOT include IDocumentSession parameter.
    /// </summary>
    [Test]
    public async Task Default_Saga_DoesNotIncludeDocumentSessionParameter()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).DoesNotContain("IDocumentSession");
    }

    /// <summary>
    /// Verifies that default mode uses Reducer pattern.
    /// </summary>
    [Test]
    public async Task Default_Saga_UsesReducerPattern()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var sagaSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderSaga.g.cs");

        await Assert.That(sagaSource).Contains("Reduce(State, evt.UpdatedState)");
        await Assert.That(sagaSource).DoesNotContain("session.Events.Append");
        await Assert.That(sagaSource).DoesNotContain("State.ApplyEvent");
    }

    /// <summary>
    /// Verifies that default mode does NOT include snapshot configuration.
    /// </summary>
    [Test]
    public async Task Default_Extensions_DoesNotIncludeSnapshotConfiguration()
    {
        var result = GeneratorTestHelper.RunGenerator(SourceTexts.LinearWorkflow);
        var extSource = GeneratorTestHelper.GetGeneratedSource(result, "ProcessOrderExtensions.g.cs");

        await Assert.That(extSource).DoesNotContain("Snapshot<");
        await Assert.That(extSource).DoesNotContain("using Marten;");
    }

    /// <summary>
    /// Verifies that event-sourced extensions emit compilable periodic snapshot checkpointing
    /// configuration and checkpoint-windowed replay helpers while preserving the parameterless registration signature.
    /// </summary>
    [Test]
    public async Task EventSourced_Extensions_EmitsPeriodicSnapshotCheckpointingAndReplayHelpers()
    {
        const string compilableEventSourcedWorkflow = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Strategos.Abstractions;
            using Strategos.Agents.Abstractions;
            using Strategos.Attributes;
            using Strategos.Steps;
            using Strategos.Steps.Declarations;

            namespace ValidatedEventSourcedSnapshotSuite;

            public sealed record SnapshotOrderState : IEventSourcedState<SnapshotOrderState>
            {
                public Guid Id { get; init; }
                public Guid WorkflowId { get; init; }
                public int StepCount { get; init; }

                public SnapshotOrderState ApplyEvent(IProgressEvent evt) =>
                    this with { StepCount = StepCount + 1 };
            }

            public sealed class ValidateSnapshotStep : IWorkflowStep<SnapshotOrderState>
            {
                public Task<StepResult<SnapshotOrderState>> ExecuteAsync(
                    SnapshotOrderState state,
                    StepContext context,
                    CancellationToken ct) =>
                    Task.FromResult(StepResult<SnapshotOrderState>.FromState(state with { StepCount = state.StepCount + 1 }));
            }

            public sealed class CompleteSnapshotStep : IWorkflowStep<SnapshotOrderState>
            {
                public Task<StepResult<SnapshotOrderState>> ExecuteAsync(
                    SnapshotOrderState state,
                    StepContext context,
                    CancellationToken ct) =>
                    Task.FromResult(StepResult<SnapshotOrderState>.FromState(state with { StepCount = state.StepCount + 1 }));
            }

            [Workflow("snapshot-order-flow", Persistence = PersistenceMode.EventSourced)]
            public static partial class SnapshotOrderFlowWorkflowDefinition
            {
                public static StepPlan<SnapshotOrderState> Plan { get; } = new()
                {
                    Steps =
                    [
                        new RunStep<SnapshotOrderState, ValidateSnapshotStep>(),
                        new RunStep<SnapshotOrderState, CompleteSnapshotStep>(),
                    ],
                };
            }
            """;

        var result = GeneratorTestHelper.RunGeneratorWithValidInput(compilableEventSourcedWorkflow);
        var extSource = GeneratorTestHelper.GetGeneratedSource(result, "SnapshotOrderFlowExtensions.g.cs");

        await Assert.That(extSource).Contains("public const int DefaultSnapshotCheckpointInterval = 64;");
        await Assert.That(extSource).Contains("int snapshotCheckpointInterval,");
        await Assert.That(extSource).Contains("asyncOptions.BatchSize = snapshotCheckpointInterval;");
        await Assert.That(extSource).Contains("public static bool ShouldCheckpointSnapshot(");
        await Assert.That(extSource).Contains("public static SnapshotOrderState ReplayFromCheckpoint<TEvent>(");
        await Assert.That(extSource).Contains("public static async Task<SnapshotOrderState> RehydrateFromCheckpointAsync(");
    }

    /// <summary>
    /// Verifies that value-type <c>struct</c> implementations of <c>IEventSourcedState&lt;TState&gt;</c>
    /// execute <c>ReplayFromCheckpoint</c> with zero boxing allocations and that <c>RehydrateFromCheckpointAsync</c>
    /// rejects both negative versions and <see cref="long.MaxValue"/> with <see cref="ArgumentOutOfRangeException"/>.
    /// </summary>
    [Test]
    public async Task EventSourced_ValueStructState_CheckpointReplayAvoidsBoxingAndGuardsMaxVersionOverflow()
    {
        var structModel = new Strategos.Generators.Models.WorkflowModel(
            WorkflowName: "struct-snapshot-flow",
            PascalName: "StructSnapshotFlow",
            Namespace: "ValueStructEventSourcedSuite",
            StepNames: ["AdvanceStructStep"],
            StateTypeName: "StructSnapshotState",
            PersistenceMode: Strategos.Generators.Models.PersistenceMode.EventSourced);

        var emittedExtensionsSource = Strategos.Generators.Emitters.ExtensionsEmitter.Emit(structModel);
        await Assert.That(emittedExtensionsSource).Contains("ThrowIfNullState(checkpointState, nameof(checkpointState));");
        await Assert.That(emittedExtensionsSource).DoesNotContain("ArgumentNullException.ThrowIfNull(checkpointState");

        const string structHarnessSource = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Marten;
            using Strategos.Abstractions;
            using Strategos.Agents.Abstractions;

            namespace ValueStructEventSourcedSuite;

            public sealed class AdvanceStructStep;

            public sealed class AdvanceStructStepHandler;

            public sealed class StructSnapshotFlowSaga;

            public static class StructSnapshotFlowWorkflowDefinition
            {
                public static int Definition => 0;
            }

            public readonly record struct StructSnapshotState : IEventSourcedState<StructSnapshotState>
            {
                public Guid Id { get; init; }
                public Guid WorkflowId { get; init; }
                public int StepCount { get; init; }

                public StructSnapshotState ApplyEvent(IProgressEvent evt) =>
                    this with { StepCount = StepCount + 1 };
            }

            public static class StructSnapshotRuntimeProbe
            {
                private static readonly Func<StructSnapshotState, int, StructSnapshotState> FoldDelta =
                    static (state, delta) => state with { StepCount = state.StepCount + delta };

                private static readonly Func<StructSnapshotState, object, StructSnapshotState> FoldObject =
                    static (state, _) => state;

                public static async Task<string> ExerciseAsync(IQuerySession dummySession)
                {
                    var stream = new[] { 1, 2, 3, 4, 5, 6 };
                    var seed = new StructSnapshotState { Id = Guid.NewGuid(), WorkflowId = Guid.NewGuid(), StepCount = 10 };

                    for (var w = 0; w < 32; w++)
                    {
                        _ = StructSnapshotFlowWorkflowExtensions.ReplayFromCheckpoint<int>(seed, 4, stream, FoldDelta);
                    }

                    var allocBefore = GC.GetAllocatedBytesForCurrentThread();
                    var replayed = StructSnapshotFlowWorkflowExtensions.ReplayFromCheckpoint<int>(seed, 4, stream, FoldDelta);
                    var allocDelta = GC.GetAllocatedBytesForCurrentThread() - allocBefore;
                    if (replayed.StepCount != 21)
                    {
                        return $"unexpected-step-count:{replayed.StepCount}";
                    }

                    if (allocDelta != 0)
                    {
                        return $"struct-boxed:{allocDelta}";
                    }

                    var rejectedNegative = false;
                    try
                    {
                        await StructSnapshotFlowWorkflowExtensions.RehydrateFromCheckpointAsync(
                            dummySession,
                            seed.WorkflowId,
                            seed,
                            -1L,
                            FoldObject).ConfigureAwait(false);
                    }
                    catch (ArgumentOutOfRangeException)
                    {
                        rejectedNegative = true;
                    }

                    var rejectedMaxLong = false;
                    try
                    {
                        await StructSnapshotFlowWorkflowExtensions.RehydrateFromCheckpointAsync(
                            dummySession,
                            seed.WorkflowId,
                            seed,
                            long.MaxValue,
                            FoldObject).ConfigureAwait(false);
                    }
                    catch (ArgumentOutOfRangeException)
                    {
                        rejectedMaxLong = true;
                    }

                    return rejectedNegative && rejectedMaxLong ? "ok" : $"range-guards:{rejectedNegative},{rejectedMaxLong}";
                }
            }
            """;

        var compilation = CSharpCompilation.Create(
            assemblyName: "StructSnapshotRuntimeSuite_" + Guid.NewGuid().ToString("N"),
            syntaxTrees:
            [
                CSharpSyntaxTree.ParseText(structHarnessSource),
                CSharpSyntaxTree.ParseText(emittedExtensionsSource),
            ],
            references: GeneratorTestHelper.GetCompileGraphReferences(),
            options: new CSharpCompilationOptions(
                OutputKind.DynamicallyLinkedLibrary,
                optimizationLevel: OptimizationLevel.Release));

        using var peStream = new System.IO.MemoryStream();
        var emitResult = compilation.Emit(peStream);
        if (!emitResult.Success)
        {
            var msg = string.Join(" | ", emitResult.Diagnostics.Where(static d => d.Severity == DiagnosticSeverity.Error));
            throw new InvalidOperationException("Struct event-sourced emit failed: " + msg);
        }

        var assembly = System.Reflection.Assembly.Load(peStream.ToArray());
        var probe = assembly.GetType("ValueStructEventSourcedSuite.StructSnapshotRuntimeProbe", throwOnError: true)!;
        var dummySession = NSubstitute.Substitute.For<Marten.IQuerySession>();
        var task = (Task<string>)probe.GetMethod("ExerciseAsync")!.Invoke(null, [dummySession])!;
        var outcome = await task;

        await Assert.That(outcome).IsEqualTo("ok");
    }
}
