// =============================================================================
// <copyright file="WorkflowExecutionBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Abstractions;
using Strategos.Benchmarks.Fixtures;
using Strategos.Steps.Declarations;
using Strategos.Definitions;
using Strategos.Steps;

using BenchmarkDotNet.Attributes;

namespace Strategos.Benchmarks.Integration;

/// <summary>
/// Benchmarks for end-to-end workflow execution performance.
/// </summary>
/// <remarks>
/// <para>
/// Measures full workflow execution including:
/// <list type="bullet">
///   <item><description>Workflow definition creation and validation</description></item>
///   <item><description>Step execution through multiple phases</description></item>
///   <item><description>State propagation between steps</description></item>
///   <item><description>Budget constraint checking</description></item>
/// </list>
/// </para>
/// </remarks>
[MemoryDiagnoser]
public class WorkflowExecutionBenchmarks
{
    private WorkflowDefinition<BenchmarkWorkflowState> _simpleWorkflow = null!;
    private WorkflowDefinition<BenchmarkWorkflowState> _complexWorkflow = null!;
    private WorkflowDefinition<BenchmarkWorkflowState> _budgetWorkflow = null!;
    private BenchmarkWorkflowState _initialState = null!;

    // Simple 3-step workflow
    //
    // Complex 10-step workflow
    //
    // Workflow with budget constraints (same structure, tested with budget checking)

    /// <summary>
    /// Sets up test workflows and initial state before benchmarks run.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        _initialState = new BenchmarkWorkflowState { WorkflowId = Guid.NewGuid() };

        _simpleWorkflow = new StepPlan<BenchmarkWorkflowState>
        {
            Steps =
            [
                new RunStep<BenchmarkWorkflowState, NoOpStep>(),
                new RunStep<BenchmarkWorkflowState, NoOpStep> { InstanceName = "step2" },
                new RunStep<BenchmarkWorkflowState, NoOpStep>(),
            ],
        }.Compile("simple-workflow");

        _complexWorkflow = new StepPlan<BenchmarkWorkflowState>
        {
            Steps =
            [
                new RunStep<BenchmarkWorkflowState, IncrementStep>(),
                new RunStep<BenchmarkWorkflowState, IncrementStep> { InstanceName = "step2" },
                new RunStep<BenchmarkWorkflowState, IncrementStep> { InstanceName = "step3" },
                new RunStep<BenchmarkWorkflowState, IncrementStep> { InstanceName = "step4" },
                new RunStep<BenchmarkWorkflowState, IncrementStep> { InstanceName = "step5" },
                new RunStep<BenchmarkWorkflowState, IncrementStep> { InstanceName = "step6" },
                new RunStep<BenchmarkWorkflowState, IncrementStep> { InstanceName = "step7" },
                new RunStep<BenchmarkWorkflowState, IncrementStep> { InstanceName = "step8" },
                new RunStep<BenchmarkWorkflowState, IncrementStep> { InstanceName = "step9" },
                new RunStep<BenchmarkWorkflowState, IncrementStep>(),
            ],
        }.Compile("complex-workflow");

        _budgetWorkflow = new StepPlan<BenchmarkWorkflowState>
        {
            Steps =
            [
                new RunStep<BenchmarkWorkflowState, BudgetCheckStep>(),
                new RunStep<BenchmarkWorkflowState, BudgetCheckStep> { InstanceName = "step2" },
                new RunStep<BenchmarkWorkflowState, BudgetCheckStep> { InstanceName = "step3" },
                new RunStep<BenchmarkWorkflowState, BudgetCheckStep>(),
            ],
        }.Compile("budget-workflow");
    }

    // Execute each step in sequence

    /// <summary>
    /// Benchmarks execution of a minimal 3-step workflow.
    /// </summary>
    /// <returns>The final workflow state after all steps.</returns>
    [Benchmark(Baseline = true)]
    public async Task<BenchmarkWorkflowState> ExecuteWorkflow_Simple_3Steps()
    {
        var state = _initialState with { WorkflowId = Guid.NewGuid(), Counter = 0 };
        var context = StepContext.Create(state.WorkflowId, "benchmark", "execute");

        foreach (var step in _simpleWorkflow.Steps)
        {
            var stepInstance = new NoOpStep();
            var result = await stepInstance.ExecuteAsync(state, context, CancellationToken.None);
            state = result.UpdatedState;
        }

        return state;
    }

    // Execute each step in sequence

    /// <summary>
    /// Benchmarks execution of a 10-step workflow with state accumulation.
    /// </summary>
    /// <returns>The final workflow state after all steps.</returns>
    [Benchmark]
    public async Task<BenchmarkWorkflowState> ExecuteWorkflow_Complex_10Steps()
    {
        var state = _initialState with { WorkflowId = Guid.NewGuid(), Counter = 0 };
        var context = StepContext.Create(state.WorkflowId, "benchmark", "execute");

        foreach (var step in _complexWorkflow.Steps)
        {
            var stepInstance = new IncrementStep();
            var result = await stepInstance.ExecuteAsync(state, context, CancellationToken.None);
            state = result.UpdatedState;
        }

        return state;
    }

    // Execute each step with budget checking

    /// <summary>
    /// Benchmarks execution of a workflow with budget constraint checking.
    /// </summary>
    /// <returns>The final workflow state after all steps.</returns>
    [Benchmark]
    public async Task<BenchmarkWorkflowState> ExecuteWorkflow_WithBudget()
    {
        var state = _initialState with
        {
            WorkflowId = Guid.NewGuid(),
            Counter = 0,
            RemainingBudget = 1000.0,
        };
        var context = StepContext.Create(state.WorkflowId, "benchmark", "execute");

        foreach (var step in _budgetWorkflow.Steps)
        {
            var stepInstance = new BudgetCheckStep();
            var result = await stepInstance.ExecuteAsync(state, context, CancellationToken.None);
            state = result.UpdatedState;
        }

        return state;
    }
}

/// <summary>
/// Benchmark workflow state for testing.
/// </summary>
public sealed record BenchmarkWorkflowState : IWorkflowState
{
    /// <inheritdoc/>
    public required Guid WorkflowId { get; init; }

    /// <summary>
    /// Gets the counter value for state accumulation tests.
    /// </summary>
    public int Counter { get; init; }

    /// <summary>
    /// Gets the remaining budget for budget constraint tests.
    /// </summary>
    public double RemainingBudget { get; init; } = 1000.0;
}

/// <summary>
/// A no-operation step for baseline benchmarks.
/// </summary>
public sealed class NoOpStep : IWorkflowStep<BenchmarkWorkflowState>
{
    /// <inheritdoc/>
    public Task<StepResult<BenchmarkWorkflowState>> ExecuteAsync(
        BenchmarkWorkflowState state,
        StepContext context,
        CancellationToken cancellationToken)
    {
        return Task.FromResult(StepResult<BenchmarkWorkflowState>.FromState(state));
    }
}

/// <summary>
/// A step that increments a counter for state propagation tests.
/// </summary>
public sealed class IncrementStep : IWorkflowStep<BenchmarkWorkflowState>
{
    /// <inheritdoc/>
    public Task<StepResult<BenchmarkWorkflowState>> ExecuteAsync(
        BenchmarkWorkflowState state,
        StepContext context,
        CancellationToken cancellationToken)
    {
        var newState = state with { Counter = state.Counter + 1 };
        return Task.FromResult(StepResult<BenchmarkWorkflowState>.FromState(newState));
    }
}

/// <summary>
/// A step that checks and consumes budget for budget constraint tests.
/// </summary>
public sealed class BudgetCheckStep : IWorkflowStep<BenchmarkWorkflowState>
{
    private const double CostPerStep = 10.0;

    // Check budget before proceeding

    /// <inheritdoc/>
    public Task<StepResult<BenchmarkWorkflowState>> ExecuteAsync(
        BenchmarkWorkflowState state,
        StepContext context,
        CancellationToken cancellationToken)
    {
        if (state.RemainingBudget < CostPerStep)
        {
            return Task.FromResult(StepResult<BenchmarkWorkflowState>.FromState(state));
        }

        var newState = state with
        {
            Counter = state.Counter + 1,
            RemainingBudget = state.RemainingBudget - CostPerStep,
        };

        return Task.FromResult(StepResult<BenchmarkWorkflowState>.FromState(newState));
    }
}
