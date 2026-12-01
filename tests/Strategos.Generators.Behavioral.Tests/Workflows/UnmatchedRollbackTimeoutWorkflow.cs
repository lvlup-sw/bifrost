// -----------------------------------------------------------------------
// <copyright file="UnmatchedRollbackTimeoutWorkflow.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Concurrent;

using Strategos.Abstractions;
using Strategos.Attributes;
using Strategos.Builders;
using Strategos.Definitions;
using Strategos.Generators.Behavioral.Tests.Infrastructure;
using Strategos.Ontology;
using Strategos.Ontology.Builder;
using Strategos.Steps;

namespace Strategos.Generators.Behavioral.Tests.Workflows;

/// <summary>Coordinates one in-flight step so a test can publish while it is running.</summary>
public static class UnmatchedRollbackGate
{
    private static readonly ConcurrentDictionary<string, TaskCompletionSource<bool>> Holds = new();

    /// <summary>Arms a hold for one workflow step. The step waits until <see cref="Release"/>.</summary>
    /// <param name="workflowId">The workflow identity.</param>
    /// <param name="stepName">The step that should wait.</param>
    public static void Arm(Guid workflowId, string stepName)
    {
        _ = Holds.TryAdd(Key(workflowId, stepName), NewHold());
    }

    /// <summary>Waits when this step was armed, and returns immediately otherwise.</summary>
    /// <param name="workflowId">The workflow identity.</param>
    /// <param name="stepName">The step that is executing.</param>
    /// <param name="cancellationToken">Cancels the wait when the host shuts down.</param>
    /// <returns>A task that completes when the hold is released or was never armed.</returns>
    public static async Task WaitIfArmedAsync(
        Guid workflowId,
        string stepName,
        CancellationToken cancellationToken)
    {
        if (!Holds.TryGetValue(Key(workflowId, stepName), out var hold))
        {
            return;
        }

        await hold.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Releases one armed step.</summary>
    /// <param name="workflowId">The workflow identity.</param>
    /// <param name="stepName">The step to release.</param>
    public static void Release(Guid workflowId, string stepName)
    {
        if (Holds.TryGetValue(Key(workflowId, stepName), out var hold))
        {
            _ = hold.TrySetResult(true);
        }
    }

    /// <summary>Releases every hold so a shutting-down host cannot stay blocked.</summary>
    public static void ReleaseAll()
    {
        foreach (var hold in Holds.Values)
        {
            _ = hold.TrySetResult(true);
        }

        Holds.Clear();
    }

    private static TaskCompletionSource<bool> NewHold() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static string Key(Guid workflowId, string stepName) =>
        workflowId.ToString("N") + ":" + stepName;

    /// <summary>Builds an invocation-log key that cannot collide across workflows.</summary>
    /// <param name="stepName">The step name.</param>
    /// <param name="workflowId">The workflow identity.</param>
    /// <returns>The log key.</returns>
    public static string Invocation(string stepName, Guid workflowId) =>
        stepName + ":" + workflowId.ToString("N");
}

/// <summary>Selects workflows whose middle step must fail and enter rollback.</summary>
public static class UnmatchedRollbackFailures
{
    private static readonly ConcurrentDictionary<Guid, byte> Failing = new();

    /// <summary>Marks a workflow whose middle step throws.</summary>
    /// <param name="workflowId">The workflow identity.</param>
    public static void Arm(Guid workflowId) => Failing.TryAdd(workflowId, 0);

    /// <summary>Gets whether the middle step of this workflow throws.</summary>
    /// <param name="workflowId">The workflow identity.</param>
    /// <returns><see langword="true"/> when the step must fail.</returns>
    public static bool IsArmed(Guid workflowId) => Failing.ContainsKey(workflowId);

    /// <summary>Clears every armed failure.</summary>
    public static void Clear() => Failing.Clear();
}

/// <summary>Ontology subject for the unmatched rollback-timeout proof.</summary>
public sealed class UnmatchedRollbackOrder
{
    /// <summary>Gets or sets the logical stage used by the action contracts.</summary>
    public int Stage { get; set; }
}

/// <summary>Closed action catalog for the unmatched rollback-timeout proof.</summary>
public sealed class UnmatchedRollbackOntology : DomainOntology
{
    /// <inheritdoc />
    public override string DomainName => "unmatched-rollback-timeout";

    /// <inheritdoc />
    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<UnmatchedRollbackOrder>("Order", obj =>
        {
            obj.Action("program")
                .Requires(order => order.Stage == 0)
                .Ensures(order => order.Stage == 3)
                .Modifies(order => order.Stage)
                .BoundToWorkflow("unmatched-rollback-timeout-proof");
            obj.Action("a")
                .Requires(order => order.Stage == 0)
                .Ensures(order => order.Stage == 1)
                .Modifies(order => order.Stage);
            obj.Action("undo-a")
                .Requires(order => order.Stage == 1)
                .Ensures(order => order.Stage == 0)
                .Modifies(order => order.Stage);
            obj.Action("b")
                .Requires(order => order.Stage == 1)
                .Ensures(order => order.Stage == 2)
                .Modifies(order => order.Stage);
            obj.Action("undo-b")
                .Requires(order => order.Stage == 2)
                .Ensures(order => order.Stage == 1)
                .Modifies(order => order.Stage);
            obj.Action("c")
                .Requires(order => order.Stage == 2)
                .Ensures(order => order.Stage == 3)
                .Modifies(order => order.Stage);
            obj.Action("undo-c")
                .Requires(order => order.Stage == 3)
                .Ensures(order => order.Stage == 2)
                .Modifies(order => order.Stage);
        });
    }
}

/// <summary>Immutable state for the unmatched rollback-timeout proof.</summary>
[WorkflowState]
public sealed record UnmatchedRollbackState : IWorkflowState
{
    /// <summary>Gets the workflow identity.</summary>
    public Guid WorkflowId { get; init; }

    /// <summary>Gets the state-machine stage folded by generated saga handlers.</summary>
    public int Stage { get; init; }
}

/// <summary>First forward step. Tests can hold it before it completes.</summary>
public sealed class GateForwardStep(WorkflowInvocationLog log) : IWorkflowStep<UnmatchedRollbackState>
{
    /// <inheritdoc />
    public async Task<StepResult<UnmatchedRollbackState>> ExecuteAsync(
        UnmatchedRollbackState state,
        StepContext context,
        CancellationToken cancellationToken)
    {
        log.Record(UnmatchedRollbackGate.Invocation(nameof(GateForwardStep), state.WorkflowId));
        await UnmatchedRollbackGate.WaitIfArmedAsync(state.WorkflowId, nameof(GateForwardStep), cancellationToken)
            .ConfigureAwait(false);
        log.Record(UnmatchedRollbackGate.Invocation(nameof(GateForwardStep), state.WorkflowId) + ":resumed");
        return StepResult<UnmatchedRollbackState>.FromState(state with { Stage = 1 });
    }
}

/// <summary>Second forward step. Tests can make it throw before it completes.</summary>
public sealed class MaybeFailForwardStep(WorkflowInvocationLog log) : IWorkflowStep<UnmatchedRollbackState>
{
    /// <inheritdoc />
    public async Task<StepResult<UnmatchedRollbackState>> ExecuteAsync(
        UnmatchedRollbackState state,
        StepContext context,
        CancellationToken cancellationToken)
    {
        log.Record(UnmatchedRollbackGate.Invocation(nameof(MaybeFailForwardStep), state.WorkflowId));
        await UnmatchedRollbackGate.WaitIfArmedAsync(
                state.WorkflowId,
                nameof(MaybeFailForwardStep),
                cancellationToken)
            .ConfigureAwait(false);
        if (UnmatchedRollbackFailures.IsArmed(state.WorkflowId))
        {
            throw new CompensatedStepException("Middle step fails so a typed inverse starts.");
        }

        log.Record(UnmatchedRollbackGate.Invocation(nameof(MaybeFailForwardStep), state.WorkflowId) + ":resumed");
        return StepResult<UnmatchedRollbackState>.FromState(state with { Stage = 2 });
    }
}

/// <summary>Terminal forward step. Its execution is the proof the workflow advanced.</summary>
public sealed class ObserveForwardStep(WorkflowInvocationLog log) : IWorkflowStep<UnmatchedRollbackState>
{
    /// <inheritdoc />
    public async Task<StepResult<UnmatchedRollbackState>> ExecuteAsync(
        UnmatchedRollbackState state,
        StepContext context,
        CancellationToken cancellationToken)
    {
        log.Record(UnmatchedRollbackGate.Invocation(nameof(ObserveForwardStep), state.WorkflowId));
        await UnmatchedRollbackGate.WaitIfArmedAsync(
                state.WorkflowId,
                nameof(ObserveForwardStep),
                cancellationToken)
            .ConfigureAwait(false);
        log.Record(UnmatchedRollbackGate.Invocation(nameof(ObserveForwardStep), state.WorkflowId) + ":resumed");
        return StepResult<UnmatchedRollbackState>.FromState(state with { Stage = 3 });
    }
}

/// <summary>Inverse of the first forward step. Tests can hold it while it is in progress.</summary>
public sealed class UndoGateStep(WorkflowInvocationLog log) : IWorkflowStep<UnmatchedRollbackState>
{
    /// <inheritdoc />
    public async Task<StepResult<UnmatchedRollbackState>> ExecuteAsync(
        UnmatchedRollbackState state,
        StepContext context,
        CancellationToken cancellationToken)
    {
        log.Record(UnmatchedRollbackGate.Invocation(nameof(UndoGateStep), state.WorkflowId));
        await UnmatchedRollbackGate.WaitIfArmedAsync(state.WorkflowId, nameof(UndoGateStep), cancellationToken)
            .ConfigureAwait(false);
        log.Record(UnmatchedRollbackGate.Invocation(nameof(UndoGateStep), state.WorkflowId) + ":resumed");
        return StepResult<UnmatchedRollbackState>.FromState(state with { Stage = 0 });
    }
}

/// <summary>Inverse of the middle forward step.</summary>
public sealed class UndoMaybeFailStep(WorkflowInvocationLog log) : IWorkflowStep<UnmatchedRollbackState>
{
    /// <inheritdoc />
    public Task<StepResult<UnmatchedRollbackState>> ExecuteAsync(
        UnmatchedRollbackState state,
        StepContext context,
        CancellationToken cancellationToken)
    {
        log.Record(UnmatchedRollbackGate.Invocation(nameof(UndoMaybeFailStep), state.WorkflowId));
        return Task.FromResult(StepResult<UnmatchedRollbackState>.FromState(state with { Stage = 1 }));
    }
}

/// <summary>Inverse of the terminal forward step.</summary>
public sealed class UndoObserveStep(WorkflowInvocationLog log) : IWorkflowStep<UnmatchedRollbackState>
{
    /// <inheritdoc />
    public Task<StepResult<UnmatchedRollbackState>> ExecuteAsync(
        UnmatchedRollbackState state,
        StepContext context,
        CancellationToken cancellationToken)
    {
        log.Record(UnmatchedRollbackGate.Invocation(nameof(UndoObserveStep), state.WorkflowId));
        return Task.FromResult(StepResult<UnmatchedRollbackState>.FromState(state with { Stage = 2 }));
    }
}

/// <summary>Typed compensation workflow used to publish rollback messages at a live saga.</summary>
[Workflow("unmatched-rollback-timeout-proof")]
public static partial class UnmatchedRollbackTimeoutProofWorkflowDefinition
{
    /// <summary>Gets the closed typed workflow definition.</summary>
    public static WorkflowDefinition<UnmatchedRollbackState> Definition =>
        Workflow<UnmatchedRollbackState>
            .Create("unmatched-rollback-timeout-proof")
            .StartWith<GateForwardStep>(step => step
                .Performs(new WorkflowActionReference(
                    "unmatched-rollback-timeout", "Order", "a"))
                .Compensate<UndoGateStep>(new WorkflowActionReference(
                    "unmatched-rollback-timeout", "Order", "undo-a")))
            .Then<MaybeFailForwardStep>(step => step
                .Performs(new WorkflowActionReference(
                    "unmatched-rollback-timeout", "Order", "b"))
                .Compensate<UndoMaybeFailStep>(new WorkflowActionReference(
                    "unmatched-rollback-timeout", "Order", "undo-b")))
            .Finally<ObserveForwardStep>(step => step
                .Performs(new WorkflowActionReference(
                    "unmatched-rollback-timeout", "Order", "c"))
                .Compensate<UndoObserveStep>(new WorkflowActionReference(
                    "unmatched-rollback-timeout", "Order", "undo-c")));
}
