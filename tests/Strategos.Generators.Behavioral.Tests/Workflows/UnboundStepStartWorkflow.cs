// -----------------------------------------------------------------------
// <copyright file="UnboundStepStartWorkflow.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Abstractions;
using Strategos.Attributes;
using Strategos.Builders;
using Strategos.Definitions;
using Strategos.Generators.Behavioral.Tests.Infrastructure;
using Strategos.Models;
using Strategos.Ontology;
using Strategos.Ontology.Builder;
using Strategos.Steps;

namespace Strategos.Generators.Behavioral.Tests.Workflows;

/// <summary>
/// State for the unbound step-start fixtures. <see cref="AllowSpend"/> is the
/// validation predicate input: the passing validation workflow sets it, and the
/// validation-failure workflow leaves it false.
/// </summary>
[WorkflowState]
public sealed record UnboundStartState : IWorkflowState
{
    /// <summary>Gets the workflow identifier copied onto the saga.</summary>
    public Guid WorkflowId { get; init; }

    /// <summary>Gets how many steps have folded state.</summary>
    public int StepCount { get; init; }

    /// <summary>Gets whether a validation guard should pass.</summary>
    public bool AllowSpend { get; init; }
}

/// <summary>
/// Records one step execution under <c>{step}:{workflowId:N}</c> so two live
/// sagas can be told apart.
/// </summary>
internal static class UnboundStartLog
{
    /// <summary>Builds the invocation-log key for one saga's step.</summary>
    /// <param name="stepName">The step type name.</param>
    /// <param name="workflowId">The saga that executed it.</param>
    /// <returns>The log key.</returns>
    public static string Key(string stepName, Guid workflowId) =>
        $"{stepName}:{workflowId:N}";

    /// <summary>Records the step and returns the state with the counter advanced.</summary>
    /// <param name="log">The shared invocation log.</param>
    /// <param name="stepName">The step type name.</param>
    /// <param name="state">The state the worker received.</param>
    /// <returns>The updated state result.</returns>
    public static Task<StepResult<UnboundStartState>> Record(
        WorkflowInvocationLog log,
        string stepName,
        UnboundStartState state)
    {
        ArgumentNullException.ThrowIfNull(log);
        ArgumentNullException.ThrowIfNull(state);

        log.Record(Key(stepName, state.WorkflowId));
        return Task.FromResult(StepResult<UnboundStartState>.FromState(
            state with { StepCount = state.StepCount + 1 }));
    }
}

/// <summary>Entry step of the ordinary approval-gated workflow.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundOrdinaryPrepare(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundOrdinaryPrepare), state);
}

/// <summary>Side-effect step that sits after the ordinary approval checkpoint.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundOrdinarySpend(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundOrdinarySpend), state);
}

/// <summary>Terminal step after <see cref="UnboundOrdinarySpend"/>.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundOrdinaryRecord(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundOrdinaryRecord), state);
}

/// <summary>Approver for the ordinary unbound-start workflow. The broker never resumes it.</summary>
public sealed class UnboundOrdinaryApprover
{
}

/// <summary>
/// Parks <see cref="UnboundOrdinaryWorkflowDefinition"/> at its checkpoint.
/// </summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundOrdinaryApprovalBroker(WorkflowInvocationLog log)
{
    /// <summary>Records the request and stores a pending id without approving.</summary>
    /// <param name="requested">The generated approval request.</param>
    /// <returns>The set-pending command.</returns>
    public SetUnboundOrdinaryPendingApprovalCommand Handle(RequestUnboundOrdinaryApprovalEvent requested)
    {
        ArgumentNullException.ThrowIfNull(requested);
        log.Record(UnboundStartLog.Key(nameof(UnboundOrdinaryApprovalBroker), requested.WorkflowId));
        return new SetUnboundOrdinaryPendingApprovalCommand(
            requested.WorkflowId,
            requested.WorkflowId.ToString("N"));
    }
}

/// <summary>
/// Ordinary workflow: prepare, wait for approval, spend, record. The spend and
/// record steps use the standard start handler (no timeout, validation, or
/// typed compensation).
/// </summary>
[Workflow("unbound-ordinary")]
public static partial class UnboundOrdinaryWorkflowDefinition
{
    /// <summary>Gets the workflow definition.</summary>
    public static WorkflowDefinition<UnboundStartState> Definition =>
        Workflow<UnboundStartState>
            .Create("unbound-ordinary")
            .StartWith<UnboundOrdinaryPrepare>()
            .AwaitApproval<UnboundOrdinaryApprover>(approval => approval
                .WithContext("Spend waits for approval.")
                .WithOption("approve", "Approve", "Allow the spend.", isDefault: true))
            .Then<UnboundOrdinarySpend>()
            .Finally<UnboundOrdinaryRecord>();
}

/// <summary>Entry step of the validation-guarded workflow.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundValidatedPrepare(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundValidatedPrepare), state);
}

/// <summary>
/// Post-approval step whose start handler is the validation-guard shape. The
/// predicate passes when <see cref="UnboundStartState.AllowSpend"/> is true,
/// which is how the attack is started.
/// </summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundValidatedSpend(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundValidatedSpend), state);
}

/// <summary>Approver for the validation-guarded workflow.</summary>
public sealed class UnboundValidatedApprover
{
}

/// <summary>Parks the validation-guarded workflow without approving.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundValidatedApprovalBroker(WorkflowInvocationLog log)
{
    /// <summary>Records the request and stores a pending id.</summary>
    /// <param name="requested">The generated approval request.</param>
    /// <returns>The set-pending command.</returns>
    public SetUnboundValidatedPendingApprovalCommand Handle(RequestUnboundValidatedApprovalEvent requested)
    {
        ArgumentNullException.ThrowIfNull(requested);
        log.Record(UnboundStartLog.Key(nameof(UnboundValidatedApprovalBroker), requested.WorkflowId));
        return new SetUnboundValidatedPendingApprovalCommand(
            requested.WorkflowId,
            requested.WorkflowId.ToString("N"));
    }
}

/// <summary>
/// Approval, then a step declared with <c>ValidateState</c>, so its start
/// handler is the yield-based validation shape.
/// </summary>
[Workflow("unbound-validated")]
public static partial class UnboundValidatedWorkflowDefinition
{
    /// <summary>Gets the workflow definition.</summary>
    public static WorkflowDefinition<UnboundStartState> Definition =>
        Workflow<UnboundStartState>
            .Create("unbound-validated")
            .StartWith<UnboundValidatedPrepare>()
            .AwaitApproval<UnboundValidatedApprover>(approval => approval
                .WithContext("Validated spend waits for approval.")
                .WithOption("approve", "Approve", "Allow the spend.", isDefault: true))
            .Finally<UnboundValidatedSpend>(step => step
                .ValidateState(state => state.AllowSpend, "spend is not allowed"));
}

/// <summary>Entry step of the timeout workflow.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundTimedPrepare(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundTimedPrepare), state);
}

/// <summary>Post-approval step declared with a timeout, so its start handler cascades both the worker and the deadline.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundTimedSpend(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundTimedSpend), state);
}

/// <summary>Approver for the timeout workflow.</summary>
public sealed class UnboundTimedApprover
{
}

/// <summary>Parks the timeout workflow without approving.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundTimedApprovalBroker(WorkflowInvocationLog log)
{
    /// <summary>Records the request and stores a pending id.</summary>
    /// <param name="requested">The generated approval request.</param>
    /// <returns>The set-pending command.</returns>
    public SetUnboundTimedPendingApprovalCommand Handle(RequestUnboundTimedApprovalEvent requested)
    {
        ArgumentNullException.ThrowIfNull(requested);
        log.Record(UnboundStartLog.Key(nameof(UnboundTimedApprovalBroker), requested.WorkflowId));
        return new SetUnboundTimedPendingApprovalCommand(
            requested.WorkflowId,
            requested.WorkflowId.ToString("N"));
    }
}

/// <summary>
/// Approval, then a step declared with <c>WithTimeout</c>, so its start handler
/// is the timeout-cascading shape.
/// </summary>
[Workflow("unbound-timed")]
public static partial class UnboundTimedWorkflowDefinition
{
    /// <summary>Gets the workflow definition.</summary>
    public static WorkflowDefinition<UnboundStartState> Definition =>
        Workflow<UnboundStartState>
            .Create("unbound-timed")
            .StartWith<UnboundTimedPrepare>()
            .AwaitApproval<UnboundTimedApprover>(approval => approval
                .WithContext("Timed spend waits for approval.")
                .WithOption("approve", "Approve", "Allow the spend.", isDefault: true))
            .Finally<UnboundTimedSpend>(step => step
                .WithTimeout(TimeSpan.FromHours(1)));
}

/// <summary>Ontology subject for the typed-compensation start-handler fixture.</summary>
public sealed class UnboundBudget
{
    /// <summary>Gets or sets the stage the action contracts move.</summary>
    public int Stage { get; set; }
}

/// <summary>
/// Closed catalog that binds one action to <c>unbound-compensated</c> so the
/// generator accepts the typed rollback program.
/// </summary>
public sealed class UnboundCompensationOntology : DomainOntology
{
    /// <inheritdoc />
    public override string DomainName => "unbound";

    /// <inheritdoc />
    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<UnboundBudget>("Budget", budget =>
        {
            budget.Action("program")
                .Requires(item => item.Stage == 0)
                .Ensures(item => item.Stage == 2)
                .Modifies(item => item.Stage)
                .BoundToWorkflow("unbound-compensated");
            budget.Action("prepare")
                .Requires(item => item.Stage == 0)
                .Ensures(item => item.Stage == 1)
                .Modifies(item => item.Stage);
            budget.Action("undo-prepare")
                .Requires(item => item.Stage == 1)
                .Ensures(item => item.Stage == 0)
                .Modifies(item => item.Stage);
            budget.Action("spend")
                .Requires(item => item.Stage == 1)
                .Ensures(item => item.Stage == 2)
                .Modifies(item => item.Stage);
            budget.Action("undo-spend")
                .Requires(item => item.Stage == 2)
                .Ensures(item => item.Stage == 1)
                .Modifies(item => item.Stage);
        });
    }
}

/// <summary>Compensated entry step. Its action reference makes the program typed.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundCompensatedPrepare(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundCompensatedPrepare), state);
}

/// <summary>Inverse of <see cref="UnboundCompensatedPrepare"/>. The attack must not run it.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundCompensatedPrepareUndo(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundCompensatedPrepareUndo), state);
}

/// <summary>Post-approval step on a typed compensation program, so its start handler is the cascading shape.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundCompensatedSpend(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundCompensatedSpend), state);
}

/// <summary>Inverse of <see cref="UnboundCompensatedSpend"/>.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundCompensatedSpendUndo(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundCompensatedSpendUndo), state);
}

/// <summary>Approver for the typed-compensation workflow.</summary>
public sealed class UnboundCompensatedApprover
{
}

/// <summary>Parks the typed-compensation workflow without approving.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundCompensatedApprovalBroker(WorkflowInvocationLog log)
{
    /// <summary>Records the request and stores a pending id.</summary>
    /// <param name="requested">The generated approval request.</param>
    /// <returns>The set-pending command.</returns>
    public SetUnboundCompensatedPendingApprovalCommand Handle(RequestUnboundCompensatedApprovalEvent requested)
    {
        ArgumentNullException.ThrowIfNull(requested);
        log.Record(UnboundStartLog.Key(nameof(UnboundCompensatedApprovalBroker), requested.WorkflowId));
        return new SetUnboundCompensatedPendingApprovalCommand(
            requested.WorkflowId,
            requested.WorkflowId.ToString("N"));
    }
}

/// <summary>
/// Typed compensation on both forward steps. The later step's start handler
/// calls <c>ShouldIgnoreForwardStart</c>, which does not consult the phase.
/// </summary>
[Workflow("unbound-compensated")]
public static partial class UnboundCompensatedWorkflowDefinition
{
    /// <summary>Gets the workflow definition.</summary>
    public static WorkflowDefinition<UnboundStartState> Definition =>
        Workflow<UnboundStartState>
            .Create("unbound-compensated")
            .StartWith<UnboundCompensatedPrepare>(step => step
                .Performs(new WorkflowActionReference("unbound", "Budget", "prepare"))
                .Compensate<UnboundCompensatedPrepareUndo>(new WorkflowActionReference(
                    "unbound", "Budget", "undo-prepare")))
            .AwaitApproval<UnboundCompensatedApprover>(approval => approval
                .WithContext("Compensated spend waits for approval.")
                .WithOption("approve", "Approve", "Allow the spend.", isDefault: true))
            .Finally<UnboundCompensatedSpend>(step => step
                .Performs(new WorkflowActionReference("unbound", "Budget", "spend"))
                .Compensate<UnboundCompensatedSpendUndo>(new WorkflowActionReference(
                    "unbound", "Budget", "undo-spend")));
}

/// <summary>Entry step of the OnFailure workflow.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundFailurePrepare(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundFailurePrepare), state);
}

/// <summary>Terminal step of the OnFailure workflow.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundFailureRecord(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundFailureRecord), state);
}

/// <summary>Main-flow step after the failure workflow's approval.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundFailureSpend(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundFailureSpend), state);
}

/// <summary>OnFailure step. Publishing its start command while approval is pending is the attack.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundFailureNotify(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundFailureNotify), state);
}

/// <summary>Approver for the OnFailure workflow.</summary>
public sealed class UnboundFailureApprover
{
}

/// <summary>Parks the OnFailure workflow without approving.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundFailureApprovalBroker(WorkflowInvocationLog log)
{
    /// <summary>Records the request and stores a pending id.</summary>
    /// <param name="requested">The generated approval request.</param>
    /// <returns>The set-pending command.</returns>
    public SetUnboundFailurePendingApprovalCommand Handle(RequestUnboundFailureApprovalEvent requested)
    {
        ArgumentNullException.ThrowIfNull(requested);
        log.Record(UnboundStartLog.Key(nameof(UnboundFailureApprovalBroker), requested.WorkflowId));
        return new SetUnboundFailurePendingApprovalCommand(
            requested.WorkflowId,
            requested.WorkflowId.ToString("N"));
    }
}

/// <summary>
/// Approval plus a workflow-level OnFailure chain. The failure-step start
/// command is emitted by <c>SagaFailureHandlerComponentEmitter</c> and has the
/// same unbound transition.
/// </summary>
[Workflow("unbound-failure")]
public static partial class UnboundFailureWorkflowDefinition
{
    /// <summary>Gets the workflow definition.</summary>
    public static WorkflowDefinition<UnboundStartState> Definition =>
        Workflow<UnboundStartState>
            .Create("unbound-failure")
            .StartWith<UnboundFailurePrepare>()
            .AwaitApproval<UnboundFailureApprover>(approval => approval
                .WithContext("Failure-chain spend waits for approval.")
                .WithOption("approve", "Approve", "Allow the spend.", isDefault: true))
            .Then<UnboundFailureSpend>()
            .OnFailure(failure => failure
                .Then<UnboundFailureNotify>()
                .Complete())
            .Finally<UnboundFailureRecord>();
}

/// <summary>Entry step that completes, then the next start fails validation.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundInvalidPrepare(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundInvalidPrepare), state);
}

/// <summary>Step whose validation predicate fails, leaving the saga in <c>ValidationFailed</c>.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundInvalidGuarded(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundInvalidGuarded), state);
}

/// <summary>Ordinary step after the guarded one. Its start command is published while the saga is in <c>ValidationFailed</c>.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class UnboundInvalidSpend(WorkflowInvocationLog log) : IWorkflowStep<UnboundStartState>
{
    /// <inheritdoc />
    public Task<StepResult<UnboundStartState>> ExecuteAsync(
        UnboundStartState state,
        StepContext context,
        CancellationToken cancellationToken) =>
        UnboundStartLog.Record(log, nameof(UnboundInvalidSpend), state);
}

/// <summary>
/// No approval. The second step's validation fails and the saga stays in
/// <c>ValidationFailed</c>, which is the failure-phase case of the same missing
/// predecessor check.
/// </summary>
[Workflow("unbound-invalid")]
public static partial class UnboundInvalidWorkflowDefinition
{
    /// <summary>Gets the workflow definition.</summary>
    public static WorkflowDefinition<UnboundStartState> Definition =>
        Workflow<UnboundStartState>
            .Create("unbound-invalid")
            .StartWith<UnboundInvalidPrepare>()
            .Then<UnboundInvalidGuarded>(step => step
                .ValidateState(state => state.AllowSpend, "spend is not allowed"))
            .Finally<UnboundInvalidSpend>();
}
