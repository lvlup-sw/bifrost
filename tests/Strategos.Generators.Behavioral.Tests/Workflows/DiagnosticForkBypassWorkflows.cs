// -----------------------------------------------------------------------
// <copyright file="DiagnosticForkBypassWorkflows.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Abstractions;
using Strategos.Agents.Abstractions;
using Strategos.Attributes;
using Strategos.Builders;
using Strategos.Definitions;
using Strategos.Generators.Behavioral.Tests.Infrastructure;
using Strategos.Steps;

using ForkTrigger = Strategos.Contracts.Generated.ForkTrigger;

namespace Strategos.Generators.Behavioral.Tests.Workflows;

/// <summary>
/// Event-sourced state for the two-edge diagnostic-fork bypass fixture.
/// </summary>
public sealed record SplitForkState : IEventSourcedState<SplitForkState>
{
    /// <summary>Gets the Marten aggregate identity.</summary>
    public Guid Id { get; init; }

    /// <inheritdoc />
    public Guid WorkflowId { get; init; }

    /// <summary>Fold for the first anchor completion. Other events are tolerated by the inline projection.</summary>
    /// <param name="evt">The anchor completion event.</param>
    /// <returns>State carrying the stream identity.</returns>
    public SplitForkState Apply(SplitAnchorACompleted evt)
    {
        ArgumentNullException.ThrowIfNull(evt);
        return this with { Id = evt.WorkflowId, WorkflowId = evt.WorkflowId };
    }

    /// <inheritdoc />
    public SplitForkState ApplyEvent(IProgressEvent evt)
    {
        ArgumentNullException.ThrowIfNull(evt);
        return this;
    }
}

/// <summary>First anchor step of the two-edge fixture.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class SplitAnchorA(WorkflowInvocationLog log) : IWorkflowStep<SplitForkState>
{
    /// <inheritdoc />
    public Task<StepResult<SplitForkState>> ExecuteAsync(
        SplitForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(SplitAnchorA));
        return Task.FromResult(StepResult<SplitForkState>.FromState(state));
    }
}

/// <summary>Compensated seed for the first diagnostic-fork edge.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class SplitSeedA(WorkflowInvocationLog log) : IWorkflowStep<SplitForkState>
{
    /// <inheritdoc />
    public Task<StepResult<SplitForkState>> ExecuteAsync(
        SplitForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(SplitSeedA));
        return Task.FromResult(StepResult<SplitForkState>.FromState(state));
    }
}

/// <summary>Rollback step seeded by the first diagnostic-fork edge.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class SplitRollbackA(WorkflowInvocationLog log) : IWorkflowStep<SplitForkState>
{
    /// <inheritdoc />
    public Task<StepResult<SplitForkState>> ExecuteAsync(
        SplitForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(SplitRollbackA));
        return Task.FromResult(StepResult<SplitForkState>.FromState(state));
    }
}

/// <summary>Second anchor step of the two-edge fixture.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class SplitAnchorB(WorkflowInvocationLog log) : IWorkflowStep<SplitForkState>
{
    /// <inheritdoc />
    public Task<StepResult<SplitForkState>> ExecuteAsync(
        SplitForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(SplitAnchorB));
        return Task.FromResult(StepResult<SplitForkState>.FromState(state));
    }
}

/// <summary>Compensated seed for the second diagnostic-fork edge.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class SplitSeedB(WorkflowInvocationLog log) : IWorkflowStep<SplitForkState>
{
    /// <inheritdoc />
    public Task<StepResult<SplitForkState>> ExecuteAsync(
        SplitForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(SplitSeedB));
        return Task.FromResult(StepResult<SplitForkState>.FromState(state));
    }
}

/// <summary>Rollback step seeded by the second diagnostic-fork edge.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class SplitRollbackB(WorkflowInvocationLog log) : IWorkflowStep<SplitForkState>
{
    /// <inheritdoc />
    public Task<StepResult<SplitForkState>> ExecuteAsync(
        SplitForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(SplitRollbackB));
        return Task.FromResult(StepResult<SplitForkState>.FromState(state));
    }
}

/// <summary>Terminal step that is not a declared fork anchor.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class SplitSettle(WorkflowInvocationLog log) : IWorkflowStep<SplitForkState>
{
    /// <inheritdoc />
    public Task<StepResult<SplitForkState>> ExecuteAsync(
        SplitForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(SplitSettle));
        return Task.FromResult(StepResult<SplitForkState>.FromState(state));
    }
}

/// <summary>
/// Two diagnostic-fork edges with distinct anchors, triggers, and compensation seeds.
/// A command that names one edge must not run the other edge's rollback.
/// </summary>
[Workflow("split-fork-proof", Persistence = PersistenceMode.EventSourced)]
public static partial class SplitForkProofWorkflowDefinition
{
    /// <summary>Gets the two-edge diagnostic-fork definition.</summary>
    public static WorkflowDefinition<SplitForkState> Definition => Workflow<SplitForkState>
        .Create("split-fork-proof")
        .StartWith<SplitAnchorA>()
        .Then<SplitSeedA>(step => step.Compensate<SplitRollbackA>())
        .Then<SplitAnchorB>()
        .Then<SplitSeedB>(step => step.Compensate<SplitRollbackB>())
        .AllowDiagnosticFork(fork => fork
            .Anchor("SplitAnchorA")
            .PermitTrigger(ForkTrigger.RatificationFailure, "provisionalStampEventId", "taints")
            .WithCompensationSeed("SplitSeedA")
            .MaxForks(2))
        .AllowDiagnosticFork(fork => fork
            .Anchor("SplitAnchorB")
            .PermitTrigger(ForkTrigger.OperatorExplicit, "operatorId")
            .WithCompensationSeed("SplitSeedB")
            .MaxForks(1))
        .Finally<SplitSettle>();
}

/// <summary>Event-sourced state for the OnFailure diagnostic-fork fixture.</summary>
public sealed record FailureForkState : IEventSourcedState<FailureForkState>
{
    /// <summary>Gets the Marten aggregate identity.</summary>
    public Guid Id { get; init; }

    /// <inheritdoc />
    public Guid WorkflowId { get; init; }

    /// <summary>Fold for the anchor completion.</summary>
    /// <param name="evt">The anchor completion event.</param>
    /// <returns>State carrying the stream identity.</returns>
    public FailureForkState Apply(FailAnchorCompleted evt)
    {
        ArgumentNullException.ThrowIfNull(evt);
        return this with { Id = evt.WorkflowId, WorkflowId = evt.WorkflowId };
    }

    /// <inheritdoc />
    public FailureForkState ApplyEvent(IProgressEvent evt)
    {
        ArgumentNullException.ThrowIfNull(evt);
        return this;
    }
}

/// <summary>Anchor step for the OnFailure diagnostic-fork fixture.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class FailAnchor(WorkflowInvocationLog log) : IWorkflowStep<FailureForkState>
{
    /// <inheritdoc />
    public Task<StepResult<FailureForkState>> ExecuteAsync(
        FailureForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(FailAnchor));
        return Task.FromResult(StepResult<FailureForkState>.FromState(state));
    }
}

/// <summary>Middle step named as the diagnostic-fork compensation seed.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class FailSeed(WorkflowInvocationLog log) : IWorkflowStep<FailureForkState>
{
    /// <inheritdoc />
    public Task<StepResult<FailureForkState>> ExecuteAsync(
        FailureForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(FailSeed));
        return Task.FromResult(StepResult<FailureForkState>.FromState(state));
    }
}

/// <summary>Recovery step the OnFailure chain runs when a fork is admitted.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class FailRecover(WorkflowInvocationLog log) : IWorkflowStep<FailureForkState>
{
    /// <inheritdoc />
    public Task<StepResult<FailureForkState>> ExecuteAsync(
        FailureForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(FailRecover));
        return Task.FromResult(StepResult<FailureForkState>.FromState(state));
    }
}

/// <summary>Terminal step that is not a declared fork anchor.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class FailSettle(WorkflowInvocationLog log) : IWorkflowStep<FailureForkState>
{
    /// <inheritdoc />
    public Task<StepResult<FailureForkState>> ExecuteAsync(
        FailureForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(FailSettle));
        return Task.FromResult(StepResult<FailureForkState>.FromState(state));
    }
}

/// <summary>
/// Event-sourced workflow whose only recovery path is <c>OnFailure</c>.
/// Admitting a diagnostic fork yields the failure-trigger command.
/// </summary>
[Workflow("failure-fork-proof", Persistence = PersistenceMode.EventSourced)]
public static partial class FailureForkProofWorkflowDefinition
{
    /// <summary>Gets the OnFailure diagnostic-fork definition.</summary>
    public static WorkflowDefinition<FailureForkState> Definition => Workflow<FailureForkState>
        .Create("failure-fork-proof")
        .StartWith<FailAnchor>()
        .Then<FailSeed>()
        .OnFailure(failure => failure.Then<FailRecover>().Complete())
        .AllowDiagnosticFork(fork => fork
            .Anchor("FailAnchor")
            .PermitTrigger(ForkTrigger.RatificationFailure, "provisionalStampEventId", "taints")
            .WithCompensationSeed("FailSeed")
            .MaxForks(1))
        .Finally<FailSettle>();
}

/// <summary>Saga-document state for the document-mode compensation fixture.</summary>
[WorkflowState]
public sealed record DocForkState : IWorkflowState
{
    /// <inheritdoc />
    public Guid WorkflowId { get; init; }
}

/// <summary>Anchor step for the saga-document compensation fixture.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class DocAnchor(WorkflowInvocationLog log) : IWorkflowStep<DocForkState>
{
    /// <inheritdoc />
    public Task<StepResult<DocForkState>> ExecuteAsync(
        DocForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(DocAnchor));
        return Task.FromResult(StepResult<DocForkState>.FromState(state));
    }
}

/// <summary>Compensated seed for the saga-document compensation fixture.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class DocSeed(WorkflowInvocationLog log) : IWorkflowStep<DocForkState>
{
    /// <inheritdoc />
    public Task<StepResult<DocForkState>> ExecuteAsync(
        DocForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(DocSeed));
        return Task.FromResult(StepResult<DocForkState>.FromState(state));
    }
}

/// <summary>Rollback step for the saga-document compensation fixture.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class DocRollback(WorkflowInvocationLog log) : IWorkflowStep<DocForkState>
{
    /// <inheritdoc />
    public Task<StepResult<DocForkState>> ExecuteAsync(
        DocForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(DocRollback));
        return Task.FromResult(StepResult<DocForkState>.FromState(state));
    }
}

/// <summary>Terminal step that is not a declared fork anchor.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class DocSettle(WorkflowInvocationLog log) : IWorkflowStep<DocForkState>
{
    /// <inheritdoc />
    public Task<StepResult<DocForkState>> ExecuteAsync(
        DocForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(DocSettle));
        return Task.FromResult(StepResult<DocForkState>.FromState(state));
    }
}

/// <summary>Saga-document workflow with a legacy compensation diagnostic fork.</summary>
[Workflow("doc-fork-proof", Persistence = PersistenceMode.SagaDocument)]
public static partial class DocForkProofWorkflowDefinition
{
    /// <summary>Gets the saga-document diagnostic-fork definition.</summary>
    public static WorkflowDefinition<DocForkState> Definition => Workflow<DocForkState>
        .Create("doc-fork-proof")
        .StartWith<DocAnchor>()
        .Then<DocSeed>(step => step.Compensate<DocRollback>())
        .AllowDiagnosticFork(fork => fork
            .Anchor("DocAnchor")
            .PermitTrigger(ForkTrigger.OperatorExplicit, "operatorId")
            .WithCompensationSeed("DocSeed")
            .MaxForks(1))
        .Finally<DocSettle>();
}

/// <summary>Saga-document state for the document-mode OnFailure fixture.</summary>
[WorkflowState]
public sealed record DocFailureForkState : IWorkflowState
{
    /// <inheritdoc />
    public Guid WorkflowId { get; init; }
}

/// <summary>Anchor step for the saga-document OnFailure fixture.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class DocFailAnchor(WorkflowInvocationLog log) : IWorkflowStep<DocFailureForkState>
{
    /// <inheritdoc />
    public Task<StepResult<DocFailureForkState>> ExecuteAsync(
        DocFailureForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(DocFailAnchor));
        return Task.FromResult(StepResult<DocFailureForkState>.FromState(state));
    }
}

/// <summary>Seed step for the saga-document OnFailure fixture.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class DocFailSeed(WorkflowInvocationLog log) : IWorkflowStep<DocFailureForkState>
{
    /// <inheritdoc />
    public Task<StepResult<DocFailureForkState>> ExecuteAsync(
        DocFailureForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(DocFailSeed));
        return Task.FromResult(StepResult<DocFailureForkState>.FromState(state));
    }
}

/// <summary>Recovery step for the saga-document OnFailure fixture.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class DocFailRecover(WorkflowInvocationLog log) : IWorkflowStep<DocFailureForkState>
{
    /// <inheritdoc />
    public Task<StepResult<DocFailureForkState>> ExecuteAsync(
        DocFailureForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(DocFailRecover));
        return Task.FromResult(StepResult<DocFailureForkState>.FromState(state));
    }
}

/// <summary>Terminal step that is not a declared fork anchor.</summary>
/// <param name="log">The shared invocation log.</param>
public sealed class DocFailSettle(WorkflowInvocationLog log) : IWorkflowStep<DocFailureForkState>
{
    /// <inheritdoc />
    public Task<StepResult<DocFailureForkState>> ExecuteAsync(
        DocFailureForkState state, StepContext context, CancellationToken cancellationToken)
    {
        log.Record(nameof(DocFailSettle));
        return Task.FromResult(StepResult<DocFailureForkState>.FromState(state));
    }
}

/// <summary>Saga-document workflow whose recovery path is <c>OnFailure</c>.</summary>
[Workflow("doc-failure-fork-proof", Persistence = PersistenceMode.SagaDocument)]
public static partial class DocFailureForkProofWorkflowDefinition
{
    /// <summary>Gets the saga-document OnFailure diagnostic-fork definition.</summary>
    public static WorkflowDefinition<DocFailureForkState> Definition => Workflow<DocFailureForkState>
        .Create("doc-failure-fork-proof")
        .StartWith<DocFailAnchor>()
        .Then<DocFailSeed>()
        .OnFailure(failure => failure.Then<DocFailRecover>().Complete())
        .AllowDiagnosticFork(fork => fork
            .Anchor("DocFailAnchor")
            .PermitTrigger(ForkTrigger.GateContradiction, "leftGateId", "rightGateId")
            .WithCompensationSeed("DocFailSeed")
            .MaxForks(1))
        .Finally<DocFailSettle>();
}
