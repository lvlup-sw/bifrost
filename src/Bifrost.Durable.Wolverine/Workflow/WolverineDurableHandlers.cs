// =============================================================================
// <copyright file="WolverineDurableHandlers.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Wolverine;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Wolverine;

namespace Bifrost.Durable.Workflow;

/// <summary>Receives one durable admission wake from a Wolverine PostgreSQL queue.</summary>
public static class DurableAdmissionHandler
{
    /// <summary>Runs one dispatcher transaction.</summary>
    public static Task Handle(
        DurableAdmissionMessage message,
        DurableDispatcher dispatcher,
        IMessageContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(dispatcher);
        return dispatcher.DispatchNextAsync(message, ToDurableEnvelope(context.Envelope), cancellationToken);
    }

    internal static DurableMessageEnvelope? ToDurableEnvelope(Envelope? envelope) =>
        envelope is null ? null : WolverineDurableServiceCollectionExtensions.CreateDurableEnvelope(envelope);
}

/// <summary>Receives a committed outcome notice from a Wolverine PostgreSQL queue.</summary>
public static class DurableOutcomeHandler
{
    /// <summary>Runs one coordinator continuation transaction.</summary>
    public static Task Handle(
        DurableOutcomeMessage message,
        DurableCoordinator coordinator,
        IMessageContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(coordinator);
        return coordinator.ResumeAsync(message.Notification, DurableAdmissionHandler.ToDurableEnvelope(context.Envelope), cancellationToken);
    }
}

/// <summary>Processes durable approval timeout wakes on the Wolverine coordinator outcome route.</summary>
public static class DurableApprovalTimeoutHandler
{
    /// <summary>Attempts the timeout within its owning PostgreSQL transaction.</summary>
    public static Task Handle(
        DurableApprovalTimeout message,
        DurableCoordinator coordinator,
        IMessageContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(coordinator);
        return coordinator.ExpireApprovalAsync(message, DurableAdmissionHandler.ToDurableEnvelope(context.Envelope), cancellationToken);
    }
}

/// <summary>Consumes a child completion through the Wolverine coordinator inbox.</summary>
public static class DurableChildOutcomeHandler
{
    /// <summary>Resumes the exact waiting parent cursor from its saved child receipt.</summary>
    public static Task Handle(
        DurableChildOutcomeMessage message,
        DurableCoordinator coordinator,
        IMessageContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(coordinator);
        return coordinator.ResumeChildAsync(message, DurableAdmissionHandler.ToDurableEnvelope(context.Envelope), cancellationToken);
    }
}

/// <summary>Processes durable signal timeout wakes on the Wolverine coordinator outcome queue.</summary>
public static class DurableSignalTimeoutHandler
{
    /// <summary>Attempts the signal timeout within its owning PostgreSQL transaction.</summary>
    public static Task Handle(
        DurableSignalTimeout message,
        DurableCoordinator coordinator,
        IMessageContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(coordinator);
        return coordinator.ExpireSignalAsync(message, DurableAdmissionHandler.ToDurableEnvelope(context.Envelope), cancellationToken);
    }
}

/// <summary>Processes durable sleep wakes on the Wolverine coordinator outcome queue.</summary>
public static class DurableSleepWakeHandler
{
    /// <summary>Completes the sleep cursor within its owning PostgreSQL transaction.</summary>
    public static Task Handle(
        DurableSleepWake message,
        DurableCoordinator coordinator,
        IMessageContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(coordinator);
        return coordinator.CompleteSleepAsync(message, DurableAdmissionHandler.ToDurableEnvelope(context.Envelope), cancellationToken);
    }
}

/// <summary>Wolverine <see cref="Envelope"/> adapter extensions for <see cref="WorkflowTransactions"/>, <see cref="DurableCoordinator"/>, and <see cref="DurableDispatcher"/>.</summary>
public static class WolverineEnvelopeExecutionExtensions
{
    /// <summary>Executes, commits and observes a single workflow transition consuming a Wolverine <see cref="Envelope"/>.</summary>
    public static Task<T> ExecuteAsync<T>(
        this WorkflowTransactions transactions,
        ExecutionTransaction step,
        Guid invocationId,
        Envelope? incoming,
        Func<WorkflowTransactionContext, CancellationToken, Task<T>> work,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transactions);
        return transactions.ExecuteAsync(step, invocationId, DurableAdmissionHandler.ToDurableEnvelope(incoming), work, cancellationToken);
    }

    /// <summary>Executes a workflow transition under an independently recoverable scope consuming a Wolverine <see cref="Envelope"/>.</summary>
    public static Task<T> ExecuteScopedAsync<T>(
        this WorkflowTransactions transactions,
        ExecutionTransaction step,
        Guid invocationId,
        Envelope? incoming,
        RecoveryScope? scope,
        Func<WorkflowTransactionContext, CancellationToken, Task<T>> work,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transactions);
        return transactions.ExecuteScopedAsync(step, invocationId, DurableAdmissionHandler.ToDurableEnvelope(incoming), scope, work, cancellationToken);
    }

    /// <summary>Stages a receipt link or durable deferral consuming a Wolverine <see cref="Envelope"/>.</summary>
    public static Task<AdmissionResult> AdmitAsync(
        this DurableDispatcher dispatcher,
        DurableAdmissionMessage message,
        Envelope? incoming,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dispatcher);
        return dispatcher.AdmitAsync(message, DurableAdmissionHandler.ToDurableEnvelope(incoming), cancellationToken);
    }

    /// <summary>Defers an admission while allocations are paused consuming a Wolverine <see cref="Envelope"/>.</summary>
    public static Task<AdmissionResult> DeferAdmissionAsync(
        this DurableDispatcher dispatcher,
        DurableAdmissionMessage message,
        TimeSpan retryDelay,
        Envelope? incoming,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dispatcher);
        return dispatcher.DeferAdmissionAsync(message, retryDelay, DurableAdmissionHandler.ToDurableEnvelope(incoming), cancellationToken);
    }

    /// <summary>Advances a linked visit from its committed outcome consuming a Wolverine <see cref="Envelope"/>.</summary>
    public static Task<ContinuationDecision> ResumeAsync(
        this DurableCoordinator coordinator,
        OutcomeNotification notice,
        Envelope? incoming,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(coordinator);
        return coordinator.ResumeAsync(notice, DurableAdmissionHandler.ToDurableEnvelope(incoming), cancellationToken);
    }

    /// <summary>Advances a waiting parent cursor from its child outcome consuming a Wolverine <see cref="Envelope"/>.</summary>
    public static Task<ContinuationDisposition> ResumeChildAsync(
        this DurableCoordinator coordinator,
        DurableChildOutcomeMessage message,
        Envelope? incoming,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(coordinator);
        return coordinator.ResumeChildAsync(message, DurableAdmissionHandler.ToDurableEnvelope(incoming), cancellationToken);
    }

    /// <summary>Expires an approval window consuming a Wolverine <see cref="Envelope"/>.</summary>
    public static Task<DurableApprovalResult> ExpireApprovalAsync(
        this DurableCoordinator coordinator,
        DurableApprovalTimeout message,
        Envelope? incoming,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(coordinator);
        return coordinator.ExpireApprovalAsync(message, DurableAdmissionHandler.ToDurableEnvelope(incoming), cancellationToken);
    }

    /// <summary>Advances a sleep cursor consuming a Wolverine <see cref="Envelope"/>.</summary>
    public static Task<DurableSleepResult> CompleteSleepAsync(
        this DurableCoordinator coordinator,
        DurableSleepWake message,
        Envelope? incoming,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(coordinator);
        return coordinator.CompleteSleepAsync(message, DurableAdmissionHandler.ToDurableEnvelope(incoming), cancellationToken);
    }

    /// <summary>Expires a signal wait cursor consuming a Wolverine <see cref="Envelope"/>.</summary>
    public static Task<DurableSignalTimeoutResult> ExpireSignalAsync(
        this DurableCoordinator coordinator,
        DurableSignalTimeout message,
        Envelope? incoming,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(coordinator);
        return coordinator.ExpireSignalAsync(message, DurableAdmissionHandler.ToDurableEnvelope(incoming), cancellationToken);
    }
}
