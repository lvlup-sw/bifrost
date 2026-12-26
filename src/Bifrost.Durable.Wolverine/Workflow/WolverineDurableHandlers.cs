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

/// <summary>Wolverine <see cref="Envelope"/> adapter extensions for <see cref="WorkflowTransactions"/> and <see cref="DurableDispatcher"/>.</summary>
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
}
