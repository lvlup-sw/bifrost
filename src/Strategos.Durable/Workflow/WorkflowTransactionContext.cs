// =============================================================================
// <copyright file="WorkflowTransactionContext.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Execution;
using Marten;
using Npgsql;
using Wolverine.Runtime;

namespace Strategos.Durable.Workflow;

/// <summary>The enlisted database operations and observation hooks within one workflow transaction.</summary>
public sealed class WorkflowTransactionContext
{
    private readonly ExecutionTransaction step;
    private readonly string invocationId;
    private readonly ITransactionObserver? observer;

    internal WorkflowTransactionContext(
        NpgsqlTransaction transaction,
        IDocumentSession documents,
        MessageContext outbox,
        ExecutionTransaction step,
        Guid invocationId,
        ITransactionObserver? observer)
    {
        this.Transaction = transaction;
        this.Documents = documents;
        this.Outbox = outbox;
        this.step = step;
        this.invocationId = invocationId.ToString("N");
        this.observer = observer;
    }

    /// <summary>The active PostgreSQL transaction for immediate Strategos writes.</summary>
    public NpgsqlTransaction Transaction { get; }

    /// <summary>The Marten session enlisted in the same transaction. The boundary saves queued documents.</summary>
    public IDocumentSession Documents { get; }

    /// <summary>The Wolverine context for staging messages on the same database transaction.</summary>
    /// <remarks>Publish and schedule durable routes. The transaction boundary owns flushing.</remarks>
    public MessageContext Outbox { get; }

    /// <summary>Lets the optional observer interrupt execution after staging a named write.</summary>
    /// <param name="name">The stable name of a staged write.</param>
    /// <param name="cancellationToken">Cancellation from the executing host.</param>
    /// <returns>A task that completes when execution can continue.</returns>
    public ValueTask ObserveWriteAsync(string name, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        return this.ObserveAsync(TransactionMoment.AfterWrite, cancellationToken, name);
    }

    internal ValueTask ObserveAsync(
        TransactionMoment moment, CancellationToken cancellationToken, string? write = null) =>
        this.observer?.ReachAsync(new TransactionCheckpoint(this.step, moment, this.invocationId, write), cancellationToken)
        ?? ValueTask.CompletedTask;
}
