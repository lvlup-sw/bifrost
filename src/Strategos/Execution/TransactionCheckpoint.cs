// -----------------------------------------------------------------------
// <copyright file="TransactionCheckpoint.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

namespace Strategos.Execution;

/// <summary>The transaction that owns a workflow and execution state change.</summary>
public enum ExecutionTransaction
{
    /// <summary>Save intent and its outgoing request.</summary>
    Request,

    /// <summary>Allocate work and link the receipt.</summary>
    Admit,

    /// <summary>Commit the effective outcome and its outgoing notice.</summary>
    Outcome,

    /// <summary>Consume the notice and persist the continuation.</summary>
    Resume,
}

/// <summary>Where execution reached a checkpoint relative to the transaction commit.</summary>
public enum TransactionMoment
{
    /// <summary>A named write was staged in the transaction.</summary>
    AfterWrite,

    /// <summary>All writes were staged and commit has not started.</summary>
    BeforeCommit,

    /// <summary>The transaction has committed.</summary>
    AfterCommit,

    /// <summary>The transaction has not started.</summary>
    BeforeBegin,
}

/// <summary>Identifies one observed point of an invocation's execution transaction.</summary>
/// <param name="Transaction">The operation committing state.</param>
/// <param name="Moment">The point relative to the commit.</param>
/// <param name="InvocationId">The stable invocation being processed.</param>
/// <param name="Write">The staged write name at an <see cref="TransactionMoment.AfterWrite"/> checkpoint.</param>
public readonly record struct TransactionCheckpoint(
    ExecutionTransaction Transaction,
    TransactionMoment Moment,
    string InvocationId,
    string? Write = null);

/// <summary>Optional observation hook at workflow execution transaction boundaries.</summary>
/// <remarks>AfterCommit observers run after the caller can no longer roll back the transaction.</remarks>
public interface ITransactionObserver
{
    /// <summary>Observes a boundary before execution proceeds.</summary>
    /// <param name="checkpoint">The observed point and invocation.</param>
    /// <param name="cancellationToken">Cancellation from the executing host.</param>
    /// <returns>A task that completes when execution may proceed.</returns>
    ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default);
}
