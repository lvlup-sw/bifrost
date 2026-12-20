using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow;

/// <summary>A committed terminal disposition for an approval cursor.</summary>
public enum DurableApprovalOutcome
{
    /// <summary>An authorized operator approved the request.</summary>
    Approved,

    /// <summary>An authorized operator rejected the request.</summary>
    Rejected,

    /// <summary>The original approval deadline elapsed.</summary>
    TimedOut,
}

/// <summary>The original approval deadline and first committed decision for a cursor.</summary>
public sealed record WorkflowApprovalDocument(
    Guid Id, WorkflowRunIdentity Run, string Node, DateTimeOffset OpenedAt, DateTimeOffset? Deadline,
    Guid? WakeToken, DurableApprovalOutcome? Outcome = null, Guid? DecisionId = null,
    string? Actor = null, DateTimeOffset? DecidedAt = null)
{
    /// <summary>The original first successor intent issued by this winning decision.</summary>
    public Guid? SuccessorInvocation { get; init; }
}

/// <summary>An authenticated operator's stable decision request.</summary>
public sealed record WorkflowApprovalDecision(
    Guid Id, string Actor, bool Approved, IReadOnlySet<string> Grants);

/// <summary>The saved approval decision and dispatch first issued by it.</summary>
public sealed record DurableApprovalResult(WorkflowApprovalDocument? Receipt, DispatchIntent? NextIntent = null);

/// <summary>A durable timeout wake for only the original approval cursor.</summary>
public sealed record DurableApprovalTimeout(WorkflowRunIdentity Run, Guid CursorId, Guid WakeToken);

public sealed partial class DurableCoordinator
{
    /// <summary>Arbitrates an authenticated approval against its original deadline under the generation lock.</summary>
    public Task<DurableApprovalResult> DecideApprovalAsync(
        WorkflowRunIdentity run, Guid cursorId, WorkflowApprovalDecision decision, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(decision);
        ArgumentNullException.ThrowIfNull(decision.Grants);
        ArgumentException.ThrowIfNullOrWhiteSpace(decision.Actor);
        ArgumentOutOfRangeException.ThrowIfEqual(decision.Id, Guid.Empty);
        var outcome = decision.Approved ? DurableApprovalOutcome.Approved : DurableApprovalOutcome.Rejected;
        return this.ResolveApprovalAsync(run, cursorId, outcome, decision, null, null, cancellationToken);
    }

    /// <summary>Expires the original window once its recorded database deadline is reached.</summary>
    public Task<DurableApprovalResult> ExpireApprovalAsync(
        DurableApprovalTimeout message, DurableMessageEnvelope? incoming = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        return this.ResolveApprovalAsync(message.Run, message.CursorId, DurableApprovalOutcome.TimedOut, null, message.WakeToken,
            incoming, cancellationToken);
    }

    /// <summary>Replaces one observed native timeout wake through its protected workflow scope.</summary>
    /// <remarks>The trusted recovery caller supplies the current native wake token and exact run identity.
    /// A legacy timeout body provides neither this token nor recovery authority.</remarks>
    /// <returns>Whether the current wake was replaced in the same transaction as its new scheduled message.</returns>
    public Task<bool> RecoverApprovalTimeoutAsync(WorkflowRunIdentity run, Guid cursorId, Guid expectedWakeToken,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentOutOfRangeException.ThrowIfEqual(cursorId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(expectedWakeToken, Guid.Empty);
        if (!transactions.RecoveryEnabled)
        {
            throw new RecoveryGateException("Approval timeout recovery requires an independent recovery session.");
        }

        return EmbeddedWorkflowKernelStore.ReplaceWakeAsync(
            transactions, run, cursorId, expectedWakeToken, "approval", cancellationToken);
    }

    private async Task<DurableApprovalResult> ResolveApprovalAsync(
        WorkflowRunIdentity run, Guid cursorId, DurableApprovalOutcome outcome, WorkflowApprovalDecision? decision, Guid? wakeToken,
        DurableMessageEnvelope? incoming, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentOutOfRangeException.ThrowIfEqual(cursorId, Guid.Empty);
        if (transactions.KernelFenceSupported)
        {
            var kernelResolved = await EmbeddedWorkflowKernelStore.TryResolveKernelApprovalAsync(
                transactions,
                activations,
                routes,
                run,
                cursorId,
                outcome,
                decision,
                wakeToken,
                cancellationToken);
            if (kernelResolved is not null)
            {
                if (incoming is not null && kernelResolved.Receipt is { } receipt && receipt.Id == cursorId &&
                    receipt.Run.Tenant == run.Tenant && receipt.Run.Scope == run.Scope && receipt.Run.Generation == run.Generation)
                {
                    return await transactions.ExecuteScopedAsync(ExecutionTransaction.Resume, cursorId, incoming,
                        new RecoveryScope(run.Tenant, run.Scope), (_, _) => Task.FromResult(kernelResolved), cancellationToken);
                }

                return kernelResolved;
            }
        }

        return new(null);
    }

    internal static Task<DateTimeOffset> DatabaseNowAsync(WorkflowTransactionContext context, CancellationToken cancellationToken) =>
        EmbeddedWorkflowKernelStore.DatabaseNowAsync(context, cancellationToken);
}
