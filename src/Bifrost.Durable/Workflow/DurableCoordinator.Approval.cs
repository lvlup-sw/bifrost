using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

using Wolverine;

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

/// <summary>Processes durable approval wakes on the same coordinator outcome route.</summary>
public static class DurableApprovalTimeoutHandler
{
    /// <summary>Attempts the timeout within its owning PostgreSQL transaction.</summary>
    public static Task Handle(
        DurableApprovalTimeout message, DurableCoordinator coordinator, IMessageContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(coordinator);
        return coordinator.ExpireApprovalAsync(message, context.Envelope, cancellationToken);
    }
}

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
        DurableApprovalTimeout message, Envelope? incoming = null, CancellationToken cancellationToken = default)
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

        return transactions.ExecuteScopedAsync(ExecutionTransaction.Resume, expectedWakeToken, null,
            new RecoveryScope(run.Tenant, run.Scope), async (context, ct) =>
        {
            var active = await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, ct);
            if (active != run.Generation)
            {
                return false;
            }

            var document = await WorkflowActivationStore.LoadRunWithCursorAsync(context, WorkflowRunDocument.Key(run), ct);
            var ticket = await context.Documents.LoadAsync<WorkflowApprovalDocument>(cursorId, ct);
            if (document is null || document.Run != run || document.CursorId != cursorId ||
                ticket is not { Outcome: null, Deadline: { } due } || ticket.Id != cursorId || ticket.Run != document.Run || ticket.Node != document.NextNode ||
                ticket.WakeToken != expectedWakeToken)
            {
                return false;
            }

            var now = await DatabaseNowAsync(context, ct);
            var execution = this.RestoreExecution(document, now);
            if (!execution.Table.Nodes.TryGetValue(ticket.Node, out var node) || node is not { Kind: NodeKind.Approval, Timeout: not null })
            {
                return false;
            }

            await ScheduleReplacementApprovalWakeAsync(context, ticket, due, ct);
            return true;
        }, cancellationToken);
    }

    private static async Task ScheduleReplacementApprovalWakeAsync(WorkflowTransactionContext context,
        WorkflowApprovalDocument ticket, DateTimeOffset due, CancellationToken cancellationToken)
    {
        var replacement = Guid.NewGuid();
        context.Documents.Store(ticket with { WakeToken = replacement });
        await context.ScheduleTracedAsync(new DurableApprovalTimeout(ticket.Run, ticket.Id, replacement), due);
        await context.ObserveWriteAsync("approval-retry", cancellationToken);
    }

    private static async Task StageApprovalAsync(
        WorkflowTransactionContext context, WorkflowRunIdentity run, Guid cursorId, NodeDefinition node, CancellationToken cancellationToken)
    {
        var now = await DatabaseNowAsync(context, cancellationToken);
        DateTimeOffset? deadline = node.Timeout is { } timeout
            ? timeout < DateTimeOffset.MaxValue - now ? now + timeout : DateTimeOffset.MaxValue
            : null;
        Guid? token = deadline.HasValue ? Guid.NewGuid() : null;
        context.Record(run, "ApprovalOpened", node.Key, now, cursorId);
        context.Documents.Insert(new WorkflowApprovalDocument(cursorId, run, node.Key, now, deadline, token));
        if (deadline is { } due && token is { } wake)
        {
            await context.ScheduleTracedAsync(new DurableApprovalTimeout(run, cursorId, wake), due);
        }

        await context.ObserveWriteAsync("workflow-approval", cancellationToken);
    }

    // Older unbounded cursors recorded only the workflow position. Persist the recovered evidence with the decision.
    private async Task<DurableApprovalResult> ResolveApprovalAsync(
        WorkflowRunIdentity run, Guid cursorId, DurableApprovalOutcome outcome, WorkflowApprovalDecision? decision, Guid? wakeToken,
        Envelope? incoming, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentOutOfRangeException.ThrowIfEqual(cursorId, Guid.Empty);
        if (incoming is null && !transactions.RecoveryEnabled && (transactions.Observer is null || transactions.KernelPathEnabled))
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
                return kernelResolved;
            }
        }

        return await transactions.ExecuteScopedAsync<DurableApprovalResult>(ExecutionTransaction.Resume, cursorId, incoming,
            new RecoveryScope(run.Tenant, run.Scope), async (context, ct) =>
        {
            var active = await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, ct);
            var ticket = await context.Documents.LoadAsync<WorkflowApprovalDocument>(cursorId, ct);
            if (ticket is not null && ticket.Run != run)
            {
                return new(null);
            }

            var document = await WorkflowActivationStore.LoadRunWithCursorAsync(context, WorkflowRunDocument.Key(run), ct);
            if (document is null || document.Run != run)
            {
                return new(null);
            }

            string? approvalNode = ticket?.Node ?? document.NextNode;
            bool isCurrent = active == run.Generation && document.CursorId == cursorId && document.NextNode == approvalNode;
            if (ticket is null && (decision is null || !isCurrent))
            {
                return new(null);
            }

            var now = await DatabaseNowAsync(context, ct);
            var execution = this.RestoreExecution(document, ticket?.DecidedAt ?? now);
            if (approvalNode is null || !execution.Table.Nodes.TryGetValue(approvalNode, out var node) || node.Kind != NodeKind.Approval)
            {
                return ticket is null ? new(null) : throw new InvalidOperationException("The approval cursor is missing from the pinned graph.");
            }

            if (ticket is null && node.Timeout is not null)
            {
                return new(null);
            }

            if (decision is not null &&
                (node.ApprovalGrant is not { } grant || !decision.Grants.Contains(grant, StringComparer.Ordinal)))
            {
                throw new UnauthorizedAccessException("The actor does not have the declared approval grant.");
            }

            ticket ??= new(cursorId, run, approvalNode, now, Deadline: null, WakeToken: null);
            if (ticket.Outcome is not null)
            {
                if (decision is not null && ticket.DecisionId == decision.Id &&
                    (ticket.Actor != decision.Actor || ticket.Outcome != outcome))
                {
                    throw new InvalidOperationException("The approval decision identity already has different evidence.");
                }

                var replayedIntent = ticket.DecisionId == (decision?.Id ?? wakeToken) && ticket.SuccessorInvocation is { } invocation
                    ? (await context.Documents.LoadAsync<WorkflowVisitDocument>(invocation, ct))?.Visit.Intent
                    : null;
                return new(ticket, replayedIntent);
            }

            if (!isCurrent)
            {
                return new(null);
            }

            if (outcome == DurableApprovalOutcome.TimedOut)
            {
                if (ticket.Deadline is not { } due || ticket.WakeToken != wakeToken)
                {
                    return new(null);
                }

                if (now < due)
                {
                    await ScheduleReplacementApprovalWakeAsync(context, ticket, due, ct);
                    return new(null);
                }
            }
            else if (ticket.Deadline is { } expires && now >= expires)
            {
                return new(null);
            }

            context.Record(run, "ApprovalDecided", ticket.Node, now, cursorId, detail: outcome.ToString());
            var edge = ApprovalResolution.Resolve(execution.Table, ticket.Node, outcome switch
            {
                DurableApprovalOutcome.Approved => LocalApprovalDecision.Approved,
                DurableApprovalOutcome.Rejected => LocalApprovalDecision.Rejected,
                DurableApprovalOutcome.TimedOut => LocalApprovalDecision.TimedOut,
                _ => throw new InvalidOperationException($"Unsupported approval outcome '{outcome}'."),
            });
            var cursor = ResolveCursor(execution, edge.Target, document.State, document.LoopIterations);
            var entry = await this.EnterCursorAsync(context, execution, run, checked(document.Revision + 1), cursor, null, null, now, ct);
            ticket = ticket with
            {
                Outcome = outcome,
                DecidedAt = now,
                DecisionId = decision?.Id ?? wakeToken,
                Actor = decision?.Actor,
                SuccessorInvocation = entry.FirstIntent?.InvocationId,
            };
            context.Documents.Store(ticket);
            var advanced = document with
            {
                State = entry.Cursor.State,
                NextNode = entry.Cursor.Node,
                CursorId = entry.CursorId,
                FirstInvocation = document.FirstInvocation ?? entry.FirstIntent?.InvocationId,
                CurrentInvocation = entry.SingleIntent?.InvocationId,
                LoopIterations = entry.Cursor.Iterations,
                Revision = checked(document.Revision + 1),
                TerminalOutcome = document.ParentCallId.HasValue && entry.Cursor.Node is null
                    ? edge.Kind == EdgeKind.Approved ? EdgeKind.Success : EdgeKind.Failure
                    : null,
            };
            context.Documents.Store(advanced);
            await StoreTerminalChildAsync(context, advanced, now, ct);
            await context.ObserveWriteAsync("approval-decision", ct);
            await this.StageTerminalAsync(context, execution, entry, advanced, ct, approval: ticket, grant: node.ApprovalGrant);
            return new(ticket, entry.FirstIntent);
        }, cancellationToken);
    }

    internal static async Task<DateTimeOffset> DatabaseNowAsync(WorkflowTransactionContext context, CancellationToken cancellationToken)
    {
        await using var query = new NpgsqlCommand("SELECT clock_timestamp()", context.Transaction.Connection, context.Transaction);
        var timestamp = (DateTime)(await query.ExecuteScalarAsync(cancellationToken))!;
        return new DateTimeOffset(timestamp);
    }
}
