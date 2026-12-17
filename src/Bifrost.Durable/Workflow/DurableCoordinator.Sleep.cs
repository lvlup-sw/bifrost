// =============================================================================
// <copyright file="DurableCoordinator.Sleep.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

using Wolverine;

namespace Bifrost.Durable.Workflow;

/// <summary>A committed terminal disposition for a durable sleep cursor.</summary>
public enum DurableSleepOutcome
{
    /// <summary>The scheduled wake deadline elapsed and advanced the workflow.</summary>
    Completed,

    /// <summary>The inherited execution deadline passed before the coordinator could resume.</summary>
    Expired,
}

/// <summary>The persisted wake deadline and completion receipt for one durable sleep cursor.</summary>
public sealed record WorkflowSleepDocument(
    Guid Id,
    WorkflowRunIdentity Run,
    string Node,
    DateTimeOffset OpenedAt,
    TimeSpan Duration,
    DateTimeOffset WakeAt,
    Guid WakeToken,
    DurableSleepOutcome? Outcome = null,
    DateTimeOffset? CompletedAt = null)
{
    /// <summary>The original first successor intent issued when this sleep completed.</summary>
    public Guid? SuccessorInvocation { get; init; }
}

/// <summary>The saved sleep completion receipt and first dispatch issued by it.</summary>
public sealed record DurableSleepResult(WorkflowSleepDocument? Receipt, DispatchIntent? NextIntent = null);

/// <summary>A durable scheduled wake for a specific sleep cursor and wake token.</summary>
public sealed record DurableSleepWake(WorkflowRunIdentity Run, Guid CursorId, Guid WakeToken);

/// <summary>Processes durable sleep wakes on the coordinator outcome queue.</summary>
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
        return coordinator.CompleteSleepAsync(message, context.Envelope, cancellationToken);
    }
}

public sealed partial class DurableCoordinator
{
    /// <summary>Advances a sleep cursor once its recorded PostgreSQL wake timestamp is reached.</summary>
    public Task<DurableSleepResult> CompleteSleepAsync(
        DurableSleepWake message,
        Envelope? incoming = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(message.Run);
        ArgumentOutOfRangeException.ThrowIfEqual(message.CursorId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(message.WakeToken, Guid.Empty);

        var run = message.Run;
        var cursorId = message.CursorId;
        var wakeToken = message.WakeToken;
        return transactions.ExecuteScopedAsync<DurableSleepResult>(
            ExecutionTransaction.Resume,
            cursorId,
            incoming,
            new RecoveryScope(run.Tenant, run.Scope),
            async (context, ct) =>
            {
                var active = await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, ct);
                var ticket = await context.Documents.LoadAsync<WorkflowSleepDocument>(cursorId, ct);
                if (ticket is null || ticket.Run != run)
                {
                    return new(null);
                }

                var document = await WorkflowActivationStore.LoadRunWithCursorAsync(context, WorkflowRunDocument.Key(run), ct);
                if (document is null || document.Run != run)
                {
                    return new(null);
                }

                if (ticket.Outcome is not null)
                {
                    var replayedIntent = ticket.WakeToken == wakeToken && ticket.SuccessorInvocation is { } invocation
                        ? (await context.Documents.LoadAsync<WorkflowVisitDocument>(invocation, ct))?.Visit.Intent
                        : null;
                    return new(ticket, replayedIntent);
                }

                bool isCurrent = active == run.Generation && document.CursorId == cursorId && document.NextNode == ticket.Node;
                if (!isCurrent || ticket.WakeToken != wakeToken)
                {
                    return new(null);
                }

                var now = await DatabaseNowAsync(context, ct);
                var execution = this.RestoreExecution(document, now);
                if (!execution.Table.Nodes.TryGetValue(ticket.Node, out var node) || node.Kind != NodeKind.Sleep)
                {
                    throw new InvalidOperationException("The sleep cursor is missing from the pinned graph.");
                }

                if (now < ticket.WakeAt)
                {
                    await ScheduleReplacementSleepWakeAsync(context, ticket, ticket.WakeAt, ct);
                    return new(null);
                }

                if (now >= execution.Inputs.ExecutionDeadline)
                {
                    ticket = ticket with { Outcome = DurableSleepOutcome.Expired, CompletedAt = now };
                    var expired = document with
                    {
                        NextNode = null,
                        CursorId = null,
                        Revision = checked(document.Revision + 1),
                        TerminalOutcome = EdgeKind.Failure,
                    };
                    context.Record(run, "SleepExpired", ticket.Node, now, cursorId);
                    context.Documents.Store(ticket);
                    context.Documents.Store(expired);
                    await StoreTerminalChildAsync(context, expired, now, ct);
                    return new(ticket);
                }

                context.Record(run, "SleepCompleted", ticket.Node, now, cursorId);
                var edge = execution.Table.FindEdge(ticket.Node, EdgeKind.Next);
                var cursor = ResolveCursor(execution, edge?.Target, document.State, document.LoopIterations);
                var entry = await this.EnterCursorAsync(
                    context,
                    execution,
                    run,
                    checked(document.Revision + 1),
                    cursor,
                    null,
                    null,
                    now,
                    ct);
                ticket = ticket with
                {
                    Outcome = DurableSleepOutcome.Completed,
                    CompletedAt = now,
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
                    TerminalOutcome = entry.Cursor.Node is null ? EdgeKind.Success : null,
                };
                context.Documents.Store(advanced);
                await StoreTerminalChildAsync(context, advanced, now, ct);
                await context.ObserveWriteAsync("sleep-complete", ct);
                await this.StageTerminalAsync(context, execution, entry, advanced, ct);
                return new(ticket, entry.FirstIntent);
            },
            cancellationToken);
    }

    /// <summary>Replaces one observed durable sleep wake through an authorized recovery session.</summary>
    public Task<bool> RecoverSleepWakeAsync(
        WorkflowRunIdentity run,
        Guid cursorId,
        Guid expectedWakeToken,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentOutOfRangeException.ThrowIfEqual(cursorId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(expectedWakeToken, Guid.Empty);
        if (!transactions.RecoveryEnabled)
        {
            throw new RecoveryGateException("Sleep wake recovery requires an independent recovery session.");
        }

        return transactions.ExecuteScopedAsync(
            ExecutionTransaction.Resume,
            expectedWakeToken,
            null,
            new RecoveryScope(run.Tenant, run.Scope),
            async (context, ct) =>
            {
                var active = await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, ct);
                if (active != run.Generation)
                {
                    return false;
                }

                var document = await WorkflowActivationStore.LoadRunWithCursorAsync(context, WorkflowRunDocument.Key(run), ct);
                var ticket = await context.Documents.LoadAsync<WorkflowSleepDocument>(cursorId, ct);
                if (document is null
                    || document.Run != run
                    || document.CursorId != cursorId
                    || ticket is not { Outcome: null }
                    || ticket.Id != cursorId
                    || ticket.Run != document.Run
                    || ticket.Node != document.NextNode
                    || ticket.WakeToken != expectedWakeToken)
                {
                    return false;
                }

                var now = await DatabaseNowAsync(context, ct);
                var execution = this.RestoreExecution(document, now);
                if (!execution.Table.Nodes.TryGetValue(ticket.Node, out var node) || node.Kind != NodeKind.Sleep)
                {
                    return false;
                }

                await ScheduleReplacementSleepWakeAsync(context, ticket, ticket.WakeAt, ct);
                return true;
            },
            cancellationToken);
    }

    private static async Task ScheduleReplacementSleepWakeAsync(
        WorkflowTransactionContext context,
        WorkflowSleepDocument ticket,
        DateTimeOffset due,
        CancellationToken cancellationToken)
    {
        var replacement = Guid.NewGuid();
        context.Documents.Store(ticket with { WakeToken = replacement });
        await context.ScheduleTracedAsync(new DurableSleepWake(ticket.Run, ticket.Id, replacement), due);
        await context.ObserveWriteAsync("sleep-retry", cancellationToken);
    }

    // A later transition cannot roll back already committed work. Wake only to expire the cursor.
    private static async Task StageSleepAsync(
        WorkflowTransactionContext context,
        CoordinatorExecution execution,
        WorkflowRunIdentity run,
        Guid cursorId,
        NodeDefinition node,
        JsonElement state,
        long revision,
        CancellationToken cancellationToken)
    {
        var now = await DatabaseNowAsync(context, cancellationToken);
        TimeSpan duration = node.Timeout ?? ParseSleepDuration(execution.Bindings.Invoke(node.Function!, [state]));
        if (duration < TimeSpan.Zero)
        {
            throw new InvalidOperationException($"Sleep node '{node.Key}' computed a negative duration '{duration}'.");
        }

        DateTimeOffset wakeAt = duration < DateTimeOffset.MaxValue - now ? now + duration : DateTimeOffset.MaxValue;
        if (execution.Inputs.ExecutionDeadline is { } cutoff && wakeAt >= cutoff)
        {
            if (revision == 1 && !run.Scope.StartsWith(ChildScopePrefix, StringComparison.Ordinal))
                throw new ArgumentException("The wake must precede the inherited execution deadline.", nameof(execution));

            wakeAt = cutoff;
        }

        Guid wakeToken = Guid.NewGuid();
        context.Record(run, "SleepScheduled", node.Key, now, cursorId, detail: duration.ToString("c", CultureInfo.InvariantCulture));
        context.Documents.Insert(new WorkflowSleepDocument(cursorId, run, node.Key, now, duration, wakeAt, wakeToken));
        await context.ScheduleTracedAsync(new DurableSleepWake(run, cursorId, wakeToken), wakeAt);
        await context.ObserveWriteAsync("workflow-sleep", cancellationToken);
    }

    private static TimeSpan ParseSleepDuration(JsonElement value)
    {
        if (value.ValueKind != JsonValueKind.String
            || value.GetString() is not { } text
            || !TimeSpan.TryParse(text, CultureInfo.InvariantCulture, out var duration))
        {
            throw new InvalidOperationException("The sleep duration binding did not return a valid invariant TimeSpan string.");
        }

        return duration;
    }
}
