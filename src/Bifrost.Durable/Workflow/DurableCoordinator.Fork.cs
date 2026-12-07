using System.Collections.Immutable;
using System.Text.Json;

using Strategos.Durable.Allocation;
using Strategos.Execution.Continuation;
using Strategos.Services;

namespace Strategos.Durable.Workflow;

/// <summary>Identifies a declared arm within one structured fork visit.</summary>
public sealed record WorkflowForkArmAddress(Guid Fork, int Index);

/// <summary>The saved cursor and terminal facts of one arm.</summary>
public sealed record WorkflowForkArmState(
    string Label, JsonElement State, ImmutableDictionary<string, int> Iterations,
    string? Node, Guid? Cursor, Guid? Invocation, string? Terminal, string? End = null);

/// <summary>Holds branches in declared order until every arm reaches a terminal disposition.</summary>
public sealed record WorkflowForkDocument(
    Guid Id, WorkflowRunIdentity Run, string Fork, string Join, JsonElement Seed,
    ImmutableArray<WorkflowForkArmState> Arms, bool Joined = false)
{
    /// <summary>Whether every initial dispatch was parked before any sibling reserved capacity.</summary>
    public bool AdmissionParked { get; init; }
}

public sealed partial class DurableCoordinator
{
    private const int MaxForkArms = 32;

    private async Task<CursorEntry> EnterCursorAsync(
        WorkflowTransactionContext context, CoordinatorExecution execution, WorkflowRunIdentity run, long revision, Cursor cursor, Guid? cursorId,
        DispatchIntent? projected, DateTimeOffset recordedAt, CancellationToken cancellationToken)
    {
        var armTerminals = ImmutableArray.CreateBuilder<Cursor>();
        while (cursor.Node is { } node)
        {
            if (execution.Table.Nodes[node].Kind == NodeKind.Subworkflow)
            {
                var callId = ChildCallId(run, revision, node);
                var childIntent = await this.EnterChildAsync(context, execution, run, node, cursor, callId, recordedAt, cancellationToken)
                    .ConfigureAwait(false);
                return new CursorEntry(cursor, callId, FirstIntent: childIntent, ArmTerminals: armTerminals.ToImmutable());
            }

            var id = cursorId ?? Guid.NewGuid();
            if (execution.Table.Nodes[node].Kind != NodeKind.Fork)
            {
                var intent = projected ?? Prepare(execution, run, cursor, id);
                if (intent is not null)
                {
                    await this.StoreIntentAsync(context, intent, recordedAt, cancellationToken).ConfigureAwait(false);
                }

                if (execution.Table.Nodes[node] is { Kind: NodeKind.Approval } approval)
                {
                    await StageApprovalAsync(context, run, id, approval, cancellationToken).ConfigureAwait(false);
                }

                return new CursorEntry(cursor, id, intent, intent, armTerminals.ToImmutable());
            }

            var plan = execution.Table.FindFork(node)
                ?? throw new InvalidOperationException("The fork does not have a compiled all-terminal join.");
            if (plan.Arms.Length > MaxForkArms)
            {
                throw new InvalidOperationException($"A durable fork supports at most {MaxForkArms} declared arms.");
            }

            var arms = ImmutableArray.CreateBuilder<WorkflowForkArmState>(plan.Arms.Length);
            var intents = new List<(DispatchIntent Intent, WorkflowForkArmAddress Arm)>();
            for (int index = 0; index < plan.Arms.Length; index++)
            {
                var branch = plan.Arms[index];
                var arm = ResolveCursor(execution, branch.Entry, cursor.State, cursor.Iterations);
                var prepared = PrepareArm(execution, run, plan.Join, branch.Label, arm, "succeeded", null);
                arms.Add(prepared.Arm);
                if (prepared.Arm.End is { } armEnd && execution.Table.Nodes[armEnd].Emit is not null)
                {
                    armTerminals.Add(arm);
                }

                if (prepared.Intent is { } armIntent)
                {
                    intents.Add((armIntent, new WorkflowForkArmAddress(id, index)));
                }
            }

            var frame = new WorkflowForkDocument(id, run, node, plan.Join, cursor.State, arms.ToImmutable());
            if (intents.Count == 0)
            {
                cursor = ResolveAfterJoin(execution, frame, cursor.Iterations);
                cursorId = null;
                projected = null;
                continue;
            }

            var visits = intents.Select(pair => routes.CreateVisit(pair.Intent, pair.Arm)).ToArray();
            var reservation = await this.ReservePendingBatchAsync(context, visits, recovering: false, cancellationToken)
                .ConfigureAwait(false);
            frame = frame with { AdmissionParked = reservation != PendingBatchReservation.Reserved };
            context.Documents.Insert(frame);
            await context.ObserveWriteAsync("workflow-fork", cancellationToken).ConfigureAwait(false);
            var status = reservation switch
            {
                PendingBatchReservation.Reserved => IntentStatus.Recorded,
                PendingBatchReservation.Full => IntentStatus.PendingOverloaded,
                PendingBatchReservation.Conflict => IntentStatus.Conflict,
                _ => throw new InvalidOperationException("An initial fork reservation cannot be expired as a recovery."),
            };
            foreach (var visit in visits)
            {
                await StageWorkflowVisitAsync(context, visit, status, recordedAt, cancellationToken).ConfigureAwait(false);
            }

            return new CursorEntry(cursor, id, FirstIntent: intents[0].Intent, ArmTerminals: armTerminals.ToImmutable());
        }

        return new CursorEntry(cursor, null, ArmTerminals: armTerminals.ToImmutable());
    }

    private async Task<ContinuationDecision> ResumeForkArmAsync(
        WorkflowTransactionContext context, WorkflowRunDocument run, WorkflowVisitDocument document, CoordinatorExecution execution,
        WorkflowForkArmAddress address, CommittedDispatchOutcome outcome, AllocationOutcomeReceipt receipt, CancellationToken cancellationToken)
    {
        if (run.CursorId != address.Fork)
        {
            return new(ContinuationDisposition.Ignored);
        }

        var frame = await context.Documents.LoadAsync<WorkflowForkDocument>(address.Fork, cancellationToken).ConfigureAwait(false);
        if (frame is null || frame.Run != run.Run || frame.Fork != run.NextNode || address.Index < 0 || address.Index >= frame.Arms.Length)
        {
            return Reconcile("The visit has no matching fork arm.");
        }

        var arm = frame.Arms[address.Index];
        if (frame.Joined || arm.Invocation != document.Id || arm.Cursor != document.Visit.Intent.CursorId || arm.Terminal is not null)
        {
            return new(ContinuationDisposition.Ignored);
        }

        var result = execution.Planner.Plan(outcome.Notification,
            new ContinuationObservation(run.Revision, run.Run.Generation, document.Visit, arm.State, receipt.Revision, outcome));
        if (result.Mutation is not { } mutation)
        {
            return result;
        }

        context.Documents.Store(document with { Visit = mutation.After });
        if (mutation.After.Phase == DispatchPhase.AwaitingReview)
        {
            context.Documents.Store(frame with { Arms = frame.Arms.SetItem(address.Index, arm with { State = mutation.State }) });
            context.Documents.Store(run with { Revision = checked(run.Revision + 1) });
            await context.ObserveWriteAsync("workflow-fork-arm", cancellationToken).ConfigureAwait(false);
            return result;
        }

        var cursor = ResolveCursor(execution, mutation.NextNode, mutation.State, arm.Iterations);
        var prepared = PrepareArm(execution, run.Run, frame.Join, arm.Label, cursor, OutcomeName(outcome.Kind), mutation.NextIntent);
        if (prepared.Arm.End is { } armEnd)
        {
            await this.StageEndAsync(context, execution, run with { Revision = checked(run.Revision + 1), State = prepared.Arm.State },
                armEnd, cancellationToken, dispatch: outcome.Notification).ConfigureAwait(false);
        }

        frame = frame with { Arms = frame.Arms.SetItem(address.Index, prepared.Arm) };
        if (prepared.Intent is { } successor)
        {
            await this.StoreIntentAsync(context, successor, receipt.RecordedAt, cancellationToken, address).ConfigureAwait(false);
        }

        if (frame.Arms.Any(entry => entry.Terminal is null))
        {
            context.Documents.Store(frame);
            context.Documents.Store(run with { Revision = checked(run.Revision + 1) });
            await context.ObserveWriteAsync("workflow-fork-arm", cancellationToken).ConfigureAwait(false);
            return result with
            {
                Mutation = mutation with { NextNode = prepared.Intent?.Node, NextCursorId = prepared.Intent?.CursorId, NextIntent = prepared.Intent },
            };
        }

        context.Documents.Store(frame with { Joined = true });
        var entry = await this.EnterCursorAsync(context, execution, run.Run, checked(run.Revision + 1), ResolveAfterJoin(execution, frame, run.LoopIterations), null, null,
            receipt.RecordedAt, cancellationToken).ConfigureAwait(false);
        var advanced = run with
        {
            Revision = checked(run.Revision + 1),
            State = entry.Cursor.State,
            NextNode = entry.Cursor.Node,
            CursorId = entry.CursorId,
            CurrentInvocation = entry.SingleIntent?.InvocationId,
            LoopIterations = entry.Cursor.Iterations,
            TerminalOutcome = entry.Cursor.Node is null ? EdgeKind.Success : null,
        };
        context.Documents.Store(advanced);
        await StoreTerminalChildAsync(context, advanced, receipt.RecordedAt, cancellationToken).ConfigureAwait(false);
        await context.ObserveWriteAsync("workflow-join", cancellationToken).ConfigureAwait(false);
        await this.StageTerminalAsync(context, execution, entry, advanced, cancellationToken,
            dispatch: outcome.Notification).ConfigureAwait(false);
        return result with
        {
            Mutation = mutation with
            {
                State = entry.Cursor.State,
                NextNode = entry.Cursor.Node,
                NextCursorId = entry.CursorId,
                NextIntent = entry.SingleIntent,
            },
        };
    }

    private static (WorkflowForkArmState Arm, DispatchIntent? Intent) PrepareArm(
        CoordinatorExecution execution, WorkflowRunIdentity run, string join, string label, Cursor cursor, string terminal,
        DispatchIntent? projected)
    {
        if (cursor.Node is null || cursor.Node == join)
        {
            return (new WorkflowForkArmState(label, cursor.State, cursor.Iterations, cursor.Node, null, null, terminal, cursor.End), null);
        }

        var intent = projected ?? Prepare(execution, run, cursor, Guid.NewGuid())
            ?? throw new InvalidOperationException("A fork arm reached an unsupported durable suspension.");
        return (new WorkflowForkArmState(label, cursor.State, cursor.Iterations, cursor.Node, intent.CursorId, intent.InvocationId, null), intent);
    }

    private static Cursor ResolveAfterJoin(
        CoordinatorExecution execution, WorkflowForkDocument frame, ImmutableDictionary<string, int> iterations)
    {
        var merge = execution.Table.Nodes[frame.Join].Function!;
        var arms = frame.Arms.Select(arm => new JoinedWorkflowArm<JsonElement>(arm.Label, arm.Terminal!, arm.State)).ToArray();
        var values = JsonSerializer.SerializeToElement(arms, JsonSerializerOptions.Web);
        var state = execution.Bindings.Invoke(merge, [frame.Seed, values]);
        return ResolveCursor(execution, execution.Table.FindEdge(frame.Join, EdgeKind.Next)?.Target, state, iterations);
    }

    private static string OutcomeName(EdgeKind outcome) => outcome switch
    {
        EdgeKind.Success => "succeeded",
        EdgeKind.Failure => "failed",
        EdgeKind.Cancelled => "cancelled",
        EdgeKind.Superseded => "superseded",
        EdgeKind.ReviewRequired => "reviewRequired",
        _ => throw new InvalidOperationException("The fork received a non-outcome edge."),
    };

    private sealed record CursorEntry(
        Cursor Cursor, Guid? CursorId, DispatchIntent? SingleIntent = null, DispatchIntent? FirstIntent = null,
        ImmutableArray<Cursor> ArmTerminals = default);
}
