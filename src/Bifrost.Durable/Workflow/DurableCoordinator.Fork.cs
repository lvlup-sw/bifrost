using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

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
    private const int MaxPooledJoinBufferCapacity = 64 * 1024;
    private static readonly ConditionalWeakTable<WorkflowTransitionTable, ConcurrentDictionary<string, WorkflowForkPlan?>> ForkPlans = new();

    [ThreadStatic]
    private static ArrayBufferWriter<byte>? joinMergeBuffer;

    [ThreadStatic]
    private static Utf8JsonWriter? joinMergeWriter;

    private async Task<CursorEntry> EnterCursorAsync(
        WorkflowTransactionContext context, CoordinatorExecution execution, WorkflowRunIdentity run, long revision, Cursor cursor, Guid? cursorId,
        DispatchIntent? projected, DateTimeOffset recordedAt, CancellationToken cancellationToken)
    {
        var signals = new SignalEntryScope();
        var entry = await this.EnterCursorCoreAsync(
            context, execution, run, revision, cursor, cursorId, projected, recordedAt, signals, cancellationToken);

        foreach (var receipt in signals.Receipts)
        {
            context.Documents.Insert(receipt with { SuccessorInvocation = entry.FirstIntent?.InvocationId });
        }

        return entry;
    }

    private async Task<CursorEntry> EnterCursorCoreAsync(
        WorkflowTransactionContext context, CoordinatorExecution execution, WorkflowRunIdentity run, long revision, Cursor cursor, Guid? cursorId,
        DispatchIntent? projected, DateTimeOffset recordedAt, SignalEntryScope signals, CancellationToken cancellationToken)
    {
        var armTerminals = ImmutableArray.CreateBuilder<(string Label, Cursor Cursor)>();
        while (cursor.Node is { } node)
        {
            if (execution.Table.Nodes[node].Kind == NodeKind.Subworkflow)
            {
                if (execution.Table.Nodes[node].Subworkflow?.MaxOutstanding is not null)
                {
                    var waiting = await this.RegisterChildWaitAsync(context, execution, run, revision, cursor, [],
                        recordedAt, cancellationToken);
                    if (waiting is not null)
                    {
                        return waiting with { ArmTerminals = armTerminals.ToImmutable() };
                    }

                    cursor = ResolveCursor(execution, execution.Table.FindEdge(node, EdgeKind.Next)?.Target, cursor.State, cursor.Iterations);
                    cursorId = null;
                    projected = null;
                    continue;
                }

                var callId = ChildCallId(run, revision, node);
                var childIntent = await this.EnterChildAsync(context, execution, run, node, cursor, callId, recordedAt, cancellationToken);
                return new CursorEntry(cursor, callId, FirstIntent: childIntent, ArmTerminals: armTerminals.ToImmutable());
            }

            var id = cursorId ?? Guid.NewGuid();
            if (execution.Table.Nodes[node] is { Kind: NodeKind.Signal } signalNode)
            {
                var nextAfterBuffered = await TryConsumeBufferedOrStageSignalAsync(
                    context, execution, run, id, signalNode, cursor, signals, cancellationToken);
                if (nextAfterBuffered is { } consumedCursor)
                {
                    cursor = consumedCursor;
                    cursorId = null;
                    projected = null;
                    continue;
                }

                return new CursorEntry(cursor, id, ArmTerminals: armTerminals.ToImmutable());
            }

            if (execution.Table.Nodes[node].Kind != NodeKind.Fork)
            {
                var intent = projected ?? Prepare(execution, run, cursor, id);
                if (intent is not null)
                {
                    await this.StoreIntentAsync(context, execution, intent, recordedAt, cancellationToken, continuation: revision > 1);
                }

                if (execution.Table.Nodes[node] is { Kind: NodeKind.Approval } approval)
                {
                    await StageApprovalAsync(context, run, id, approval, cancellationToken);
                }
                else if (execution.Table.Nodes[node] is { Kind: NodeKind.Sleep } sleep)
                {
                    await StageSleepAsync(context, execution, run, id, sleep, cursor.State, revision, cancellationToken);
                }

                return new CursorEntry(cursor, id, intent, intent, armTerminals.ToImmutable());
            }

            var plan = FindCachedFork(execution.Table, node)
                ?? throw new InvalidOperationException("The fork does not have a compiled all-terminal join.");
            if (plan.Arms.Length > MaxForkArms)
            {
                throw new InvalidOperationException($"A durable fork supports at most {MaxForkArms} declared arms.");
            }

            var arms = ImmutableArray.CreateBuilder<WorkflowForkArmState>(plan.Arms.Length);
            List<(DispatchIntent Intent, WorkflowForkArmAddress Arm)>? intents = null;
            for (int index = 0; index < plan.Arms.Length; index++)
            {
                var branch = plan.Arms[index];
                var arm = ResolveCursor(execution, branch.Entry, cursor.State, cursor.Iterations);
                var prepared = PrepareArm(execution, run, plan.Join, branch.Label, arm, "succeeded", null);
                arms.Add(prepared.Arm);
                if (prepared.Arm.End is { } armEnd && execution.Table.Nodes[armEnd].Emit is not null)
                {
                    armTerminals.Add((branch.Label, arm));
                }

                if (prepared.Intent is { } armIntent)
                {
                    intents ??= new List<(DispatchIntent Intent, WorkflowForkArmAddress Arm)>(plan.Arms.Length - index);
                    intents.Add((armIntent, new WorkflowForkArmAddress(id, index)));
                }
            }

            var frame = new WorkflowForkDocument(id, run, node, plan.Join, cursor.State, arms.MoveToImmutable());
            if (intents is null || intents.Count == 0)
            {
                cursor = ResolveAfterJoin(execution, frame, cursor.Iterations);
                cursorId = null;
                projected = null;
                continue;
            }

            var visits = new WorkflowVisitDocument[intents.Count];
            for (int index = 0; index < intents.Count; index++)
            {
                var pair = intents[index];
                visits[index] = routes.CreateVisit(pair.Intent, pair.Arm, workClass: execution.WorkClass);
                if (revision > 1 && visits[index].Route.Limits.ContinuationBurst > 0)
                    visits[index] = visits[index] with { IsContinuation = true };
            }

            var reservation = (await this.ReservePendingBatchAsync(context, visits, recovering: false, cancellationToken)).Status;
            frame = frame with { AdmissionParked = reservation != PendingBatchReservation.Reserved };
            context.Documents.Insert(frame);
            await context.ObserveWriteAsync("workflow-fork", cancellationToken);
            var status = reservation switch
            {
                PendingBatchReservation.Reserved => IntentStatus.Recorded,
                PendingBatchReservation.Full => IntentStatus.PendingOverloaded,
                PendingBatchReservation.Conflict => IntentStatus.Conflict,
                _ => throw new InvalidOperationException("An initial fork reservation cannot be expired as a recovery."),
            };
            foreach (var visit in visits)
            {
                await this.StageWorkflowVisitAsync(context, visit, status, recordedAt, cancellationToken);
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

        var frame = await context.Documents.LoadAsync<WorkflowForkDocument>(address.Fork, cancellationToken);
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
            await context.ObserveWriteAsync("workflow-fork-arm", cancellationToken);
            return result;
        }

        run = await this.TryRecordCompletedVisitAsync(
            context, run, document, execution, outcome, receipt.Revision, cancellationToken, address);

        if (run.Rollback is { QuiescingForkId: var quiescingId } activeRollback && quiescingId == frame.Id)
        {
            var settledArm = new WorkflowForkArmState(
                arm.Label, mutation.State, arm.Iterations, null, null, null, OutcomeName(outcome.Kind));
            frame = frame with { Arms = frame.Arms.SetItem(address.Index, settledArm) };
            if (HasPendingArm(frame.Arms))
            {
                context.Documents.Store(frame);
                context.Documents.Store(run with { Revision = checked(run.Revision + 1) });
                await context.ObserveWriteAsync("workflow-fork-quiesce", cancellationToken);
                return result with
                {
                    Mutation = mutation with { NextNode = null, NextCursorId = null, NextIntent = null },
                };
            }

            context.Documents.Store(frame with { Joined = true });
            var readyRun = run with
            {
                Revision = checked(run.Revision + 1),
                Rollback = activeRollback with { QuiescingForkId = null },
            };
            var (unwound, compIntent) = await this.AdvanceRollbackAsync(
                context, readyRun, execution, receipt.RecordedAt, cancellationToken, lastTerminalInvocation: document.Id);
            return result with
            {
                Mutation = mutation with
                {
                    State = unwound.State,
                    NextNode = unwound.NextNode,
                    NextCursorId = unwound.CursorId,
                    NextIntent = compIntent,
                },
            };
        }

        if (outcome.Kind == EdgeKind.Failure && mutation.NextNode is null &&
            (HasPendingCompensations(run) || HasOtherInFlightCompensableArm(execution.Table, frame.Arms, address.Index)))
        {
            var failedArm = new WorkflowForkArmState(
                arm.Label, mutation.State, arm.Iterations, null, null, null, OutcomeName(outcome.Kind));
            frame = frame with { Arms = frame.Arms.SetItem(address.Index, failedArm) };
            bool stillQuiescing = HasPendingArm(frame.Arms);
            var rollback = new WorkflowRollbackState(
                Guid.NewGuid(),
                outcome.Detail ?? outcome.FailureCode ?? "unhandled-fork-arm-failure",
                Actor: null,
                FinalOutcome: EdgeKind.Failure,
                QuiescingForkId: stillQuiescing ? frame.Id : null);
            if (stillQuiescing)
            {
                context.Documents.Store(frame);
                context.Documents.Store(run with
                {
                    Revision = checked(run.Revision + 1),
                    Rollback = rollback,
                });
                await context.ObserveWriteAsync("workflow-fork-quiesce", cancellationToken);
                return result with
                {
                    Mutation = mutation with { NextNode = null, NextCursorId = null, NextIntent = null },
                };
            }

            context.Documents.Store(frame with { Joined = true });
            var (unwound, compIntent) = await this.AdvanceRollbackAsync(
                context,
                run with { Revision = checked(run.Revision + 1), Rollback = rollback },
                execution,
                receipt.RecordedAt,
                cancellationToken,
                lastTerminalInvocation: document.Id);
            return result with
            {
                Mutation = mutation with
                {
                    State = unwound.State,
                    NextNode = unwound.NextNode,
                    NextCursorId = unwound.CursorId,
                    NextIntent = compIntent,
                },
            };
        }

        var cursor = ResolveCursor(execution, mutation.NextNode, mutation.State, arm.Iterations, stateAlreadyCloned: true);
        var prepared = PrepareArm(execution, run.Run, frame.Join, arm.Label, cursor, OutcomeName(outcome.Kind), mutation.NextIntent);
        if (prepared.Arm.End is { } armEnd)
        {
            await this.StageEndAsync(context, execution, run with { Revision = checked(run.Revision + 1), State = prepared.Arm.State },
                armEnd, cancellationToken, dispatch: outcome.Notification, arm: arm.Label);
        }

        frame = frame with { Arms = frame.Arms.SetItem(address.Index, prepared.Arm) };
        if (prepared.Intent is { } successor)
        {
            await this.StoreIntentAsync(context, execution, successor, receipt.RecordedAt, cancellationToken, address);
        }

        if (HasPendingArm(frame.Arms))
        {
            context.Documents.Store(frame);
            context.Documents.Store(run with { Revision = checked(run.Revision + 1) });
            await context.ObserveWriteAsync("workflow-fork-arm", cancellationToken);
            return result with
            {
                Mutation = mutation with { NextNode = prepared.Intent?.Node, NextCursorId = prepared.Intent?.CursorId, NextIntent = prepared.Intent },
            };
        }

        context.Documents.Store(frame with { Joined = true });
        var entry = await this.EnterCursorAsync(context, execution, run.Run, checked(run.Revision + 1), ResolveAfterJoin(execution, frame, run.LoopIterations), null, null,
            receipt.RecordedAt, cancellationToken);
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
        await StoreTerminalChildAsync(context, advanced, receipt.RecordedAt, cancellationToken);
        await context.ObserveWriteAsync("workflow-join", cancellationToken);
        await this.StageTerminalAsync(context, execution, entry, advanced, cancellationToken,
            dispatch: outcome.Notification);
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
        var state = InvokeJoinMerge(execution.Bindings, merge, frame.Seed,
            [.. frame.Arms.Select(arm => new KernelForkArmOutcome(arm.Label, arm.State, arm.Terminal))]);
        return ResolveCursor(execution, execution.Table.FindEdge(frame.Join, EdgeKind.Next)?.Target, state, iterations, stateAlreadyCloned: true);
    }

    internal static WorkflowForkPlan? FindCachedFork(WorkflowTransitionTable table, string node)
    {
        var plans = ForkPlans.GetValue(table, static _ => new ConcurrentDictionary<string, WorkflowForkPlan?>(StringComparer.Ordinal));
        return plans.TryGetValue(node, out var plan)
            ? plan
            : plans.GetOrAdd(node, static (key, source) => source.FindFork(key), table);
    }

    private static bool HasPendingArm(ImmutableArray<WorkflowForkArmState> arms)
    {
        foreach (var entry in arms)
        {
            if (entry.Terminal is null)
            {
                return true;
            }
        }

        return false;
    }

    internal static JsonElement InvokeJoinMerge(
        IContinuationBindings bindings,
        BindingReference merge,
        JsonElement seed,
        ImmutableArray<KernelForkArmOutcome> arms)
    {
        var buffer = joinMergeBuffer;
        if (buffer is null)
        {
            buffer = new ArrayBufferWriter<byte>(512);
        }
        else
        {
            joinMergeBuffer = null;
            buffer.Clear();
        }

        var writer = joinMergeWriter;
        if (writer is null)
        {
            writer = new Utf8JsonWriter(buffer, new JsonWriterOptions { SkipValidation = true });
        }
        else
        {
            joinMergeWriter = null;
            writer.Reset(buffer);
        }

        try
        {
            writer.WriteStartArray();
            foreach (var arm in arms)
            {
                writer.WriteStartObject();
                writer.WriteString("arm"u8, arm.Label);
                writer.WriteString(
                    "outcome"u8,
                    arm.Terminal is not null && bindings is Execution.Portable.PortableFunctions
                        ? Execution.Portable.PortableInputs.ArmOutcome(arm.Terminal)
                        : arm.Terminal);
                writer.WritePropertyName("state"u8);
                writer.WriteRawValue(JsonMarshal.GetRawUtf8Value(arm.State), skipInputValidation: true);
                writer.WriteEndObject();
            }

            writer.WriteEndArray();
            writer.Flush();

            using var valuesDoc = JsonDocument.Parse(buffer.WrittenMemory);
            return bindings.Invoke(merge, [seed, valuesDoc.RootElement]).Clone();
        }
        finally
        {
            writer.Reset(Stream.Null);
            joinMergeWriter = writer;
            if (buffer.Capacity <= MaxPooledJoinBufferCapacity)
            {
                buffer.Clear();
                joinMergeBuffer = buffer;
            }
        }
    }

    internal static string OutcomeName(EdgeKind outcome) => outcome switch
    {
        EdgeKind.Success or EdgeKind.Signaled => "succeeded",
        EdgeKind.Failure or EdgeKind.TimedOut => "failed",
        EdgeKind.Cancelled => "cancelled",
        EdgeKind.Superseded => "superseded",
        EdgeKind.ReviewRequired => "reviewRequired",
        _ => throw new InvalidOperationException("The fork received a non-outcome edge."),
    };

    private sealed record CursorEntry(
        Cursor Cursor, Guid? CursorId, DispatchIntent? SingleIntent = null, DispatchIntent? FirstIntent = null,
        ImmutableArray<(string Label, Cursor Cursor)> ArmTerminals = default);
}

internal readonly record struct KernelForkArmOutcome(string Label, JsonElement State, string? Terminal);
