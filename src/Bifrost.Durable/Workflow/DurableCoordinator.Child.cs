using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

using Wolverine;

namespace Bifrost.Durable.Workflow;

/// <summary>The immutable link owned by one parent cursor and its child run.</summary>
public sealed record WorkflowChildCallDocument(
    Guid Id, WorkflowRunIdentity Parent, string ParentNode, WorkflowRunIdentity Child, string ChildStateSchema)
{
    /// <summary>Parent-local logical handle for a member of a bounded child set.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? ItemKey { get; init; }
}

/// <summary>The child's first committed terminal disposition, with state in its pinned schema.</summary>
public sealed record WorkflowChildTerminalDocument(
    Guid Id, WorkflowRunIdentity Child, string StateSchema, EdgeKind Outcome, JsonElement State, DateTimeOffset RecordedAt)
{
    /// <summary>Parent-scoped terminal commit order. Ordinary single calls have no sequence.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public long Sequence { get; init; }
}

/// <summary>Wakes the parent to read its own child's authoritative terminal receipt.</summary>
public sealed record DurableChildOutcomeMessage(WorkflowRunIdentity Parent, Guid CallId);

/// <summary>Consumes a child completion through the standard coordinator inbox.</summary>
public static class DurableChildOutcomeHandler
{
    /// <summary>Resumes the exact waiting parent cursor from its saved child receipt.</summary>
    public static Task Handle(
        DurableChildOutcomeMessage message, DurableCoordinator coordinator, IMessageContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(coordinator);
        return coordinator.ResumeChildAsync(message, context.Envelope, cancellationToken);
    }
}

public sealed partial class DurableCoordinator
{
    internal const string ChildScopePrefix = "bifrost-child:";

    /// <summary>Advances only the waiting parent cursor owned by this committed child outcome.</summary>
    public Task<ContinuationDisposition> ResumeChildAsync(
        DurableChildOutcomeMessage message, Envelope? incoming = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(message.Parent);
        ArgumentOutOfRangeException.ThrowIfEqual(message.CallId, Guid.Empty);
        return this.ResumeChildAuthorizedAsync(message, incoming, cancellationToken);
    }

    // The independent permit is issued for the saved parent, even before the workflow transaction opens.
    private async Task<ContinuationDisposition> ResumeChildAuthorizedAsync(
        DurableChildOutcomeMessage message, Envelope? incoming, CancellationToken cancellationToken)
    {
        bool protectedRecovery = transactions.RecoveryEnabled;
        var original = protectedRecovery
            ? await transactions.ReadDocumentAsync<WorkflowChildCallDocument>(message.CallId, cancellationToken)
            : null;
        if (original is not null && original.Parent != message.Parent)
        {
            return ContinuationDisposition.Reconcile;
        }

        var parent = protectedRecovery ? original?.Parent : message.Parent;
        var scope = parent is null ? null : new RecoveryScope(parent.Tenant, parent.Scope);
        return await transactions.ExecuteScopedAsync(
            ExecutionTransaction.Resume, message.CallId, incoming, scope,
            (context, ct) => parent is null
                ? Task.FromResult(ContinuationDisposition.Reconcile)
                : this.ResumeChildCoreAsync(context, message, original, ct), cancellationToken);
    }

    private async Task<ContinuationDisposition> ResumeChildCoreAsync(
        WorkflowTransactionContext context, DurableChildOutcomeMessage message, WorkflowChildCallDocument? original,
        CancellationToken cancellationToken)
    {
        var call = await context.Documents.LoadAsync<WorkflowChildCallDocument>(message.CallId, cancellationToken);
        if (call is null || call.Parent != message.Parent || (original is not null && original != call))
        {
            return ContinuationDisposition.Reconcile;
        }

        var active = await PostgresAllocator.LockGenerationAsync(
            context.Transaction, call.Parent.Tenant, call.Parent.Scope, cancellationToken);
        if (active != call.Parent.Generation)
        {
            return ContinuationDisposition.Superseded;
        }

        var parent = await WorkflowActivationStore.LoadRunWithCursorAsync(
            context, WorkflowRunDocument.Key(call.Parent), cancellationToken);
        if (parent?.Run == call.Parent && parent.NextNode == call.ParentNode && call.ItemKey is not null)
        {
            return await this.ResumeFirstChildAsync(context, parent, call, cancellationToken);
        }

        if (parent?.Run != call.Parent || parent.CursorId != call.Id || parent.NextNode != call.ParentNode)
        {
            return ContinuationDisposition.Ignored;
        }

        var terminal = await context.Documents.LoadAsync<WorkflowChildTerminalDocument>(call.Id, cancellationToken);
        if (terminal is null || terminal.Child != call.Child || terminal.StateSchema != call.ChildStateSchema)
        {
            return ContinuationDisposition.Reconcile;
        }

        var execution = this.RestoreExecution(parent, terminal.RecordedAt);
        var node = execution.Table.Nodes[call.ParentNode];
        if (node.Subworkflow is not { } link || link.Workflow != terminal.Child.Workflow ||
            parent.Run.ActivationId != terminal.Child.ActivationId || parent.Run.GraphDigest != terminal.Child.GraphDigest ||
            execution.Activation.FindWorkflow(link.Workflow)?.StateSchema != terminal.StateSchema)
        {
            return ContinuationDisposition.Reconcile;
        }

        var cursor = terminal.Outcome == EdgeKind.Success
            ? ResolveCursor(execution, execution.Table.FindEdge(call.ParentNode, EdgeKind.Next)?.Target,
                execution.Bindings.Invoke(link.Completion, [parent.State, terminal.State]), parent.LoopIterations)
            : new Cursor(null, parent.State, parent.LoopIterations);
        var entry = await this.EnterCursorAsync(context, execution, parent.Run, checked(parent.Revision + 1), cursor, null, null,
            terminal.RecordedAt, cancellationToken);
        var advanced = parent with
        {
            State = entry.Cursor.State,
            NextNode = entry.Cursor.Node,
            CursorId = entry.CursorId,
            FirstInvocation = parent.FirstInvocation ?? entry.FirstIntent?.InvocationId,
            CurrentInvocation = entry.SingleIntent?.InvocationId,
            Revision = checked(parent.Revision + 1),
            LoopIterations = entry.Cursor.Iterations,
            TerminalOutcome = entry.Cursor.Node is null ? terminal.Outcome : null,
        };
        context.Documents.Store(advanced);
        await StoreTerminalChildAsync(context, advanced, terminal.RecordedAt, cancellationToken);
        await context.ObserveWriteAsync("workflow-child-continuation", cancellationToken);
        await this.StageTerminalAsync(context, execution, entry, advanced, cancellationToken, childCall: call.Id);
        return ContinuationDisposition.Selected;
    }

    private async Task<DispatchIntent?> EnterChildAsync(
        WorkflowTransactionContext context, CoordinatorExecution parentExecution, WorkflowRunIdentity parent,
        string node, Cursor cursor, Guid callId, DateTimeOffset recordedAt, CancellationToken cancellationToken,
        ChildStart<JsonElement>? start = null)
    {
        var link = parentExecution.Table.Nodes[node].Subworkflow!;
        var child = parent with { Scope = $"{ChildScopePrefix}{callId:N}", Generation = 1, Workflow = link.Workflow };
        var execution = this.GetExecution(parentExecution.Activation, child, parentExecution.Inputs, recordedAt, parentExecution.IngressActor,
            parentExecution.WorkClass);
        var input = (start?.Input ?? parentExecution.Bindings.Invoke(link.Input, [cursor.State])).Clone();
        if (input.ValueKind == JsonValueKind.Undefined)
        {
            throw new InvalidOperationException("The subworkflow input must be valid state for the pinned schema.");
        }

        await context.EnlistChildScopeAsync(new RecoveryScope(child.Tenant, child.Scope), callId, cancellationToken);
        if (!await allocator.SetGenerationAsync(context.Transaction, child.Tenant, child.Scope, child.Generation, cancellationToken))
        {
            throw new InvalidOperationException("The child workflow scope has an unexpected active generation.");
        }

        await WorkflowActivationStore.EnsureActivationRecordedAsync(
            context,
            transactions.DataSource,
            transactions.DocumentStore,
            execution.Activation.Manifest,
            cancellationToken);
        var call = new WorkflowChildCallDocument(callId, parent, node, child, execution.Table.StateSchema) { ItemKey = start?.Key };
        context.Documents.Insert(call);
        var first = ResolveCursor(execution, execution.Table.Entry, input, ImmutableDictionary<string, int>.Empty);
        var entry = await this.EnterCursorAsync(context, execution, child, 1, first, null, null, recordedAt, cancellationToken);
        Guid childDocId = WorkflowRunDocument.Key(child);
        var document = new WorkflowRunDocument(childDocId, child, execution.Inputs,
            string.Empty, string.Empty, entry.Cursor.State, 1,
            entry.FirstIntent?.InvocationId, entry.SingleIntent?.InvocationId, entry.Cursor.Node, entry.CursorId, entry.Cursor.Iterations)
        {
            IngressActor = execution.IngressActor,
            ParentCallId = callId,
            WorkClass = execution.WorkClass,
            TerminalOutcome = entry.Cursor.Node is null ? EdgeKind.Success : null,
        };
        context.Documents.Insert(new WorkflowRunSeedDocument(childDocId, child, input.Clone()));
        context.Documents.Insert(document);
        await StoreTerminalChildAsync(context, document, recordedAt, cancellationToken, call);
        await context.ObserveWriteAsync("workflow-child-start", cancellationToken);
        await this.StageTerminalAsync(context, execution, entry, document, cancellationToken, childCall: call.Id);
        return entry.FirstIntent;
    }

    internal static Guid ChildCallId(WorkflowRunIdentity parent, long revision, string node)
    {
        var identity = FormattableString.Invariant($"bifrost-child-call-v1:{WorkflowRunDocument.Key(parent):N}:{revision}:{node}");
        return new Guid(SHA256.HashData(Encoding.UTF8.GetBytes(identity)).AsSpan(0, 16));
    }

    internal static async Task StoreTerminalChildAsync(
        WorkflowTransactionContext context, WorkflowRunDocument child, DateTimeOffset recordedAt, CancellationToken cancellationToken,
        WorkflowChildCallDocument? stagedCall = null)
    {
        if (child.ParentCallId is not { } callId || child.TerminalOutcome is not { } outcome)
        {
            return;
        }

        var call = stagedCall ?? await context.Documents.LoadAsync<WorkflowChildCallDocument>(callId, cancellationToken);
        if (call is null || call.Id != callId || call.Child != child.Run)
        {
            throw new InvalidOperationException("The terminal child outcome has no matching parent call.");
        }

        var order = call.ItemKey is null ? 0 : await NextChildSequenceAsync(context, call.Parent, cancellationToken);
        context.Documents.Insert(new WorkflowChildTerminalDocument(call.Id, child.Run, call.ChildStateSchema, outcome, child.State, recordedAt)
        {
            Sequence = order,
        });
        await context.SendTracedAsync(new DurableChildOutcomeMessage(call.Parent, call.Id));
        await context.ObserveWriteAsync("workflow-child-result", cancellationToken);
    }
}
