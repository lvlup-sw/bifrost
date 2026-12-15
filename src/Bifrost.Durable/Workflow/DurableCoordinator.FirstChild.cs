using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Npgsql;

namespace Bifrost.Durable.Workflow;

internal sealed record WorkflowChildSequence(Guid Id, long Last);
internal sealed record WorkflowChildConsumption(Guid Id, Guid WaitId);
internal sealed record ChildHandle(string Key, Guid CallId);
internal sealed record WorkflowChildWait(Guid Id, Guid ParentId, string Node, long Revision,
    ImmutableArray<ChildHandle> Members, ImmutableArray<Guid> Eligible)
{
    public Guid? Winner { get; init; }
    public long? Sequence { get; init; }
    public EdgeKind? Outcome { get; init; }
    public Guid? Successor { get; init; }
}

public sealed partial class DurableCoordinator
{
    // Children commit under independent run locks. Serialize only the order assignment and
    // membership checks for the shared parent, keeping the lock until the outbox commits.
    private static async Task LockChildOrderAsync(WorkflowTransactionContext context, Guid id, CancellationToken token)
    {
        await using var command = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended($1, 93648))",
            context.Transaction.Connection, context.Transaction);
        command.Parameters.AddWithValue(id.ToString("N"));
        await command.ExecuteNonQueryAsync(token);
    }

    private static async Task<long> NextChildSequenceAsync(WorkflowTransactionContext context, WorkflowRunIdentity parent, CancellationToken token)
    {
        var id = WorkflowRunDocument.Key(parent);
        var staged = context.ChildSequences ??= [];
        if (!staged.TryGetValue(id, out long last))
        {
            await LockChildOrderAsync(context, id, token);
            last = (await context.Documents.LoadAsync<WorkflowChildSequence>(id, token))?.Last ?? 0;
        }

        long next = checked(last + 1);
        staged[id] = next;
        context.Documents.Store(new WorkflowChildSequence(id, next));
        return next;
    }

    private async Task<CursorEntry?> RegisterChildWaitAsync(
        WorkflowTransactionContext context, CoordinatorExecution execution, WorkflowRunIdentity run,
        long revision, Cursor cursor, ImmutableArray<ChildHandle> retained, DateTimeOffset now, CancellationToken token,
        bool draining = false)
    {
        var node = cursor.Node!;
        var link = execution.Table.Nodes[node].Subworkflow!;
        var parentId = WorkflowRunDocument.Key(run);
        await LockChildOrderAsync(context, parentId, token);
        var selection = draining
            ? new ChildSelection<JsonElement>([], [.. retained.Select(m => m.Key)], retained.IsEmpty)
            : ChildSelectionRules.Read(execution.Bindings.Invoke(link.Input, [cursor.State]), retained.Select(m => m.Key),
                link.MaxOutstanding!.Value);
        if (selection.Complete) return null;

        var id = ChildCallId(run, revision, node);
        var members = retained.ToBuilder();
        DispatchIntent? first = null;
        foreach (var start in selection.Starts)
        {
            var call = ChildSelectionRules.Id(id, start.Key);
            var intent = await this.EnterChildAsync(context, execution, run, node, cursor, call, now, token, start);
            first ??= intent;
            members.Add(new(start.Key, call));
            context.Record(run, "ChildStarted", node, now, call, detail: start.Key);
        }

        var eligible = selection.Eligible.ToHashSet(StringComparer.Ordinal);
        var wait = new WorkflowChildWait(id, parentId, node, revision, members.ToImmutable(),
            [.. members.Where(m => eligible.Contains(m.Key)).Select(m => m.CallId)]);
        context.Documents.Insert(wait);
        context.Record(run, "ChildWaitOpened", node, now, id);
        await WakeEarlierChildAsync(context, run, retained.Where(m => eligible.Contains(m.Key)).Select(m => m.CallId).ToArray(), token);
        return new(cursor, id, FirstIntent: first);
    }

    private static async Task WakeEarlierChildAsync(
        WorkflowTransactionContext context, WorkflowRunIdentity run, Guid[] retained, CancellationToken token)
    {
        if (retained.Length == 0) return;
        var receipts = await context.Documents.LoadManyAsync<WorkflowChildTerminalDocument>(token, retained);
        if (receipts.Count > 0)
        {
            await context.SendTracedAsync(new DurableChildOutcomeMessage(run, receipts[0].Id));
        }
    }

    private static async Task<WorkflowRunDocument> DrainChildWaitAsync(WorkflowTransactionContext context,
        WorkflowRunDocument parent, WorkflowRollbackState rollback, DateTimeOffset now, CancellationToken token)
    {
        await LockChildOrderAsync(context, parent.Id, token);
        var wait = await context.Documents.LoadAsync<WorkflowChildWait>(parent.CursorId!.Value, token);
        if (wait is null || wait.ParentId != parent.Id || wait.Node != parent.NextNode ||
            wait.Revision != parent.Revision || wait.Winner is not null)
        {
            throw new InvalidOperationException("The active child wait does not match the parent revision.");
        }

        var draining = parent with { Rollback = rollback, Revision = checked(parent.Revision + 1) };
        var outstanding = wait.Members.Select(m => m.CallId).ToArray();
        context.Documents.Store(wait with { Revision = draining.Revision, Eligible = [.. outstanding] });
        context.Documents.Store(draining);
        context.Record(parent.Run, "ChildDrainRequested", wait.Node, now, rollback.RollbackId);
        await WakeEarlierChildAsync(context, parent.Run, outstanding, token);
        return draining;
    }

    private async Task<ContinuationDisposition> ResumeFirstChildAsync(WorkflowTransactionContext context,
        WorkflowRunDocument parent, WorkflowChildCallDocument source, CancellationToken token)
    {
        if (parent.CursorId is not { } id || parent.CurrentInvocation is not null) return ContinuationDisposition.Ignored;
        await LockChildOrderAsync(context, parent.Id, token);
        var wait = await context.Documents.LoadAsync<WorkflowChildWait>(id, token);
        if (wait is null || wait.ParentId != parent.Id || wait.Node != parent.NextNode || wait.Revision != parent.Revision ||
            wait.Winner.HasValue || !wait.Members.Any(m => m.CallId == source.Id && m.Key == source.ItemKey))
        {
            return ContinuationDisposition.Ignored;
        }

        var terminals = await context.Documents.LoadManyAsync<WorkflowChildTerminalDocument>(token, wait.Eligible.ToArray());
        var terminal = terminals.OrderBy(t => t.Sequence).ThenBy(t => t.Id).FirstOrDefault();
        if (terminal is null) return ContinuationDisposition.Ignored;

        var call = terminal.Id == source.Id ? source : await context.Documents.LoadAsync<WorkflowChildCallDocument>(terminal.Id, token);
        var execution = this.RestoreExecution(parent, terminal.RecordedAt);
        var link = execution.Table.Nodes[wait.Node].Subworkflow;
        if (link?.MaxOutstanding is null || call?.ItemKey is not { } key || terminal.Sequence < 1 ||
            call.Parent != parent.Run || call.ParentNode != wait.Node || call.Child != terminal.Child ||
            call.ChildStateSchema != terminal.StateSchema || link.Workflow != call.Child.Workflow ||
            call.Child.Tenant != parent.Run.Tenant || call.Child.ActivationId != parent.Run.ActivationId ||
            call.Child.GraphDigest != parent.Run.GraphDigest || call.Child.Scope != $"{ChildScopePrefix}{call.Id:N}" ||
            execution.Activation.FindWorkflow(link.Workflow)?.StateSchema != terminal.StateSchema ||
            !wait.Members.Contains(new(key, call.Id)) || terminal.Outcome is not (EdgeKind.Success or EdgeKind.Failure or EdgeKind.Cancelled))
        {
            return ContinuationDisposition.Reconcile;
        }

        var remaining = wait.Members.Remove(new(key, call.Id));
        var revision = checked(parent.Revision + 1);
        var state = parent.Rollback is not null ? parent.State : ChildSelectionRules.Fold(execution.Bindings, link, parent.State,
            new(key, call.Id, terminal.Outcome, terminal.State));
        var cursor = new Cursor(wait.Node, state, parent.LoopIterations);
        context.Documents.Insert(new WorkflowChildConsumption(call.Id, id));
        context.Record(parent.Run, "ChildSelected", wait.Node, terminal.RecordedAt, call.Id, detail: terminal.Outcome.ToString());
        var entry = await this.RegisterChildWaitAsync(context, execution, parent.Run, revision, cursor,
            remaining, terminal.RecordedAt, token, draining: parent.Rollback is not null);
        var selected = wait with { Winner = call.Id, Sequence = terminal.Sequence, Outcome = terminal.Outcome };
        if (entry is null && parent.Rollback is not null)
        {
            var (saved, _) = await this.AdvanceRollbackAsync(context, parent with { Revision = revision }, execution,
                terminal.RecordedAt, token, parent.LastTerminalInvocation);
            context.Documents.Store(selected with { Successor = saved.CursorId });
        }
        else
        {
            entry ??= await this.EnterCursorAsync(context, execution, parent.Run, revision,
                ResolveCursor(execution, execution.Table.FindEdge(wait.Node, EdgeKind.Next)?.Target, state, parent.LoopIterations),
                null, null, terminal.RecordedAt, token);
            var advanced = parent with
            {
                State = entry.Cursor.State,
                NextNode = entry.Cursor.Node,
                CursorId = entry.CursorId,
                FirstInvocation = parent.FirstInvocation ?? entry.FirstIntent?.InvocationId,
                CurrentInvocation = entry.SingleIntent?.InvocationId,
                Revision = revision,
                LoopIterations = entry.Cursor.Iterations,
                TerminalOutcome = entry.Cursor.Node is null ? EdgeKind.Success : null,
            };
            context.Documents.Store(selected with { Successor = advanced.CursorId });
            context.Documents.Store(advanced);
            await StoreTerminalChildAsync(context, advanced, terminal.RecordedAt, token);
            await this.StageTerminalAsync(context, execution, entry, advanced, token, childCall: call.Id);
        }

        await context.ObserveWriteAsync("workflow-child-continuation", token);
        return ContinuationDisposition.Selected;
    }
}
