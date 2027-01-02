// -----------------------------------------------------------------------
// <copyright file="WorkflowPlanner.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Globalization;
using System.Text.Json;
using Bifrost.Execution.Portable;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution.Continuation;

/// <summary>The use of an identity that the planner asks its host for.</summary>
internal enum WorkflowIdentityRole
{
    /// <summary>The identity of one job invocation of a dispatch visit.</summary>
    Invocation,

    /// <summary>The identity of one job invocation that undoes a completed visit.</summary>
    CompensationInvocation,
}

/// <summary>
/// The ordered source of identities of one host. The planner makes no identity itself. It asks this source
/// each time it needs one, in a fixed order, so the same source gives the same plan.
/// </summary>
internal interface IWorkflowIdentitySource
{
    /// <summary>Gives the next identity for one use at one node.</summary>
    /// <param name="role">What the identity is for.</param>
    /// <param name="workflow">The workflow that the planner serves.</param>
    /// <param name="node">The node that the identity belongs to.</param>
    /// <returns>An identity that is not empty.</returns>
    Guid Next(WorkflowIdentityRole role, VersionedKey workflow, string node);
}

/// <summary>
/// The position of one run, or of one fork arm, in its workflow. The planner moves it in place.
/// When a function throws, the cursor keeps the node that failed and the state from before that node.
/// </summary>
/// <param name="node">The index of the node to visit next, or a negative number when there is none.</param>
/// <param name="state">The state at that node. It must not depend on a document that can be disposed.</param>
/// <param name="iterations">The completed iterations of each loop, by loop slot. The planner writes to this array.</param>
internal struct PlanCursor(int node, JsonElement state, int[] iterations)
{
    private WorkflowStateValue stateValue = WorkflowStateValue.FromJson(state);

    /// <summary>Gets or sets the index of the node to visit next. A negative number means that no node follows.</summary>
    public int Node { get; set; } = node;

    /// <summary>Gets or sets the materialized JSON state at <see cref="Node"/>.</summary>
    public JsonElement State
    {
        readonly get => this.stateValue.Json;
        set => this.stateValue = WorkflowStateValue.FromJson(value);
    }

    /// <summary>Gets or sets the live state value (JSON or typed CLR state) carried across pure transitions.</summary>
    internal WorkflowStateValue StateValue
    {
        readonly get => this.stateValue;
        set => this.stateValue = value;
    }

    /// <summary>Gets the completed iterations of each loop, by loop slot.</summary>
    public int[] Iterations { get; } = iterations;
}

/// <summary>How one dispatch visit ended, as the reducer of its outcome edge reads it.</summary>
/// <param name="kind">The outcome edge kind.</param>
/// <param name="result">The job result of a success. It is not read for another kind.</param>
/// <param name="failureCode">The failure or review code, or null for the default code of the kind.</param>
/// <param name="detail">The detail text of an outcome that is not a success.</param>
/// <param name="generation">The generation of the run, which a superseded outcome reports.</param>
internal readonly struct WorkflowDispatchOutcome(EdgeKind kind, JsonElement result, string? failureCode, string? detail, long generation)
{
    /// <summary>Gets the outcome edge kind.</summary>
    public EdgeKind Kind { get; } = kind;

    /// <summary>Makes the second argument of the reducer of the outcome edge.</summary>
    /// <param name="portable">
    /// True for a format 4 program. The argument then has the wire shape of the contract, where a member without a value is absent.
    /// </param>
    /// <returns>The job result of a success, or the record that describes another outcome.</returns>
    public JsonElement ReducerArgument(bool portable = false) => portable ? this.PortableArgument() : this.Kind switch
    {
        EdgeKind.Success => result,
        EdgeKind.Failure => JsonSerializer.SerializeToElement(
            new DispatchFailure(failureCode ?? "failed", detail), ContinuationJsonContext.Default.DispatchFailure),
        EdgeKind.Cancelled => JsonSerializer.SerializeToElement(
            new DispatchCancellation(detail), ContinuationJsonContext.Default.DispatchCancellation),
        EdgeKind.Superseded => JsonSerializer.SerializeToElement(
            new DispatchSupersession(generation), ContinuationJsonContext.Default.DispatchSupersession),
        EdgeKind.ReviewRequired => JsonSerializer.SerializeToElement(
            new DispatchReviewRequired(failureCode ?? "review-required", detail),
            ContinuationJsonContext.Default.DispatchReviewRequired),
        _ => throw new InvalidOperationException("The outcome has no reducer argument."),
    };

    private JsonElement PortableArgument() => this.Kind switch
    {
        EdgeKind.Success => result,
        EdgeKind.Failure => PortableInputs.Failure(failureCode ?? "failed", detail),
        EdgeKind.Cancelled => PortableInputs.Cancellation(detail),
        EdgeKind.Superseded => PortableInputs.Supersession(generation),
        EdgeKind.ReviewRequired => PortableInputs.Review(failureCode ?? "review-required", detail),
        _ => throw new InvalidOperationException("The outcome has no reducer argument."),
    };
}

/// <summary>
/// The functions of one call of the walk. They evaluate each step and each guard for the state of the cursor.
/// A legacy catalog keeps live typed CLR state in <see cref="WorkflowStateValue"/> across pure transitions,
/// and a format 4 program runs the flat plan in one frame, which holds the state until the walk stops.
/// </summary>
/// <param name="bindings">The functions of the host.</param>
/// <param name="plan">The flat plan of a format 4 program, or null for a legacy catalog.</param>
internal struct WalkFunctions(IContinuationBindings bindings, PortableWorkflowPlan? plan)
{
    private PortableFrame? frame;

    /// <summary>Gets the first workflow-code failure recorded during this walk, or null when none occurred.</summary>
    public WorkflowCodeFailure? Failure { get; private set; }

    /// <summary>Evaluates a guard for the state.</summary>
    /// <param name="function">The guard function.</param>
    /// <param name="node">The slot index of the branch or the loop.</param>
    /// <param name="index">The position of the guard in the routes of the node, or a negative number when it is not known.</param>
    /// <param name="state">The state at the node. A format 4 walk reads the state of its frame instead.</param>
    /// <returns>The result of the guard, or false if evaluation failed (with <see cref="Failure"/> populated).</returns>
    public bool Guard(BindingReference function, int node, int index, in WorkflowStateValue state)
    {
        if (this.Failure is not null)
        {
            return false;
        }

        if (plan is null)
        {
            return this.UnwrapBool(WorkflowCodeGateway.InvokeGuard(bindings, function, in state, "guard"));
        }

        var program = plan.Guard(node, index, function);
        var portableOutcome = WorkflowCodeGateway.TestPortableGuard(
            this.frame ??= PortableFrame.Rent(plan.Counters, state.Json),
            program,
            function.Id);
        return this.UnwrapBool(portableOutcome);
    }

    /// <summary>Applies the function of a step to the state of the cursor.</summary>
    /// <param name="function">The step function.</param>
    /// <param name="node">The slot index of the step.</param>
    /// <param name="cursor">The cursor. A legacy step updates its live typed state. A format 4 step changes the state of the frame.</param>
    public void Step(BindingReference function, int node, ref PlanCursor cursor)
    {
        if (this.Failure is not null)
        {
            return;
        }

        if (plan is null)
        {
            var stepOutcome = WorkflowCodeGateway.InvokeStateStep(bindings, function, cursor.StateValue, "step");
            var (ok, nextState, failure) = stepOutcome.Match(
                static value => (true, value, (WorkflowCodeFailure?)null),
                static err => (false, default(WorkflowStateValue), (WorkflowCodeFailure?)err));
            if (!ok)
            {
                this.Failure = failure;
                return;
            }

            cursor.StateValue = nextState;
            return;
        }

        var program = plan.Step(node, function);
        var portableStep = WorkflowCodeGateway.ApplyPortableStep(
            this.frame ??= PortableFrame.Rent(plan.Counters, cursor.State),
            program,
            function.Id);
        this.Failure = portableStep.Match(static _ => (WorkflowCodeFailure?)null, static err => err);
    }

    /// <summary>
    /// Ends the call of the walk. A format 4 walk writes the state of its frame to the cursor once,
    /// and a typed catalog walk materializes live CLR state to JSON once on exit.
    /// </summary>
    /// <param name="cursor">The cursor.</param>
    public WorkflowCodeFailure? Complete(ref PlanCursor cursor)
    {
        if (this.frame is { } open)
        {
            this.frame = null;
            using var returnScope = new FrameReturnScope(open);
            cursor.State = open.State();
            return this.Failure;
        }

        if (!cursor.StateValue.HasJson && cursor.StateValue.HasTyped)
        {
            var materialized = WorkflowCodeGateway.MaterializeState(bindings, cursor.StateValue, "step");
            var (ok, json, failure) = materialized.Match(
                static value => (true, value, (WorkflowCodeFailure?)null),
                static err => (false, default(JsonElement), (WorkflowCodeFailure?)err));
            if (!ok)
            {
                this.Failure ??= failure;
                return this.Failure;
            }

            cursor.State = json;
        }

        return this.Failure;
    }

    /// <summary>Returns any open portable frame if the walk aborted early.</summary>
    public void ReleaseFrame()
    {
        if (this.frame is not { } open)
        {
            return;
        }

        this.frame = null;
        open.Return();
    }

    private bool UnwrapBool(WorkflowCodeOutcome<bool> outcome)
    {
        var (ok, value, failure) = outcome.Match(
            static result => (true, result, (WorkflowCodeFailure?)null),
            static err => (false, false, (WorkflowCodeFailure?)err));
        if (!ok)
        {
            this.Failure = failure;
            return false;
        }

        return value;
    }

    [Bifrost.Conventions.MustScopeResource]
    [Bifrost.Conventions.ResourcePrimitive]
    private readonly struct FrameReturnScope(PortableFrame frame) : IDisposable
    {
        public void Dispose() => frame.Return();
    }
}

/// <summary>The values that the functions of one dispatch give for one new visit.</summary>
/// <param name="invocationId">The identity of the job invocation, from the identity source of the host.</param>
/// <param name="request">The job request. It can depend on a document of the function, so a host that keeps it must copy it.</param>
/// <param name="operation">The operation key, already checked against the identifier format.</param>
/// <param name="deadline">The admission deadline in UTC.</param>
internal readonly struct PreparedDispatch(Guid invocationId, JsonElement request, string operation, DateTimeOffset deadline)
{
    /// <summary>Gets the identity of the job invocation.</summary>
    public Guid InvocationId { get; } = invocationId;

    /// <summary>Gets the job request.</summary>
    public JsonElement Request { get; } = request;

    /// <summary>Gets the operation key.</summary>
    public string Operation { get; } = operation;

    /// <summary>Gets the admission deadline in UTC.</summary>
    public DateTimeOffset Deadline { get; } = deadline;
}

/// <summary>
/// The one planner of a compiled workflow. It decides how a run moves: it walks the nodes that need no host work,
/// selects the edge that leaves a node for an outcome, and prepares the request of a dispatch.
/// The local runner and <see cref="ContinuationPlanner"/> both use it, so these rules exist once.
/// </summary>
/// <remarks>
/// The planner is deterministic. It reads the transition table, the cursor, the outcome and the functions of the host,
/// and nothing else. It reads no clock and makes no identity: a host gives it identities through
/// <see cref="IWorkflowIdentitySource"/> and each instant as an argument. It is synchronous and keeps no state between calls,
/// so one instance serves every run of its workflow at the same time.
/// </remarks>
/// <param name="table">The transition table of the workflow, with its integer node slots.</param>
/// <param name="bindings">The functions of the host. A legacy catalog gives its generated delegates here.</param>
internal sealed class WorkflowPlanner(WorkflowTransitionTable table, IContinuationBindings bindings)
{
    /// <summary>
    /// The largest number of nodes that one call of <see cref="Walk"/> visits.
    /// A host checks for cancellation between calls, so a long loop of pure nodes cannot hold it for long.
    /// </summary>
    internal const int SegmentLimit = PortableLimits.SegmentNodes;

    private readonly PortableFunctions? portable = bindings as PortableFunctions;
    private readonly PortableWorkflowPlan? plan = (bindings as PortableFunctions)?.PlanFor(table);

    /// <summary>Gets the transition table that this planner reads.</summary>
    public WorkflowTransitionTable Table => table;

    /// <summary>Gets the functions that this planner evaluates.</summary>
    public IContinuationBindings Functions => bindings;

    /// <summary>
    /// Gets the planners of the other workflows of the same program, built on the same functions. A host finds the planner
    /// of a child workflow here, so a run that took its functions from a cache plans each child with the same functions.
    /// </summary>
    public FrozenDictionary<VersionedKey, WorkflowPlanner> Siblings { get; private set; } = FrozenDictionary<VersionedKey, WorkflowPlanner>.Empty;

    /// <summary>
    /// Gets a value that tells whether the workflow belongs to a format 4 program. Its functions are expressions,
    /// and each named input of a function has the wire shape of the contract.
    /// </summary>
    public bool IsPortable => this.portable is not null;

    /// <summary>Builds one planner for each workflow of a program, all on the same functions, and links them as siblings.</summary>
    /// <param name="tables">The transition tables of the program.</param>
    /// <param name="bindings">The functions of the program.</param>
    /// <returns>The planners by workflow key.</returns>
    public static FrozenDictionary<VersionedKey, WorkflowPlanner> CreateSet(IEnumerable<WorkflowTransitionTable> tables, IContinuationBindings bindings)
    {
        var map = new Dictionary<VersionedKey, WorkflowPlanner>();
        foreach (var each in tables)
        {
            map[each.Key] = new WorkflowPlanner(each, bindings);
        }

        var set = map.ToFrozenDictionary();
        foreach (var planner in set.Values)
        {
            planner.Siblings = set;
        }

        return set;
    }

    /// <summary>Makes the cursor of a new run at the entry node, with every loop at zero iterations.</summary>
    /// <param name="state">The first state of the run.</param>
    /// <returns>The cursor at the entry node.</returns>
    /// <exception cref="KeyNotFoundException">The entry node is not in the workflow.</exception>
    public PlanCursor Enter(JsonElement state)
    {
        int entry = table.EntryIndex;
        if (entry < 0)
        {
            _ = table.Nodes[table.Entry];
        }

        return new PlanCursor(entry, state, table.LoopCount == 0 ? [] : new int[table.LoopCount]);
    }

    /// <summary>
    /// The walk. It runs steps, branches and loops from the cursor until it reaches a boundary:
    /// a node of another kind, the node <paramref name="stopAt"/>, or the end of the edges.
    /// Returns a closed outcome instead of throwing when workflow code fails (U-12, U-19).
    /// </summary>
    /// <param name="cursor">The position to move.</param>
    /// <param name="stopAt">The index of an optional extra stop node.</param>
    /// <returns>A closed outcome indicating whether any node was visited, or the workflow-code failure.</returns>
    public WorkflowCodeOutcome<bool> TryWalk(ref PlanCursor cursor, int stopAt = -1)
    {
        var functions = new WalkFunctions(bindings, this.plan);
        using var completion = new WalkCompletionScope(ref functions);
        var entrance = cursor.State;
        try
        {
            return this.WalkSegment(ref cursor, stopAt, ref functions);
        }
        catch (OperationCanceledException) when (cursor.StateValue is { HasTyped: true, HasJson: false })
        {
            if (functions.Complete(ref cursor) is not null)
            {
                cursor.State = entrance;
            }

            throw;
        }
    }

    private WorkflowCodeOutcome<bool> WalkSegment(ref PlanCursor cursor, int stopAt, ref WalkFunctions functions)
    {
        int visited = 0;
        while (visited < SegmentLimit && cursor.Node >= 0 && cursor.Node != stopAt)
        {
            ref readonly var slot = ref table.SlotAt(cursor.Node);
            if (!this.TryAdvanceWalkNode(in slot, ref functions, ref cursor, out var failure))
            {
                var finishFailure = functions.Complete(ref cursor) ?? failure;
                return finishFailure is not null
                    ? WorkflowCodeOutcome<bool>.Failed(finishFailure)
                    : WorkflowCodeOutcome<bool>.Succeeded(visited != 0);
            }

            visited++;
            if (this.plan is not null)
            {
                PortableBudget.Current?.ChargeNodes(1);
            }
        }

        var completeFailure = functions.Complete(ref cursor);
        return completeFailure is not null
            ? WorkflowCodeOutcome<bool>.Failed(completeFailure)
            : WorkflowCodeOutcome<bool>.Succeeded(visited != 0);
    }

    /// <summary>
    /// The walk. It runs steps, branches and loops from the cursor until it reaches a boundary:
    /// a node of another kind, the node <paramref name="stopAt"/>, or the end of the edges.
    /// </summary>
    /// <param name="cursor">The position to move.</param>
    /// <param name="stopAt">The index of a node that also stops the walk, or a negative number.</param>
    /// <returns>True when the walk visited at least one node; false when already at a boundary.</returns>
    public bool Walk(ref PlanCursor cursor, int stopAt = -1) =>
        this.TryWalk(ref cursor, stopAt).Match(static moved => moved, static failure => Rethrow<bool>(failure));

    /// <summary>Boundary selection. It finds the edge that leaves a node for one outcome kind.</summary>
    /// <param name="slot">The node that the run leaves.</param>
    /// <param name="kind">The outcome: a dispatch result, an approval decision, a signal, a timeout or the plain next edge.</param>
    /// <param name="targetIndex">The slot index of the target, for <see cref="Target(EdgeDefinition?, int)"/>.</param>
    /// <returns>The edge, or null when the node has no edge of this kind.</returns>
    /// <exception cref="InvalidOperationException">The node has no edge array.</exception>
    public EdgeDefinition? Edge(in WorkflowTransitionTable.NodeSlot slot, EdgeKind kind, out int targetIndex)
    {
        if (!slot.EdgesInitialized)
        {
            _ = table.FindEdge(slot.Key, kind);
        }

        return slot.FindEdge(kind, out targetIndex);
    }

    /// <summary>Gives the node index that an edge leads to.</summary>
    /// <param name="edge">The selected edge, or null.</param>
    /// <param name="targetIndex">The slot index that <see cref="Edge"/> gave for it.</param>
    /// <returns>The index of the target, or -1 when the edge is null or ends the run.</returns>
    /// <exception cref="KeyNotFoundException">The edge names a node that is not in the workflow.</exception>
    public int Target(EdgeDefinition? edge, int targetIndex)
    {
        if (edge is null || targetIndex == -1)
        {
            return -1;
        }

        if (targetIndex >= 0)
        {
            return targetIndex;
        }

        _ = table.Nodes[edge.Target!];
        return -1;
    }

    /// <summary>Gives the node index that an edge leads to, when only the edge is known.</summary>
    /// <param name="edge">The selected edge.</param>
    /// <returns>The index of the target, or -1 when the edge ends the run.</returns>
    public int Target(EdgeDefinition edge) => this.Target(edge, table.ResolveTargetIndex(edge.Target));

    /// <summary>Moves the cursor along the edge of one kind from its node, without a reducer.</summary>
    /// <param name="cursor">The position to move. Its node must be a valid index.</param>
    /// <param name="kind">The edge kind to take.</param>
    /// <returns>The edge, or null when the node has none of this kind. The cursor then has no next node.</returns>
    public EdgeDefinition? Follow(ref PlanCursor cursor, EdgeKind kind)
    {
        var edge = this.Edge(in table.SlotAt(cursor.Node), kind, out int target);
        cursor.Node = this.Target(edge, target);
        return edge;
    }

    /// <summary>Applies the reducer of an outcome edge that reads only the state, returning a closed outcome.</summary>
    /// <param name="edge">The selected edge.</param>
    /// <param name="state">The state before the edge.</param>
    /// <returns>The closed reducer outcome.</returns>
    public WorkflowCodeOutcome<JsonElement> TryReduce(EdgeDefinition edge, JsonElement state) =>
        edge.Function is { } reducer
            ? WorkflowCodeGateway.InvokeCloned(bindings, reducer, System.Runtime.InteropServices.MemoryMarshal.CreateReadOnlySpan(ref state, 1), "reducer")
            : WorkflowCodeOutcome<JsonElement>.Succeeded(state);

    /// <summary>Applies the reducer of an outcome edge that reads only the state, such as the edge of a signal timeout.</summary>
    /// <param name="edge">The selected edge.</param>
    /// <param name="state">The state before the edge.</param>
    /// <returns>The new state, or <paramref name="state"/> itself when the edge has no reducer.</returns>
    public JsonElement Reduce(EdgeDefinition edge, JsonElement state) =>
        this.TryReduce(edge, state).Match(static value => value, static failure => Rethrow<JsonElement>(failure));

    /// <summary>Applies the reducer of a route that reads the state and one more value, returning a closed outcome.</summary>
    /// <param name="edge">The selected edge.</param>
    /// <param name="state">The state before the edge.</param>
    /// <param name="argument">The second value.</param>
    /// <returns>The closed reducer outcome.</returns>
    public WorkflowCodeOutcome<JsonElement> TryReduce(EdgeDefinition edge, JsonElement state, JsonElement argument) =>
        edge.Function is { } reducer
            ? this.TryEvaluate(reducer, state, argument)
            : WorkflowCodeOutcome<JsonElement>.Succeeded(state);

    /// <summary>
    /// Applies the reducer of a route that reads the state and one more value, such as the payload of a signal.
    /// A route without a reducer keeps the state, as the contract says for an absent reducer.
    /// </summary>
    /// <param name="edge">The selected edge.</param>
    /// <param name="state">The state before the edge.</param>
    /// <param name="argument">The second value.</param>
    /// <returns>The new state, or <paramref name="state"/> itself when the edge has no reducer.</returns>
    public JsonElement Reduce(EdgeDefinition edge, JsonElement state, JsonElement argument) =>
        this.TryReduce(edge, state, argument).Match(static value => value, static failure => Rethrow<JsonElement>(failure));

    /// <summary>Applies the reducer of a dispatch outcome edge, returning a closed outcome.</summary>
    /// <param name="edge">The selected edge.</param>
    /// <param name="state">The state before the edge.</param>
    /// <param name="outcome">How the visit ended.</param>
    /// <returns>The closed reducer outcome.</returns>
    public WorkflowCodeOutcome<JsonElement> TryReduce(EdgeDefinition edge, JsonElement state, in WorkflowDispatchOutcome outcome)
    {
        if (edge.Function is not { } reducer)
        {
            return WorkflowCodeOutcome<JsonElement>.Succeeded(state);
        }

        ReadOnlySpan<JsonElement> args = [state, outcome.ReducerArgument(this.IsPortable)];
        return WorkflowCodeGateway.InvokeCloned(bindings, reducer, args, "reducer");
    }

    /// <summary>Applies the reducer of a dispatch outcome edge.</summary>
    /// <param name="edge">The selected edge.</param>
    /// <param name="state">The state before the edge.</param>
    /// <param name="outcome">How the visit ended. Its reducer argument is made only when the edge has a reducer.</param>
    /// <returns>The new state, or <paramref name="state"/> itself when the edge has no reducer.</returns>
    public JsonElement Reduce(EdgeDefinition edge, JsonElement state, in WorkflowDispatchOutcome outcome) =>
        this.TryReduce(edge, state, in outcome).Match(static value => value, static failure => Rethrow<JsonElement>(failure));

    /// <summary>Applies the completion function of a single child call to the state of the parent, returning a closed outcome.</summary>
    /// <param name="link">The child call of the node.</param>
    /// <param name="state">The state of the parent before the fold.</param>
    /// <param name="callId">The identity of the call.</param>
    /// <param name="outcome">The route kind of the child outcome.</param>
    /// <param name="child">The final state of the child.</param>
    /// <returns>The closed fold outcome.</returns>
    public WorkflowCodeOutcome<JsonElement> TryFoldChild(SubworkflowDefinition link, JsonElement state, Guid callId, EdgeKind outcome, JsonElement child) =>
        this.TryEvaluate(link.Completion, state, this.IsPortable ? PortableInputs.Child(null, callId, outcome, child) : child);

    /// <summary>Applies the completion function of a single child call to the state of the parent.</summary>
    /// <param name="link">The child call of the node.</param>
    /// <param name="state">The state of the parent before the fold.</param>
    /// <param name="callId">The identity of the call.</param>
    /// <param name="outcome">The route kind of the child outcome.</param>
    /// <param name="child">The final state of the child.</param>
    /// <returns>The new state of the parent.</returns>
    public JsonElement FoldChild(SubworkflowDefinition link, JsonElement state, Guid callId, EdgeKind outcome, JsonElement child) =>
        this.TryFoldChild(link, state, callId, outcome, child).Match(static value => value, static failure => Rethrow<JsonElement>(failure));

    /// <summary>Makes the compensation argument of the functions that undo a visit.</summary>
    /// <param name="context">The compensation context.</param>
    /// <returns>The context as JSON. For a format 4 program it has the wire shape of the input <c>compensation</c>.</returns>
    public JsonElement CompensationArgument(CompensationContext context) => this.IsPortable
        ? PortableInputs.Compensation(context)
        : JsonSerializer.SerializeToElement(context, ContinuationJsonContext.Default.CompensationContext);

    /// <summary>Gives the outcome name of a fork arm as the merge function of the join reads it.</summary>
    /// <param name="outcome">The name that the host uses.</param>
    /// <returns>The same name for a legacy catalog. For a format 4 program, the name of the route kind that ended the arm.</returns>
    public string ArmOutcome(string outcome) => this.IsPortable ? PortableInputs.ArmOutcome(outcome) : outcome;

    /// <summary>Evaluates a join merge binding directly over completed arm outcomes without JSON array re-parsing.</summary>
    public WorkflowCodeOutcome<JsonElement> TryJoin(BindingReference merge, JsonElement seed, ReadOnlySpan<JoinArmOutcome> arms) =>
        WorkflowCodeGateway.TryInvokeJoin(bindings, merge, WorkflowStateValue.FromJson(seed), arms, "join-merge");

    /// <summary>Evaluates a join merge binding directly over completed arm outcomes without JSON array re-parsing.</summary>
    public JsonElement Join(BindingReference merge, JsonElement seed, ReadOnlySpan<JoinArmOutcome> arms) =>
        this.TryJoin(merge, seed, arms).Match(static value => value, static failure => Rethrow<JsonElement>(failure));

    /// <summary>Evaluates a function that reads only the state, returning a closed outcome.</summary>
    /// <param name="function">The function to evaluate.</param>
    /// <param name="state">The state.</param>
    /// <returns>The closed outcome holding the cloned value.</returns>
    public WorkflowCodeOutcome<JsonElement> TryEvaluate(BindingReference function, JsonElement state) =>
        WorkflowCodeGateway.InvokeCloned(bindings, function, System.Runtime.InteropServices.MemoryMarshal.CreateReadOnlySpan(ref state, 1), "evaluate");

    /// <summary>Evaluates a function that reads only the state, such as the input of a child workflow.</summary>
    /// <param name="function">The function to evaluate.</param>
    /// <param name="state">The state.</param>
    /// <returns>The value, copied away from the document of the function.</returns>
    public JsonElement Evaluate(BindingReference function, JsonElement state) =>
        this.TryEvaluate(function, state).Match(static value => value, static failure => Rethrow<JsonElement>(failure));

    /// <summary>Evaluates a function that reads the state and one more value, returning a closed outcome.</summary>
    /// <param name="function">The function to evaluate.</param>
    /// <param name="state">The state.</param>
    /// <param name="argument">The second value.</param>
    /// <returns>The closed outcome holding the cloned value.</returns>
    public WorkflowCodeOutcome<JsonElement> TryEvaluate(BindingReference function, JsonElement state, JsonElement argument)
    {
        ReadOnlySpan<JsonElement> args = [state, argument];
        return WorkflowCodeGateway.InvokeCloned(bindings, function, args, "evaluate");
    }

    /// <summary>
    /// Evaluates a function that reads the state and one more value: the fold of a child result, the reducer of a signal,
    /// the merge of a join, or the function that undoes a visit.
    /// </summary>
    /// <param name="function">The function to evaluate.</param>
    /// <param name="state">The state.</param>
    /// <param name="argument">The second value.</param>
    /// <returns>The value, copied away from the document of the function.</returns>
    public JsonElement Evaluate(BindingReference function, JsonElement state, JsonElement argument) =>
        this.TryEvaluate(function, state, argument).Match(static value => value, static failure => Rethrow<JsonElement>(failure));

    /// <summary>Gives the time that a sleep node waits, returning a closed outcome.</summary>
    /// <param name="node">The key of the sleep node.</param>
    /// <param name="definition">The sleep node.</param>
    /// <param name="state">The state at the node.</param>
    /// <returns>The closed duration outcome.</returns>
    public WorkflowCodeOutcome<TimeSpan> TrySleepDuration(string node, NodeDefinition definition, JsonElement state)
    {
        if (this.portable is not null && definition.Function is { Expression: not null, OutputSchema: PlatformSchemas.Instant } untilExpression)
        {
            return WorkflowCodeOutcome<TimeSpan>.Failed(new WorkflowCodeFailure(
                new InvalidOperationException($"Sleep node '{node}' uses an instant target expression and requires an explicit evaluation clock."),
                "sleep-duration",
                untilExpression.Id));
        }

        return this.TrySleepDurationCore(node, definition, state, referenceNow: null);
    }

    internal WorkflowCodeOutcome<TimeSpan> TrySleepDuration(
        string node,
        NodeDefinition definition,
        JsonElement state,
        DateTimeOffset now) =>
        this.TrySleepDurationCore(node, definition, state, now);

    /// <summary>Evaluates the target instant of a portable <c>Sleep.until</c> node, or returns <see langword="null"/> when the node sleeps for a relative duration.</summary>
    internal WorkflowCodeOutcome<DateTimeOffset?> TrySleepTargetInstant(
        NodeDefinition definition,
        JsonElement state,
        DateTimeOffset now)
    {
        if (this.portable is not { } functions || definition.Function is not { Expression: not null, OutputSchema: PlatformSchemas.Instant } untilExpression)
        {
            return WorkflowCodeOutcome<DateTimeOffset?>.Succeeded(null);
        }

        return WorkflowCodeGateway.EvaluatePortableInstant(functions, untilExpression, state, now).Match(
            static target => WorkflowCodeOutcome<DateTimeOffset?>.Succeeded(target),
            static failure => WorkflowCodeOutcome<DateTimeOffset?>.Failed(failure));
    }

    internal DateTimeOffset? SleepTargetInstant(NodeDefinition definition, JsonElement state, DateTimeOffset now) =>
        this.TrySleepTargetInstant(definition, state, now).Match(
            static value => value,
            static failure => Rethrow<DateTimeOffset?>(failure));

    private WorkflowCodeOutcome<TimeSpan> TrySleepDurationCore(
        string node,
        NodeDefinition definition,
        JsonElement state,
        DateTimeOffset? referenceNow)
    {
        if (this.portable is { } functions &&
            referenceNow is { } clockNow &&
            definition.Function is { Expression: not null, OutputSchema: PlatformSchemas.Instant } untilExpression)
        {
            return WorkflowCodeGateway.EvaluatePortableInstant(functions, untilExpression, state, clockNow).Match(
                (Node: node, Id: untilExpression.Id, Now: clockNow),
                static (ctx, target) => ValidateSleepDuration(ctx.Node, target > ctx.Now ? target - ctx.Now : TimeSpan.Zero, ctx.Id),
                static (_, failure) => WorkflowCodeOutcome<TimeSpan>.Failed(failure));
        }

        if (definition.Timeout is { } authored)
        {
            return ValidateSleepDuration(node, authored, definition.Function?.Id);
        }

        if (this.portable is { } durationFunctions && definition.Function is { Expression: not null } expression)
        {
            return WorkflowCodeGateway.EvaluatePortableDuration(durationFunctions, expression, state).Match(
                (Node: node, Id: expression.Id),
                static (ctx, duration) => ValidateSleepDuration(ctx.Node, duration, ctx.Id),
                static (_, failure) => WorkflowCodeOutcome<TimeSpan>.Failed(failure));
        }

        var function = definition.Function!;
        return WorkflowCodeGateway.Invoke(bindings, function, System.Runtime.InteropServices.MemoryMarshal.CreateReadOnlySpan(ref state, 1), "sleep-duration").Match(
            (Node: node, Id: function.Id),
            static (ctx, value) => ParseAndValidateSleepDuration(ctx.Node, value, ctx.Id),
            static (_, failure) => WorkflowCodeOutcome<TimeSpan>.Failed(failure));
    }

    /// <summary>Gives the time that a sleep node waits. A fixed time on the node wins over its function.</summary>
    /// <param name="node">The key of the sleep node.</param>
    /// <param name="definition">The sleep node.</param>
    /// <param name="state">The state at the node.</param>
    /// <returns>The time to wait, which is not negative. The host adds it to its own clock.</returns>
    public TimeSpan SleepDuration(string node, NodeDefinition definition, JsonElement state) =>
        this.TrySleepDuration(node, definition, state).Match(static value => value, static failure => Rethrow<TimeSpan>(failure));

    internal TimeSpan SleepDuration(string node, NodeDefinition definition, JsonElement state, DateTimeOffset now) =>
        this.TrySleepDuration(node, definition, state, now).Match(static value => value, static failure => Rethrow<TimeSpan>(failure));

    /// <summary>Dispatch preparation returning a closed outcome instead of throwing on workflow-code failure.</summary>
    /// <param name="dispatch">The dispatch of the node.</param>
    /// <param name="node">The key of the node.</param>
    /// <param name="state">The state at the node.</param>
    /// <param name="identities">The identity source of the host.</param>
    /// <returns>The closed prepared-dispatch outcome.</returns>
    public WorkflowCodeOutcome<PreparedDispatch> TryPrepareDispatch(
        DispatchDefinition dispatch,
        string node,
        JsonElement state,
        IWorkflowIdentitySource identities)
    {
        if (dispatch.Request is not { } requestBinding)
        {
            return WorkflowCodeOutcome<PreparedDispatch>.Failed(new WorkflowCodeFailure(
                new InvalidOperationException("The dispatch node is missing its request binding."),
                "dispatch-request"));
        }

        return WorkflowCodeGateway.Invoke(bindings, requestBinding, System.Runtime.InteropServices.MemoryMarshal.CreateReadOnlySpan(ref state, 1), "dispatch-request").Match(
            (Planner: this, Dispatch: dispatch, Node: node, State: state, Identities: identities, RequestId: requestBinding.Id),
            static (ctx, request) => ctx.Planner.FinishPrepareDispatch(ctx.Dispatch, ctx.Node, request, ctx.State, ctx.Identities, ctx.RequestId),
            static (_, failure) => WorkflowCodeOutcome<PreparedDispatch>.Failed(failure));
    }

    /// <summary>
    /// Dispatch preparation. It evaluates the request, the operation key and the deadline of a dispatch for one new visit,
    /// in that order. It asks for the invocation identity after the request.
    /// A dispatch without an operation function uses that identity as its key.
    /// </summary>
    /// <param name="dispatch">The dispatch of the node.</param>
    /// <param name="node">The key of the node.</param>
    /// <param name="state">The state at the node.</param>
    /// <param name="identities">The identity source of the host.</param>
    /// <returns>The prepared values. The request is not copied.</returns>
    public PreparedDispatch PrepareDispatch(DispatchDefinition dispatch, string node, JsonElement state, IWorkflowIdentitySource identities) =>
        this.TryPrepareDispatch(dispatch, node, state, identities).Match(
            static value => value,
            static failure => Rethrow<PreparedDispatch>(failure));

    /// <summary>Compensation dispatch preparation returning a closed outcome instead of throwing on workflow-code failure.</summary>
    /// <param name="dispatch">The compensating dispatch of the node.</param>
    /// <param name="node">The key of the forward node.</param>
    /// <param name="state">The state now.</param>
    /// <param name="context">The compensation context as JSON.</param>
    /// <param name="attempt">The attempt number, from 1.</param>
    /// <param name="defaultDeadline">Fallback deadline when no deadline function is declared.</param>
    /// <param name="identities">The identity source of the host.</param>
    /// <returns>The closed prepared-dispatch outcome.</returns>
    public WorkflowCodeOutcome<PreparedDispatch> TryPrepareCompensation(
        CompensationDispatchDefinition dispatch,
        string node,
        JsonElement state,
        JsonElement context,
        int attempt,
        DateTimeOffset defaultDeadline,
        IWorkflowIdentitySource identities)
    {
        if (dispatch.Request is not { } requestBinding)
        {
            return WorkflowCodeOutcome<PreparedDispatch>.Failed(new WorkflowCodeFailure(
                new InvalidOperationException("The compensation dispatch node is missing its request binding."),
                "compensation-request"));
        }

        ReadOnlySpan<JsonElement> arguments = [state, context];
        return WorkflowCodeGateway.Invoke(bindings, requestBinding, arguments, "compensation-request").Match(
            (Planner: this, Dispatch: dispatch, Node: node, State: state, Context: context, Attempt: attempt, DefaultDeadline: defaultDeadline, Identities: identities, RequestId: requestBinding.Id),
            static (ctx, request) => ctx.Planner.FinishPrepareCompensation(
                ctx.Dispatch, ctx.Node, request, ctx.State, ctx.Context, ctx.Attempt, ctx.DefaultDeadline, ctx.Identities, ctx.RequestId),
            static (_, failure) => WorkflowCodeOutcome<PreparedDispatch>.Failed(failure));
    }

    /// <summary>
    /// Dispatch preparation for the job that undoes a completed visit. The functions read the state and the compensation context.
    /// An attempt after the first adds <c>:attempt-N</c> to the operation key, so each attempt has its own key.
    /// </summary>
    /// <param name="dispatch">The compensating dispatch of the node.</param>
    /// <param name="node">The key of the forward node.</param>
    /// <param name="state">The state now.</param>
    /// <param name="context">The compensation context as JSON.</param>
    /// <param name="attempt">The attempt number, from 1.</param>
    /// <param name="defaultDeadline">
    /// The deadline to use when the dispatch has no deadline function. The host computes it from its own instant.
    /// </param>
    /// <param name="identities">The identity source of the host.</param>
    /// <returns>The prepared values. The request is not copied.</returns>
    public PreparedDispatch PrepareCompensation(
        CompensationDispatchDefinition dispatch,
        string node,
        JsonElement state,
        JsonElement context,
        int attempt,
        DateTimeOffset defaultDeadline,
        IWorkflowIdentitySource identities) =>
        this.TryPrepareCompensation(dispatch, node, state, context, attempt, defaultDeadline, identities).Match(
            static value => value,
            static failure => Rethrow<PreparedDispatch>(failure));

    private WorkflowCodeOutcome<PreparedDispatch> FinishPrepareDispatch(
        DispatchDefinition dispatch,
        string node,
        JsonElement request,
        JsonElement state,
        IWorkflowIdentitySource identities,
        string? requestId)
    {
        if (request.ValueKind == JsonValueKind.Undefined)
        {
            return WorkflowCodeOutcome<PreparedDispatch>.Failed(new WorkflowCodeFailure(
                new InvalidOperationException("The request binding did not return its declared JSON value."),
                "dispatch-request",
                requestId));
        }

        if (dispatch.Deadline is not { } deadlineBinding)
        {
            return WorkflowCodeOutcome<PreparedDispatch>.Failed(new WorkflowCodeFailure(
                new InvalidOperationException("The dispatch node is missing its deadline binding."),
                "dispatch-deadline"));
        }

        Guid invocationId = identities.Next(WorkflowIdentityRole.Invocation, table.Key, node);
        return this.ResolveDispatchOperationKey(dispatch.Operation, state, invocationId, "dispatch-operation").Match(
            (Planner: this, Deadline: deadlineBinding, State: state, InvocationId: invocationId, Request: request),
            static (ctx, operation) => ctx.Planner.FinishDispatchDeadline(ctx.Deadline, ctx.State, ctx.InvocationId, ctx.Request, operation),
            static (_, failure) => WorkflowCodeOutcome<PreparedDispatch>.Failed(failure));
    }

    private WorkflowCodeOutcome<PreparedDispatch> FinishDispatchDeadline(
        BindingReference deadlineBinding,
        JsonElement state,
        Guid invocationId,
        JsonElement request,
        string operation) =>
        WorkflowCodeGateway.InvokeInstant(bindings, deadlineBinding, WorkflowStateValue.FromJson(state), "dispatch-deadline").Match(
            (InvocationId: invocationId, Request: request, Operation: operation),
            static (d, deadline) => WorkflowCodeOutcome<PreparedDispatch>.Succeeded(new PreparedDispatch(d.InvocationId, d.Request, d.Operation, deadline)),
            static (_, failure) => WorkflowCodeOutcome<PreparedDispatch>.Failed(failure));

    private WorkflowCodeOutcome<PreparedDispatch> FinishPrepareCompensation(
        CompensationDispatchDefinition dispatch,
        string node,
        JsonElement request,
        JsonElement state,
        JsonElement context,
        int attempt,
        DateTimeOffset defaultDeadline,
        IWorkflowIdentitySource identities,
        string? requestId)
    {
        if (request.ValueKind == JsonValueKind.Undefined)
        {
            return WorkflowCodeOutcome<PreparedDispatch>.Failed(new WorkflowCodeFailure(
                new InvalidOperationException("The compensation request binding did not return its declared JSON value."),
                "compensation-request",
                requestId));
        }

        Guid invocationId = identities.Next(WorkflowIdentityRole.CompensationInvocation, table.Key, node);
        return this.ResolveTwoArgOperationKey(dispatch.Operation, state, context, invocationId, "compensation-operation").Match(
            (Planner: this, Dispatch: dispatch, State: state, Context: context, Attempt: attempt, DefaultDeadline: defaultDeadline, InvocationId: invocationId, Request: request),
            static (ctx, baseKey) => ctx.Planner.FinishCompensationOperation(
                ctx.Dispatch, ctx.State, ctx.Context, ctx.Attempt, ctx.DefaultDeadline, ctx.InvocationId, ctx.Request, baseKey),
            static (_, failure) => WorkflowCodeOutcome<PreparedDispatch>.Failed(failure));
    }

    private WorkflowCodeOutcome<PreparedDispatch> FinishCompensationOperation(
        CompensationDispatchDefinition dispatch,
        JsonElement state,
        JsonElement context,
        int attempt,
        DateTimeOffset defaultDeadline,
        Guid invocationId,
        JsonElement request,
        string baseKey) =>
        FormatCompensationOperationKey(baseKey, attempt, dispatch.Operation?.Id).Match(
            (Planner: this, Dispatch: dispatch, State: state, Context: context, DefaultDeadline: defaultDeadline, InvocationId: invocationId, Request: request),
            static (ctx, operation) => ctx.Planner.FinishCompensationDeadline(
                ctx.Dispatch.Deadline, ctx.State, ctx.Context, ctx.DefaultDeadline, ctx.InvocationId, ctx.Request, operation),
            static (_, failure) => WorkflowCodeOutcome<PreparedDispatch>.Failed(failure));

    private WorkflowCodeOutcome<PreparedDispatch> FinishCompensationDeadline(
        BindingReference? deadlineBinding,
        JsonElement state,
        JsonElement context,
        DateTimeOffset defaultDeadline,
        Guid invocationId,
        JsonElement request,
        string operation) =>
        this.ResolveOptionalTwoArgDeadline(deadlineBinding, state, context, defaultDeadline, "compensation-deadline").Match(
            (InvocationId: invocationId, Request: request, Operation: operation),
            static (d, deadline) => WorkflowCodeOutcome<PreparedDispatch>.Succeeded(new PreparedDispatch(d.InvocationId, d.Request, d.Operation, deadline)),
            static (_, failure) => WorkflowCodeOutcome<PreparedDispatch>.Failed(failure));

    private WorkflowCodeOutcome<DateTimeOffset> ResolveOptionalTwoArgDeadline(
        BindingReference? deadlineFunction,
        JsonElement state,
        JsonElement context,
        DateTimeOffset defaultDeadline,
        string operation)
    {
        if (deadlineFunction is not { } binding)
        {
            return WorkflowCodeOutcome<DateTimeOffset>.Succeeded(defaultDeadline.ToUniversalTime());
        }

        ReadOnlySpan<JsonElement> arguments = [state, context];
        return WorkflowCodeGateway.Invoke(bindings, binding, arguments, operation).Match(
            (Operation: operation, Id: binding.Id),
            static (ctx, value) => WorkflowCodeGateway.Run(
                value,
                static elem => elem.GetDateTimeOffset().ToUniversalTime(),
                ctx.Operation,
                ctx.Id),
            static (_, failure) => WorkflowCodeOutcome<DateTimeOffset>.Failed(failure));
    }

    private bool TryAdvanceWalkNode(
        in WorkflowTransitionTable.NodeSlot slot,
        ref WalkFunctions functions,
        ref PlanCursor cursor,
        out WorkflowCodeFailure? failure)
    {
        var definition = slot.Definition;
        failure = null;
        switch (definition.Kind)
        {
            case NodeKind.Step:
                var next = this.Edge(in slot, EdgeKind.Next, out int nextTarget);
                functions.Step(definition.Function!, cursor.Node, ref cursor);
                if (functions.Failure is { } stepFailure)
                {
                    failure = stepFailure;
                    return false;
                }

                cursor.Node = this.Target(next, nextTarget);
                return true;

            case NodeKind.Branch:
                var branch = table.SelectBranchSlot(in slot, cursor.Node, ref functions, cursor.StateValue, out int branchTarget);
                if (functions.Failure is { } branchFailure)
                {
                    failure = branchFailure;
                    return false;
                }

                cursor.Node = this.Target(branch, branchTarget);
                return true;

            case NodeKind.Loop:
                int loop = slot.LoopSlotIndex;
                int count = cursor.Iterations[loop];
                var selected = table.SelectLoopSlot(in slot, cursor.Node, count, ref functions, cursor.StateValue, out int loopTarget);
                if (functions.Failure is { } loopFailure)
                {
                    failure = loopFailure;
                    return false;
                }

                cursor.Iterations[loop] = selected.Kind == EdgeKind.Iterate ? count + 1 : 0;
                cursor.Node = this.Target(selected, loopTarget);
                return true;

            default:
                return false;
        }
    }

    private WorkflowCodeOutcome<string> ResolveDispatchOperationKey(
        BindingReference? operationFunction,
        JsonElement state,
        Guid invocationId,
        string operation)
    {
        if (operationFunction is null)
        {
            return WorkflowCodeOutcome<string>.Succeeded(invocationId.ToString("N"));
        }

        return WorkflowCodeGateway.InvokeOperationKey(bindings, operationFunction, WorkflowStateValue.FromJson(state), operation).Match(
            static key => WorkflowCodeOutcome<string>.Succeeded(key.Value),
            static failure => WorkflowCodeOutcome<string>.Failed(failure));
    }

    private WorkflowCodeOutcome<string> ResolveTwoArgOperationKey(
        BindingReference? operationFunction,
        JsonElement state,
        JsonElement context,
        Guid invocationId,
        string operation)
    {
        if (operationFunction is null)
        {
            return WorkflowCodeOutcome<string>.Succeeded(invocationId.ToString("N"));
        }

        ReadOnlySpan<JsonElement> arguments = [state, context];
        return WorkflowCodeGateway.Invoke(bindings, operationFunction, arguments, operation).Match(
            (Operation: operation, Id: operationFunction.Id),
            static (ctx, value) => WorkflowCodeGateway.Run(
                value,
                static elem => PortableIdentity.RequireIdentifier(elem.GetString() ?? string.Empty),
                ctx.Operation,
                ctx.Id),
            static (_, failure) => WorkflowCodeOutcome<string>.Failed(failure));
    }

    private static WorkflowCodeOutcome<string> FormatCompensationOperationKey(string baseKey, int attempt, string? bindingName)
    {
        if (attempt == 1)
        {
            return WorkflowCodeOutcome<string>.Succeeded(baseKey);
        }

        return WorkflowCodeGateway.Run(
            (BaseKey: baseKey, Attempt: attempt),
            static s => PortableIdentity.RequireIdentifier(string.Create(CultureInfo.InvariantCulture, $"{s.BaseKey}:attempt-{s.Attempt}")),
            "compensation-operation",
            bindingName);
    }

    private static WorkflowCodeOutcome<TimeSpan> ParseAndValidateSleepDuration(string node, JsonElement value, string? bindingName)
    {
        if (value.ValueKind != JsonValueKind.String
            || value.GetString() is not { } text
            || !TimeSpan.TryParse(text, CultureInfo.InvariantCulture, out TimeSpan duration))
        {
            return WorkflowCodeOutcome<TimeSpan>.Failed(new WorkflowCodeFailure(
                new InvalidOperationException("The sleep duration binding did not return a valid invariant TimeSpan string."),
                "sleep-duration",
                bindingName));
        }

        return ValidateSleepDuration(node, duration, bindingName);
    }

    private static WorkflowCodeOutcome<TimeSpan> ValidateSleepDuration(string node, TimeSpan duration, string? bindingName) =>
        duration >= TimeSpan.Zero
            ? WorkflowCodeOutcome<TimeSpan>.Succeeded(duration)
            : WorkflowCodeOutcome<TimeSpan>.Failed(new WorkflowCodeFailure(
                new InvalidOperationException($"Sleep node '{node}' computed a negative duration '{duration}'."),
                "sleep-duration",
                bindingName));

    private static T Rethrow<T>(WorkflowCodeFailure failure)
    {
        failure.Throw();
        throw failure.Exception;
    }

    [Bifrost.Conventions.MustScopeResource]
    [Bifrost.Conventions.ResourcePrimitive]
    private readonly ref struct WalkCompletionScope(ref WalkFunctions functions) : IDisposable
    {
        private readonly ref WalkFunctions functions = ref functions;

        public void Dispose() => this.functions.ReleaseFrame();
    }
}
