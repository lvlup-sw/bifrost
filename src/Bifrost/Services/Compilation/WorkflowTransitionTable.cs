// =============================================================================
// <copyright file="WorkflowTransitionTable.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;
using System.Threading;
#if BIFROST_ANALYZER
using Bifrost.Generators.ServiceModel;
#else
using System.Collections.Frozen;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
#endif

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel.Compilation;
#else
namespace Bifrost.Services.Compilation;
#endif

/// <summary>The normalized transitions used by coordinator and local runtimes.</summary>
public sealed class WorkflowTransitionTable
{
    private const int EdgeKindSlotCount = 14;

    private readonly Dictionary<string, NodeDefinition> _nodeMap;
    private readonly NodeSlot[] _slots;
#if BIFROST_ANALYZER
    private readonly Dictionary<string, int> _indexByKey;
#else
    private readonly FrozenDictionary<string, int> _indexByKey;
#endif
    private ImmutableDictionary<string, NodeDefinition>? _lazyNodes;

    internal WorkflowTransitionTable(WorkflowDefinition workflow)
    {
        if (workflow is null
            || workflow.Key is null
            || workflow.StateSchema is null
            || workflow.Entry is null
            || workflow.Nodes.IsDefault)
        {
            throw new InvalidOperationException("The workflow definition is incomplete.");
        }

        this.Key = workflow.Key;
        this.StateSchema = workflow.StateSchema;
        this.Entry = workflow.Entry;
        int count = workflow.Nodes.Length;
        var map = new Dictionary<string, NodeDefinition>(count, StringComparer.Ordinal);
        var indexMap = new Dictionary<string, int>(count, StringComparer.Ordinal);
        bool allArraysInitialized = true;
        for (int i = 0; i < count; i++)
        {
            var node = workflow.Nodes[i];
            if (node is null || node.Key is null)
            {
                throw new InvalidOperationException("The workflow contains an incomplete node definition.");
            }

            map.Add(node.Key, node);
            indexMap.Add(node.Key, i);
            if (node.Edges.IsDefault || (node.Kind == NodeKind.Join && node.JoinSources.IsDefault))
            {
                allArraysInitialized = false;
            }
        }

        this._nodeMap = map;
#if BIFROST_ANALYZER
        this._indexByKey = indexMap;
#else
        this._indexByKey = indexMap.ToFrozenDictionary(StringComparer.Ordinal);
#endif
        this.EntryIndex = indexMap.TryGetValue(this.Entry, out var entryIdx) ? entryIdx : -1;

        var slots = new NodeSlot[count];
        int loopCount = 0;
        for (int i = 0; i < count; i++)
        {
            var node = workflow.Nodes[i];
            int loopSlotIndex = node.Kind == NodeKind.Loop ? loopCount++ : -1;
            CompiledForkPlan? compiledFork = BuildCompiledFork(map, indexMap, node, allArraysInitialized);
            slots[i] = BuildNodeSlot(node, indexMap, loopSlotIndex, allArraysInitialized, compiledFork);
        }

        this._slots = slots;
        this.LoopCount = loopCount;
    }

    private static CompiledForkPlan? BuildCompiledFork(
        Dictionary<string, NodeDefinition> map,
        Dictionary<string, int> indexMap,
        NodeDefinition node,
        bool allArraysInitialized)
    {
        if (!allArraysInitialized || node.Kind != NodeKind.Fork || StructuredWorkflowFork.Resolve(map, node) is not { } forkPlan)
        {
            return null;
        }

        var armIndices = new int[forkPlan.Arms.Length];
        for (int a = 0; a < armIndices.Length; a++)
        {
            armIndices[a] = ResolveIndex(indexMap, forkPlan.Arms[a].Entry);
        }

        return new CompiledForkPlan(forkPlan, ResolveIndex(indexMap, forkPlan.Join), armIndices);
    }

    /// <summary>The versioned workflow key.</summary>
    public VersionedKey Key { get; }

    /// <summary>The state schema shared across the workflow's named bindings.</summary>
    public string StateSchema { get; }

    /// <summary>The first node visited by new workflow instances.</summary>
    public string Entry { get; }

    /// <summary>All validated nodes, addressed by their stable key.</summary>
    public ImmutableDictionary<string, NodeDefinition> Nodes =>
        LazyInitializer.EnsureInitialized(
            ref this._lazyNodes,
            () => this._nodeMap.ToImmutableDictionary(StringComparer.Ordinal))!;

    internal int EntryIndex { get; }

    internal int LoopCount { get; }

    internal int NodeCount => this._slots.Length;

    internal ref readonly NodeSlot SlotAt(int index) => ref this._slots[index];

    internal bool TryGetNodeIndex(string key, out int index) => this._indexByKey.TryGetValue(key, out index);

    internal bool TryGetNode(string key, out NodeSlot slot)
    {
        if (this._indexByKey.TryGetValue(key, out var index))
        {
            slot = this._slots[index];
            return true;
        }

        slot = default;
        return false;
    }

    internal int ResolveTargetIndex(string? target) => ResolveIndex(this._indexByKey, target);

    // Independently deserialized immutable arrays have different backing storage.
    // The role artifact includes ordered edges, named bindings, and every node policy.
    internal bool Matches(WorkflowDefinition workflow)
    {
        if (workflow.Key != this.Key || workflow.StateSchema != this.StateSchema || workflow.Entry != this.Entry
            || workflow.Nodes.Length != this._nodeMap.Count)
        {
            return false;
        }

        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var node in workflow.Nodes)
        {
            if (!seen.Add(node.Key) || !this._nodeMap.TryGetValue(node.Key, out var compiled))
            {
                return false;
            }

            if (compiled != node && JsonSerializer.Serialize(compiled, CompilerJsonContext.Default.NodeDefinition)
                != JsonSerializer.Serialize(node, CompilerJsonContext.Default.NodeDefinition))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Selects the edge for a committed dispatch disposition or approval decision.</summary>
    public EdgeDefinition? FindEdge(string node, EdgeKind disposition)
    {
        PortablePlatform.ThrowIfNull(node, nameof(node));
        if (!this._indexByKey.TryGetValue(node, out var index))
        {
            return null;
        }

        ref readonly var slot = ref this._slots[index];
        if (!slot.EdgesInitialized)
        {
            throw new InvalidOperationException($"Node '{node}' has uninitialized edges.");
        }

        return slot.FindEdge(disposition);
    }

    /// <summary>Selects the first matching branch guard, or the declared fallback.</summary>
    public EdgeDefinition SelectBranch(string node, Func<BindingReference, bool> evaluate)
    {
        PortablePlatform.ThrowIfNull(evaluate, nameof(evaluate));
        PortablePlatform.ThrowIfNull(node, nameof(node));
        if (!this._indexByKey.TryGetValue(node, out var index) || this._slots[index].Definition.Kind != NodeKind.Branch)
        {
            throw new ArgumentException($"Node '{node}' is not a {NodeKind.Branch} in this transition table.", nameof(node));
        }

        ref readonly var slot = ref this._slots[index];
        if (slot.IsBranchPrevalidated)
        {
            var cases = slot.BranchCaseEdges;
            for (int i = 0; i < cases.Length; i++)
            {
                var candidate = cases[i];
                if (evaluate(candidate.Function!))
                {
                    return candidate;
                }
            }

            return slot.OtherwiseEdge!;
        }

        return SelectBranchSlow(slot.Definition, ref evaluate, EvaluatePredicate);
    }

    /// <summary>Selects a bounded iteration or exits without evaluating the guard when the budget is exhausted.</summary>
    public EdgeDefinition SelectLoop(string node, int completedIterations, Func<BindingReference, bool> evaluate)
    {
        PortablePlatform.ThrowIfNegative(completedIterations, nameof(completedIterations));
        PortablePlatform.ThrowIfNull(evaluate, nameof(evaluate));
        PortablePlatform.ThrowIfNull(node, nameof(node));
        if (!this._indexByKey.TryGetValue(node, out var index) || this._slots[index].Definition.Kind != NodeKind.Loop)
        {
            throw new ArgumentException($"Node '{node}' is not a {NodeKind.Loop} in this transition table.", nameof(node));
        }

        ref readonly var slot = ref this._slots[index];
        if (slot.IsLoopPrevalidated)
        {
            return completedIterations < slot.LoopMaxIterations && evaluate(slot.IterateEdge!.Function!)
                ? slot.IterateEdge!
                : slot.ExitEdge!;
        }

        return SelectLoopSlow(slot.Definition, completedIterations, ref evaluate, EvaluatePredicate);
    }

#if !BIFROST_ANALYZER
    /// <summary>Selects the first branch case that holds for the state, or the fallback edge.</summary>
    /// <param name="slot">The slot of the branch node.</param>
    /// <param name="node">The index of the slot.</param>
    /// <param name="functions">
    /// The functions of the walk. They evaluate each guard for <paramref name="state"/>, with the delegates of the host
    /// or with the flat plan of a format 4 program, and they keep what the next function of the same state can use again.
    /// </param>
    /// <param name="state">The state that each guard reads.</param>
    /// <param name="targetIndex">The slot index of the target of the selected edge.</param>
    /// <returns>The selected edge.</returns>
    internal EdgeDefinition SelectBranchSlot(
        in NodeSlot slot,
        int node,
        ref WalkFunctions functions,
        in WorkflowStateValue state,
        out int targetIndex)
    {
        if (!slot.IsBranchPrevalidated)
        {
            var selected = SelectBranchUnvalidated(slot.Definition, node, ref functions, in state);
            targetIndex = this.ResolveTargetIndex(selected.Target);
            return selected;
        }

        var cases = slot.BranchCaseEdges;
        var targets = slot.BranchCaseTargets;
        for (int i = 0; i < cases.Length; i++)
        {
            var candidate = cases[i];
            if (functions.Guard(candidate.Function!, node, i, in state))
            {
                targetIndex = targets[i];
                return candidate;
            }

            if (functions.Failure is null)
            {
                continue;
            }

            targetIndex = -1;
            return slot.OtherwiseEdge!;
        }

        targetIndex = slot.OtherwiseTarget;
        return slot.OtherwiseEdge!;
    }

    /// <summary>Selects the next iteration of a loop, or its exit when the guard is false or the loop is at its limit.</summary>
    /// <param name="slot">The slot of the loop node.</param>
    /// <param name="node">The index of the slot.</param>
    /// <param name="completedIterations">The iterations that the run has completed in this loop.</param>
    /// <param name="functions">The functions of the walk, which evaluate the guard for <paramref name="state"/>.</param>
    /// <param name="state">The state that the guard reads.</param>
    /// <param name="targetIndex">The slot index of the target of the selected edge.</param>
    /// <returns>The selected edge.</returns>
    internal EdgeDefinition SelectLoopSlot(
        in NodeSlot slot,
        int node,
        int completedIterations,
        ref WalkFunctions functions,
        in WorkflowStateValue state,
        out int targetIndex)
    {
        if (slot.IsLoopPrevalidated)
        {
            if (completedIterations < slot.LoopMaxIterations && functions.Guard(slot.IterateEdge!.Function!, node, 0, in state))
            {
                targetIndex = slot.IterateTarget;
                return slot.IterateEdge!;
            }

            targetIndex = functions.Failure is not null ? -1 : slot.ExitTarget;
            return slot.ExitEdge!;
        }

        var selected = SelectLoopUnvalidated(slot.Definition, node, completedIterations, ref functions, in state);
        targetIndex = functions.Failure is not null ? -1 : this.ResolveTargetIndex(selected.Target);
        return selected;
    }

    private static bool EvaluateWalkGuard(ref (WalkFunctions Functions, int Node, WorkflowStateValue State) context, BindingReference guard) =>
        context.Functions.Failure is null && context.Functions.Guard(guard, context.Node, -1, in context.State);

    /// <summary>Selects a branch edge of a node that was not checked when the table was built.</summary>
    private static EdgeDefinition SelectBranchUnvalidated(NodeDefinition branch, int node, ref WalkFunctions functions, in WorkflowStateValue state)
    {
        var context = (functions, node, state);
        var selected = SelectBranchSlow(branch, ref context, EvaluateWalkGuard);
        functions = context.functions;
        return selected;
    }

    /// <summary>Selects a loop edge of a node that was not checked when the table was built.</summary>
    private static EdgeDefinition SelectLoopUnvalidated(
        NodeDefinition loop, int node, int completedIterations, ref WalkFunctions functions, in WorkflowStateValue state)
    {
        var context = (functions, node, state);
        var selected = SelectLoopSlow(loop, completedIterations, ref context, EvaluateWalkGuard);
        functions = context.functions;
        return selected;
    }
#endif

    /// <summary>Gets the all-terminal join for this structured fork in declared arm order.</summary>
    public WorkflowForkPlan? FindFork(string node)
    {
        PortablePlatform.ThrowIfNull(node, nameof(node));
        if (!this._indexByKey.TryGetValue(node, out var index) || this._slots[index].Definition.Kind != NodeKind.Fork)
        {
            throw new ArgumentException($"Node '{node}' is not a {NodeKind.Fork} in this transition table.", nameof(node));
        }

        ref readonly var slot = ref this._slots[index];
        return slot.HasPrecomputedFork
            ? slot.CompiledFork?.Plan
            : StructuredWorkflowFork.Resolve(this._nodeMap, slot.Definition);
    }

    /// <summary>Checks that every named branch has arrived under the runtime's current fork visit.</summary>
#if BIFROST_ANALYZER
    public bool IsJoinReady(string node, ISet<string> arrivedFrom)
#else
    public bool IsJoinReady(string node, IReadOnlySet<string> arrivedFrom)
#endif
    {
        PortablePlatform.ThrowIfNull(arrivedFrom, nameof(arrivedFrom));
        var join = this.RequireKind(node, NodeKind.Join);
        if (join.JoinSources.IsDefault)
        {
            throw new InvalidOperationException($"Join node '{node}' has uninitialized JoinSources.");
        }

        foreach (var source in join.JoinSources)
        {
            if (!arrivedFrom.Contains(source))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Identifies the compiled compensation for a specific completed visit.</summary>
    public CompensationTransition? FindCompensation(string node, CompensationContext visit)
    {
        PortablePlatform.ThrowIfNull(node, nameof(node));
        PortablePlatform.ThrowIfNull(visit, nameof(visit));
        if (!this._indexByKey.TryGetValue(node, out var index) || this._slots[index].Definition.Compensation is not { } compensation)
        {
            return null;
        }

        if (compensation.Key is null || (compensation.Function is null && compensation.Dispatch is null))
        {
            throw new InvalidOperationException($"Node '{node}' contains an incomplete compensation definition.");
        }

        return new(this.Key, node, compensation.Key, visit.InvocationId, visit.EffectId, compensation.Function, compensation.Dispatch);
    }

    private delegate bool GuardEvaluator<TContext>(ref TContext context, BindingReference guard);

    private static bool EvaluatePredicate(ref Func<BindingReference, bool> predicate, BindingReference guard) =>
        predicate(guard);

    private static EdgeDefinition SelectBranchSlow<TContext>(
        NodeDefinition branch, ref TContext context, GuardEvaluator<TContext> evaluate)
    {
        if (branch.Edges.IsDefault)
        {
            throw new InvalidOperationException($"Branch node '{branch.Key}' has uninitialized edges.");
        }

        foreach (var edge in branch.Edges)
        {
            if (edge is null)
            {
                throw new InvalidOperationException($"Branch node '{branch.Key}' contains a null edge.");
            }

            if (edge.Kind == EdgeKind.Otherwise)
            {
                return edge;
            }

            if (edge.Kind != EdgeKind.Case)
            {
                throw new InvalidOperationException($"Branch node '{branch.Key}' contains unsupported edge kind '{edge.Kind}'.");
            }

            if (edge.Function is null)
            {
                throw new InvalidOperationException($"Branch case edge '{edge.Label}' is missing a guard binding.");
            }

            if (evaluate(ref context, edge.Function))
            {
                return edge;
            }
        }

        throw new InvalidOperationException("Branch node is missing a fallback edge.");
    }

    private static EdgeDefinition SelectLoopSlow<TContext>(
        NodeDefinition loop, int completedIterations, ref TContext context, GuardEvaluator<TContext> evaluate)
    {
        if (loop.MaxIterations is not > 0)
        {
            throw new InvalidOperationException($"Loop node '{loop.Key}' requires a positive MaxIterations bound.");
        }

        if (loop.Edges.IsDefault)
        {
            throw new InvalidOperationException($"Loop node '{loop.Key}' has uninitialized edges.");
        }

        EdgeDefinition? iterate = null;
        EdgeDefinition? exit = null;
        foreach (var edge in loop.Edges)
        {
            if (edge is null)
            {
                throw new InvalidOperationException($"Loop node '{loop.Key}' contains a null edge.");
            }

            if (edge.Kind == EdgeKind.Iterate)
            {
                if (iterate is not null)
                {
                    throw new InvalidOperationException("Sequence contains more than one matching element");
                }

                iterate = edge;
            }
            else if (edge.Kind == EdgeKind.Exit)
            {
                if (exit is not null)
                {
                    throw new InvalidOperationException("Sequence contains more than one matching element");
                }

                exit = edge;
            }
        }

        if (iterate is null || exit is null)
        {
            throw new InvalidOperationException("Sequence contains no matching element");
        }

        if (iterate.Function is null)
        {
            throw new InvalidOperationException($"Loop iterate edge '{iterate.Label}' is missing a guard binding.");
        }

        return completedIterations < loop.MaxIterations.Value && evaluate(ref context, iterate.Function)
            ? iterate
            : exit;
    }

    private static int ResolveIndex(IReadOnlyDictionary<string, int> indexMap, string? target)
    {
        if (target is null)
        {
            return -1;
        }

        return indexMap.TryGetValue(target, out var index) ? index : -2;
    }

    private static NodeSlot BuildNodeSlot(
        NodeDefinition node,
        Dictionary<string, int> indexMap,
        int loopSlotIndex,
        bool hasPrecomputedFork,
        CompiledForkPlan? compiledFork)
    {
        if (node.Edges.IsDefault)
        {
            return new NodeSlot(
                node.Key,
                node,
                edgesInitialized: false,
                edgesByKind: null,
                targetsByKind: null,
                isBranchPrevalidated: false,
                branchCaseEdges: Array.Empty<EdgeDefinition>(),
                branchCaseTargets: Array.Empty<int>(),
                otherwiseEdge: null,
                otherwiseTarget: -1,
                isLoopPrevalidated: false,
                loopSlotIndex: loopSlotIndex,
                loopMaxIterations: 0,
                iterateEdge: null,
                iterateTarget: -1,
                exitEdge: null,
                exitTarget: -1,
                hasPrecomputedFork: false,
                compiledFork: null);
        }

        BuildEdgesByKind(node.Edges, indexMap, out var edgesByKind, out var targetsByKind);
        bool isBranchPrevalidated = TryPrevalidateBranch(
            node,
            indexMap,
            out var branchCaseEdges,
            out var branchCaseTargets,
            out var otherwiseEdge,
            out var otherwiseTarget);
        bool isLoopPrevalidated = TryPrevalidateLoop(
            node,
            indexMap,
            out var loopMaxIterations,
            out var iterateEdge,
            out var iterateTarget,
            out var exitEdge,
            out var exitTarget);

        return new NodeSlot(
            node.Key,
            node,
            edgesInitialized: true,
            edgesByKind,
            targetsByKind,
            isBranchPrevalidated,
            branchCaseEdges,
            branchCaseTargets,
            otherwiseEdge,
            otherwiseTarget,
            isLoopPrevalidated,
            loopSlotIndex,
            loopMaxIterations,
            iterateEdge,
            iterateTarget,
            exitEdge,
            exitTarget,
            hasPrecomputedFork,
            compiledFork);
    }

    private static void BuildEdgesByKind(
        ImmutableArray<EdgeDefinition> edges,
        Dictionary<string, int> indexMap,
        out EdgeDefinition?[]? edgesByKind,
        out int[]? targetsByKind)
    {
        if (edges.Length == 0)
        {
            edgesByKind = null;
            targetsByKind = null;
            return;
        }

        edgesByKind = new EdgeDefinition?[EdgeKindSlotCount];
        targetsByKind = new int[EdgeKindSlotCount];
        for (int k = 0; k < EdgeKindSlotCount; k++)
        {
            targetsByKind[k] = -1;
        }

        foreach (var edge in edges)
        {
            if (edge is null || (uint)edge.Kind >= EdgeKindSlotCount || edgesByKind[(int)edge.Kind] is not null)
            {
                continue;
            }

            int slot = (int)edge.Kind;
            edgesByKind[slot] = edge;
            targetsByKind[slot] = ResolveIndex(indexMap, edge.Target);
        }
    }

    private static bool TryPrevalidateBranch(
        NodeDefinition node,
        Dictionary<string, int> indexMap,
        out EdgeDefinition[] branchCaseEdges,
        out int[] branchCaseTargets,
        out EdgeDefinition? otherwiseEdge,
        out int otherwiseTarget)
    {
        branchCaseEdges = Array.Empty<EdgeDefinition>();
        branchCaseTargets = Array.Empty<int>();
        otherwiseEdge = null;
        otherwiseTarget = -1;
        if (node.Kind != NodeKind.Branch)
        {
            return false;
        }

        var cases = new List<EdgeDefinition>(node.Edges.Length);
        foreach (var edge in node.Edges)
        {
            if (edge is null)
            {
                return false;
            }

            if (edge.Kind == EdgeKind.Otherwise)
            {
                otherwiseEdge = edge;
                otherwiseTarget = ResolveIndex(indexMap, edge.Target);
                break;
            }

            if (edge.Kind != EdgeKind.Case || edge.Function is null)
            {
                return false;
            }

            cases.Add(edge);
        }

        if (otherwiseEdge is null)
        {
            return false;
        }

        if (cases.Count == 0)
        {
            return true;
        }

        branchCaseEdges = cases.ToArray();
        branchCaseTargets = new int[branchCaseEdges.Length];
        for (int c = 0; c < branchCaseEdges.Length; c++)
        {
            branchCaseTargets[c] = ResolveIndex(indexMap, branchCaseEdges[c].Target);
        }

        return true;
    }

    private static bool TryPrevalidateLoop(
        NodeDefinition node,
        Dictionary<string, int> indexMap,
        out int loopMaxIterations,
        out EdgeDefinition? iterateEdge,
        out int iterateTarget,
        out EdgeDefinition? exitEdge,
        out int exitTarget)
    {
        loopMaxIterations = 0;
        iterateEdge = null;
        iterateTarget = -1;
        exitEdge = null;
        exitTarget = -1;
        if (node.Kind != NodeKind.Loop || node.MaxIterations is not { } maxIterations || maxIterations <= 0)
        {
            return false;
        }

        foreach (var edge in node.Edges)
        {
            if (!TryClassifyLoopEdge(edge, ref iterateEdge, ref exitEdge))
            {
                return false;
            }
        }

        if (iterateEdge is not { Function: not null } || exitEdge is null)
        {
            return false;
        }

        loopMaxIterations = maxIterations;
        iterateTarget = ResolveIndex(indexMap, iterateEdge.Target);
        exitTarget = ResolveIndex(indexMap, exitEdge.Target);
        return true;
    }

    private static bool TryClassifyLoopEdge(
        EdgeDefinition? edge,
        ref EdgeDefinition? iterateEdge,
        ref EdgeDefinition? exitEdge)
    {
        if (edge is null)
        {
            return false;
        }

        if (edge.Kind == EdgeKind.Iterate)
        {
            if (iterateEdge is not null)
            {
                return false;
            }

            iterateEdge = edge;
            return true;
        }

        if (edge.Kind != EdgeKind.Exit)
        {
            return true;
        }

        if (exitEdge is not null)
        {
            return false;
        }

        exitEdge = edge;
        return true;
    }

    private NodeDefinition RequireKind(string node, NodeKind kind)
    {
        PortablePlatform.ThrowIfNull(node, nameof(node));
        return this._indexByKey.TryGetValue(node, out var index) && this._slots[index].Definition.Kind == kind
            ? this._slots[index].Definition
            : throw new ArgumentException($"Node '{node}' is not a {kind} in this transition table.", nameof(node));
    }

    internal sealed class CompiledForkPlan
    {
        public CompiledForkPlan(WorkflowForkPlan plan, int joinIndex, int[] armEntryIndices)
        {
            this.Plan = plan;
            this.JoinIndex = joinIndex;
            this.ArmEntryIndices = armEntryIndices;
        }

        public WorkflowForkPlan Plan { get; }

        public int JoinIndex { get; }

        public int[] ArmEntryIndices { get; }
    }

    internal readonly struct NodeSlot
    {
        private readonly EdgeDefinition?[]? _edgesByKind;
        private readonly int[]? _targetsByKind;

        public NodeSlot(
            string key,
            NodeDefinition definition,
            bool edgesInitialized,
            EdgeDefinition?[]? edgesByKind,
            int[]? targetsByKind,
            bool isBranchPrevalidated,
            EdgeDefinition[] branchCaseEdges,
            int[] branchCaseTargets,
            EdgeDefinition? otherwiseEdge,
            int otherwiseTarget,
            bool isLoopPrevalidated,
            int loopSlotIndex,
            int loopMaxIterations,
            EdgeDefinition? iterateEdge,
            int iterateTarget,
            EdgeDefinition? exitEdge,
            int exitTarget,
            bool hasPrecomputedFork,
            CompiledForkPlan? compiledFork)
        {
            this.Key = key;
            this.Definition = definition;
            this.EdgesInitialized = edgesInitialized;
            this._edgesByKind = edgesByKind;
            this._targetsByKind = targetsByKind;
            this.IsBranchPrevalidated = isBranchPrevalidated;
            this.BranchCaseEdges = branchCaseEdges;
            this.BranchCaseTargets = branchCaseTargets;
            this.OtherwiseEdge = otherwiseEdge;
            this.OtherwiseTarget = otherwiseTarget;
            this.IsLoopPrevalidated = isLoopPrevalidated;
            this.LoopSlotIndex = loopSlotIndex;
            this.LoopMaxIterations = loopMaxIterations;
            this.IterateEdge = iterateEdge;
            this.IterateTarget = iterateTarget;
            this.ExitEdge = exitEdge;
            this.ExitTarget = exitTarget;
            this.HasPrecomputedFork = hasPrecomputedFork;
            this.CompiledFork = compiledFork;
        }

        public string Key { get; }

        public NodeDefinition Definition { get; }

        public bool EdgesInitialized { get; }

        public bool IsBranchPrevalidated { get; }

        public EdgeDefinition[] BranchCaseEdges { get; }

        public int[] BranchCaseTargets { get; }

        public EdgeDefinition? OtherwiseEdge { get; }

        public int OtherwiseTarget { get; }

        public bool IsLoopPrevalidated { get; }

        public int LoopSlotIndex { get; }

        public int LoopMaxIterations { get; }

        public EdgeDefinition? IterateEdge { get; }

        public int IterateTarget { get; }

        public EdgeDefinition? ExitEdge { get; }

        public int ExitTarget { get; }

        public bool HasPrecomputedFork { get; }

        public CompiledForkPlan? CompiledFork { get; }

        public EdgeDefinition? FindEdge(EdgeKind disposition) =>
            (uint)disposition < EdgeKindSlotCount && this._edgesByKind is { } edges ? edges[(int)disposition] : null;

        public EdgeDefinition? FindEdge(EdgeKind disposition, out int targetIndex)
        {
            if ((uint)disposition < EdgeKindSlotCount && this._edgesByKind is { } edges && edges[(int)disposition] is { } edge)
            {
                targetIndex = this._targetsByKind![(int)disposition];
                return edge;
            }

            targetIndex = -1;
            return null;
        }
    }
}

/// <summary>Portable compensation binding and the stable identity of the completed visit and effect.</summary>
public sealed record CompensationTransition(
    VersionedKey Workflow,
    string Node,
    string Compensation,
    string Invocation,
    string Effect,
    BindingReference? Function = null,
    CompensationDispatchDefinition? Dispatch = null);
