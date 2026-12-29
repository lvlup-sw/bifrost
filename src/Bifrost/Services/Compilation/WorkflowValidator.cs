// =============================================================================
// <copyright file="WorkflowValidator.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using Bifrost.Collections;
#if BIFROST_ANALYZER
using Bifrost.Generators.ServiceModel;
#else
using Bifrost.Services;
#endif

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel.Compilation;
#else
namespace Bifrost.Services.Compilation;
#endif

internal static partial class GraphValidator
{
    private static void ValidateWorkflow(
        WorkflowDefinition workflow,
        Dictionary<VersionedKey, JobDefinition> jobs,
        Dictionary<VersionedKey, WorkflowDefinition> workflows,
        bool portable,
        List<CompilerDiagnostic> errors)
    {
        var wfPrefix = $"workflows/{workflow.Key.Name}:{workflow.Key.Version}";
        if (!IsPortableId(workflow.StateSchema))
        {
            Add(errors, "BF103", $"{wfPrefix}/stateSchema", "A stable portable identifier is required.");
        }

        var nodes = IndexByString(workflow.Nodes, static node => node.Key, wfPrefix, "nodes", string.Empty, errors);
        if (workflow.Entry is null || !nodes.ContainsKey(workflow.Entry))
        {
            Add(errors, "BF104", $"{wfPrefix}/entry", "An entry node in this workflow is required.");
        }

        var hasJoin = false;
        var hasMergingJoin = false;
        foreach (var node in nodes.Values)
        {
            if (node.Kind != NodeKind.Join)
            {
                continue;
            }

            hasJoin = true;
            if (node.Function is not null)
            {
                hasMergingJoin = true;
            }
        }

        var joinPredecessors = hasJoin ? BuildJoinPredecessors(nodes) : null;

        foreach (var item in nodes)
        {
            ValidateWorkflowNodeEntry(
                item.Key,
                item.Value,
                workflow.StateSchema,
                nodes,
                joinPredecessors,
                jobs,
                workflows,
                wfPrefix,
                portable,
                errors);
        }

        if (hasMergingJoin)
        {
            ValidateMergingJoins(nodes, wfPrefix, errors);
        }

        if (workflow.Entry is { } entry && nodes.ContainsKey(entry))
        {
            ReportUnreachableNodes(entry, nodes, wfPrefix, errors);
        }

        if (ContainsImmediateNodeCycle(nodes))
        {
            Add(errors, "BF107", wfPrefix, "An immediate cycle requires a bounded loop or an explicit suspension.");
        }
    }

    private static Dictionary<string, HashSet<string>> BuildJoinPredecessors(Dictionary<string, NodeDefinition> nodes)
    {
        var joinPredecessors = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
        foreach (var sourcePair in nodes)
        {
            RecordJoinTargetEdges(sourcePair.Key, Items(sourcePair.Value.Edges), nodes, joinPredecessors);
        }

        return joinPredecessors;
    }

    private static void RecordJoinTargetEdges(
        string sourceKey,
        ImmutableArray<EdgeDefinition> edges,
        Dictionary<string, NodeDefinition> nodes,
        Dictionary<string, HashSet<string>> joinPredecessors)
    {
        for (var i = 0; i < edges.Length; i++)
        {
            if (edges[i]?.Target is not { } target
                || !nodes.TryGetValue(target, out var targetNode)
                || targetNode.Kind != NodeKind.Join)
            {
                continue;
            }

            if (!joinPredecessors.TryGetValue(target, out var preds))
            {
                preds = new HashSet<string>(StringComparer.Ordinal);
                joinPredecessors.Add(target, preds);
            }

            preds.Add(sourceKey);
        }
    }

    private static void ValidateWorkflowNodeEntry(
        string key,
        NodeDefinition node,
        string stateSchema,
        Dictionary<string, NodeDefinition> nodes,
        Dictionary<string, HashSet<string>>? joinPredecessors,
        Dictionary<VersionedKey, JobDefinition> jobs,
        Dictionary<VersionedKey, WorkflowDefinition> workflows,
        string wfPrefix,
        bool portable,
        List<CompilerDiagnostic> errors)
    {
        if (!IsPortableId(key))
        {
            Add(errors, "BF103", $"{wfPrefix}/nodes/{DisplayId(key)}", "A stable portable identifier is required.");
        }

        if (!IsDefinedNodeKind(node.Kind) || node.Timeout is { Ticks: <= 0 })
        {
            Add(errors, "BF103", $"{wfPrefix}/nodes/{DisplayId(key)}", "The node's kind or timeout is invalid.");
        }

        if (node.Retry is { } retry)
        {
            var recovery = node.Dispatch?.Job is { } keyRef && jobs.TryGetValue(keyRef, out var job)
                ? job.Recovery : (JobRecovery?)null;
            if (Retry.Error(retry.MaxAttempts, retry.Delay, recovery) is { } error)
            {
                Add(errors, "BF103", $"{wfPrefix}/nodes/{DisplayId(key)}/retry", error);
            }
        }

        ValidateEdges(node, nodes, joinPredecessors, wfPrefix, errors);
        ValidateNode(node, stateSchema, jobs, workflows, wfPrefix, portable, errors);

        if (node.Emit is { } emit)
        {
            ValidateNodeEmit(key, node, emit, stateSchema, wfPrefix, errors);
        }

        if (node.Compensation is { } compensation)
        {
            ValidateNodeCompensation(key, compensation, stateSchema, jobs, wfPrefix, errors);
        }

        if (node.Context is not null && !IsPortableId(node.Context))
        {
            Add(errors, "BF103", $"{wfPrefix}/nodes/{DisplayId(key)}/context", "A stable portable identifier is required.");
        }

        if (node.Diagnostic is not null && !IsPortableId(node.Diagnostic))
        {
            Add(errors, "BF103", $"{wfPrefix}/nodes/{DisplayId(key)}/diagnostic", "A stable portable identifier is required.");
        }
    }

    private static void ValidateNodeEmit(
        string key,
        NodeDefinition node,
        TerminalEmission emit,
        string stateSchema,
        string wfPrefix,
        List<CompilerDiagnostic> errors)
    {
        if (node.Kind != NodeKind.End || emit.MessageVersion <= 0)
        {
            Add(errors, "BF103", $"{wfPrefix}/nodes/{DisplayId(key)}", "A terminal message requires an End node and a positive message version.");
        }

        var outputSchema = emit.Projection?.OutputSchema ?? string.Empty;
        if (!IsValidBinding2(emit.Projection, outputSchema, stateSchema, TerminalEmission.ReceiptSchema))
        {
            BindingSlow(emit.Projection, $"{wfPrefix}/nodes/{DisplayId(key)}/emit/projection", outputSchema, errors,
                stateSchema, TerminalEmission.ReceiptSchema);
        }
    }

    private static void ValidateNodeCompensation(
        string key,
        CompensationDefinition compensation,
        string stateSchema,
        Dictionary<VersionedKey, JobDefinition> jobs,
        string wfPrefix,
        List<CompilerDiagnostic> errors)
    {
        if (!IsPortableId(compensation.Key))
        {
            Add(errors, "BF103", $"{wfPrefix}/nodes/{DisplayId(key)}/compensation/key", "A stable portable identifier is required.");
        }

        if (compensation.Function is not null && compensation.Dispatch is not null)
        {
            Add(errors, "BF103", $"{wfPrefix}/nodes/{DisplayId(key)}/compensation", "Compensation must declare either a function or a job dispatch, not both.");
        }
        else if (compensation.Dispatch is { } compDispatch)
        {
            ValidateCompensationDispatch(key, compDispatch, stateSchema, jobs, wfPrefix, errors);
        }
        else if (!IsValidBinding2(compensation.Function, stateSchema, stateSchema, PlatformSchemas.Compensation))
        {
            BindingSlow(compensation.Function, $"{wfPrefix}/nodes/{DisplayId(key)}/compensation/function", stateSchema, errors,
                stateSchema, PlatformSchemas.Compensation);
        }
    }

    private static void ValidateCompensationDispatch(
        string key,
        CompensationDispatchDefinition compDispatch,
        string stateSchema,
        Dictionary<VersionedKey, JobDefinition> jobs,
        string wfPrefix,
        List<CompilerDiagnostic> errors)
    {
        if (compDispatch.Job is not { } compJobKey || !jobs.TryGetValue(compJobKey, out var compJob))
        {
            Add(errors, "BF104", $"{wfPrefix}/nodes/{DisplayId(key)}/compensation/dispatch/job", "The versioned compensation job was not declared.");
            return;
        }

        if (compJob.Batch is not null)
        {
            Add(errors, "BF121", $"{wfPrefix}/nodes/{DisplayId(key)}/compensation/dispatch/job", "A batch job cannot serve as compensation.");
        }

        if (compDispatch.Retry is { } budget && Retry.Error(budget.MaxAttempts, budget.Delay, compJob.Recovery) is { } error)
        {
            Add(errors, "BF103", $"{wfPrefix}/nodes/{DisplayId(key)}/compensation/dispatch/retry", error);
        }

        if (!IsValidBinding2(compDispatch.Request, compJob.InputSchema, stateSchema, PlatformSchemas.Compensation))
        {
            BindingSlow(compDispatch.Request, $"{wfPrefix}/nodes/{DisplayId(key)}/compensation/dispatch/request", compJob.InputSchema, errors,
                stateSchema, PlatformSchemas.Compensation);
        }

        if (compDispatch.Operation is not null
            && !IsValidBinding2(compDispatch.Operation, PlatformSchemas.OperationKey, stateSchema, PlatformSchemas.Compensation))
        {
            BindingSlow(compDispatch.Operation, $"{wfPrefix}/nodes/{DisplayId(key)}/compensation/dispatch/operation", PlatformSchemas.OperationKey, errors,
                stateSchema, PlatformSchemas.Compensation);
        }

        if (compDispatch.Deadline is not null
            && !IsValidBinding2(compDispatch.Deadline, PlatformSchemas.Instant, stateSchema, PlatformSchemas.Compensation))
        {
            BindingSlow(compDispatch.Deadline, $"{wfPrefix}/nodes/{DisplayId(key)}/compensation/dispatch/deadline", PlatformSchemas.Instant, errors,
                stateSchema, PlatformSchemas.Compensation);
        }

        if (compDispatch.OnSuccess is not null
            && !IsValidBinding2(compDispatch.OnSuccess, stateSchema, stateSchema, compJob.ResultSchema))
        {
            BindingSlow(compDispatch.OnSuccess, $"{wfPrefix}/nodes/{DisplayId(key)}/compensation/dispatch/onSuccess", stateSchema, errors,
                stateSchema, compJob.ResultSchema);
        }
    }

    private static void ValidateMergingJoins(
        Dictionary<string, NodeDefinition> nodes,
        string wfPrefix,
        List<CompilerDiagnostic> errors)
    {
        var forkJoinCounts = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var candidate in nodes.Values)
        {
            if (candidate.Kind == NodeKind.Fork
                && StructuredWorkflowFork.Resolve(nodes, candidate) is { } plan)
            {
                forkJoinCounts[plan.Join] = forkJoinCounts.TryGetValue(plan.Join, out var c) ? c + 1 : 1;
            }
        }

        foreach (var candidate in nodes.Values)
        {
            if (candidate.Kind == NodeKind.Join
                && candidate.Function is not null
                && (!forkJoinCounts.TryGetValue(candidate.Key, out var matches) || matches != 1))
            {
                Add(errors, "BF108", $"{wfPrefix}/nodes/{DisplayId(candidate.Key)}",
                    "An all-terminal join must close exactly one structured fork with distinct declared arms.");
            }
        }
    }

    private static void ReportUnreachableNodes(
        string entry,
        Dictionary<string, NodeDefinition> nodes,
        string wfPrefix,
        List<CompilerDiagnostic> errors)
    {
        using var visited = BoundedGraphWalk<string>.Create(StringComparer.Ordinal, initialCapacity: Math.Max(1, nodes.Count));
        CollectReachableNodes(entry, nodes, visited);
        if (visited.VisitedCount == nodes.Count)
        {
            return;
        }

        foreach (var key in nodes.Keys)
        {
            if (!visited.HasVisited(key))
            {
                Add(errors, "BF106", $"{wfPrefix}/nodes/{DisplayId(key)}", "The node is unreachable from the workflow entry.");
            }
        }
    }

    private static void ValidateWorkflowCallCycles(
        Dictionary<VersionedKey, WorkflowDefinition> workflows, List<CompilerDiagnostic> errors)
    {
        if (workflows.Count == 0 || !HasAnySubworkflowCall(workflows))
        {
            return;
        }

        if (ContainsWorkflowCycle(workflows))
        {
            Add(errors, "BF107", "workflows", "Subworkflow calls must not create an unbounded recursive cycle.");
        }
    }

    private static bool HasAnySubworkflowCall(Dictionary<VersionedKey, WorkflowDefinition> workflows)
    {
        foreach (var wf in workflows.Values)
        {
            if (HasWorkflowSubworkflowCall(Items(wf.Nodes)))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasWorkflowSubworkflowCall(ImmutableArray<NodeDefinition> nodes)
    {
        for (var i = 0; i < nodes.Length; i++)
        {
            if (nodes[i]?.Subworkflow is not null)
            {
                return true;
            }
        }

        return false;
    }

    private static void ValidateEdges(
        NodeDefinition node,
        Dictionary<string, NodeDefinition> nodes,
        Dictionary<string, HashSet<string>>? joinPredecessors,
        string wfPrefix,
        List<CompilerDiagnostic> errors)
    {
        var rawEdges = Items(node.Edges);
        if (HasDuplicateOrNullEdgeLabel(rawEdges))
        {
            var nodePath = $"{wfPrefix}/nodes/{DisplayId(node.Key)}";
            var indexed = Index(node.Edges, static edge => edge.Label, $"{nodePath}/edges", errors);
            foreach (var edge in indexed.Values)
            {
                ValidateSingleEdge(edge, nodes, nodePath, errors);
            }
        }
        else
        {
            ValidateUniqueEdgesFast(node, rawEdges, nodes, wfPrefix, errors);
        }

        if (node.Kind != NodeKind.Join)
        {
            return;
        }

        HashSet<string>? actual = null;
        joinPredecessors?.TryGetValue(node.Key, out actual);
        if (!MatchesJoinSources(node.JoinSources, actual))
        {
            Add(errors, "BF108", $"{wfPrefix}/nodes/{DisplayId(node.Key)}", "A join must name every inbound predecessor and at least two predecessors.");
        }
    }

    private static bool HasDuplicateOrNullEdgeLabel(ImmutableArray<EdgeDefinition> rawEdges)
    {
        for (var i = 0; i < rawEdges.Length; i++)
        {
            var edge = rawEdges[i];
            if (edge is null || edge.Label is null || ContainsEdgeLabelBefore(rawEdges, i, edge.Label))
            {
                return true;
            }
        }

        return false;
    }

    private static bool ContainsEdgeLabelBefore(ImmutableArray<EdgeDefinition> rawEdges, int limit, string label)
    {
        for (var j = 0; j < limit; j++)
        {
            if (StringComparer.Ordinal.Equals(rawEdges[j]?.Label, label))
            {
                return true;
            }
        }

        return false;
    }

    private static void ValidateUniqueEdgesFast(
        NodeDefinition node,
        ImmutableArray<EdgeDefinition> rawEdges,
        Dictionary<string, NodeDefinition> nodes,
        string wfPrefix,
        List<CompilerDiagnostic> errors)
    {
        for (var i = 0; i < rawEdges.Length; i++)
        {
            var edge = rawEdges[i];
            if (!IsPortableId(edge.Label) || !IsDefinedEdgeKind(edge.Kind))
            {
                ValidateSingleEdge(edge, nodes, $"{wfPrefix}/nodes/{DisplayId(node.Key)}", errors);
                continue;
            }

            if (edge.Target is { } target)
            {
                ValidateEdgeTargetFast(node, edge, target, nodes, wfPrefix, errors);
            }
        }
    }

    private static void ValidateEdgeTargetFast(
        NodeDefinition node,
        EdgeDefinition edge,
        string target,
        Dictionary<string, NodeDefinition> nodes,
        string wfPrefix,
        List<CompilerDiagnostic> errors)
    {
        if (!nodes.TryGetValue(target, out var destination))
        {
            Add(errors, "BF104", $"{wfPrefix}/nodes/{DisplayId(node.Key)}/edges/{DisplayId(edge.Label)}", "The transition targets a node that was not declared.");
        }
        else if (edge.Kind == EdgeKind.ReviewRequired && destination.Kind != NodeKind.Approval)
        {
            Add(errors, "BF103", $"{wfPrefix}/nodes/{DisplayId(node.Key)}/edges/{DisplayId(edge.Label)}", "A review-required transition must stay suspended or lead to a review approval.");
        }
    }

    private static bool MatchesJoinSources(ImmutableArray<string> declared, HashSet<string>? actual)
    {
        if (declared.Length < 2 || actual is null || declared.Length != actual.Count)
        {
            return false;
        }

        if (HasDuplicateStrings(declared))
        {
            return false;
        }

        for (var i = 0; i < declared.Length; i++)
        {
            if (!actual.Contains(declared[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static void ValidateSingleEdge(
        EdgeDefinition edge,
        Dictionary<string, NodeDefinition> nodes,
        string nodePath,
        List<CompilerDiagnostic> errors)
    {
        var edgePath = $"{nodePath}/edges/{DisplayId(edge.Label)}";
        RequireId(edge.Label, edgePath, errors);
        if (!IsDefinedEdgeKind(edge.Kind))
        {
            Add(errors, "BF103", edgePath, "The transition disposition is unsupported.");
        }

        if (edge.Target is not { } target)
        {
            return;
        }

        if (!nodes.TryGetValue(target, out var destination))
        {
            Add(errors, "BF104", edgePath, "The transition targets a node that was not declared.");
        }
        else if (edge.Kind == EdgeKind.ReviewRequired && destination.Kind != NodeKind.Approval)
        {
            Add(errors, "BF103", edgePath, "A review-required transition must stay suspended or lead to a review approval.");
        }
    }

    private static void ValidateNode(
        NodeDefinition node,
        string state,
        Dictionary<VersionedKey, JobDefinition> jobs,
        Dictionary<VersionedKey, WorkflowDefinition> workflows,
        string wfPrefix,
        bool portable,
        List<CompilerDiagnostic> errors)
    {
        var rawEdges = Items(node.Edges);
        var hasNullEdge = false;
        for (var i = 0; i < rawEdges.Length; i++)
        {
            if (rawEdges[i] is not null)
            {
                continue;
            }

            hasNullEdge = true;
            break;
        }

        var edges = hasNullEdge
            ? WrapImmutable(rawEdges.OfType<EdgeDefinition>().ToArray())
            : rawEdges;

        var shape = node.Kind switch
        {
            NodeKind.Step or NodeKind.Join or NodeKind.Subworkflow => edges.Length == 1 && edges[0].Kind == EdgeKind.Next,
            NodeKind.Sleep => edges.Length == 1 && edges[0].Kind == EdgeKind.Next && ((node.Timeout is not null) ^ (node.Function is not null)),
            NodeKind.Dispatch => HasDispatchEdges(edges),
            NodeKind.Branch => HasValidBranchEdges(edges),
            NodeKind.Fork => HasValidForkEdges(edges),
            NodeKind.Loop => node.MaxIterations > 0 && HasTwoNonNullTargetEdges(edges, EdgeKind.Iterate, EdgeKind.Exit),
            NodeKind.Approval => HasTwoEdges(edges, EdgeKind.Approved, EdgeKind.Rejected),
            NodeKind.Signal => HasTwoEdges(edges, EdgeKind.Signaled, EdgeKind.TimedOut),
            NodeKind.End => edges.Length == 0,
            _ => false,
        };
        if (!shape)
        {
            Add(errors, "BF108", $"{wfPrefix}/nodes/{DisplayId(node.Key)}", "The transition edges or required node policies do not match its kind.");
        }

        if (node.Kind != NodeKind.Dispatch && node.Dispatch is not null ||
            node.Kind != NodeKind.Subworkflow && node.Subworkflow is not null ||
            node.Kind is not (NodeKind.Step or NodeKind.Join or NodeKind.Sleep) && node.Function is not null ||
            node.Kind != NodeKind.Join && node.JoinSources.Length != 0 ||
            node.Kind != NodeKind.Loop && node.MaxIterations is not null ||
            node.Kind != NodeKind.Approval && node.ApprovalGrant is not null ||
            node.Kind != NodeKind.Signal && node.Signal is not null)
        {
            Add(errors, "BF108", $"{wfPrefix}/nodes/{DisplayId(node.Key)}", "The node contains properties that do not apply to its kind.");
        }

        switch (node.Kind)
        {
            case NodeKind.Step:
                if (!IsValidBinding1(node.Function, state, state))
                {
                    BindingSlow(node.Function, $"{wfPrefix}/nodes/{DisplayId(node.Key)}/function", state, errors, state);
                }

                break;
            case NodeKind.Join when node.Function is not null:
                if (!IsValidBinding2(node.Function, state, state, PlatformSchemas.JoinArms))
                {
                    BindingSlow(node.Function, $"{wfPrefix}/nodes/{DisplayId(node.Key)}/function", state, errors, state, PlatformSchemas.JoinArms);
                }

                break;
            case NodeKind.Dispatch:
                ValidateDispatch(node, edges, state, jobs, wfPrefix, portable, errors);
                break;
            case NodeKind.Branch:
            case NodeKind.Loop:
                ValidateGuardEdges(node, edges, state, wfPrefix, errors);
                break;
            case NodeKind.Approval:
                if (!IsPortableId(node.ApprovalGrant))
                {
                    Add(errors, "BF103", $"{wfPrefix}/nodes/{DisplayId(node.Key)}/approvalGrant", "A stable portable identifier is required.");
                }

                break;
            case NodeKind.Sleep when node.Function is not null:
                if (!IsValidBinding1(node.Function, PlatformSchemas.Duration, state))
                {
                    BindingSlow(node.Function, $"{wfPrefix}/nodes/{DisplayId(node.Key)}/function", PlatformSchemas.Duration, errors, state);
                }

                break;
            case NodeKind.Signal:
                ValidateSignal(node, edges, state, wfPrefix, portable, errors);
                break;
            case NodeKind.Subworkflow:
                ValidateSubworkflowNode(node, state, workflows, wfPrefix, errors);
                break;
        }

        for (var i = 0; i < edges.Length; i++)
        {
            var edge = edges[i];
            if (edge.Function is not null && edge.Kind is
                EdgeKind.Next or EdgeKind.Otherwise or EdgeKind.Exit or EdgeKind.Approved or EdgeKind.Rejected)
            {
                Add(errors, "BF108", $"{wfPrefix}/nodes/{DisplayId(node.Key)}/edges/{DisplayId(edge.Label)}", "This transition kind does not carry a function.");
            }
        }
    }

    private static void ValidateGuardEdges(
        NodeDefinition node,
        ImmutableArray<EdgeDefinition> edges,
        string state,
        string wfPrefix,
        List<CompilerDiagnostic> errors)
    {
        for (var i = 0; i < edges.Length; i++)
        {
            var edge = edges[i];
            if (edge.Kind is EdgeKind.Case or EdgeKind.Iterate
                && !IsValidBinding1(edge.Function, PlatformSchemas.Boolean, state))
            {
                BindingSlow(edge.Function, $"{wfPrefix}/nodes/{DisplayId(node.Key)}/edges/{DisplayId(edge.Label)}", PlatformSchemas.Boolean, errors, state);
            }
        }
    }

    private static void ValidateSubworkflowNode(
        NodeDefinition node,
        string state,
        Dictionary<VersionedKey, WorkflowDefinition> workflows,
        string wfPrefix,
        List<CompilerDiagnostic> errors)
    {
        if (node.Subworkflow is not { Workflow: { } key } link || !workflows.TryGetValue(key, out var child))
        {
            Add(errors, "BF104", $"{wfPrefix}/nodes/{DisplayId(node.Key)}/subworkflow", "The versioned child workflow was not declared.");
            return;
        }

        if (link.MaxOutstanding is < 1 or > 128)
        {
            Add(errors, "BF122", $"{wfPrefix}/nodes/{DisplayId(node.Key)}/subworkflow/maxOutstanding",
                "AwaitFirstChild requires a limit from 1 through 128.");
        }

        var selection = link.MaxOutstanding is null ? child.StateSchema : SubworkflowDefinition.SelectionSchema(child.StateSchema);
        var result = link.MaxOutstanding is null ? child.StateSchema : SubworkflowDefinition.CompletionSchema(child.StateSchema);
        if (!IsValidBinding1(link.Input, selection, state))
        {
            BindingSlow(link.Input, $"{wfPrefix}/nodes/{DisplayId(node.Key)}/subworkflow/input", selection, errors, state);
        }

        if (!IsValidBinding2(link.Completion, state, state, result))
        {
            BindingSlow(link.Completion, $"{wfPrefix}/nodes/{DisplayId(node.Key)}/subworkflow/completion", state, errors, state, result);
        }
    }

    private static bool HasDispatchEdges(ImmutableArray<EdgeDefinition> edges)
    {
        if (edges.Length != 5)
        {
            return false;
        }

        var mask = 0;
        for (var i = 0; i < 5; i++)
        {
            var bit = edges[i].Kind switch
            {
                EdgeKind.Success => 1,
                EdgeKind.Failure => 2,
                EdgeKind.Cancelled => 4,
                EdgeKind.Superseded => 8,
                EdgeKind.ReviewRequired => 16,
                _ => 0,
            };
            if (bit == 0 || (mask & bit) != 0)
            {
                return false;
            }

            mask |= bit;
        }

        return mask == 31;
    }

    private static bool HasValidBranchEdges(ImmutableArray<EdgeDefinition> edges)
    {
        if (edges.Length < 2 || edges[edges.Length - 1].Kind != EdgeKind.Otherwise || edges[edges.Length - 1].Target is null)
        {
            return false;
        }

        for (var i = 0; i < edges.Length - 1; i++)
        {
            if (edges[i].Kind != EdgeKind.Case || edges[i].Target is null)
            {
                return false;
            }
        }

        return true;
    }

    private static bool HasValidForkEdges(ImmutableArray<EdgeDefinition> edges)
    {
        if (edges.Length < 2)
        {
            return false;
        }

        for (var i = 0; i < edges.Length; i++)
        {
            var edge = edges[i];
            if (edge.Kind != EdgeKind.Next || edge.Target is null)
            {
                return false;
            }

            for (var j = 0; j < i; j++)
            {
                if (StringComparer.Ordinal.Equals(edges[j].Target, edge.Target))
                {
                    return false;
                }
            }
        }

        return true;
    }

    private static bool HasTwoEdges(ImmutableArray<EdgeDefinition> edges, EdgeKind first, EdgeKind second) =>
        edges.Length == 2
        && ((edges[0].Kind == first && edges[1].Kind == second)
            || (edges[0].Kind == second && edges[1].Kind == first));

    private static bool HasTwoNonNullTargetEdges(ImmutableArray<EdgeDefinition> edges, EdgeKind first, EdgeKind second) =>
        HasTwoEdges(edges, first, second) && edges[0].Target is not null && edges[1].Target is not null;

    private static void ValidateDispatch(
        NodeDefinition node,
        ImmutableArray<EdgeDefinition> edges,
        string state,
        Dictionary<VersionedKey, JobDefinition> jobs,
        string wfPrefix,
        bool portable,
        List<CompilerDiagnostic> errors)
    {
        if (node.Dispatch is not { Job: { } key } dispatch || !jobs.TryGetValue(key, out var job))
        {
            Add(errors, "BF104", $"{wfPrefix}/nodes/{DisplayId(node.Key)}/job", "The versioned dispatch job was not declared.");
            return;
        }

        if (job.Batch is not null)
            Add(errors, "BF121", $"{wfPrefix}/nodes/{DisplayId(node.Key)}/job", "A batch job accepts independent producer submissions only.");

        if (!IsValidBinding1(dispatch.Request, job.InputSchema, state))
        {
            BindingSlow(dispatch.Request, $"{wfPrefix}/nodes/{DisplayId(node.Key)}/request", job.InputSchema, errors, state);
        }

        if (dispatch.Operation is not null && !IsValidBinding1(dispatch.Operation, PlatformSchemas.OperationKey, state))
        {
            BindingSlow(dispatch.Operation, $"{wfPrefix}/nodes/{DisplayId(node.Key)}/operation", PlatformSchemas.OperationKey, errors, state);
        }

        if (!IsValidBinding1(dispatch.Deadline, PlatformSchemas.Instant, state))
        {
            BindingSlow(dispatch.Deadline, $"{wfPrefix}/nodes/{DisplayId(node.Key)}/deadline", PlatformSchemas.Instant, errors, state);
        }

        for (var i = 0; i < edges.Length; i++)
        {
            var edge = edges[i];
            var schema = edge.Kind switch
            {
                EdgeKind.Success => job.ResultSchema,
                EdgeKind.Failure => PlatformSchemas.Failure,
                EdgeKind.Cancelled => PlatformSchemas.Cancellation,
                EdgeKind.Superseded => PlatformSchemas.Supersession,
                EdgeKind.ReviewRequired => PlatformSchemas.ReviewRequired,
                _ => null,
            };
            if (schema is not null && ((edge.Kind == EdgeKind.Success && !portable) || edge.Function is not null)
                && !IsValidBinding2(edge.Function, state, state, schema))
            {
                BindingSlow(edge.Function, $"{wfPrefix}/nodes/{DisplayId(node.Key)}/edges/{DisplayId(edge.Label)}", state, errors, state, schema);
            }
        }
    }

    private static void ValidateSignal(
        NodeDefinition node,
        ImmutableArray<EdgeDefinition> edges,
        string state,
        string wfPrefix,
        bool portable,
        List<CompilerDiagnostic> errors)
    {
        if (node.Signal is not { } signal)
        {
            Add(errors, "BF104", $"{wfPrefix}/nodes/{DisplayId(node.Key)}/signal", "The external signal contract is missing.");
            return;
        }

        RequireId(signal.SignalName, $"{wfPrefix}/nodes/{DisplayId(node.Key)}/signal/signalName", errors);
        RequireId(signal.PayloadSchema, $"{wfPrefix}/nodes/{DisplayId(node.Key)}/signal/payloadSchema", errors);
        if (!IsPortableId(signal.PayloadSchema))
        {
            return;
        }

        for (var i = 0; i < edges.Length; i++)
        {
            ValidateSignalEdge(node, edges[i], state, signal.PayloadSchema, wfPrefix, portable, errors);
        }
    }

    private static void ValidateSignalEdge(
        NodeDefinition node,
        EdgeDefinition edge,
        string state,
        string payloadSchema,
        string wfPrefix,
        bool portable,
        List<CompilerDiagnostic> errors)
    {
        if (edge.Kind == EdgeKind.Signaled && !(portable && edge.Function is null))
        {
            if (!IsValidBinding2(edge.Function, state, state, payloadSchema))
            {
                BindingSlow(edge.Function, $"{wfPrefix}/nodes/{DisplayId(node.Key)}/edges/{DisplayId(edge.Label)}", state, errors, state, payloadSchema);
            }
        }
        else if (edge.Kind == EdgeKind.TimedOut && edge.Function is not null && !IsValidBinding1(edge.Function, state, state))
        {
            BindingSlow(edge.Function, $"{wfPrefix}/nodes/{DisplayId(node.Key)}/edges/{DisplayId(edge.Label)}", state, errors, state);
        }
    }

    private static void CollectReachableNodes(
        string entry,
        Dictionary<string, NodeDefinition> nodes,
        BoundedGraphWalk<string> pending)
    {
        pending.TryEnqueue(entry);
        while (pending.TryPopDfs(out var current))
        {
            if (!nodes.TryGetValue(current, out var node))
            {
                continue;
            }

            PushReachableTargets(Items(node.Edges), nodes, pending);
        }
    }

    private static void PushReachableTargets(
        ImmutableArray<EdgeDefinition> edges,
        Dictionary<string, NodeDefinition> nodes,
        BoundedGraphWalk<string> pending)
    {
        for (var i = 0; i < edges.Length; i++)
        {
            if (edges[i]?.Target is { } target && nodes.ContainsKey(target))
            {
                pending.TryEnqueue(target);
            }
        }
    }

    private static bool ContainsImmediateNodeCycle(Dictionary<string, NodeDefinition> nodes)
    {
        var indegree = new Dictionary<string, int>(nodes.Count, StringComparer.Ordinal);
        foreach (var node in nodes.Values)
        {
            if (node.Kind is not (NodeKind.Dispatch or NodeKind.Approval or NodeKind.Sleep or NodeKind.Signal))
            {
                indegree.Add(node.Key, 0);
            }
        }

        if (indegree.Count == 0)
        {
            return false;
        }

        foreach (var node in nodes.Values)
        {
            AddImmediateOutgoingIndegrees(node, indegree);
        }

        var ready = new Queue<string>(indegree.Count);
        foreach (var entry in indegree)
        {
            if (entry.Value == 0)
            {
                ready.Enqueue(entry.Key);
            }
        }

        var removed = 0;
        while (ready.Count > 0)
        {
            var current = ready.Dequeue();
            removed++;
            PeelImmediateOutgoingEdges(nodes[current], indegree, ready);
        }

        return removed != indegree.Count;
    }

    private static void AddImmediateOutgoingIndegrees(NodeDefinition node, Dictionary<string, int> indegree)
    {
        if (node.Kind is NodeKind.Dispatch or NodeKind.Approval or NodeKind.Sleep or NodeKind.Signal)
        {
            return;
        }

        var skipLoopIterate = node.Kind == NodeKind.Loop && node.MaxIterations > 0;
        var edges = Items(node.Edges);
        for (var i = 0; i < edges.Length; i++)
        {
            var edge = edges[i];
            if (edge is null || (skipLoopIterate && edge.Kind == EdgeKind.Iterate))
            {
                continue;
            }

            if (edge.Target is { } target && indegree.TryGetValue(target, out var deg))
            {
                indegree[target] = deg + 1;
            }
        }
    }

    private static void PeelImmediateOutgoingEdges(
        NodeDefinition node,
        Dictionary<string, int> indegree,
        Queue<string> ready)
    {
        var skipLoopIterate = node.Kind == NodeKind.Loop && node.MaxIterations > 0;
        var edges = Items(node.Edges);
        for (var i = 0; i < edges.Length; i++)
        {
            var edge = edges[i];
            if (edge is null || (skipLoopIterate && edge.Kind == EdgeKind.Iterate))
            {
                continue;
            }

            if (edge.Target is not { } target || !indegree.TryGetValue(target, out var deg))
            {
                continue;
            }

            deg--;
            indegree[target] = deg;
            if (deg == 0)
            {
                ready.Enqueue(target);
            }
        }
    }

    private static bool ContainsWorkflowCycle(Dictionary<VersionedKey, WorkflowDefinition> workflows)
    {
        var indegree = new Dictionary<VersionedKey, int>(workflows.Count);
        foreach (var key in workflows.Keys)
        {
            indegree.Add(key, 0);
        }

        foreach (var wf in workflows.Values)
        {
            AddSubworkflowIndegrees(Items(wf.Nodes), indegree);
        }

        var ready = new Queue<VersionedKey>(indegree.Count);
        foreach (var entry in indegree)
        {
            if (entry.Value == 0)
            {
                ready.Enqueue(entry.Key);
            }
        }

        var removed = 0;
        while (ready.Count > 0)
        {
            var current = ready.Dequeue();
            removed++;
            PeelSubworkflowTargets(Items(workflows[current].Nodes), indegree, ready);
        }

        return removed != indegree.Count;
    }

    private static void AddSubworkflowIndegrees(ImmutableArray<NodeDefinition> nodes, Dictionary<VersionedKey, int> indegree)
    {
        foreach (var node in nodes)
        {
            if (node?.Subworkflow?.Workflow is { } target && indegree.TryGetValue(target, out var deg))
            {
                indegree[target] = deg + 1;
            }
        }
    }

    private static void PeelSubworkflowTargets(
        ImmutableArray<NodeDefinition> nodes,
        Dictionary<VersionedKey, int> indegree,
        Queue<VersionedKey> ready)
    {
        foreach (var node in nodes)
        {
            if (node?.Subworkflow?.Workflow is not { } target || !indegree.TryGetValue(target, out var deg))
            {
                continue;
            }

            deg--;
            indegree[target] = deg;
            if (deg == 0)
            {
                ready.Enqueue(target);
            }
        }
    }
}
