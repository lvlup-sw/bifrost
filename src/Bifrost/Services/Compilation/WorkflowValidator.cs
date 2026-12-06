// =============================================================================
// <copyright file="WorkflowValidator.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#if STRATEGOS_ANALYZER
using Strategos.Generators.ServiceModel;
#else
using Strategos.Services;
#endif

#if STRATEGOS_ANALYZER
namespace Strategos.Generators.ServiceModel.Compilation;
#else
namespace Strategos.Services.Compilation;
#endif

internal static partial class GraphValidator
{
    private static void ValidateWorkflow(
        WorkflowDefinition workflow,
        Dictionary<VersionedKey, JobDefinition> jobs,
        Dictionary<VersionedKey, WorkflowDefinition> workflows,
        List<CompilerDiagnostic> errors)
    {
        var path = $"workflows/{workflow.Key.Name}:{workflow.Key.Version}";
        RequireId(workflow.StateSchema, $"{path}/stateSchema", errors);
        var nodes = Index(workflow.Nodes, node => node.Key, $"{path}/nodes", errors);
        if (workflow.Entry is null || !nodes.ContainsKey(workflow.Entry))
        {
            Add(errors, "BF104", $"{path}/entry", "An entry node in this workflow is required.");
        }

        foreach (var item in nodes)
        {
            var key = item.Key;
            var node = item.Value;
            var nodePath = $"{path}/nodes/{DisplayId(key)}";
            RequireId(key, nodePath, errors);
            if (!PortablePlatform.IsDefined(node.Kind) || node.Timeout is { Ticks: <= 0 } ||
                node.Retry is { MaxAttempts: <= 0 } or { Delay.Ticks: < 0 })
            {
                Add(errors, "BF103", nodePath, "The node's kind, timeout or retry policy is invalid.");
            }

            ValidateEdges(node, nodes, nodePath, errors);
            ValidateNode(node, workflow.StateSchema, jobs, workflows, nodePath, errors);

            if (node.Emit is { } emit)
            {
                if (node.Kind != NodeKind.End || emit.MessageVersion <= 0)
                {
                    Add(errors, "BF103", nodePath, "A terminal message requires an End node and a positive message version.");
                }

                Binding(emit.Projection, $"{nodePath}/emit/projection", emit.Projection?.OutputSchema ?? "", errors,
                    workflow.StateSchema, TerminalEmission.ReceiptSchema);
            }

            if (node.Compensation is { } compensation)
            {
                RequireId(compensation.Key, $"{nodePath}/compensation/key", errors);
                Binding(compensation.Function, $"{nodePath}/compensation/function", workflow.StateSchema, errors,
                    workflow.StateSchema, PlatformSchemas.Compensation);
            }

            if (node.Context is not null)
            {
                RequireId(node.Context, $"{nodePath}/context", errors);
            }

            if (node.Diagnostic is not null)
            {
                RequireId(node.Diagnostic, $"{nodePath}/diagnostic", errors);
            }
        }

        foreach (var join in nodes.Values.Where(node => node.Kind == NodeKind.Join && node.Function is not null))
        {
            var matches = nodes.Values.Where(node => node.Kind == NodeKind.Fork)
                .Select(fork => StructuredWorkflowFork.Resolve(nodes, fork)).Count(fork => fork?.Join == join.Key);
            if (matches != 1)
            {
                Add(errors, "BF108", $"{path}/nodes/{DisplayId(join.Key)}",
                    "An all-terminal join must close exactly one structured fork with distinct declared arms.");
            }
        }

        if (workflow.Entry is { } entry && nodes.ContainsKey(entry))
        {
            var visited = Reachable(entry, key => Targets(nodes[key]).Where(nodes.ContainsKey));
            foreach (var key in nodes.Keys.Except(visited, StringComparer.Ordinal))
            {
                Add(errors, "BF106", $"{path}/nodes/{DisplayId(key)}", "The node is unreachable from the workflow entry.");
            }
        }

        var immediate = new HashSet<string>(
            nodes.Values.Where(node => node.Kind is not (NodeKind.Dispatch or NodeKind.Approval)).Select(node => node.Key),
            StringComparer.Ordinal);
        if (ContainsCycle(immediate, key => ImmediateTargets(nodes[key]).Where(immediate.Contains)))
        {
            Add(errors, "BF107", path, "An immediate cycle requires a bounded loop or an explicit suspension.");
        }
    }

    private static void ValidateWorkflowCallCycles(
        Dictionary<VersionedKey, WorkflowDefinition> workflows, List<CompilerDiagnostic> errors)
    {
        if (ContainsCycle(workflows.Keys, key => workflows[key].Nodes.OfType<NodeDefinition>()
            .Select(node => node.Subworkflow?.Workflow).OfType<VersionedKey>().Where(workflows.ContainsKey)))
        {
            Add(errors, "BF107", "workflows", "Subworkflow calls must not create an unbounded recursive cycle.");
        }
    }

    private static void ValidateEdges(
        NodeDefinition node, Dictionary<string, NodeDefinition> nodes, string path, List<CompilerDiagnostic> errors)
    {
        var edges = Index(node.Edges, edge => edge.Label, $"{path}/edges", errors);
        foreach (var edge in edges.Values)
        {
            var edgePath = $"{path}/edges/{DisplayId(edge.Label)}";
            RequireId(edge.Label, edgePath, errors);
            if (!PortablePlatform.IsDefined(edge.Kind))
            {
                Add(errors, "BF103", edgePath, "The transition disposition is unsupported.");
            }

            if (edge.Target is { } target)
            {
                if (!nodes.TryGetValue(target, out var destination))
                {
                    Add(errors, "BF104", edgePath, "The transition targets a node that was not declared.");
                }
                else if (edge.Kind == EdgeKind.ReviewRequired && destination.Kind != NodeKind.Approval)
                {
                    Add(errors, "BF103", edgePath, "A review-required transition must stay suspended or lead to a review approval.");
                }
            }
        }

        if (node.Kind == NodeKind.Join)
        {
            var actual = nodes.Where(pair => Targets(pair.Value).Contains(node.Key, StringComparer.Ordinal))
                .Select(pair => pair.Key);
            if (node.JoinSources.Length < 2 || !node.JoinSources.OrderBy(static item => item, StringComparer.Ordinal).SequenceEqual(
                actual.OrderBy(static item => item, StringComparer.Ordinal), StringComparer.Ordinal))
            {
                Add(errors, "BF108", path, "A join must name every inbound predecessor and at least two predecessors.");
            }
        }
    }

    private static void ValidateNode(
        NodeDefinition node,
        string state,
        Dictionary<VersionedKey, JobDefinition> jobs,
        Dictionary<VersionedKey, WorkflowDefinition> workflows,
        string path,
        List<CompilerDiagnostic> errors)
    {
        var edges = node.Edges.OfType<EdgeDefinition>().ToArray();
        var shape = node.Kind switch
        {
            NodeKind.Step or NodeKind.Join or NodeKind.Subworkflow => Exactly(edges, EdgeKind.Next),
            NodeKind.Dispatch => Exactly(edges, EdgeKind.Success, EdgeKind.Failure, EdgeKind.Cancelled, EdgeKind.Superseded, EdgeKind.ReviewRequired),
            NodeKind.Branch => edges.Length >= 2 && edges[edges.Length - 1].Kind == EdgeKind.Otherwise &&
                edges.Take(edges.Length - 1).All(edge => edge.Kind == EdgeKind.Case) && edges.All(edge => edge.Target is not null),
            NodeKind.Fork => edges.Length >= 2 && edges.All(edge => edge is { Kind: EdgeKind.Next, Target: not null }) &&
                edges.Select(edge => edge.Target).Distinct(StringComparer.Ordinal).Count() == edges.Length,
            NodeKind.Loop => Exactly(edges, EdgeKind.Iterate, EdgeKind.Exit) && node.MaxIterations > 0 && edges.All(edge => edge.Target is not null),
            NodeKind.Approval => Exactly(edges, EdgeKind.Approved, EdgeKind.Rejected),
            NodeKind.End => edges.Length == 0,
            _ => false,
        };
        if (!shape)
        {
            Add(errors, "BF108", path, "The transition edges or required node policies do not match its kind.");
        }

        if (node.Kind != NodeKind.Dispatch && node.Dispatch is not null ||
            node.Kind != NodeKind.Subworkflow && node.Subworkflow is not null ||
            node.Kind is not (NodeKind.Step or NodeKind.Join) && node.Function is not null ||
            node.Kind != NodeKind.Join && node.JoinSources.Length != 0 ||
            node.Kind != NodeKind.Loop && node.MaxIterations is not null ||
            node.Kind != NodeKind.Approval && node.ApprovalGrant is not null)
        {
            Add(errors, "BF108", path, "The node contains properties that do not apply to its kind.");
        }

        switch (node.Kind)
        {
            case NodeKind.Step:
                Binding(node.Function, $"{path}/function", state, errors, state);
                break;
            case NodeKind.Join when node.Function is not null:
                Binding(node.Function, $"{path}/function", state, errors, state, PlatformSchemas.JoinArms);
                break;
            case NodeKind.Dispatch:
                ValidateDispatch(node, state, jobs, path, errors);
                break;
            case NodeKind.Branch:
            case NodeKind.Loop:
                foreach (var edge in edges.Where(edge => edge.Kind is EdgeKind.Case or EdgeKind.Iterate))
                {
                    Binding(edge.Function, $"{path}/edges/{DisplayId(edge.Label)}", PlatformSchemas.Boolean, errors, state);
                }

                break;
            case NodeKind.Approval:
                RequireId(node.ApprovalGrant, $"{path}/approvalGrant", errors);
                break;
            case NodeKind.Subworkflow:
                if (node.Subworkflow is not { Workflow: { } key } link || !workflows.TryGetValue(key, out var child))
                {
                    Add(errors, "BF104", $"{path}/subworkflow", "The versioned child workflow was not declared.");
                }
                else
                {
                    Binding(link.Input, $"{path}/subworkflow/input", child.StateSchema, errors, state);
                    Binding(link.Completion, $"{path}/subworkflow/completion", state, errors, state, child.StateSchema);
                }

                break;
        }

        foreach (var edge in edges.Where(edge => edge.Function is not null && edge.Kind is
            EdgeKind.Next or EdgeKind.Otherwise or EdgeKind.Exit or EdgeKind.Approved or EdgeKind.Rejected))
        {
            Add(errors, "BF108", $"{path}/edges/{DisplayId(edge.Label)}", "This transition kind does not carry a function.");
        }
    }

    private static void ValidateDispatch(
        NodeDefinition node, string state, Dictionary<VersionedKey, JobDefinition> jobs, string path, List<CompilerDiagnostic> errors)
    {
        if (node.Dispatch is not { Job: { } key } dispatch || !jobs.TryGetValue(key, out var job))
        {
            Add(errors, "BF104", $"{path}/job", "The versioned dispatch job was not declared.");
            return;
        }

        Binding(dispatch.Request, $"{path}/request", job.InputSchema, errors, state);
        if (dispatch.Operation is not null)
        {
            Binding(dispatch.Operation, $"{path}/operation", PlatformSchemas.OperationKey, errors, state);
        }

        Binding(dispatch.Deadline, $"{path}/deadline", PlatformSchemas.Instant, errors, state);
        foreach (var edge in node.Edges.OfType<EdgeDefinition>())
        {
            var schema = edge.Kind switch
            {
                EdgeKind.Success => job.ResultSchema,
                EdgeKind.Failure => PlatformSchemas.Failure,
                EdgeKind.Cancelled => PlatformSchemas.Cancellation,
                EdgeKind.Superseded => PlatformSchemas.Supersession,
                EdgeKind.ReviewRequired => PlatformSchemas.ReviewRequired,
                _ => null,
            };
            if (schema is not null && (edge.Kind == EdgeKind.Success || edge.Function is not null))
            {
                Binding(edge.Function, $"{path}/edges/{DisplayId(edge.Label)}", state, errors, state, schema);
            }
        }
    }

    private static IEnumerable<string> ImmediateTargets(NodeDefinition node) =>
        node.Edges.OfType<EdgeDefinition>()
            .Where(edge => node.Kind != NodeKind.Loop || node.MaxIterations is null or <= 0 || edge.Kind != EdgeKind.Iterate)
            .Select(edge => edge.Target)
            .OfType<string>();

    private static IEnumerable<string> Targets(NodeDefinition node) => node.Edges.OfType<EdgeDefinition>().Select(edge => edge.Target).OfType<string>();

    private static bool Exactly(EdgeDefinition[] edges, params EdgeKind[] requirements) =>
        edges.Length == requirements.Length && requirements.All(kind => edges.Count(edge => edge.Kind == kind) == 1);

    private static HashSet<T> Reachable<T>(T entry, Func<T, IEnumerable<T>> successors)
        where T : notnull
    {
        var seen = new HashSet<T>();
        var pending = new Stack<T>();
        pending.Push(entry);
        while (pending.Count > 0)
        {
            var current = pending.Pop();
            if (!seen.Add(current))
            {
                continue;
            }

            foreach (var next in successors(current))
            {
                pending.Push(next);
            }
        }

        return seen;
    }

    private static bool ContainsCycle<T>(IEnumerable<T> keys, Func<T, IEnumerable<T>> successors)
        where T : notnull
    {
        var dependencies = keys.ToDictionary(key => key, _ => 0);
        foreach (var key in dependencies.Keys.ToArray())
        {
            foreach (var target in successors(key))
            {
                dependencies[target]++;
            }
        }

        var ready = new Queue<T>(dependencies.Where(entry => entry.Value == 0).Select(entry => entry.Key));
        var removed = 0;
        while (ready.Count > 0)
        {
            var current = ready.Dequeue();
            removed++;
            foreach (var target in successors(current))
            {
                if (--dependencies[target] == 0)
                {
                    ready.Enqueue(target);
                }
            }
        }

        return removed != dependencies.Count;
    }
}
