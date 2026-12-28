// =============================================================================
// <copyright file="WorkflowProofModel.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Generators.ServiceModel;
using Bifrost.Generators.ServiceModel.Compilation;

namespace Bifrost.Generators.Models;

/// <summary>
/// Value-equatable, symbol-free proof representation of one compiled portable workflow graph.
/// </summary>
internal sealed record WorkflowProofModel(
    string ServiceKey,
    string WorkflowName,
    int Version,
    string? EntryNodeKey,
    EquatableLocation Location,
    EquatableArray<WorkflowProofNode> Nodes,
    EquatableArray<WorkflowProofFork> Forks,
    EquatableArray<string> ClosureFailures,
    bool IsImportedPortableJson = false)
{
    /// <summary>
    /// Creates an unclosed placeholder model when a workflow declaration failed static interpretation.
    /// </summary>
    public static WorkflowProofModel Unclosed(
        string serviceKey,
        string workflowName,
        int version,
        EquatableLocation location,
        string closureFailure) =>
        new(
            serviceKey,
            workflowName,
            version,
            EntryNodeKey: null,
            location,
            EquatableArray<WorkflowProofNode>.Empty,
            EquatableArray<WorkflowProofFork>.Empty,
            new EquatableArray<string>([closureFailure]));

    /// <summary>
    /// Projects a validated <see cref="WorkflowDefinition"/> and optional node syntax metadata into a <see cref="WorkflowProofModel"/>.
    /// </summary>
    public static WorkflowProofModel FromDefinition(
        string serviceKey,
        WorkflowDefinition definition,
        EquatableLocation workflowLocation,
        IReadOnlyDictionary<string, WorkflowNodeActionInfo>? actionInfos = null,
        IReadOnlyDictionary<string, EquatableLocation>? nodeLocations = null,
        bool isImportedPortableJson = false)
    {
        var nodesByKey = new Dictionary<string, NodeDefinition>(definition.Nodes.Length, StringComparer.Ordinal);
        var proofNodes = ImmutableArray.CreateBuilder<WorkflowProofNode>(definition.Nodes.Length);
        foreach (var node in definition.Nodes)
        {
            nodesByKey[node.Key] = node;
            WorkflowNodeActionInfo? info = null;
            actionInfos?.TryGetValue(node.Key, out info);
            var nodeLoc = nodeLocations is not null && nodeLocations.TryGetValue(node.Key, out var loc)
                ? loc
                : workflowLocation;

            var action = info?.Action ?? ToActionModel(node.Action);
            var actionResolution = info?.ActionResolution
                ?? (action is not null
                    ? WorkflowActionReferenceResolution.Resolved
                    : WorkflowActionReferenceResolution.Missing);

            WorkflowProofCompensation? compensation = null;
            if (node.Compensation is not null || info?.HasCompensation == true)
            {
                var inverse = info?.InverseAction ?? ToActionModel(node.Compensation?.InverseAction);
                var inverseResolution = info?.InverseActionResolution
                    ?? (inverse is not null
                        ? WorkflowActionReferenceResolution.Resolved
                        : WorkflowActionReferenceResolution.Missing);
                var inverseIdentity = inverse is not null
                    ? $"{inverse.DomainName}/{inverse.ObjectTypeName}/{inverse.ActionName}"
                    : info?.InverseIdentity;
                compensation = new WorkflowProofCompensation(
                    node.Compensation?.Key ?? string.Empty,
                    inverse,
                    inverseResolution,
                    inverseIdentity);
            }

            var isOccurrence = node.Kind == NodeKind.Dispatch
                || actionResolution != WorkflowActionReferenceResolution.Missing
                || compensation is not null;

            var edges = ImmutableArray.CreateBuilder<WorkflowProofEdge>(node.Edges.Length);
            foreach (var edge in node.Edges)
            {
                edges.Add(new WorkflowProofEdge(edge.Kind, edge.Label, edge.Target));
            }

            proofNodes.Add(new WorkflowProofNode(
                node.Key,
                node.Kind,
                isOccurrence,
                action,
                actionResolution,
                compensation,
                new EquatableArray<WorkflowProofEdge>(edges.MoveToImmutable()),
                nodeLoc));
        }

        var proofForks = ImmutableArray.CreateBuilder<WorkflowProofFork>();
        foreach (var node in definition.Nodes)
        {
            if (node.Kind != NodeKind.Fork)
            {
                continue;
            }

            var forkLoc = nodeLocations is not null && nodeLocations.TryGetValue(node.Key, out var loc)
                ? loc
                : workflowLocation;
            if (TryBuildProofFork(nodesByKey, proofNodes, node, forkLoc) is { } proofFork)
            {
                proofForks.Add(proofFork);
            }
        }

        return new WorkflowProofModel(
            serviceKey,
            definition.Key.Name,
            definition.Key.Version,
            definition.Entry,
            workflowLocation,
            new EquatableArray<WorkflowProofNode>(proofNodes.ToImmutable()),
            new EquatableArray<WorkflowProofFork>(proofForks.ToImmutable()),
            EquatableArray<string>.Empty,
            isImportedPortableJson);
    }

    private static WorkflowProofFork? TryBuildProofFork(
        IReadOnlyDictionary<string, NodeDefinition> nodesByKey,
        IReadOnlyList<WorkflowProofNode> proofNodes,
        NodeDefinition node,
        EquatableLocation forkLoc)
    {
        if (StructuredWorkflowFork.Resolve(nodesByKey, node) is not { } structured)
        {
            return null;
        }

        var arms = ImmutableArray.CreateBuilder<WorkflowProofForkArm>(structured.Arms.Length);
        for (var i = 0; i < structured.Arms.Length; i++)
        {
            var arm = structured.Arms[i];
            var armNodeKeys = CollectArmNodes(nodesByKey, arm.Entry, structured.Join);
            var tailKey = FindArmTailActionKey(proofNodes, nodesByKey, arm.Entry, structured.Join);
            arms.Add(new WorkflowProofForkArm(
                i,
                arm.Label,
                arm.Entry,
                new EquatableArray<string>(armNodeKeys),
                tailKey));
        }

        return new WorkflowProofFork(
            node.Key,
            structured.Join,
            forkLoc,
            new EquatableArray<WorkflowProofForkArm>(arms.ToImmutable()));
    }

    private static WorkflowActionReferenceModel? ToActionModel(WorkflowActionReference? reference) =>
        reference is null
            ? null
            : new WorkflowActionReferenceModel(reference.DomainName, reference.ObjectTypeName, reference.ActionName);

    private static ImmutableArray<string> CollectArmNodes(
        IReadOnlyDictionary<string, NodeDefinition> nodes,
        string entryKey,
        string joinKey)
    {
        var visited = new HashSet<string>(StringComparer.Ordinal);
        var ordered = new List<string>();
        var queue = new Queue<string>();
        queue.Enqueue(entryKey);
        while (queue.Count > 0)
        {
            var current = queue.Dequeue();
            if (string.Equals(current, joinKey, StringComparison.Ordinal) || !visited.Add(current))
            {
                continue;
            }

            if (!nodes.TryGetValue(current, out var node))
            {
                continue;
            }

            ordered.Add(current);
            EnqueueArmTargets(queue, node, joinKey);
        }

        return ordered.ToImmutableArray();
    }

    private static void EnqueueArmTargets(Queue<string> queue, NodeDefinition node, string joinKey)
    {
        foreach (var edge in node.Edges)
        {
            if (edge.Target is { } target && !string.Equals(target, joinKey, StringComparison.Ordinal))
            {
                queue.Enqueue(target);
            }
        }
    }

    private static string? FindArmTailActionKey(
        IReadOnlyList<WorkflowProofNode> proofNodes,
        IReadOnlyDictionary<string, NodeDefinition> nodes,
        string entryKey,
        string joinKey)
    {
        var occurrenceSet = new HashSet<string>(
            proofNodes.Where(static n => n.IsActionOccurrence).Select(static n => n.Key),
            StringComparer.Ordinal);

        string? lastSeen = null;
        var visited = new HashSet<string>(StringComparer.Ordinal);
        var queue = new Queue<string>();
        queue.Enqueue(entryKey);
        while (queue.Count > 0)
        {
            var current = queue.Dequeue();
            if (string.Equals(current, joinKey, StringComparison.Ordinal) || !visited.Add(current))
            {
                continue;
            }

            if (occurrenceSet.Contains(current))
            {
                lastSeen = current;
            }

            if (!nodes.TryGetValue(current, out var node))
            {
                continue;
            }

            if (TryFindImmediateArmJoinTail(queue, occurrenceSet, node, current, joinKey))
            {
                return current;
            }
        }

        return lastSeen;
    }

    private static bool TryFindImmediateArmJoinTail(
        Queue<string> queue,
        HashSet<string> occurrenceSet,
        NodeDefinition node,
        string current,
        string joinKey)
    {
        foreach (var edge in node.Edges)
        {
            if (edge.Target is not { } target)
            {
                continue;
            }

            if (string.Equals(target, joinKey, StringComparison.Ordinal) && occurrenceSet.Contains(current))
            {
                return true;
            }

            if (!string.Equals(target, joinKey, StringComparison.Ordinal))
            {
                queue.Enqueue(target);
            }
        }

        return false;
    }
}

/// <summary>
/// Per-node action and compensation resolution captured during Roslyn declaration interpretation.
/// </summary>
internal sealed record WorkflowNodeActionInfo(
    WorkflowActionReferenceModel? Action,
    WorkflowActionReferenceResolution ActionResolution,
    bool HasCompensation,
    WorkflowActionReferenceModel? InverseAction,
    WorkflowActionReferenceResolution InverseActionResolution,
    string? InverseIdentity);

/// <summary>
/// One node in a <see cref="WorkflowProofModel"/>.
/// </summary>
internal sealed record WorkflowProofNode(
    string Key,
    NodeKind Kind,
    bool IsActionOccurrence,
    WorkflowActionReferenceModel? Action,
    WorkflowActionReferenceResolution ActionResolution,
    WorkflowProofCompensation? Compensation,
    EquatableArray<WorkflowProofEdge> Edges,
    EquatableLocation Location);

/// <summary>
/// One outgoing transition edge on a <see cref="WorkflowProofNode"/>.
/// </summary>
internal sealed record WorkflowProofEdge(
    EdgeKind Kind,
    string Label,
    string? Target);

/// <summary>
/// Compensation metadata attached to a <see cref="WorkflowProofNode"/>.
/// </summary>
internal sealed record WorkflowProofCompensation(
    string Key,
    WorkflowActionReferenceModel? InverseAction,
    WorkflowActionReferenceResolution InverseActionResolution,
    string? InverseIdentity);

/// <summary>
/// Structured parallel fork/join metadata in a <see cref="WorkflowProofModel"/>.
/// </summary>
internal sealed record WorkflowProofFork(
    string ForkKey,
    string JoinKey,
    EquatableLocation Location,
    EquatableArray<WorkflowProofForkArm> Arms);

/// <summary>
/// One parallel arm in a <see cref="WorkflowProofFork"/>.
/// </summary>
internal sealed record WorkflowProofForkArm(
    int ArmIndex,
    string Label,
    string EntryKey,
    EquatableArray<string> NodeKeys,
    string? TailActionKey);
