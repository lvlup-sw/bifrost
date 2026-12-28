// =============================================================================
// <copyright file="ImperativeLiveness.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.FlowAnalysis;
using Microsoft.CodeAnalysis.Operations;
using Microsoft.CodeAnalysis.Text;

namespace Bifrost.Generators.Services;

/// <summary>Computes backward live-local sets at each suspension point in a durable workflow CFG.</summary>
internal static class ImperativeLiveness
{
    internal static IReadOnlyDictionary<TextSpan, ImmutableArray<ILocalSymbol>> Analyze(
        ControlFlowGraph graph,
        CancellationToken ct)
    {
        var liveIn = new Dictionary<int, HashSet<ILocalSymbol>>();
        var liveOut = new Dictionary<int, HashSet<ILocalSymbol>>();
        foreach (var block in graph.Blocks)
        {
            liveIn[block.Ordinal] = new HashSet<ILocalSymbol>(SymbolEqualityComparer.Default);
            liveOut[block.Ordinal] = new HashSet<ILocalSymbol>(SymbolEqualityComparer.Default);
        }

        var changed = true;
        while (changed)
        {
            ct.ThrowIfCancellationRequested();
            changed = false;
            for (var index = graph.Blocks.Length - 1; index >= 0; index--)
            {
                changed |= StepBlockLiveness(graph.Blocks[index], liveIn, liveOut);
            }
        }

        var result = new Dictionary<TextSpan, ImmutableArray<ILocalSymbol>>();
        foreach (var block in graph.Blocks)
        {
            var current = new HashSet<ILocalSymbol>(liveOut[block.Ordinal], SymbolEqualityComparer.Default);
            if (block.BranchValue is { } branchValue)
            {
                RecordSuspensions(branchValue, current, result);
                Step(branchValue, current);
            }

            for (var opIndex = block.Operations.Length - 1; opIndex >= 0; opIndex--)
            {
                var operation = block.Operations[opIndex];
                RecordSuspensions(operation, current, result);
                Step(operation, current);
            }
        }

        AnalyzeNestedAnonymousFunctions(graph, result, ct);
        return result;
    }

    private static bool StepBlockLiveness(
        BasicBlock block,
        Dictionary<int, HashSet<ILocalSymbol>> liveIn,
        Dictionary<int, HashSet<ILocalSymbol>> liveOut)
    {
        var nextOut = new HashSet<ILocalSymbol>(SymbolEqualityComparer.Default);
        AddBranchLiveIn(block.FallThroughSuccessor, liveIn, nextOut);
        AddBranchLiveIn(block.ConditionalSuccessor, liveIn, nextOut);

        var current = new HashSet<ILocalSymbol>(nextOut, SymbolEqualityComparer.Default);
        if (block.BranchValue is { } branchValue)
        {
            Step(branchValue, current);
        }

        for (var opIndex = block.Operations.Length - 1; opIndex >= 0; opIndex--)
        {
            Step(block.Operations[opIndex], current);
        }

        var changed = false;
        if (!liveOut[block.Ordinal].SetEquals(nextOut))
        {
            liveOut[block.Ordinal] = nextOut;
            changed = true;
        }

        if (!liveIn[block.Ordinal].SetEquals(current))
        {
            liveIn[block.Ordinal] = current;
            changed = true;
        }

        return changed;
    }

    private static void AddBranchLiveIn(
        ControlFlowBranch? branch,
        Dictionary<int, HashSet<ILocalSymbol>> liveIn,
        HashSet<ILocalSymbol> nextOut)
    {
        if (branch?.Destination is { } dest)
        {
            nextOut.UnionWith(liveIn[dest.Ordinal]);
        }
    }

    private static void AnalyzeNestedAnonymousFunctions(
        ControlFlowGraph graph,
        Dictionary<TextSpan, ImmutableArray<ILocalSymbol>> result,
        CancellationToken ct)
    {
        foreach (var block in graph.Blocks)
        {
            foreach (var operation in block.Operations)
            {
                AnalyzeOperationAnonymousFunctions(graph, operation, result, ct);
            }
        }
    }

    private static void AnalyzeOperationAnonymousFunctions(
        ControlFlowGraph graph,
        IOperation operation,
        Dictionary<TextSpan, ImmutableArray<ILocalSymbol>> result,
        CancellationToken ct)
    {
        foreach (var arm in operation.DescendantsAndSelf().OfType<IFlowAnonymousFunctionOperation>())
        {
            if (!arm.Symbol.IsAsync)
            {
                continue;
            }

            foreach (var entry in Analyze(graph.GetAnonymousFunctionControlFlowGraph(arm, ct), ct))
            {
                result[entry.Key] = entry.Value;
            }
        }
    }

    private static void RecordSuspensions(
        IOperation operation,
        HashSet<ILocalSymbol> liveAfter,
        Dictionary<TextSpan, ImmutableArray<ILocalSymbol>> result)
    {
        foreach (var awaitOp in operation.DescendantsAndSelf().OfType<IAwaitOperation>())
        {
            var ordered = liveAfter
                .OrderBy(static local => local.Name, StringComparer.Ordinal)
                .ToImmutableArray();
            result[awaitOp.Syntax.Span] = ordered;
        }
    }

    private static void Step(IOperation operation, HashSet<ILocalSymbol> live)
    {
        switch (operation)
        {
            case ISimpleAssignmentOperation assign:
                if (assign.Target is ILocalReferenceOperation writtenLocal)
                {
                    live.Remove(writtenLocal.Local);
                }

                CollectReads(assign.Value, live);
                break;

            case IVariableDeclaratorOperation declarator:
                live.Remove(declarator.Symbol);
                if (declarator.Initializer is { } init)
                {
                    CollectReads(init.Value, live);
                }

                break;

            case IVariableDeclarationGroupOperation group:
                StepDeclarationGroup(group, live);
                break;

            default:
                CollectReads(operation, live);
                break;
        }
    }

    private static void StepDeclarationGroup(IVariableDeclarationGroupOperation group, HashSet<ILocalSymbol> live)
    {
        for (var i = group.Declarations.Length - 1; i >= 0; i--)
        {
            var decl = group.Declarations[i];
            for (var j = decl.Declarators.Length - 1; j >= 0; j--)
            {
                Step(decl.Declarators[j], live);
            }
        }
    }

    private static void CollectReads(IOperation operation, HashSet<ILocalSymbol> live)
    {
        foreach (var localRef in operation.DescendantsAndSelf().OfType<ILocalReferenceOperation>())
        {
            if (localRef.Parent is ISimpleAssignmentOperation assign && ReferenceEquals(assign.Target, localRef))
            {
                continue;
            }

            live.Add(localRef.Local);
        }
    }
}
