using Microsoft.CodeAnalysis.FlowAnalysis;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Services;

/// <summary>Find authored local values needed after each reachable suspension.</summary>
/// <remarks>
/// A branch needs the union of both continuations. Walk each block backwards until the
/// live sets at block entry stop changing. A write kills the old value before the walk
/// enters its initializer, so an await never has to persist its own result.
/// </remarks>
internal static class ControlFlow
{
    internal static IReadOnlyDictionary<TextSpan, ImmutableArray<ILocalSymbol>> Analyze(ControlFlowGraph graph, CancellationToken ct)
    {
        var entry = graph.Blocks.Select(_ => new HashSet<ILocalSymbol>(SymbolEqualityComparer.Default)).ToArray();
        var suspensions = new Dictionary<TextSpan, ImmutableArray<ILocalSymbol>>();
        bool changed;
        do
        {
            changed = false;
            for (int i = graph.Blocks.Length - 1; i >= 0; i--)
            {
                ct.ThrowIfCancellationRequested();
                var block = graph.Blocks[i];
                if (!block.IsReachable)
                {
                    continue;
                }

                var live = new HashSet<ILocalSymbol>(SymbolEqualityComparer.Default);
                if (block.FallThroughSuccessor?.Destination is { } next)
                {
                    live.UnionWith(entry[next.Ordinal]);
                }

                if (block.ConditionalSuccessor?.Destination is { } alternative)
                {
                    live.UnionWith(entry[alternative.Ordinal]);
                }

                Scan(block, live, suspensions, ct);
                if (!entry[i].SetEquals(live))
                {
                    entry[i] = live;
                    changed = true;
                }
            }
        }
        while (changed);

        return suspensions;
    }

    /// <remarks>
    /// Push operands in evaluation order so the stack visits the last operand first.
    /// Record an await before walking its arguments, which are evaluated before suspension.
    /// Traverse flow capture inputs in place without turning capture IDs into durable names.
    /// </remarks>
    private static void Scan(BasicBlock block, HashSet<ILocalSymbol> live,
        Dictionary<TextSpan, ImmutableArray<ILocalSymbol>> suspensions, CancellationToken ct)
    {
        var pending = new Stack<IOperation>(block.Operations);
        if (block.BranchValue is { } branch)
        {
            pending.Push(branch);
        }

        while (pending.Count != 0)
        {
            ct.ThrowIfCancellationRequested();
            var operation = pending.Pop();
            switch (operation)
            {
                case IAwaitOperation suspension:
                    suspensions[suspension.Syntax.Span] = live.OrderBy(local => local.Locations[0].SourceSpan.Start).ToImmutableArray();
                    break;
                case ISimpleAssignmentOperation { Target: ILocalReferenceOperation target } assignment:
                    live.Remove(target.Local);
                    pending.Push(assignment.Value);
                    continue;
                case IVariableDeclaratorOperation declaration:
                    live.Remove(declaration.Symbol);
                    break;
                case IDeclarationPatternOperation { DeclaredSymbol: ILocalSymbol declared }:
                    live.Remove(declared);
                    break;
                case IRecursivePatternOperation { DeclaredSymbol: ILocalSymbol recursive }:
                    live.Remove(recursive);
                    break;
                case IListPatternOperation { DeclaredSymbol: ILocalSymbol list }:
                    live.Remove(list);
                    break;
                case ILocalReferenceOperation { IsDeclaration: true } definition:
                    live.Remove(definition.Local);
                    break;
                case ILocalReferenceOperation { Local: { IsImplicitlyDeclared: false, IsConst: false } local }:
                    live.Add(local);
                    break;
                case INameOfOperation or IFlowAnonymousFunctionOperation or ILocalFunctionOperation:
                    continue;
            }

            foreach (var child in operation.ChildOperations)
            {
                pending.Push(child);
            }
        }
    }
}
