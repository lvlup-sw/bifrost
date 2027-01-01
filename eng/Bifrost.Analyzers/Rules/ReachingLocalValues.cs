// =============================================================================
// <copyright file="ReachingLocalValues.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// Follows a local use backwards through enclosing statement lists. An unconditional store
/// replaces earlier values. Branches contribute alternatives until every path has a store.
/// </summary>
internal static class ReachingLocalValues
{
    internal static bool SameReceiver(IOperation? left, IOperation? right) =>
        (RoslynUnwrap.AllConversions(left), RoslynUnwrap.AllConversions(right)) switch
        {
            (ILocalReferenceOperation a, ILocalReferenceOperation b) => SymbolEqualityComparer.Default.Equals(a.Local, b.Local),
            (IParameterReferenceOperation a, IParameterReferenceOperation b) => SymbolEqualityComparer.Default.Equals(a.Parameter, b.Parameter),
            (IInstanceReferenceOperation, IInstanceReferenceOperation) => true,
            (IFieldReferenceOperation a, IFieldReferenceOperation b) => SymbolEqualityComparer.Default.Equals(a.Field, b.Field)
                && (a.Field.IsStatic || SameReceiver(a.Instance, b.Instance)),
            _ => false,
        };

    internal static List<IOperation> At(ILocalReferenceOperation use)
    {
        var values = new List<IOperation>();
        for (IOperation? current = use; current is not null; current = current.Parent)
        {
            if (current.Parent is IBlockOperation block
                && Collect(block, use.Local, current.Syntax.SpanStart, values))
            {
                break;
            }
        }

        return values;
    }

    private static bool Collect(IBlockOperation block, ILocalSymbol local, int before, List<IOperation> values)
    {
        for (int i = block.Operations.Length - 1; i >= 0; i--)
        {
            var statement = block.Operations[i];
            if (statement.Syntax.Span.End <= before && CollectStatement(statement, local, values))
            {
                return true;
            }
        }

        return false;
    }

    private static bool CollectStatement(IOperation? statement, ILocalSymbol local, List<IOperation> values)
    {
        switch (statement)
        {
            case IVariableDeclarationGroupOperation group:
                return CollectInitializer(group, local, values);
            case IExpressionStatementOperation { Operation: ISimpleAssignmentOperation
                { Target: ILocalReferenceOperation target } assignment }
                when SymbolEqualityComparer.Default.Equals(target.Local, local):
                values.Add(assignment.Value);
                return true;
            case IBlockOperation block:
                return Collect(block, local, int.MaxValue, values);
            case IConditionalOperation branch:
                bool left = CollectStatement(branch.WhenTrue, local, values);
                bool right = CollectStatement(branch.WhenFalse, local, values);
                return left && right;
            case ILoopOperation loop:
                _ = CollectStatement(loop.Body, local, values);
                return false;
            case IReturnOperation or IThrowOperation:
                return true;
            default:
                return false;
        }
    }

    private static bool CollectInitializer(IVariableDeclarationGroupOperation group, ILocalSymbol local, List<IOperation> values)
    {
        foreach (var declaration in group.Declarations)
        {
            if (CollectDeclarator(declaration, local, values))
            {
                return true;
            }
        }

        return false;
    }

    private static bool CollectDeclarator(IVariableDeclarationOperation declaration, ILocalSymbol local, List<IOperation> values)
    {
        foreach (var declarator in declaration.Declarators)
        {
            if (!SymbolEqualityComparer.Default.Equals(declarator.Symbol, local) || declarator.Initializer is not { } initializer)
            {
                continue;
            }

            values.Add(initializer.Value);
            return true;
        }

        return false;
    }
}
