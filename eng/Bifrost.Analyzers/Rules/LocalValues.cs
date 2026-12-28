// =============================================================================
// <copyright file="LocalValues.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>Finds local writes before a particular read within the enclosing operation tree.</summary>
internal static class LocalValues
{
    /// <summary>Checks whether a later write could have changed the initializer before this read.</summary>
    /// <param name="read">The use of the local.</param>
    /// <returns>Whether the initializer alone is insufficient.</returns>
    internal static bool IsReassigned(ILocalReferenceOperation read)
    {
        foreach (var operation in Writes(read))
        {
            if (operation is not IVariableDeclaratorOperation)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Returns earlier definitions, keeping alternatives across conditional writes.</summary>
    /// <param name="read">The use of the local.</param>
    /// <returns>Values still possible at this read.</returns>
    internal static IEnumerable<IOperation> Before(ILocalReferenceOperation read)
    {
        var values = new List<IOperation>();
        foreach (var write in Writes(read))
        {
            var value = write switch
            {
                IVariableDeclaratorOperation declarator => declarator.Initializer?.Value,
                ISimpleAssignmentOperation assignment => assignment.Value,
                IArgumentOperation argument => argument.Parent,
                _ => null,
            };
            if (value is null)
            {
                continue;
            }

            if (write is ISimpleAssignmentOperation && Replaces(write, read)
                || write is IArgumentOperation { Parameter.RefKind: RefKind.Out } && Replaces(value, read))
            {
                values.Clear();
            }

            values.Add(value);
        }

        return values;
    }

    private static bool Replaces(IOperation write, IOperation read) =>
        write.Parent is IExpressionStatementOperation { Parent: IBlockOperation block }
        && block.Syntax.Span.Contains(read.Syntax.Span);

    private static IEnumerable<IOperation> Writes(ILocalReferenceOperation read)
    {
        IOperation root = read;
        while (root.Parent is { } parent)
        {
            root = parent;
        }

        foreach (var operation in root.Descendants())
        {
            if (operation.Syntax.Span.End <= read.Syntax.SpanStart && WritesLocal(operation, read.Local)
                && !IsDeferred(operation.Syntax, read.Syntax))
            {
                yield return operation;
            }
        }
    }

    private static bool WritesLocal(IOperation operation, ILocalSymbol local) =>
        operation switch
        {
            IVariableDeclaratorOperation declarator => SymbolEqualityComparer.Default.Equals(declarator.Symbol, local),
            IAssignmentOperation assignment => Refers(assignment.Target, local),
            IArgumentOperation { Parameter.RefKind: RefKind.Ref or RefKind.Out } argument => Refers(argument.Value, local),
            _ => false,
        };

    private static bool Refers(IOperation operation, ILocalSymbol local) =>
        RoslynUnwrap.AllConversions(operation) switch
        {
            ILocalReferenceOperation reference => SymbolEqualityComparer.Default.Equals(reference.Local, local),
            IDeclarationExpressionOperation declaration => Refers(declaration.Expression, local),
            _ => false,
        };

    /// <summary>Checks whether a nested callable can run separately from the site being analyzed.</summary>
    /// <param name="use">The possible use or write.</param>
    /// <param name="site">The declaration, read or block that establishes the current callable.</param>
    /// <returns>Whether a local function or lambda separates the two sites.</returns>
    internal static bool IsDeferred(SyntaxNode use, SyntaxNode site)
    {
        for (var parent = use.Parent; parent is not null && !parent.Span.Contains(site.Span); parent = parent.Parent)
        {
            if (parent is AnonymousFunctionExpressionSyntax or LocalFunctionStatementSyntax)
            {
                return true;
            }
        }

        return false;
    }
}
