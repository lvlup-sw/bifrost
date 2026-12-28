// =============================================================================
// <copyright file="ResourceTransfer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// A factory may need a local to initialize a resource before returning it. Recognize an actual return of the
/// same local, including a handoff to the constructor of a scope. A resource primitive can also pass it to
/// another factory under a cleanup-on-failure boundary. A mark on its own never makes a discarded value safe.
/// </summary>
internal static class ResourceTransfer
{
    /// <summary>Checks whether a local initialized at this site is an intermediate step of an ownership transfer.</summary>
    /// <param name="acquisition">A call, await, or object creation.</param>
    /// <param name="owner">The enclosing symbol.</param>
    /// <returns>Whether a transfer reaches the caller.</returns>
    public static bool TryProve(IOperation acquisition, ISymbol? owner)
    {
        var local = AssignedLocal(acquisition);
        if (local is null)
        {
            return false;
        }

        var primitive = UniversalLifecycleAndRetryCeremonyRule.IsPrimitive(owner?.ContainingType);
        for (var current = acquisition.Parent; current is not null; current = current.Parent)
        {
            if (current is IAnonymousFunctionOperation or ILocalFunctionOperation)
            {
                break;
            }

            if (current is IBlockOperation block && ReturnsLocal(block, local, acquisition, primitive))
            {
                return true;
            }
        }

        return false;
    }

    private static ILocalSymbol? AssignedLocal(IOperation acquisition)
    {
        var current = RoslynUnwrap.FirstConsumingParent(acquisition, includeExplicitConversions: true);
        while (current is IConditionalOperation or ICoalesceOperation)
        {
            current = RoslynUnwrap.FirstConsumingParent(current, includeExplicitConversions: true);
        }

        return current switch
        {
            IVariableInitializerOperation { Parent: IVariableDeclaratorOperation declarator } => declarator.Symbol,
            IAssignmentOperation { Target: ILocalReferenceOperation target } => target.Local,
            _ => null,
        };
    }

    /// <remarks>
    /// A guarded return transfers the resource on the taken edge only. Keep checking the fallthrough.
    /// </remarks>
    private static bool ReturnsLocal(IBlockOperation block, ILocalSymbol local, IOperation acquisition, bool primitive)
    {
        var next = true;
        foreach (var statement in block.Operations)
        {
            if (statement.Syntax.SpanStart <= acquisition.Syntax.SpanStart)
            {
                continue;
            }

            if (TransfersStatement(statement, local, next, primitive))
            {
                return true;
            }

            if (statement is IConditionalOperation { WhenFalse: null } branch && TransfersBranch(branch.WhenTrue, local, next || primitive))
            {
                continue;
            }

            if (statement is IReturnOperation || (!primitive && !AllowsInitialization(statement, local)))
            {
                return false;
            }

            next = false;
        }

        return false;
    }

    private static bool TransfersStatement(IOperation statement, ILocalSymbol local, bool next, bool primitive)
    {
        if (statement is IReturnOperation exit)
        {
            return Returns(exit.ReturnedValue, local, next || primitive);
        }

        if (statement is IExpressionStatementOperation { Operation: IInvocationOperation call } && next)
        {
            return call.TargetMethod.Name is "Write" or "Exchange"
                && TypeNames.FullName(call.TargetMethod.ContainingType) is "System.Threading.Volatile" or "System.Threading.Interlocked"
                && TakesLocal(call.Arguments, local);
        }

        if (statement is IConditionalOperation { WhenFalse: { } alternate } condition)
        {
            return TransfersBranch(condition.WhenTrue, local, next || primitive)
                && TransfersBranch(alternate, local, next || primitive);
        }

        return primitive && statement is ITryOperation attempt && HasReturn(attempt.Body, local);
    }

    private static bool TransfersBranch(IOperation branch, ILocalSymbol local, bool wrapped) =>
        branch switch
        {
            IBlockOperation { Operations.Length: 1 } block => TransfersBranch(block.Operations[0], local, wrapped),
            IReturnOperation exit => Returns(exit.ReturnedValue, local, wrapped),
            IConditionalOperation { WhenFalse: { } alternate } condition =>
                TransfersBranch(condition.WhenTrue, local, wrapped) && TransfersBranch(alternate, local, wrapped),
            _ => false,
        };

    private static bool HasReturn(IOperation? branch, ILocalSymbol local)
    {
        if (branch is null || branch is IAnonymousFunctionOperation or ILocalFunctionOperation)
        {
            return false;
        }

        if (branch is IReturnOperation exit)
        {
            return Returns(exit.ReturnedValue, local, true);
        }

        foreach (var child in branch.ChildOperations)
        {
            if (HasReturn(child, local))
            {
                return true;
            }
        }

        return false;
    }

    private static bool Returns(IOperation? expression, ILocalSymbol local, bool wrapped) =>
        RoslynUnwrap.ImplicitConversions(expression) switch
        {
            ILocalReferenceOperation reference => SymbolEqualityComparer.Default.Equals(reference.Local, local),
            IAwaitOperation awaited => Returns(awaited.Operation, local, wrapped),
            ITupleOperation tuple => ReturnsAny(tuple.Elements, local, wrapped),
            IConditionalOperation { WhenFalse: { } alternate } condition =>
                Returns(condition.WhenTrue, local, wrapped) && Returns(alternate, local, wrapped),
            ISwitchExpressionOperation choice => ReturnsEveryArm(choice.Arms, local, wrapped),
            IObjectCreationOperation creation when wrapped && CanCarryOwnership(creation.Type) => TakesLocal(creation.Arguments, local),
            IInvocationOperation call when wrapped && CanCarryOwnership(call.Type) => TakesLocal(call.Arguments, local),
            _ => false,
        };

    private static bool ReturnsAny(ImmutableArray<IOperation> elements, ILocalSymbol local, bool wrapped)
    {
        foreach (var element in elements)
        {
            if (Returns(element, local, wrapped))
            {
                return true;
            }
        }

        return false;
    }

    private static bool ReturnsEveryArm(ImmutableArray<ISwitchExpressionArmOperation> arms, ILocalSymbol local, bool wrapped)
    {
        foreach (var arm in arms)
        {
            if (!Returns(arm.Value, local, wrapped))
            {
                return false;
            }
        }

        return !arms.IsEmpty;
    }

    // A scalar computed from a disposable is not an ownership transfer.
    private static bool CanCarryOwnership(ITypeSymbol? type) =>
        type is { SpecialType: SpecialType.None or SpecialType.System_Object or SpecialType.System_IDisposable }
        && type.TypeKind is not (TypeKind.Enum or TypeKind.Error);

    private static bool TakesLocal(ImmutableArray<IArgumentOperation> arguments, ILocalSymbol local)
    {
        foreach (var argument in arguments)
        {
            if (RoslynUnwrap.ImplicitConversions(argument.Value) is ILocalReferenceOperation reference
                && SymbolEqualityComparer.Default.Equals(reference.Local, local))
            {
                return true;
            }
        }

        return false;
    }

    private static bool AllowsInitialization(IOperation statement, ILocalSymbol local)
    {
        if (statement is IExpressionStatementOperation { Operation: IInvocationOperation call })
        {
            return call.Instance is ILocalReferenceOperation receiver && SymbolEqualityComparer.Default.Equals(receiver.Local, local);
        }

        if (statement is not IConditionalOperation condition || condition.WhenFalse is not null)
        {
            return false;
        }

        return condition.WhenTrue is IBlockOperation { Operations.Length: 1 } branch
            && (AllowsInitialization(branch.Operations[0], local) || IsNullGuard(condition, branch.Operations[0], local));
    }

    private static bool IsNullGuard(IConditionalOperation condition, IOperation body, ILocalSymbol local) =>
        body is IReturnOperation { ReturnedValue.ConstantValue: { HasValue: true, Value: null } }
        && condition.Condition is IIsPatternOperation { Value: ILocalReferenceOperation reference, Pattern: IConstantPatternOperation { Value.ConstantValue: { HasValue: true, Value: null } } }
        && SymbolEqualityComparer.Default.Equals(local, reference.Local);
}
