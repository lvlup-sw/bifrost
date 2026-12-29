// =============================================================================
// <copyright file="ResourceTransfer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Immutable;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// A factory may need a local to initialize a resource before returning it. Recognize an actual return of the
/// same local, including a handoff to the constructor of a scope. A resource primitive can also pass it to
/// another factory under a cleanup-on-failure boundary. A mark on its own never makes a discarded value safe.
/// A write that replaces the acquired value ends the proof, because a later return of the local hands off another value.
/// </summary>
internal static class ResourceTransfer
{
    /// <summary>Checks whether a local initialized at this site is an intermediate step of an ownership transfer.</summary>
    /// <param name="acquisition">A call, await, or object creation.</param>
    /// <param name="owner">The enclosing symbol.</param>
    /// <param name="fate">
    /// Reads what an operation does first with a local: <see langword="true"/> when it releases or hands off the
    /// value, <see langword="false"/> when it replaces the value, and <see langword="null"/> when it does neither.
    /// </param>
    /// <returns>Whether a transfer reaches the caller.</returns>
    public static bool TryProve(IOperation acquisition, ISymbol? owner, Func<IOperation, ILocalSymbol, bool?> fate)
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

            if (current is IBlockOperation block && ReturnsLocal(block, local, acquisition, primitive, fate) is { } proven)
            {
                return proven;
            }
        }

        return false;
    }

    private static ILocalSymbol? AssignedLocal(IOperation acquisition)
    {
        var current = Consumer(acquisition);
        while (current is IConditionalOperation or ICoalesceOperation || KeepsOwnership(current))
        {
            current = Consumer(current);
        }

        return current switch
        {
            IVariableInitializerOperation { Parent: IVariableDeclaratorOperation declarator } => declarator.Symbol,
            IAssignmentOperation { Target: ILocalReferenceOperation target } => target.Local,
            _ => null,
        };
    }

    private static IOperation? Consumer(IOperation? value) =>
        RoslynUnwrap.FirstConsumingParent(value, includeExplicitConversions: true, includeUserDefined: false);

    private static bool KeepsOwnership(IOperation? operation) =>
        operation is IConversionOperation conversion && CarriesOwnership(conversion);

    /// <summary>
    /// A built-in conversion keeps the same resource. A user-defined operator is a call: it can hand the resource to
    /// a wrapper, but a scalar computed from the resource does not own it.
    /// </summary>
    /// <param name="conversion">The conversion of an acquired value.</param>
    /// <returns>Whether the converted value can still own the resource.</returns>
    public static bool CarriesOwnership(IConversionOperation conversion) =>
        conversion.OperatorMethod is null || CanCarryOwnership(conversion.Type);

    /// <remarks>
    /// A guarded return transfers the resource on the taken edge only. Keep checking the fallthrough. The result is
    /// <see langword="null"/> when an enclosing block may still return the local, and <see langword="false"/> when a
    /// statement replaced the resource first.
    /// </remarks>
    private static bool? ReturnsLocal(
        IBlockOperation block, ILocalSymbol local, IOperation acquisition, bool primitive, Func<IOperation, ILocalSymbol, bool?> fate)
    {
        var next = true;
        var released = false;
        foreach (var statement in block.Operations)
        {
            if (statement.Syntax.SpanStart <= acquisition.Syntax.SpanStart)
            {
                continue;
            }

            if (TransfersStatement(statement, local, next, primitive, fate))
            {
                return true;
            }

            var outcome = fate(statement, local);
            if (!released && outcome == false)
            {
                return false;
            }

            released |= outcome == true && statement is IExpressionStatementOperation;

            if (statement is IConditionalOperation { WhenFalse: null } branch && TransfersBranch(branch.WhenTrue, local, next || primitive))
            {
                continue;
            }

            if (statement is IReturnOperation || (!primitive && !AllowsInitialization(statement, local)))
            {
                return null;
            }

            next = false;
        }

        return null;
    }

    private static bool TransfersStatement(
        IOperation statement, ILocalSymbol local, bool next, bool primitive, Func<IOperation, ILocalSymbol, bool?> fate)
    {
        if (statement is IReturnOperation exit)
        {
            return Returns(exit.ReturnedValue, local, next || primitive);
        }

        if (statement is IExpressionStatementOperation { Operation: IInvocationOperation call } && next)
        {
            return call.TargetMethod.Name is "Write" or "Exchange"
                && TypeNames.FullName(call.TargetMethod.ContainingType) is "System.Threading.Volatile" or "System.Threading.Interlocked"
                && StoresLocal(call.Arguments, local);
        }

        if (statement is IConditionalOperation { WhenFalse: { } alternate } condition)
        {
            return TransfersBranch(condition.WhenTrue, local, next || primitive)
                && TransfersBranch(alternate, local, next || primitive);
        }

        return primitive && statement is ITryOperation attempt && HasReturn(attempt.Body, local) && CleansUp(attempt, local, fate);
    }

    /// <summary>
    /// A fault in the attempt must release the resource. A finally block runs on each exit. Otherwise the attempt needs
    /// a catch of every exception, and each catch must release, because only the first matching one runs.
    /// </summary>
    private static bool CleansUp(ITryOperation attempt, ILocalSymbol local, Func<IOperation, ILocalSymbol, bool?> fate)
    {
        if (attempt.Finally is { } cleanup && fate(cleanup, local) == true)
        {
            return true;
        }

        var general = false;
        foreach (var clause in attempt.Catches)
        {
            if (fate(clause.Handler, local) != true)
            {
                return false;
            }

            general |= clause.Filter is null && CatchesEverything(clause.ExceptionType);
        }

        return general;
    }

    private static bool CatchesEverything(ITypeSymbol type) =>
        type.SpecialType == SpecialType.System_Object || (type is INamedTypeSymbol named && TypeNames.FullName(named) == "System.Exception");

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
        BeneathImplicit(expression) switch
        {
            ILocalReferenceOperation reference => SymbolEqualityComparer.Default.Equals(reference.Local, local),
            IConversionOperation { OperatorMethod: not null } conversion when CanCarryOwnership(conversion.Type) => Returns(conversion.Operand, local, wrapped),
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
        (RoslynSymbols.UnwrapNullable(type) ?? type) is { SpecialType: SpecialType.None or SpecialType.System_Object or SpecialType.System_IDisposable }
            and { TypeKind: not (TypeKind.Enum or TypeKind.Error) };

    private static IOperation? BeneathImplicit(IOperation? expression) =>
        expression is null ? null : RoslynUnwrap.ImplicitBuiltInConversions(expression);

    private static bool IsLocal(IOperation value, ILocalSymbol local) =>
        BeneathImplicit(value) switch
        {
            ILocalReferenceOperation reference => SymbolEqualityComparer.Default.Equals(reference.Local, local),
            IConversionOperation { IsImplicit: true } conversion => CarriesOwnership(conversion) && IsLocal(conversion.Operand, local),
            _ => false,
        };

    /// <summary>An atomic store takes its value. The location is a variable that the call overwrites.</summary>
    private static bool StoresLocal(ImmutableArray<IArgumentOperation> arguments, ILocalSymbol local)
    {
        foreach (var argument in arguments)
        {
            if (argument.Parameter is { RefKind: RefKind.None } && IsLocal(argument.Value, local))
            {
                return true;
            }
        }

        return false;
    }

    private static bool TakesLocal(ImmutableArray<IArgumentOperation> arguments, ILocalSymbol local)
    {
        foreach (var argument in arguments)
        {
            if (IsLocal(argument.Value, local))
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
