// =============================================================================
// <copyright file="RoslynHelperHygieneUnwrapShapes.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// Decides whether a test for a transparent wrapper drives a raw unwrap, for BFI025. A test alone is valid: a rule may
/// ask whether a node is parenthesized. It is an unwrap when it decides whether a walk goes on.
/// </summary>
/// <remarks>
/// The three shapes are the ways to write the walk that <c>RoslynUnwrap</c> owns:
/// <list type="bullet">
/// <item>the test is in the condition of a <c>while</c>, <c>do</c> or <c>for</c> loop;</item>
/// <item>the test guards an <c>if</c>, a conditional expression, a <c>case</c> or a switch arm inside a loop, and the
/// guarded code assigns the tested variable, which lives longer than one iteration;</item>
/// <item>the same guard written as a guard clause: the branch for a node that is not a wrapper leaves the loop, and
/// the loop assigns the tested variable;</item>
/// <item>the test guards code that calls the method again, and the tested variable is a parameter of that method.</item>
/// </list>
/// The analysis runs only for an operation that already is a wrapper test, so its walks cost nothing in clean code.
/// </remarks>
internal static class RoslynHelperHygieneUnwrapShapes
{
    /// <summary>The way a wrapper test drives an unwrap.</summary>
    public enum Shape
    {
        /// <summary>The test does not drive a walk.</summary>
        None,

        /// <summary>The test is in a loop condition.</summary>
        LoopCondition,

        /// <summary>The test guards a reassignment of the tested variable inside a loop.</summary>
        GuardedLoopStep,

        /// <summary>The test guards a recursive call on the tested parameter.</summary>
        GuardedRecursion,
    }

    private enum LoopPart
    {
        Outside,
        Condition,
        Body,
    }

    /// <summary>Classifies one wrapper test.</summary>
    /// <param name="test">An operation for which <see cref="RoslynHelperHygieneSymbols.WrapperTestOf"/> names a wrapper.</param>
    /// <param name="roslyn">The watched symbols.</param>
    /// <returns>The shape. Only the first wrapper test of one pattern has a shape, so <c>is A or B</c> reports once.</returns>
    public static Shape ShapeOf(IOperation test, RoslynHelperHygieneSymbols roslyn)
    {
        if (!IsFirstWrapperTestOfItsPattern(test, roslyn) || IsProjectedKind(test))
        {
            return Shape.None;
        }

        IOperation? guard = null;
        var child = test;
        for (var parent = test.Parent; parent is not null and not (IAnonymousFunctionOperation or ILocalFunctionOperation); parent = parent.Parent)
        {
            var part = parent is ILoopOperation loop ? PartOf(loop, child) : LoopPart.Outside;
            if (part == LoopPart.Condition)
            {
                return Shape.LoopCondition;
            }

            if (part == LoopPart.Body)
            {
                return IsGuardedStep(guard, test, (ILoopOperation)parent) ? Shape.GuardedLoopStep : Shape.None;
            }

            guard ??= GuardOf(parent, child);
            child = parent;
        }

        return IsGuardedRecursion(guard, test) ? Shape.GuardedRecursion : Shape.None;
    }

    private static LoopPart PartOf(ILoopOperation loop, IOperation child) => loop switch
    {
        IWhileLoopOperation whileLoop when ReferenceEquals(whileLoop.Condition, child) => LoopPart.Condition,
        IForLoopOperation forLoop when ReferenceEquals(forLoop.Condition, child) => LoopPart.Condition,
        IForLoopOperation forLoop when forLoop.Before.Contains(child) => LoopPart.Outside,
        IForEachLoopOperation forEach when ReferenceEquals(forEach.Collection, child) => LoopPart.Outside,
        _ => LoopPart.Body,
    };

    private static IOperation? GuardOf(IOperation parent, IOperation child) => parent switch
    {
        IConditionalOperation conditional when ReferenceEquals(conditional.Condition, child) => conditional,
        ISwitchCaseOperation switchCase when child is ICaseClauseOperation => switchCase,
        ISwitchExpressionArmOperation arm when !ReferenceEquals(arm.Value, child) => arm,
        _ => null,
    };

    private static bool IsGuardedStep(IOperation? guard, IOperation test, ILoopOperation loop)
    {
        if (guard is null || SubjectOf(test) is not { } subject || IsDeclaredIn(subject, loop.Body))
        {
            return false;
        }

        var guarded = guard is ISwitchExpressionArmOperation { Parent: { } switchExpression } ? switchExpression : guard;
        return AssignsWithin(guard, subject)
            || (RoslynUnwrap.FirstConsumingParent(guarded) is ISimpleAssignmentOperation assignment && IsVariable(assignment.Target, subject))
            || (LeavesOnMismatch(guard, test) && AssignsWithin(loop, subject));
    }

    /// <summary>
    /// Tells whether an <c>if</c> leaves the loop for a node that is not a wrapper, as in
    /// <c>if (x is not ParenthesizedExpressionSyntax p) { break; }</c>. A search leaves on a match, so it is not this.
    /// </summary>
    private static bool LeavesOnMismatch(IOperation guard, IOperation test)
    {
        if (guard is not IConditionalOperation conditional)
        {
            return false;
        }

        var negated = false;
        for (var current = test; !ReferenceEquals(current, conditional); current = current.Parent ?? conditional)
        {
            negated ^= current is INegatedPatternOperation
                or IUnaryOperation { OperatorKind: UnaryOperatorKind.Not }
                or IBinaryOperation { OperatorKind: BinaryOperatorKind.NotEquals };
        }

        var mismatch = negated ? conditional.WhenTrue : conditional.WhenFalse;
        var last = mismatch is IBlockOperation { Operations.Length: > 0 } block ? block.Operations[block.Operations.Length - 1] : mismatch;
        return last is IReturnOperation or IThrowOperation or IBranchOperation { BranchKind: BranchKind.Break };
    }

    private static bool IsGuardedRecursion(IOperation? guard, IOperation test)
    {
        if (guard is null || SubjectOf(test) is not IParameterSymbol { ContainingSymbol: IMethodSymbol callable })
        {
            return false;
        }

        foreach (var candidate in guard.Descendants())
        {
            if (candidate is IInvocationOperation invocation
                && SymbolEqualityComparer.Default.Equals(invocation.TargetMethod.OriginalDefinition, callable.OriginalDefinition))
            {
                return true;
            }
        }

        return false;
    }

    private static bool AssignsWithin(IOperation region, ISymbol subject)
    {
        foreach (var candidate in region.Descendants())
        {
            if (candidate is ISimpleAssignmentOperation assignment && IsVariable(assignment.Target, subject))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsVariable(IOperation target, ISymbol subject) =>
        RoslynUnwrap.AllConversions(target) is { } reference
        && SymbolEqualityComparer.Default.Equals(VariableOf(reference), subject);

    private static bool IsDeclaredIn(ISymbol subject, IOperation body)
    {
        if (subject is not ILocalSymbol)
        {
            return false;
        }

        var declared = RoslynSymbols.SourceLocationOrNone(subject);
        return declared.SourceTree == body.Syntax.SyntaxTree && body.Syntax.Span.Contains(declared.SourceSpan);
    }

    private static bool IsFirstWrapperTestOfItsPattern(IOperation test, RoslynHelperHygieneSymbols roslyn)
    {
        var pattern = test is IFieldReferenceOperation ? KindConsumer(test) : test;
        if (pattern is not IPatternOperation)
        {
            return true;
        }

        while (pattern.Parent is IPatternOperation or IPropertySubpatternOperation)
        {
            pattern = pattern.Parent;
        }

        foreach (var candidate in pattern.DescendantsAndSelf())
        {
            if (roslyn.WrapperTestOf(candidate) != RoslynHelperHygieneSymbols.Wrapper.None)
            {
                return ReferenceEquals(candidate, test);
            }
        }

        return true;
    }

    /// <summary>
    /// Finds the variable that a test examines: the local, parameter or field at the root of the tested expression, so
    /// <c>node.Parent is ParenthesizedExpressionSyntax</c> examines <c>node</c>.
    /// </summary>
    private static ISymbol? SubjectOf(IOperation test)
    {
        var tested = test switch
        {
            IIsTypeOperation isType => isType.ValueOperand,
            IConversionOperation tryCast => tryCast.Operand,
            IFieldReferenceOperation kind => KindSubject(kind),
            _ => PatternSubject(test),
        };

        for (var current = RoslynUnwrap.AllConversions(tested); current is not null; current = RoslynUnwrap.AllConversions(ReceiverOf(current)))
        {
            if (VariableOf(current) is { } variable)
            {
                return variable;
            }
        }

        return null;
    }

    private static ISymbol? VariableOf(IOperation operation) => operation switch
    {
        ILocalReferenceOperation local => local.Local,
        IParameterReferenceOperation parameter => parameter.Parameter,
        IFieldReferenceOperation field => field.Field,
        _ => null,
    };

    private static IOperation? ReceiverOf(IOperation operation) => operation switch
    {
        IPropertyReferenceOperation property => property.Instance,
        IConditionalAccessOperation access => access.Operation,
        IInvocationOperation { Instance: { } instance } => instance,
        IInvocationOperation { TargetMethod.IsExtensionMethod: true, Arguments.Length: > 0 } extension => extension.Arguments[0].Value,
        _ => null,
    };

    private static IOperation? PatternSubject(IOperation pattern)
    {
        for (var current = pattern.Parent; current is not null; current = current.Parent)
        {
            if (current is IIsPatternOperation isPattern)
            {
                return isPattern.Value;
            }

            if (current is IPatternCaseClauseOperation)
            {
                return (current.Parent?.Parent as ISwitchOperation)?.Value;
            }

            if (current is ISwitchExpressionArmOperation)
            {
                return (current.Parent as ISwitchExpressionOperation)?.Value;
            }

            if (current is not (IPatternOperation or IPropertySubpatternOperation))
            {
                return null;
            }
        }

        return null;
    }

    // A lowered expression tree may store a Roslyn enum without storing any Roslyn operations.
    // RoslynUnwrap cannot consume such nodes. The Kind property of a real operation belongs to IOperation.
    private static bool IsProjectedKind(IOperation test) =>
        test is IFieldReferenceOperation { Field.ContainingType.Name: nameof(OperationKind) } kind
        && RoslynUnwrap.AllConversions(KindSubject(kind)) is IPropertyReferenceOperation { Property.Name: "Kind" } property
        && TypeNames.FullName(property.Property.ContainingType) != "Microsoft.CodeAnalysis.IOperation";

    /// <summary>
    /// Finds the operation that consumes a kind constant. A second step passes the explicit cast of
    /// <c>(int)SyntaxKind.ParenthesizedExpression</c>, which the helper keeps as a consumer.
    /// </summary>
    private static IOperation? KindConsumer(IOperation kind)
    {
        var consumer = RoslynUnwrap.FirstConsumingParent(kind);
        return consumer is IConversionOperation ? RoslynUnwrap.FirstConsumingParent(consumer) : consumer;
    }

    private static IOperation? KindSubject(IFieldReferenceOperation kind)
    {
        var consumer = KindConsumer(kind);
        return consumer switch
        {
            IBinaryOperation binary when ReferenceEquals(RoslynUnwrap.AllConversions(binary.LeftOperand), kind) => binary.RightOperand,
            IBinaryOperation binary => binary.LeftOperand,
            IArgumentOperation { Parent: IInvocationOperation invocation } => invocation.Instance ?? invocation.Arguments[0].Value,
            IConstantPatternOperation pattern => PatternSubject(pattern),
            ISingleValueCaseClauseOperation { Parent.Parent: ISwitchOperation statement } => statement.Value,
            _ => null,
        };
    }
}
