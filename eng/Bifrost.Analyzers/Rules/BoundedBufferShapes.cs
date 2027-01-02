// =============================================================================
// <copyright file="BoundedBufferShapes.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Threading;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// The shape tests of <see cref="BoundedBufferAndArrayPoolRule"/> that look at more than one operation: a read loop
/// that grows its buffer, a read loop that frames on a newline byte, and a hash input that came from a text
/// conversion. Each test starts from one operation that the rule already matched, so none of them runs for code
/// that has no stream read, no pipe read and no SHA-256 call.
/// </summary>
/// <remarks>
/// <para>
/// A loop is tested with its whole body, nested lambdas and local functions included, and then with the body of each
/// method of the same compilation that the loop calls directly. The second step is one call deep and no deeper. It
/// is there because the usual pipe loop keeps <c>ReadAsync</c> in the loop and <c>PositionOf((byte)'\n')</c> in a
/// <c>TryReadLine</c> helper. A method inside an owner of the clause is not searched: a call of a canonical primitive
/// does not taint its caller.
/// </para>
/// <para>
/// A growth allocation is <c>Array.Resize</c>, or a <c>new byte[size]</c> or a call of a method named <c>Rent</c>
/// whose size is not a constant and grows. A size grows when it multiplies or shifts left, when it adds to a
/// <c>Length</c> or <c>Capacity</c>, or when it reads a variable that the searched code declares or assigns with such
/// arithmetic or with <c>*=</c>, <c>&lt;&lt;=</c> or <c>+=</c>. The test does not look for a bound: a
/// <c>Math.Min(length * 2, max)</c> is still a growth allocation, because a bounded read is the work of
/// <c>BoundedStreamReader</c>.
/// </para>
/// </remarks>
internal static class BoundedBufferShapes
{
    private const string ArrayResize = "Array.Resize";

    private const string LargerRent = "a larger Rent";

    private const string LargerArray = "a larger new byte[]";

    private const string NewlineSearch = "a newline byte";

    /// <summary>Finds the outermost loop that encloses an operation.</summary>
    /// <param name="operation">The operation.</param>
    /// <returns>The loop, or <see langword="null"/> when no loop encloses the operation.</returns>
    public static ILoopOperation? OutermostLoop(IOperation operation)
    {
        ILoopOperation? outermost = null;
        for (var current = operation.Parent; current is not null; current = current.Parent)
        {
            outermost = current as ILoopOperation ?? outermost;
        }

        return outermost;
    }

    /// <summary>Finds the root of the operation tree that holds an operation: the body of its member.</summary>
    /// <param name="operation">The operation.</param>
    /// <returns>The root.</returns>
    public static IOperation Root(IOperation operation)
    {
        var current = operation;
        while (current.Parent is { } parent)
        {
            current = parent;
        }

        return current;
    }

    /// <summary>
    /// Tells whether an invocation is the first read of its kind in a loop, so that a loop with several reads is
    /// reported once.
    /// </summary>
    /// <param name="loop">The loop.</param>
    /// <param name="read">The read that an analysis action is looking at.</param>
    /// <param name="isRead">The test for a read of the same kind.</param>
    /// <returns><see langword="true"/> when no read of the kind comes before <paramref name="read"/>.</returns>
    public static bool IsFirstRead(ILoopOperation loop, IInvocationOperation read, Func<IMethodSymbol, bool> isRead)
    {
        foreach (var candidate in loop.Descendants())
        {
            if (candidate is IInvocationOperation invocation && isRead(invocation.TargetMethod))
            {
                return invocation.Syntax.Span == read.Syntax.Span;
            }
        }

        return false;
    }

    /// <summary>Finds a growth allocation in a loop or in a method that the loop calls directly.</summary>
    /// <param name="loop">The loop.</param>
    /// <param name="owners">The owners of the clause, whose methods are not searched.</param>
    /// <param name="compilation">The compilation.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A short description of the allocation, or <see langword="null"/>.</returns>
    public static string? GrowthOf(ILoopOperation loop, ICollection<string> owners, Compilation compilation, CancellationToken cancellationToken) =>
        InLoopOrCallees(loop, static scope => GrowthIn(scope), owners, compilation, cancellationToken);

    /// <summary>Finds a search for a newline byte in a loop or in a method that the loop calls directly.</summary>
    /// <param name="loop">The loop.</param>
    /// <param name="owners">The owners of the clause, whose methods are not searched.</param>
    /// <param name="compilation">The compilation.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A short description of the search, or <see langword="null"/>.</returns>
    public static string? NewlineFramingOf(ILoopOperation loop, ICollection<string> owners, Compilation compilation, CancellationToken cancellationToken) =>
        InLoopOrCallees(loop, static scope => NewlineSearchIn(scope), owners, compilation, cancellationToken);

    /// <summary>Tells whether an operation tree converts text to bytes through an <c>Encoding</c>.</summary>
    /// <param name="root">The operation tree.</param>
    /// <param name="allocatedUtf8Only">Limit matches to default UTF-8 conversions allocating a byte array.</param>
    /// <returns><see langword="true"/> when the tree calls <c>GetBytes</c> or <c>TryGetBytes</c>.</returns>
    public static bool ConvertsText(IOperation root, bool allocatedUtf8Only = false)
    {
        foreach (var operation in root.DescendantsAndSelf())
        {
            if (operation is IInvocationOperation invocation && IsConversion(invocation, allocatedUtf8Only))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Tells whether the input of a hash call holds bytes of a text conversion. The input does when it contains the
    /// conversion, and when it reads a local or a parameter that a conversion of the same member initializes, assigns
    /// or takes as an argument, which is how a conversion fills a caller's buffer.
    /// </summary>
    /// <param name="source">The input argument of the hash call.</param>
    /// <param name="allocatedUtf8Only">Limit matches to default UTF-8 conversions allocating a byte array.</param>
    /// <returns><see langword="true"/> for bytes of a text conversion.</returns>
    public static bool IsTextBytes(IOperation? source, bool allocatedUtf8Only = false)
    {
        if (source is null)
        {
            return false;
        }

        if (allocatedUtf8Only && RoslynUnwrap.AllConversions(source) is IInvocationOperation input)
        {
            return IsConversion(input, allocatedUtf8Only: true);
        }

        if (ConvertsText(source, allocatedUtf8Only))
        {
            return true;
        }

        var variables = VariablesIn(source);
        var root = Root(source);
        return variables is not null && AnyConversionFeeds(root, variables, allocatedUtf8Only)
            && (!allocatedUtf8Only || OnlyUsedForDigests(root, source));
    }

    /// <summary>
    /// Tells whether the input of a digest call holds a heap-allocated <c>JsonSerializer.SerializeToUtf8Bytes</c>
    /// buffer used solely to compute a SHA-256 digest.
    /// </summary>
    /// <param name="source">The input argument of the digest call.</param>
    /// <returns><see langword="true"/> when the buffer comes from <c>SerializeToUtf8Bytes</c> for digesting only.</returns>
    public static bool IsSerializedJsonDigestBytes(IOperation? source)
    {
        if (source is null)
        {
            return false;
        }

        var unwrapped = RoslynUnwrap.AllConversions(source);
        if (unwrapped is IInvocationOperation direct)
        {
            return BoundedBufferNames.IsJsonUtf8BytesSerialization(direct.TargetMethod);
        }

        return unwrapped is ILocalReferenceOperation local
            && AnyReachingJsonUtf8Bytes(local)
            && OnlyUsedForDigests(Root(source), source);
    }

    private static bool AnyReachingJsonUtf8Bytes(ILocalReferenceOperation local)
    {
        foreach (var value in ReachingLocalValues.At(local))
        {
            if (RoslynUnwrap.AllConversions(value) is IInvocationOperation call
                && BoundedBufferNames.IsJsonUtf8BytesSerialization(call.TargetMethod))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>A payload that is also returned, sent or decoded would still need its bytes after the hash.</summary>
    private static bool OnlyUsedForDigests(IOperation root, IOperation source)
    {
        var variable = LocalOrParameter(RoslynUnwrap.AllConversions(source));
        if (variable is null)
        {
            return false;
        }

        foreach (var operation in root.Descendants())
        {
            if (SymbolEqualityComparer.Default.Equals(LocalOrParameter(operation), variable) && !IsDigestOrWrite(operation))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsDigestOrWrite(IOperation operation)
    {
        return RoslynUnwrap.FirstConsumingParent(operation, includeExplicitConversions: true) switch
        {
            ISimpleAssignmentOperation assignment => RoslynUnwrap.AllConversions(assignment.Target) == operation,
            IArgumentOperation { Parent: IInvocationOperation call } =>
                BoundedBufferNames.IsByteDigest(call.TargetMethod) || BoundedBufferNames.IsStaticSha256Hash(call.TargetMethod),
            _ => false,
        };
    }

    /// <summary>Tells whether an operation tree calls the static <c>SHA256.Create</c>.</summary>
    /// <param name="root">The operation tree.</param>
    /// <returns><see langword="true"/> when the tree creates a SHA-256 instance.</returns>
    public static bool CreatesSha256(IOperation root)
    {
        foreach (var operation in root.DescendantsAndSelf())
        {
            if (operation is IInvocationOperation { TargetMethod: { Name: "Create", IsStatic: true } method }
                && BoundedBufferNames.IsSha256(method.ContainingType))
            {
                return true;
            }
        }

        return false;
    }

    private static string? InLoopOrCallees(
        ILoopOperation loop,
        Func<IOperation, string?> find,
        ICollection<string> owners,
        Compilation compilation,
        CancellationToken cancellationToken)
    {
        var direct = find(loop);
        if (direct is not null)
        {
            return direct;
        }

        foreach (var operation in loop.Descendants())
        {
            var body = operation is IInvocationOperation call ? CalleeBody(call, owners, compilation, cancellationToken) : null;
            var found = body is null ? null : find(body);
            if (found is not null)
            {
                return found;
            }
        }

        return null;
    }

    private static IOperation? CalleeBody(IInvocationOperation call, ICollection<string> owners, Compilation compilation, CancellationToken cancellationToken)
    {
        var method = call.TargetMethod.OriginalDefinition;
        method = method.PartialImplementationPart ?? method;
        if (method.DeclaringSyntaxReferences.IsEmpty || TypeNames.EnclosingIn(method, owners) is not null)
        {
            return null;
        }

        foreach (var reference in method.DeclaringSyntaxReferences)
        {
            var syntax = reference.GetSyntax(cancellationToken);
            var model = ReferenceEquals(syntax.SyntaxTree, call.Syntax.SyntaxTree) ? call.SemanticModel : compilation.GetSemanticModel(syntax.SyntaxTree);
            var body = model?.GetOperation(syntax, cancellationToken);
            if (body is not null)
            {
                return body;
            }
        }

        return null;
    }

    private static string? GrowthIn(IOperation scope)
    {
        foreach (var operation in scope.Descendants())
        {
            var growth = GrowthSite(operation, scope);
            if (growth is not null)
            {
                return growth;
            }
        }

        return null;
    }

    private static string? GrowthSite(IOperation operation, IOperation scope) => operation switch
    {
        IInvocationOperation { TargetMethod: { Name: "Resize", ContainingType.SpecialType: SpecialType.System_Array } } => ArrayResize,
        IInvocationOperation { TargetMethod.Name: "Rent" } rent when Grows(FirstArgument(rent), scope) => LargerRent,
        IArrayCreationOperation { DimensionSizes.Length: 1 } array when IsByteArray(array.Type) && Grows(array.DimensionSizes[0], scope) => LargerArray,
        _ => null,
    };

    private static IOperation? FirstArgument(IInvocationOperation invocation)
    {
        foreach (var argument in invocation.Arguments)
        {
            if (argument.Parameter is { Ordinal: 0 })
            {
                return argument.Value;
            }
        }

        return null;
    }

    private static bool IsByteArray(ITypeSymbol? type) =>
        type is IArrayTypeSymbol { ElementType.SpecialType: SpecialType.System_Byte };

    private static bool Grows(IOperation? size, IOperation scope)
    {
        if (size is null || size.ConstantValue.HasValue)
        {
            return false;
        }

        if (HasGrowthArithmetic(size))
        {
            return true;
        }

        foreach (var part in size.DescendantsAndSelf())
        {
            var variable = Variable(part);
            if (variable is not null && VariableGrows(variable, scope))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasGrowthArithmetic(IOperation expression)
    {
        foreach (var part in expression.DescendantsAndSelf())
        {
            if (part is IBinaryOperation binary && !binary.ConstantValue.HasValue && IsGrowthOperator(binary))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsGrowthOperator(IBinaryOperation binary) => binary.OperatorKind switch
    {
        BinaryOperatorKind.Multiply or BinaryOperatorKind.LeftShift => true,
        BinaryOperatorKind.Add => ReadsCapacity(binary),
        _ => false,
    };

    private static bool ReadsCapacity(IOperation expression)
    {
        foreach (var part in expression.DescendantsAndSelf())
        {
            if (part is IPropertyReferenceOperation { Property.Name: "Length" or "Capacity" })
            {
                return true;
            }
        }

        return false;
    }

    private static bool VariableGrows(ISymbol variable, IOperation scope)
    {
        foreach (var operation in scope.Descendants())
        {
            if (AssignsGrowth(operation, variable))
            {
                return true;
            }
        }

        return false;
    }

    private static bool AssignsGrowth(IOperation operation, ISymbol variable) => operation switch
    {
        IVariableDeclaratorOperation declarator =>
            SymbolEqualityComparer.Default.Equals(declarator.Symbol, variable)
            && declarator.GetVariableInitializer() is { } initializer
            && HasGrowthArithmetic(initializer.Value),
        ISimpleAssignmentOperation assignment => Targets(assignment.Target, variable) && HasGrowthArithmetic(assignment.Value),
        ICompoundAssignmentOperation compound =>
            Targets(compound.Target, variable)
            && compound.OperatorKind is BinaryOperatorKind.Multiply or BinaryOperatorKind.LeftShift or BinaryOperatorKind.Add,
        _ => false,
    };

    private static bool Targets(IOperation target, ISymbol variable)
    {
        var unwrapped = RoslynUnwrap.AllConversions(target);
        return unwrapped is not null && SymbolEqualityComparer.Default.Equals(Variable(unwrapped), variable);
    }

    private static ISymbol? Variable(IOperation operation) => operation switch
    {
        ILocalReferenceOperation local => local.Local,
        IParameterReferenceOperation parameter => parameter.Parameter,
        IFieldReferenceOperation field => field.Field,
        IPropertyReferenceOperation property => property.Property,
        _ => null,
    };

    private static string? NewlineSearchIn(IOperation scope)
    {
        foreach (var operation in scope.Descendants())
        {
            if (SearchesNewline(operation))
            {
                return NewlineSearch;
            }
        }

        return null;
    }

    private static bool SearchesNewline(IOperation operation) => operation switch
    {
        IInvocationOperation call => IsSearchName(call.TargetMethod.Name) && AnyArgumentHoldsNewline(call),
        IBinaryOperation { OperatorKind: BinaryOperatorKind.Equals or BinaryOperatorKind.NotEquals } binary =>
            ComparesNewline(binary.LeftOperand, binary.RightOperand) || ComparesNewline(binary.RightOperand, binary.LeftOperand),
        IConstantPatternOperation pattern => IsNewline(pattern.Value, pattern.InputType),
        ISingleValueCaseClauseOperation clause => IsNewline(clause.Value, (clause.Parent?.Parent as ISwitchOperation)?.Value.Type),
        _ => false,
    };

    private static bool IsSearchName(string name) =>
        name.StartsWith("IndexOf", StringComparison.Ordinal)
        || name.StartsWith("LastIndexOf", StringComparison.Ordinal)
        || name.StartsWith("PositionOf", StringComparison.Ordinal)
        || name.StartsWith("TryReadTo", StringComparison.Ordinal)
        || name.StartsWith("TryAdvanceTo", StringComparison.Ordinal)
        || name.StartsWith("Contains", StringComparison.Ordinal)
        || name.StartsWith("Split", StringComparison.Ordinal)
        || name.StartsWith("EndsWith", StringComparison.Ordinal)
        || name == "IsNext";

    private static bool AnyArgumentHoldsNewline(IInvocationOperation call)
    {
        foreach (var argument in call.Arguments)
        {
            if (HoldsNewline(argument.Value))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HoldsNewline(IOperation value)
    {
        foreach (var part in value.DescendantsAndSelf())
        {
            if (IsNewline(part, comparedType: null))
            {
                return true;
            }
        }

        return false;
    }

    private static bool ComparesNewline(IOperation constant, IOperation other) =>
        IsNewline(constant, RoslynUnwrap.ImplicitConversions(other)?.Type);

    private static bool IsNewline(IOperation? constant, ITypeSymbol? comparedType)
    {
        if (constant is IUtf8StringOperation text)
        {
            return text.Value.IndexOf('\n') >= 0;
        }

        if (constant is null || !constant.ConstantValue.HasValue)
        {
            return false;
        }

        return constant.ConstantValue.Value switch
        {
            char character => character == '\n',
            byte value => value == (byte)'\n',
            int value => value == '\n' && (IsByteOrChar(RoslynUnwrap.ImplicitConversions(constant)?.Type) || IsByteOrChar(comparedType)),
            _ => false,
        };
    }

    private static bool IsByteOrChar(ITypeSymbol? type) =>
        type?.SpecialType is SpecialType.System_Byte or SpecialType.System_Char;

    private static HashSet<ISymbol>? VariablesIn(IOperation source)
    {
        HashSet<ISymbol>? variables = null;
        foreach (var part in source.DescendantsAndSelf())
        {
            var variable = LocalOrParameter(part);
            if (variable is not null)
            {
                (variables ??= new HashSet<ISymbol>(SymbolEqualityComparer.Default)).Add(variable);
            }
        }

        return variables;
    }

    private static ISymbol? LocalOrParameter(IOperation? operation) => operation switch
    {
        ILocalReferenceOperation local => local.Local,
        IParameterReferenceOperation parameter => parameter.Parameter,
        _ => null,
    };

    // A caller-owned span or a strict encoder may have semantics the text overload cannot reproduce.
    private static bool IsConversion(IInvocationOperation conversion, bool allocatedUtf8Only)
    {
        if (!BoundedBufferNames.IsTextConversion(conversion.TargetMethod))
        {
            return false;
        }

        return !allocatedUtf8Only ||
            (conversion.Type is IArrayTypeSymbol { ElementType.SpecialType: SpecialType.System_Byte }
             && RoslynUnwrap.AllConversions(conversion.Instance) is IPropertyReferenceOperation { Property: { Name: "UTF8" } utf8 }
             && BoundedBufferNames.IsEncoding(utf8.ContainingType));
    }

    private static bool AnyConversionFeeds(IOperation root, HashSet<ISymbol> variables, bool allocatedUtf8Only)
    {
        foreach (var operation in root.Descendants())
        {
            if (operation is IInvocationOperation conversion
                && IsConversion(conversion, allocatedUtf8Only)
                && (IsStoredIn(conversion, variables) || (!allocatedUtf8Only && WritesInto(conversion, variables))))
            {
                return true;
            }
        }

        return false;
    }

    private static bool WritesInto(IInvocationOperation conversion, HashSet<ISymbol> variables)
    {
        foreach (var argument in conversion.Arguments)
        {
            if (ReadsAny(argument.Value, variables))
            {
                return true;
            }
        }

        return false;
    }

    private static bool ReadsAny(IOperation value, HashSet<ISymbol> variables)
    {
        foreach (var part in value.DescendantsAndSelf())
        {
            var variable = LocalOrParameter(part);
            if (variable is not null && variables.Contains(variable))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsStoredIn(IInvocationOperation conversion, HashSet<ISymbol> variables)
    {
        var consumer = RoslynUnwrap.FirstConsumingParent(conversion, includeExplicitConversions: true, includeUserDefined: false);
        var target = consumer switch
        {
            IVariableInitializerOperation { Parent: IVariableDeclaratorOperation declarator } => declarator.Symbol,
            ISimpleAssignmentOperation assignment => LocalOrParameter(RoslynUnwrap.AllConversions(assignment.Target)),
            _ => null,
        };
        return target is not null && variables.Contains(target);
    }
}
