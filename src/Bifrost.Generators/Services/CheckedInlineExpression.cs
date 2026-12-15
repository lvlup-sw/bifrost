// =============================================================================
// <copyright file="CheckedInlineExpression.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Services;

/// <summary>Only named methods expose a callable symbol. An inline binding carries a lowered body instead.</summary>
internal abstract class BindingImplementation
{
    private readonly IMethodSymbol source;

    protected BindingImplementation(IMethodSymbol source) => this.source = source;

    internal ImmutableArray<IParameterSymbol> Parameters => this.source.Parameters;

    internal virtual ImmutableArray<ITypeSymbol> ParameterTypes =>
        this.source.Parameters.Select(static p => p.Type).ToImmutableArray();

    internal ImmutableArray<AttributeData> Attributes => this.source.GetAttributes();

    internal virtual ITypeSymbol ReturnType => this.source.ReturnType;

    internal virtual bool SameSource(BindingImplementation other) => AuthoringSymbols.Is(this.source, other.source);

    internal sealed class Named : BindingImplementation
    {
        internal Named(IMethodSymbol method)
            : base(method)
        {
            this.Method = method is { MethodKind: MethodKind.Ordinary, IsStatic: true }
                ? method
                : throw new ArgumentException("Expected a named static binding.", nameof(method));
        }

        internal IMethodSymbol Method { get; }
    }
}

internal sealed partial class DeclarationInterpreter
{
    /// <summary>
    /// The only constructor is behind semantic lowering. The tree retains resolved types, constants and
    /// members, never source expressions. Both named and inline selectors traverse the implicit return.
    /// </summary>
    internal sealed class CheckedInlineExpression : BindingImplementation
    {
        private CheckedInlineExpression(
            IMethodSymbol method,
            Node body,
            ImmutableArray<(string Name, ITypeSymbol Type)> syntheticParameters = default,
            ITypeSymbol? syntheticReturnType = null)
            : base(method)
        {
            this.Body = body;
            this.SyntheticParameters = syntheticParameters;
            this.SyntheticReturnType = syntheticReturnType;
        }

        internal Node Body { get; }

        internal ImmutableArray<(string Name, ITypeSymbol Type)> SyntheticParameters { get; }

        internal ITypeSymbol? SyntheticReturnType { get; }

        internal override ImmutableArray<ITypeSymbol> ParameterTypes =>
            this.SyntheticParameters.IsDefaultOrEmpty
                ? base.ParameterTypes
                : this.SyntheticParameters.Select(static p => p.Type).ToImmutableArray();

        internal override ITypeSymbol ReturnType => this.SyntheticReturnType ?? base.ReturnType;

        internal override bool SameSource(BindingImplementation other) =>
            this.SyntheticParameters.IsDefaultOrEmpty && other is CheckedInlineExpression { SyntheticParameters.IsDefaultOrEmpty: true }
                ? base.SameSource(other)
                : ReferenceEquals(this, other);

        internal static CheckedInlineExpression Lower(DeclarationInterpreter owner, IAnonymousFunctionOperation lambda, bool selector = false)
        {
            if (!lambda.Symbol.IsStatic || lambda.Symbol.IsAsync ||
                lambda.Syntax is not LambdaExpressionSyntax { Body: ExpressionSyntax } ||
                lambda.Symbol.Parameters.Any(p => !owner.CanName(p.Type)) || !owner.CanName(lambda.Symbol.ReturnType))
            {
                throw UnsafeBinding(lambda);
            }

            return new(lambda.Symbol, owner.LowerBody(lambda.Body, selector));
        }

        internal static CheckedInlineExpression LowerImperative(
            DeclarationInterpreter owner,
            IMethodSymbol bodyMethod,
            IOperation expression,
            ImmutableArray<(string Name, ITypeSymbol Type)> parameters,
            ITypeSymbol returnType,
            Func<IOperation, Node?>? substitute = null,
            bool selector = false)
        {
            if (parameters.Any(p => !owner.CanName(p.Type)) || !owner.CanName(returnType))
            {
                throw UnsafeBinding(expression);
            }

            return new(bodyMethod, owner.LowerExpression(expression, selector, substitute), parameters, returnType);
        }

        internal static void CheckSelector(DeclarationInterpreter owner, IBlockOperation body) => owner.LowerBody(body, selector: true);

        internal sealed record Node(
            OperationKind Kind,
            ITypeSymbol? Type,
            ImmutableArray<Node> Children,
            ISymbol? Symbol = null,
            object? Constant = null,
            SyntaxKind Token = SyntaxKind.None,
            CommonConversion? Conversion = null,
            bool Checked = false,
            bool Implicit = false,
            bool TryCast = false,
            bool SuppressNullableWarning = false);
    }

    private bool CanName(ITypeSymbol type) =>
        type.TypeKind is not (TypeKind.Error or TypeKind.Dynamic or TypeKind.TypeParameter or TypeKind.Pointer or TypeKind.FunctionPointer)
        && this.compilation.IsSymbolAccessibleWithin(type, this.compilation.Assembly)
        && type switch
        {
            IArrayTypeSymbol array => this.CanName(array.ElementType),
            INamedTypeSymbol named => !named.IsFileLocal && named.TypeArguments.All(this.CanName)
                && (named.ContainingType is null || this.CanName(named.ContainingType)),
            _ => false,
        };

    private CheckedInlineExpression.Node LowerBody(IBlockOperation body, bool selector)
    {
        if (body.Operations.Length != 1 || body.Operations[0] is not IReturnOperation { ReturnedValue: { } value })
        {
            throw UnsafeBinding(body);
        }

        return this.LowerExpression(value, selector);
    }

    private CheckedInlineExpression.Node LowerExpression(
        IOperation operation,
        bool selector,
        Func<IOperation, CheckedInlineExpression.Node?>? substitute = null)
    {
        this.cancellationToken.ThrowIfCancellationRequested();
        if (operation.Type is { } type && !this.CanName(type))
        {
            throw UnsafeBinding(operation);
        }

        var value = substitute?.Invoke(operation) ?? this.LowerValue(operation, selector, substitute);
        if (operation.IsImplicit)
        {
            return value;
        }

        var parent = operation.Syntax.Parent;
        while (parent is ParenthesizedExpressionSyntax)
        {
            parent = parent.Parent;
        }

        return parent.IsKind(SyntaxKind.SuppressNullableWarningExpression)
            ? value with { SuppressNullableWarning = true }
            : value;
    }

    private CheckedInlineExpression.Node LowerValue(
        IOperation operation,
        bool selector,
        Func<IOperation, CheckedInlineExpression.Node?>? substitute = null)
    {
        var kind = operation.Kind;
        var result = operation.Type;
        CheckedInlineExpression.Node Lower(IOperation child) => this.LowerExpression(child, selector, substitute);

        switch (operation)
        {
            case IParameterReferenceOperation parameter:
                return new(kind, result, [], parameter.Parameter);
            case ILiteralOperation literal:
                return new(kind, result, [], Constant: literal.ConstantValue.Value);
            case IDefaultValueOperation:
            case IDiscardPatternOperation:
                return new(kind, result, []);
            case IFieldReferenceOperation { Field: { HasConstantValue: true } field } when
                field.Type.TypeKind != TypeKind.Enum || this.compilation.IsSymbolAccessibleWithin(field, this.compilation.Assembly):
                return new(kind, result, [], field, field.ConstantValue);
            case IPropertyReferenceOperation { Instance: { } receiver } property when this.IsRecordProperty(property.Property):
                return new(kind, result, [Lower(receiver)], property.Property);
            case IInstanceReferenceOperation { IsImplicit: true, ReferenceKind: InstanceReferenceKind.ImplicitReceiver }:
                return new(kind, result, []);
            case IObjectCreationOperation { Constructor: { } ctor } creation when this.IsDataRecord(ctor.ContainingType)
                && this.compilation.IsSymbolAccessibleWithin(ctor, this.compilation.Assembly)
                && (this.IsFrameworkValueRecord(ctor.ContainingType)
                    || ctor.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax() is RecordDeclarationSyntax):
                return new(kind, result, [.. creation.ChildOperations.Select(Lower)], ctor);
            case IArgumentOperation argument when argument.Parameter is not null
                && BuiltIn(argument.InConversion) && BuiltIn(argument.OutConversion):
                return new(kind, result, [Lower(argument.Value)], argument.Parameter, Conversion: argument.InConversion);
            case IWithOperation { Type: INamedTypeSymbol record } copy when this.IsDataRecord(record)
                && (this.IsFrameworkValueRecord(record) || record.IsValueType || copy.CloneMethod is { IsImplicitlyDeclared: true }
                    && record.InstanceConstructors.Any(c => c.IsImplicitlyDeclared && c.Parameters.Length == 1
                        && AuthoringSymbols.Is(c.Parameters[0].Type, record))):
                return new(kind, result, [Lower(copy.Operand), Lower(copy.Initializer)], copy.CloneMethod);
            case IObjectOrCollectionInitializerOperation initializer:
                return new(kind, result, [.. initializer.Initializers.Select(Lower)]);
            case ISimpleAssignmentOperation
                {
                    Parent: IObjectOrCollectionInitializerOperation,
                    Target: IPropertyReferenceOperation { Instance: IInstanceReferenceOperation { IsImplicit: true }, Property.SetMethod: { } setter },
                } assignment when this.compilation.IsSymbolAccessibleWithin(setter, this.compilation.Assembly):
                return new(kind, result, [Lower(assignment.Target), Lower(assignment.Value)], setter);
            case IConversionOperation conversion when conversion.OperatorMethod is null && BuiltIn(conversion.Conversion):
                return new(kind, result, [Lower(conversion.Operand)], Conversion: conversion.Conversion,
                    Checked: conversion.IsChecked, Implicit: conversion.IsImplicit, TryCast: conversion.IsTryCast);
            case ICoalesceOperation coalesce:
                var value = Lower(coalesce.Value);
                if (!BuiltIn(coalesce.ValueConversion))
                {
                    throw UnsafeBinding(coalesce.Value);
                }

                return new(kind, result, [value, Lower(coalesce.WhenNull)], Conversion: coalesce.ValueConversion);
            case IBinaryOperation binary when binary.Syntax is BinaryExpressionSyntax syntax:
                var left = Lower(binary.LeftOperand);
                var right = Lower(binary.RightOperand);
                if (binary.OperatorMethod is not null || (result?.SpecialType == SpecialType.System_String &&
                    (left.Type?.SpecialType != SpecialType.System_String || right.Type?.SpecialType != SpecialType.System_String)))
                {
                    throw UnsafeBinding(binary);
                }

                return new(kind, result, [left, right], Token: syntax.OperatorToken.Kind(), Checked: binary.IsChecked);
            case IUnaryOperation unary when unary.OperatorMethod is null && unary.Syntax is PrefixUnaryExpressionSyntax prefix:
                return new(kind, result, [Lower(unary.Operand)], Token: prefix.OperatorToken.Kind(), Checked: unary.IsChecked);
            case IConditionalOperation { WhenFalse: { } otherwise, IsRef: false } conditional:
                return new(kind, result, [Lower(conditional.Condition), Lower(conditional.WhenTrue), Lower(otherwise)]);
            case IIsPatternOperation test:
                return new(kind, result, [Lower(test.Value), Lower(test.Pattern)]);
            case IConstantPatternOperation constant:
                return new(kind, result, [Lower(constant.Value)]);
            case ITypePatternOperation pattern when this.CanName(pattern.MatchedType):
                return new(kind, pattern.MatchedType, []);
            case IRelationalPatternOperation relational when relational.Syntax is RelationalPatternSyntax comparison:
                return new(kind, result, [Lower(relational.Value)], Token: comparison.OperatorToken.Kind());
            case ISwitchExpressionOperation choice when choice.IsExhaustive:
                return new(kind, result, [Lower(choice.Value), .. choice.Arms.Select(Lower)]);
            case ISwitchExpressionArmOperation { Guard: null } arm:
                return new(kind, result, [Lower(arm.Pattern), Lower(arm.Value)]);
            case ISwitchExpressionArmOperation { Guard: { } guard } when selector:
                throw RouteError(guard, "Move switch guards into the recorded state or use unguarded patterns.");
            case ISwitchExpressionOperation when selector:
                throw RouteError(operation, "Cover all selector inputs with an exhaustive switch expression.");
            case IInvocationOperation call when call.TargetMethod.IsStatic && this.IsType(call.TargetMethod.ContainingType, "System.TimeSpan")
                && call.TargetMethod.Name is "FromDays" or "FromHours" or "FromMinutes" or "FromSeconds" or "FromMilliseconds" or "FromTicks":
                return new(kind, result, [.. call.Arguments.Select(Lower)], call.TargetMethod);
            default:
                throw UnsafeBinding(operation);
        }

        static bool BuiltIn(CommonConversion conversion) =>
            conversion.Exists && !conversion.IsUserDefined && conversion.MethodSymbol is null;
    }
}
