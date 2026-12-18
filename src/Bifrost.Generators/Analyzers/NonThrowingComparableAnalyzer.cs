// =============================================================================
// <copyright file="NonThrowingComparableAnalyzer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Analyzers;

/// <summary>
/// Reports <c>BF130</c> when a <c>[NonThrowingComparable]</c> struct does not implement
/// <see cref="IComparable{T}"/> for itself or its <c>CompareTo</c> implementation can throw,
/// allocate, recurse, or dispatch to unverified code.
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class NonThrowingComparableAnalyzer : DiagnosticAnalyzer
{
    internal static readonly DiagnosticDescriptor Rule = new(
        "BF130",
        "NonThrowingComparable struct must have a provably non-throwing CompareTo",
        "Struct '{0}' marked [NonThrowingComparable] {1}",
        "Bifrost",
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    private static readonly HashSet<string> TrustedMetadataNames = new(StringComparer.Ordinal)
    {
        "System.Half",
        "System.Int128",
        "System.UInt128",
        "System.DateTime",
        "System.DateTimeOffset",
        "System.TimeSpan",
        "System.DateOnly",
        "System.TimeOnly",
        "System.Guid",
    };

    /// <inheritdoc/>
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics =>
        ImmutableArray.Create(Rule);

    /// <inheritdoc/>
    public override void Initialize(AnalysisContext context)
    {
        if (context is null)
        {
            throw new ArgumentNullException(nameof(context));
        }

        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterCompilationStartAction(static compilationContext =>
        {
            var marker = compilationContext.Compilation.GetTypeByMetadataName("Bifrost.Concurrency.NonThrowingComparableAttribute");
            var genericComparable = compilationContext.Compilation.GetTypeByMetadataName("System.IComparable`1");
            if (marker is null || genericComparable is null)
            {
                return;
            }

            compilationContext.RegisterSymbolAction(
                symbolContext => AnalyzeNamedType(symbolContext, marker, genericComparable),
                SymbolKind.NamedType);

            compilationContext.RegisterOperationBlockAction(
                blockContext => AnalyzeOperationBlock(blockContext, marker, genericComparable));
        });
    }

    private static void AnalyzeNamedType(
        SymbolAnalysisContext context,
        INamedTypeSymbol marker,
        INamedTypeSymbol genericComparable)
    {
        var type = (INamedTypeSymbol)context.Symbol;
        if (type.TypeKind != TypeKind.Struct || !HasAttribute(type, marker))
        {
            return;
        }

        INamedTypeSymbol? selfComparable = FindSelfComparableInterface(type, genericComparable);
        Location typeLoc = type.Locations.FirstOrDefault() ?? Location.None;
        if (selfComparable is null)
        {
            context.ReportDiagnostic(Diagnostic.Create(
                Rule,
                typeLoc,
                type.Name,
                $"must implement IComparable<{type.Name}>."));
            return;
        }

        IMethodSymbol? ifaceMethod = selfComparable.GetMembers("CompareTo").OfType<IMethodSymbol>().FirstOrDefault();
        if (ifaceMethod is null || type.FindImplementationForInterfaceMember(ifaceMethod) is not IMethodSymbol)
        {
            context.ReportDiagnostic(Diagnostic.Create(
                Rule,
                typeLoc,
                type.Name,
                $"must provide a concrete CompareTo({type.Name}) implementation."));
        }
    }

    private static void AnalyzeOperationBlock(
        OperationBlockAnalysisContext context,
        INamedTypeSymbol marker,
        INamedTypeSymbol genericComparable)
    {
        if (context.OwningSymbol is not IMethodSymbol method)
        {
            return;
        }

        INamedTypeSymbol? ownerType = method.ContainingType;
        if (ownerType is null || ownerType.TypeKind != TypeKind.Struct || !HasAttribute(ownerType, marker))
        {
            return;
        }

        INamedTypeSymbol? selfComparable = FindSelfComparableInterface(ownerType, genericComparable);
        if (selfComparable is null)
        {
            return;
        }

        IMethodSymbol? ifaceMethod = selfComparable.GetMembers("CompareTo").OfType<IMethodSymbol>().FirstOrDefault();
        if (ifaceMethod is null)
        {
            return;
        }

        ISymbol? impl = ownerType.FindImplementationForInterfaceMember(ifaceMethod);
        if (!SymbolEqualityComparer.Default.Equals(impl, method))
        {
            return;
        }

        foreach (IOperation block in context.OperationBlocks)
        {
            foreach (IOperation op in block.DescendantsAndSelf())
            {
                if (!ValidateOperation(context, ownerType, method, op, marker))
                {
                    return;
                }
            }
        }
    }

    private static INamedTypeSymbol? FindSelfComparableInterface(INamedTypeSymbol type, INamedTypeSymbol genericComparable)
    {
        foreach (var iface in type.AllInterfaces)
        {
            if (SymbolEqualityComparer.Default.Equals(iface.OriginalDefinition, genericComparable)
                && iface.TypeArguments.Length == 1
                && SymbolEqualityComparer.Default.Equals(iface.TypeArguments[0], type))
            {
                return iface;
            }
        }

        return null;
    }

    private static bool ValidateOperation(
        OperationBlockAnalysisContext context,
        INamedTypeSymbol ownerType,
        IMethodSymbol compareToMethod,
        IOperation op,
        INamedTypeSymbol marker)
    {
        switch (op)
        {
            case IThrowOperation:
                Report(context, ownerType, op, "must not contain a throw expression or statement.");
                return false;

            case IDynamicInvocationOperation:
            case IDynamicMemberReferenceOperation:
            case IDynamicIndexerAccessOperation:
                Report(context, ownerType, op, "must not use dynamic dispatch.");
                return false;

            case IDelegateCreationOperation:
            case IAnonymousFunctionOperation:
                Report(context, ownerType, op, "must not allocate or invoke delegates.");
                return false;

            case IObjectCreationOperation creation when creation.Type?.IsReferenceType == true:
                Report(context, ownerType, op, "must not allocate reference-type objects.");
                return false;

            case IArrayElementReferenceOperation:
                Report(context, ownerType, op, "must not perform bounds-checked array indexing.");
                return false;

            case IBinaryOperation binary:
                if (binary.IsChecked)
                {
                    Report(context, ownerType, op, "must not use checked arithmetic that can throw OverflowException.");
                    return false;
                }

                if (binary.OperatorKind is BinaryOperatorKind.Divide or BinaryOperatorKind.Remainder)
                {
                    Report(context, ownerType, op, "must not use division or remainder that can throw DivideByZeroException.");
                    return false;
                }

                if (binary.OperatorMethod is not null)
                {
                    Report(context, ownerType, op, $"invokes unverified operator on '{binary.OperatorMethod.ContainingType.Name}'.");
                    return false;
                }

                if (binary.Type?.SpecialType == SpecialType.System_Decimal || binary.Type?.IsReferenceType == true)
                {
                    Report(context, ownerType, op, "must not use decimal arithmetic or reference-producing operators.");
                    return false;
                }

                return true;

            case IUnaryOperation unary when unary.IsChecked || unary.OperatorMethod is not null:
                Report(context, ownerType, op, "must not use checked or overloaded unary operators.");
                return false;

            case IConversionOperation conv:
                if (conv.IsChecked)
                {
                    Report(context, ownerType, op, "must not use checked conversions.");
                    return false;
                }

                Conversion conversion = conv.GetConversion();
                if (conversion.IsIdentity || conversion.IsEnumeration ||
                    (conversion.IsNumeric && conv.Type?.SpecialType != SpecialType.System_Decimal &&
                     conv.Operand.Type?.SpecialType != SpecialType.System_Decimal))
                {
                    return true;
                }

                Report(context, ownerType, op, "uses an unverified conversion, boxing, unboxing or nullable unwrap.");
                return false;

            case IPropertyReferenceOperation propRef:
                if (SymbolEqualityComparer.Default.Equals(propRef.Property.ContainingType, ownerType))
                {
                    if (IsBackedAutoProperty(ownerType, propRef.Property))
                    {
                        return true;
                    }

                    Report(context, ownerType, op, $"reads custom property '{propRef.Property.Name}'; access backing fields or auto-properties directly in CompareTo.");
                    return false;
                }

                if (IsTrustedValueType(propRef.Property.ContainingType))
                {
                    return true;
                }

                Report(context, ownerType, op, $"reads property '{propRef.Property.Name}' on unverified type '{propRef.Property.ContainingType?.Name}'.");
                return false;

            case IInvocationOperation invocation:
                IMethodSymbol target = invocation.TargetMethod;
                if (SymbolEqualityComparer.Default.Equals(target, compareToMethod))
                {
                    Report(context, ownerType, op, "must not call CompareTo recursively.");
                    return false;
                }

                if (invocation.IsVirtual || target.ContainingType?.TypeKind == TypeKind.Interface)
                {
                    Report(context, ownerType, op, $"must not perform virtual or interface call '{target.Name}'.");
                    return false;
                }

                if (IsTrustedExternalCall(target, marker, context.Compilation))
                {
                    return true;
                }

                Report(context, ownerType, op, $"must not call unverified method '{target.ContainingType?.Name}.{target.Name}'.");
                return false;

            case IBlockOperation:
            case IReturnOperation:
            case IConditionalOperation:
            case IVariableDeclarationGroupOperation:
            case IVariableDeclarationOperation:
            case IVariableDeclaratorOperation:
            case IVariableInitializerOperation:
            case IExpressionStatementOperation:
            case ISimpleAssignmentOperation { Target: ILocalReferenceOperation }:
            case ILocalReferenceOperation:
            case IParameterReferenceOperation:
            case IInstanceReferenceOperation:
            case IFieldReferenceOperation { Instance: null or { Type.IsValueType: true } }:
            case IArgumentOperation:
            case ILiteralOperation:
            case IDefaultValueOperation:
            case IUnaryOperation:
            case IParenthesizedOperation:
                return true;

            default:
                Report(context, ownerType, op, $"uses unverified operation '{op.Kind}'.");
                return false;
        }
    }

    private static bool IsBackedAutoProperty(INamedTypeSymbol ownerType, IPropertySymbol property)
    {
        foreach (ISymbol member in ownerType.GetMembers())
        {
            if (member is IFieldSymbol field && SymbolEqualityComparer.Default.Equals(field.AssociatedSymbol, property))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsTrustedExternalCall(IMethodSymbol method, INamedTypeSymbol marker, Compilation compilation)
    {
        INamedTypeSymbol? containing = method.ContainingType;
        if (containing is null)
        {
            return false;
        }

        if (IsTrustedValueType(containing)
            && method.Name is "CompareTo" or "Equals"
            && method.Parameters.Length == 1
            && SymbolEqualityComparer.Default.Equals(method.Parameters[0].Type, containing))
        {
            return true;
        }

        if (method.Name == "CompareTo" && HasAttribute(containing, marker) &&
            compilation.GetTypeByMetadataName("System.IComparable`1") is { } comparable &&
            FindSelfComparableInterface(containing, comparable)?.GetMembers("CompareTo").FirstOrDefault() is { } member)
        {
            return SymbolEqualityComparer.Default.Equals(containing.FindImplementationForInterfaceMember(member), method);
        }

        return containing.ToDisplayString() == "System.Math" && method.Name == "Sign" &&
            method.Parameters.Length == 1 && method.Parameters[0].Type.SpecialType is
                SpecialType.System_SByte or SpecialType.System_Int16 or SpecialType.System_Int32 or
                SpecialType.System_Int64 or SpecialType.System_Decimal;
    }

    private static bool IsTrustedValueType(ITypeSymbol? type)
    {
        if (type is null || !type.IsValueType)
        {
            return false;
        }

        if (type.TypeKind == TypeKind.Enum)
        {
            return true;
        }

        switch (type.SpecialType)
        {
            case SpecialType.System_Boolean:
            case SpecialType.System_Char:
            case SpecialType.System_SByte:
            case SpecialType.System_Byte:
            case SpecialType.System_Int16:
            case SpecialType.System_UInt16:
            case SpecialType.System_Int32:
            case SpecialType.System_UInt32:
            case SpecialType.System_Int64:
            case SpecialType.System_UInt64:
            case SpecialType.System_Decimal:
            case SpecialType.System_Single:
            case SpecialType.System_Double:
            case SpecialType.System_IntPtr:
            case SpecialType.System_UIntPtr:
                return true;
        }

        if (type is INamedTypeSymbol named)
        {
            string fullName = named.ToDisplayString();
            if (TrustedMetadataNames.Contains(fullName))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasAttribute(INamedTypeSymbol type, INamedTypeSymbol marker)
    {
        foreach (var attr in type.GetAttributes())
        {
            if (SymbolEqualityComparer.Default.Equals(attr.AttributeClass, marker))
            {
                return true;
            }
        }

        return false;
    }

    private static void Report(OperationBlockAnalysisContext context, INamedTypeSymbol ownerType, IOperation op, string detail)
        => context.ReportDiagnostic(Diagnostic.Create(Rule, op.Syntax.GetLocation(), ownerType.Name, detail));
}
