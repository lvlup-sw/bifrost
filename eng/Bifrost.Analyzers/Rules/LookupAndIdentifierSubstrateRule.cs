// =============================================================================
// <copyright file="LookupAndIdentifierSubstrateRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI029 (U-22): enforces canonical lookup and identifier substrates:
/// (1) no ad-hoc char-by-char portable identifier validation loops outside <c>PortableIdentity</c>;
/// (2) no <c>ImmutableDictionary&lt;,&gt;</c> lookup fields on compilation/continuation types when
/// <c>FrozenDictionary&lt;,&gt;</c> is available; and
/// (3) no <c>new Dictionary&lt;TEnum, TValue&gt;(...)</c> cloning inside <c>record</c> <c>With*</c>
/// methods for closed enums with at most 16 members (use <c>EnumMap&lt;TEnum, TValue&gt;</c>).
/// </summary>
internal static class LookupAndIdentifierSubstrateRule
{
    private const int ClosedEnumMaxMembers = 16;

    /// <summary>The list of types permitted to implement char-by-char portable identifier validation.</summary>
    internal const string IdentifierOwners = "identifierOwners";

    /// <summary>Gets the string list names read from the rule scope.</summary>
    public static ImmutableArray<string> ListNames { get; } = ImmutableArray.Create(IdentifierOwners);

    /// <summary>Gets the setting names read from the rule scope (none for BFI029).</summary>
    public static ImmutableArray<string> SettingNames => ImmutableArray<string>.Empty;

    /// <summary>Registers BFI029 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        RuleScope scope,
        RuleReporter reporter,
        List<string> problems)
    {
        _ = problems;
        var identifierOwners = new HashSet<string>(scope.List(IdentifierOwners), StringComparer.Ordinal);
        bool hasFrozenDictionary = start.Compilation.GetTypeByMetadataName("System.Collections.Frozen.FrozenDictionary`2") is not null;
        var checks = new Checks(identifierOwners, hasFrozenDictionary, reporter);
        start.RegisterOperationAction(checks.CheckLoop, OperationKind.Loop);
        start.RegisterOperationAction(checks.CheckInvocation, OperationKind.Invocation);
        start.RegisterOperationAction(checks.CheckObjectCreation, OperationKind.ObjectCreation);
        if (hasFrozenDictionary)
        {
            start.RegisterSymbolAction(checks.CheckField, SymbolKind.Field);
        }
    }

    private sealed class Checks(HashSet<string> identifierOwners, bool hasFrozenDictionary, RuleReporter reporter)
    {
        private readonly HashSet<string> identifierOwners = identifierOwners;
        private readonly bool hasFrozenDictionary = hasFrozenDictionary;
        private readonly RuleReporter reporter = reporter;

        public void CheckLoop(OperationAnalysisContext context)
        {
            if (TypeNames.EnclosingIn(context.ContainingSymbol, this.identifierOwners) is not null)
            {
                return;
            }

            if (!IsPortableIdentifierCheck(context.Operation))
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.LookupAndIdentifierSubstrate,
                context.Operation.Syntax.GetFirstToken().GetLocation(),
                "char-by-char portable identifier validation loop",
                Place(context.ContainingSymbol),
                "PortableIdentity.IsValidIdentifier or PortableIdentity.RequireIdentifier");
        }

        public void CheckInvocation(OperationAnalysisContext context)
        {
            var invocation = (IInvocationOperation)context.Operation;
            if (invocation.TargetMethod.Name is not ("All" or "Any")
                || TypeNames.EnclosingIn(context.ContainingSymbol, this.identifierOwners) is not null
                || !IsPortableIdentifierCheck(invocation))
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.LookupAndIdentifierSubstrate,
                invocation.Syntax.GetLocation(),
                "LINQ char-by-char portable identifier validation",
                Place(context.ContainingSymbol),
                "PortableIdentity.IsValidIdentifier or PortableIdentity.RequireIdentifier");
        }

        public void CheckField(SymbolAnalysisContext context)
        {
            if (!this.hasFrozenDictionary)
            {
                return;
            }

            var field = (IFieldSymbol)context.Symbol;
            if (field.IsImplicitlyDeclared
                || !IsCompilationOrContinuationType(field.ContainingType)
                || !IsImmutableDictionary(field.Type)
                || HasMatchingPublicProperty(field.ContainingType, field.Type))
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.LookupAndIdentifierSubstrate,
                RoslynSymbols.SourceLocationOrNone(field),
                "ImmutableDictionary<,> field '" + field.Name + "'",
                Place(field),
                "FrozenDictionary<TKey, TValue>");
        }

        public void CheckObjectCreation(OperationAnalysisContext context)
        {
            var creation = (IObjectCreationOperation)context.Operation;
            if (context.ContainingSymbol is not IMethodSymbol method
                || !method.Name.StartsWith("With", StringComparison.Ordinal)
                || method.ContainingType is not { IsRecord: true }
                || !IsClosedEnumDictionary(creation.Type)
                || !HasSourceCollection(creation.Constructor))
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.LookupAndIdentifierSubstrate,
                creation.Syntax.GetLocation(),
                "new Dictionary<TEnum, TValue>(...) clone in " + method.Name,
                Place(method),
                "EnumMap<TEnum, TValue>");
        }
    }

    private static bool IsPortableIdentifierCheck(IOperation root)
    {
        bool callsAsciiLetterOrDigit = false;
        int punctuationMask = 0;
        foreach (var node in root.Descendants())
        {
            if (node is IInvocationOperation call
                && call.TargetMethod.Name == "IsAsciiLetterOrDigit")
            {
                callsAsciiLetterOrDigit = true;
                continue;
            }

            if (node.ConstantValue is { HasValue: true, Value: char ch })
            {
                punctuationMask |= PunctuationBit(ch);
            }
        }

        return callsAsciiLetterOrDigit && punctuationMask == 0b1111;
    }

    private static int PunctuationBit(char ch) =>
        ch switch
        {
            '.' => 1,
            '_' => 2,
            ':' => 4,
            '-' => 8,
            _ => 0,
        };

    private static bool IsCompilationOrContinuationType(INamedTypeSymbol? type)
    {
        if (type is null)
        {
            return false;
        }

        string ns = type.ContainingNamespace?.ToDisplayString() ?? string.Empty;
        return ns.StartsWith("Bifrost.Services.Compilation", StringComparison.Ordinal)
            || ns.StartsWith("Bifrost.Execution.Continuation", StringComparison.Ordinal);
    }

    private static bool IsImmutableDictionary(ITypeSymbol type) =>
        type is INamedTypeSymbol { IsGenericType: true } named
        && TypeNames.FullName(named.OriginalDefinition) == "System.Collections.Immutable.ImmutableDictionary`2";

    private static bool HasMatchingPublicProperty(INamedTypeSymbol type, ITypeSymbol fieldType)
    {
        foreach (var member in type.GetMembers())
        {
            if (member is IPropertySymbol { DeclaredAccessibility: Accessibility.Public } prop
                && SymbolEqualityComparer.Default.Equals(prop.Type.WithNullableAnnotation(NullableAnnotation.None), fieldType.WithNullableAnnotation(NullableAnnotation.None)))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasSourceCollection(IMethodSymbol? constructor)
    {
        if (constructor is not { Parameters.Length: > 0 }
            || constructor.Parameters[0].Type is not INamedTypeSymbol source)
        {
            return false;
        }

        return TypeNames.FullName(source.OriginalDefinition) is
            "System.Collections.Generic.IDictionary`2" or "System.Collections.Generic.IEnumerable`1";
    }

    private static bool IsClosedEnumDictionary(ITypeSymbol? type)
    {
        if (type is not INamedTypeSymbol { IsGenericType: true, TypeArguments.Length: 2 } named
            || TypeNames.FullName(named.OriginalDefinition) != "System.Collections.Generic.Dictionary`2")
        {
            return false;
        }

        if (named.TypeArguments[0] is not INamedTypeSymbol { TypeKind: TypeKind.Enum } enumType)
        {
            return false;
        }

        int members = 0;
        foreach (var member in enumType.GetMembers())
        {
            if (member is IFieldSymbol { IsStatic: true, HasConstantValue: true })
            {
                members++;
            }
        }

        return members > 0 && members <= ClosedEnumMaxMembers;
    }

    private static string Place(ISymbol? symbol)
    {
        if (symbol is null)
        {
            return "this code";
        }

        return symbol.ContainingType is { } type ? TypeNames.FullName(type) + "." + symbol.Name : symbol.Name;
    }
}
