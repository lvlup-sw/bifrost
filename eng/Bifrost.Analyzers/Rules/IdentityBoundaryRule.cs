// =============================================================================
// <copyright file="IdentityBoundaryRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI004 (U-13): a protected boundary takes an identity as a primitive, declares a
/// default for a typed identity, or a caller passes a default typed identity to it.
/// </summary>
/// <remarks>
/// A protected boundary is a non-private member of a type that the scope file names.
/// A parameter is an identity when its name is <c>id</c> or ends in one of
/// <see cref="IdentitySuffixes"/>; it is untyped when its type is a string, an integer
/// or a <see cref="Guid"/>. A default identity is <c>default</c>, <c>default(T)</c>,
/// <c>new T()</c> for a struct, or an omitted optional argument.
/// </remarks>
internal static class IdentityBoundaryRule
{
    /// <summary>The parameter name endings that mark an identity.</summary>
    public static readonly ImmutableArray<string> IdentitySuffixes =
        ImmutableArray.Create("Id", "ID", "Token", "Generation", "Revision", "Epoch", "Lease");

    /// <summary>Registers the rule for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(CompilationStartAnalysisContext start, RuleScope scope, RuleReporter reporter, List<string> problems)
    {
        var boundaries = new HashSet<string>(scope.Boundaries, StringComparer.Ordinal);
        var identities = new HashSet<string>(scope.IdentityTypes, StringComparer.Ordinal);
        if (boundaries.Count == 0)
        {
            problems.Add("rule '" + scope.Id + "' is active but lists no boundary types");
            return;
        }

        bool anyLocalBoundary = false;
        foreach (var name in scope.Boundaries)
        {
            if (!start.Compilation.GetTypesByMetadataName(name).IsEmpty)
            {
                anyLocalBoundary = true;
            }
            else if (!TypeNames.BelongsToUnreferencedScopedProject(start.Compilation, scope, name))
            {
                problems.Add("rule '" + scope.Id + "' names boundary type '" + name + "', which does not resolve in this project");
            }
        }

        foreach (var name in scope.IdentityTypes)
        {
            if (start.Compilation.GetTypesByMetadataName(name).IsEmpty
                && !TypeNames.BelongsToUnreferencedScopedProject(start.Compilation, scope, name))
            {
                problems.Add("rule '" + scope.Id + "' names identity type '" + name + "', which does not resolve in this project");
            }
        }

        if (!anyLocalBoundary)
        {
            return;
        }

        start.RegisterSymbolAction(
            context => CheckDeclaration(context, boundaries, identities, scope.EntryPoint, reporter),
            SymbolKind.Method);
        start.RegisterOperationAction(
            context =>
            {
                var invocation = (IInvocationOperation)context.Operation;
                CheckArguments(context, invocation.TargetMethod, invocation.Arguments, boundaries, identities, scope.EntryPoint, reporter);
            },
            OperationKind.Invocation);
        start.RegisterOperationAction(
            context =>
            {
                var creation = (IObjectCreationOperation)context.Operation;
                CheckArguments(context, creation.Constructor, creation.Arguments, boundaries, identities, scope.EntryPoint, reporter);
            },
            OperationKind.ObjectCreation);
    }

    private static void CheckDeclaration(
        SymbolAnalysisContext context,
        HashSet<string> boundaries,
        HashSet<string> identities,
        string entryPoint,
        RuleReporter reporter)
    {
        var method = (IMethodSymbol)context.Symbol;
        if (method.IsImplicitlyDeclared
            || method.DeclaredAccessibility == Accessibility.Private
            || method.MethodKind is not (MethodKind.Ordinary or MethodKind.Constructor)
            || TypeNames.EnclosingIn(method, boundaries) is null)
        {
            return;
        }

        var place = method.ToDisplayString(SymbolDisplayFormat.CSharpShortErrorMessageFormat);
        foreach (var parameter in method.Parameters)
        {
            var location = parameter.Locations.FirstOrDefault() ?? Location.None;
            if (IsIdentityName(parameter.Name) && IsUntyped(parameter.Type))
            {
                reporter.Report(context.ReportDiagnostic, BfiCatalog.UntypedIdentity, location, parameter.Type.ToDisplayString() + " " + parameter.Name, place, entryPoint);
            }
            else if (parameter.HasExplicitDefaultValue && IsIdentityType(parameter.Type, identities))
            {
                reporter.Report(context.ReportDiagnostic, BfiCatalog.UntypedIdentity, location, "default " + parameter.Type.ToDisplayString(), place, entryPoint);
            }
        }
    }

    private static void CheckArguments(
        OperationAnalysisContext context,
        IMethodSymbol? target,
        ImmutableArray<IArgumentOperation> arguments,
        HashSet<string> boundaries,
        HashSet<string> identities,
        string entryPoint,
        RuleReporter reporter)
    {
        if (target is null || TypeNames.EnclosingIn(target.OriginalDefinition, boundaries) is null)
        {
            return;
        }

        foreach (var argument in arguments)
        {
            if (argument.Parameter is not { } parameter || !IsIdentityType(parameter.Type, identities) || !IsDefault(argument))
            {
                continue;
            }

            var location = argument.ArgumentKind == ArgumentKind.DefaultValue ? context.Operation.Syntax.GetLocation() : argument.Syntax.GetLocation();
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.UntypedIdentity,
                location,
                "default " + parameter.Type.ToDisplayString(),
                target.ToDisplayString(SymbolDisplayFormat.CSharpShortErrorMessageFormat),
                entryPoint);
        }
    }

    private static bool IsDefault(IArgumentOperation argument)
    {
        if (argument.ArgumentKind == ArgumentKind.DefaultValue)
        {
            return true;
        }

        var value = argument.Value;
        while (value is IConversionOperation conversion)
        {
            value = conversion.Operand;
        }

        return value is IDefaultValueOperation
            || (value is IObjectCreationOperation { Arguments.IsEmpty: true, Initializer: null } creation && creation.Type?.IsValueType == true);
    }

    private static bool IsIdentityName(string name) =>
        string.Equals(name, "id", StringComparison.OrdinalIgnoreCase)
        || IdentitySuffixes.Any(suffix => name.Length > suffix.Length && name.EndsWith(suffix, StringComparison.Ordinal));

    private static bool IsUntyped(ITypeSymbol type)
    {
        if (type is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T } nullable)
        {
            type = nullable.TypeArguments[0];
        }

        return type.SpecialType is SpecialType.System_String or SpecialType.System_Int16 or SpecialType.System_Int32
                or SpecialType.System_Int64 or SpecialType.System_UInt16 or SpecialType.System_UInt32 or SpecialType.System_UInt64
            || (type is INamedTypeSymbol named && TypeNames.FullName(named) == "System.Guid");
    }

    private static bool IsIdentityType(ITypeSymbol type, HashSet<string> identities)
    {
        if (type is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T } nullable)
        {
            type = nullable.TypeArguments[0];
        }

        return type is INamedTypeSymbol named && identities.Contains(TypeNames.FullName(named));
    }
}
