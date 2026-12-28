// =============================================================================
// <copyright file="DurablePositionRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI007 (U-12): a declared durable position lacks its evidence, discovery or recovery binding. A catalog is an enum
/// that carries <c>[DurablePositionCatalog(typeof(Bindings))]</c>; every member needs <c>[DurablePosition]</c> with an
/// evidence type and the names of discovery and recovery methods of the binding type, and each such method needs a body
/// that does the work. A successor matrix is an enum that carries <c>[DurableSuccessorMatrix(typeof(Catalog))]</c>; every
/// member needs <c>[DurableSuccessor]</c> that names positions of that catalog, or is terminal, and every position of the
/// catalog must be named by a successor. Each enum that the scope file names must carry its declaration, a scoped catalog
/// needs a scoped matrix, and an empty catalog or matrix declares nothing. A position or successor declared outside a
/// catalog or matrix has no discovery and is rejected too.
/// </summary>
internal static class DurablePositionRule
{
    /// <summary>The metadata name of the catalog marker.</summary>
    public const string CatalogAttribute = "Bifrost.Conventions.DurablePositionCatalogAttribute";

    /// <summary>The metadata name of the position marker.</summary>
    public const string PositionAttribute = "Bifrost.Conventions.DurablePositionAttribute";

    /// <summary>The metadata name of the successor matrix marker.</summary>
    public const string MatrixAttribute = "Bifrost.Conventions.DurableSuccessorMatrixAttribute";

    /// <summary>The metadata name of the successor marker.</summary>
    public const string SuccessorAttribute = "Bifrost.Conventions.DurableSuccessorAttribute";

    /// <summary>Registers the rule for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives a scoped name that does not resolve in this project.</param>
    public static void Register(CompilationStartAnalysisContext start, RuleScope scope, RuleReporter reporter, List<string> problems)
    {
        if (scope.Catalogs.Length == 0)
        {
            problems.Add("rule '" + scope.Id + "' is active without any position catalogs");
        }

        var catalogs = new HashSet<string>(scope.Catalogs, StringComparer.Ordinal);
        var matrices = new List<INamedTypeSymbol>();
        foreach (var name in scope.Catalogs)
        {
            var type = start.Compilation.GetTypeByMetadataName(name);
            if (type is null && TypeNames.BelongsToUnreferencedScopedProject(start.Compilation, scope, name))
            {
                continue;
            }

            if (type is null)
            {
                problems.Add("rule '" + scope.Id + "' names the position catalog or successor matrix '" + name + "', which does not resolve in this project");
            }
            else if (type.TypeKind != TypeKind.Enum)
            {
                problems.Add("rule '" + scope.Id + "' names the position catalog or successor matrix '" + name + "', which is not an enum");
            }
            else if (TypeNames.Attribute(type, MatrixAttribute) is { } matrix && MatrixCatalog(matrix) is { } catalog)
            {
                matrices.Add(catalog);
            }
        }

        start.RegisterSymbolAction(context => CheckType(context, catalogs, matrices, scope.EntryPoint, reporter), SymbolKind.NamedType);
    }

    private static void CheckType(SymbolAnalysisContext context, HashSet<string> catalogs, List<INamedTypeSymbol> matrices, string entryPoint, RuleReporter reporter)
    {
        var type = (INamedTypeSymbol)context.Symbol;
        if (type.TypeKind != TypeKind.Enum)
        {
            return;
        }

        var fields = type.GetMembers().OfType<IFieldSymbol>().Where(field => field.HasConstantValue).ToList();
        var catalog = TypeNames.Attribute(type, CatalogAttribute);
        var matrix = TypeNames.Attribute(type, MatrixAttribute);
        if (catalog is not null)
        {
            CheckCatalog(context, reporter, type, catalog, fields, catalogs.Contains(TypeNames.FullName(type)) ? matrices : null, entryPoint);
            return;
        }

        if (matrix is not null)
        {
            CheckMatrix(context, reporter, type, matrix, fields, entryPoint);
            return;
        }

        if (catalogs.Contains(TypeNames.FullName(type)))
        {
            Report(context, reporter, type, type.Name, "its [DurablePositionCatalog] or [DurableSuccessorMatrix] declaration", entryPoint);
        }

        foreach (var field in fields.Where(field => TypeNames.Attribute(field, PositionAttribute) is not null))
        {
            Report(context, reporter, field, Name(field), "a [DurablePositionCatalog] on its enum, so nothing discovers it", entryPoint);
        }

        foreach (var field in fields.Where(field => TypeNames.Attribute(field, SuccessorAttribute) is not null))
        {
            Report(context, reporter, field, Name(field), "a [DurableSuccessorMatrix] on its enum, so nothing checks it", entryPoint);
        }
    }

    private static void CheckCatalog(
        SymbolAnalysisContext context,
        RuleReporter reporter,
        INamedTypeSymbol type,
        AttributeData catalog,
        List<IFieldSymbol> fields,
        List<INamedTypeSymbol>? scopedMatrices,
        string entryPoint)
    {
        if (catalog.ConstructorArguments.Length != 1 || !RoslynSymbols.TryGetConstructorArg(catalog, 0, out var argument)
            || argument.Kind != TypedConstantKind.Type || argument.Value is not INamedTypeSymbol bindings)
        {
            Report(context, reporter, type, type.Name, "a binding type in its [DurablePositionCatalog]", entryPoint);
            return;
        }

        if (fields.Count == 0)
        {
            Report(context, reporter, type, type.Name, "a position: an empty catalog declares nothing", entryPoint);
        }

        if (scopedMatrices is not null && !scopedMatrices.Any(matrix => SymbolEqualityComparer.Default.Equals(matrix, type)))
        {
            Report(context, reporter, type, type.Name, "a [DurableSuccessorMatrix] that the scope file names and that checks its successors", entryPoint);
        }

        foreach (var field in fields)
        {
            CheckPosition(context, reporter, field, bindings, entryPoint);
        }
    }

    private static void CheckPosition(SymbolAnalysisContext context, RuleReporter reporter, IFieldSymbol field, INamedTypeSymbol bindings, string entryPoint)
    {
        var position = TypeNames.Attribute(field, PositionAttribute);
        if (position is null)
        {
            Report(context, reporter, field, Name(field), "a [DurablePosition] declaration", entryPoint);
            return;
        }

        if (!RoslynSymbols.TryGetNamedArg(position, "Evidence", out var evidence) || evidence.Kind != TypedConstantKind.Type
            || evidence.Value is not ITypeSymbol evidenceType || evidenceType.TypeKind == TypeKind.Error)
        {
            Report(context, reporter, field, Name(field), "an evidence binding", entryPoint);
        }

        if (!RoslynSymbols.TryGetNamedArg(position, "Wake", out var wake) || wake.Kind == TypedConstantKind.Array
            || wake.Value is not int source || source == 0 ||
            wake.Type is not INamedTypeSymbol sourceType ||
            !sourceType.GetMembers().OfType<IFieldSymbol>().Any(member => member.ConstantValue is int value && value == source))
        {
            Report(context, reporter, field, Name(field), "a wake binding for a stopped host", entryPoint);
        }

        foreach (var binding in new[] { "Discovery", "Recovery" })
        {
            var name = RoslynSymbols.TryGetNamedArg(position, binding, out var value) && value.Kind == TypedConstantKind.Primitive
                ? value.Value as string
                : null;
            var kind = binding.ToLowerInvariant();
            var methods = string.IsNullOrWhiteSpace(name) ? new List<IMethodSymbol>() : bindings.GetMembers(name!).OfType<IMethodSymbol>().ToList();
            if (string.IsNullOrWhiteSpace(name))
            {
                Report(context, reporter, field, Name(field), "a " + kind + " binding", entryPoint);
            }
            else if (methods.Count == 0)
            {
                Report(context, reporter, field, Name(field), "a " + kind + " binding: '" + bindings.Name + "' has no method '" + name + "'", entryPoint);
            }
            else if (methods.All(method => IsEmpty(method, context.CancellationToken)))
            {
                Report(
                    context,
                    reporter,
                    field,
                    Name(field),
                    "a " + kind + " binding that does the work: '" + bindings.Name + "." + name + "' has an empty body",
                    entryPoint);
            }
        }
    }

    private static void CheckMatrix(
        SymbolAnalysisContext context,
        RuleReporter reporter,
        INamedTypeSymbol type,
        AttributeData matrix,
        List<IFieldSymbol> fields,
        string entryPoint)
    {
        var catalog = MatrixCatalog(matrix);
        if (catalog is null)
        {
            Report(context, reporter, type, type.Name, "a position catalog with [DurablePositionCatalog] in its [DurableSuccessorMatrix]", entryPoint);
            return;
        }

        if (fields.Count == 0)
        {
            Report(context, reporter, type, type.Name, "a successor: an empty matrix checks nothing", entryPoint);
        }

        var declaredPositions = new HashSet<object>(
            catalog.GetMembers().OfType<IFieldSymbol>().Where(field => field.HasConstantValue && field.ConstantValue is not null).Select(field => field.ConstantValue!));
        var reached = new HashSet<object>();
        foreach (var field in fields)
        {
            var successor = TypeNames.Attribute(field, SuccessorAttribute);
            if (successor is null)
            {
                Report(context, reporter, field, Name(field), "a [DurableSuccessor] declaration", entryPoint);
                continue;
            }

            var terminal = RoslynSymbols.TryGetNamedArg(successor, "Terminal", out var flag) && flag.Kind == TypedConstantKind.Primitive && flag.Value is true;
            var hasArgument = RoslynSymbols.TryGetConstructorArg(successor, 0, out var argument);
            if (successor.ConstructorArguments.Length == 1 && (!hasArgument || argument.IsNull))
            {
                Report(context, reporter, field, Name(field), "a position array that is not null", entryPoint);
                continue;
            }

            var named = successor.ConstructorArguments.Length == 1 && argument.Kind == TypedConstantKind.Array
                ? argument.Values
                : successor.ConstructorArguments;
            if (named.Length == 0 && !terminal)
            {
                Report(context, reporter, field, Name(field), "a position: a successor that is not terminal must name where it leaves the run", entryPoint);
            }

            foreach (var value in named)
            {
                if (TryAddPosition(value, catalog, declaredPositions, reached))
                {
                    continue;
                }

                Report(context, reporter, field, Name(field), "a position of '" + catalog.Name + "': it names '" + value.ToCSharpString() + "'", entryPoint);
            }
        }

        foreach (var position in catalog.GetMembers().OfType<IFieldSymbol>().Where(field => field.HasConstantValue))
        {
            if (!reached.Contains(position.ConstantValue!))
            {
                Report(context, reporter, type, Name(position), "a successor in '" + type.Name + "' that leaves the run there", entryPoint);
            }
        }
    }

    private static bool TryAddPosition(TypedConstant value, INamedTypeSymbol catalog, HashSet<object> declared, HashSet<object> reached)
    {
        if (value.Kind != TypedConstantKind.Enum || !SymbolEqualityComparer.Default.Equals(value.Type, catalog)
            || value.Value is not { } number || !declared.Contains(number))
        {
            return false;
        }

        reached.Add(number);
        return true;
    }

    private static INamedTypeSymbol? MatrixCatalog(AttributeData matrix) =>
        matrix.ConstructorArguments.Length == 1
            && RoslynSymbols.TryGetConstructorArg(matrix, 0, out var argument)
            && argument.Kind == TypedConstantKind.Type && argument.Value is INamedTypeSymbol catalog
            && catalog.TypeKind == TypeKind.Enum
            && TypeNames.Attribute(catalog, CatalogAttribute) is not null
            ? catalog
            : null;

    private static bool IsEmpty(IMethodSymbol method, CancellationToken cancellationToken)
    {
        method = method.PartialImplementationPart ?? method;
        if (method.DeclaringSyntaxReferences.Length == 0)
        {
            return false;
        }

        foreach (var reference in method.DeclaringSyntaxReferences)
        {
            if (reference.GetSyntax(cancellationToken) is not MethodDeclarationSyntax declaration)
            {
                continue;
            }

            if (declaration.ExpressionBody is { } arrow)
            {
                return DoesNothing(arrow.Expression);
            }

            return declaration.Body is null || IsEmpty(declaration.Body);
        }

        return false;
    }

    private static bool IsEmpty(BlockSyntax body)
    {
        var statements = body.Statements.Where(statement => statement is not EmptyStatementSyntax).ToList();
        return statements.Count == 0
            || statements.All(statement => statement is ThrowStatementSyntax)
            || (statements.Count == 1 && statements[0] is ReturnStatementSyntax { } ret && (ret.Expression is null || DoesNothing(ret.Expression)));
    }

    private static bool DoesNothing(ExpressionSyntax expression) => RoslynUnwrap.TransparentSyntax(expression) switch
    {
        ThrowExpressionSyntax => true,
        DefaultExpressionSyntax => true,
        LiteralExpressionSyntax literal => literal.IsKind(SyntaxKind.NullLiteralExpression) || literal.IsKind(SyntaxKind.DefaultLiteralExpression),
        _ => false,
    };

    private static string Name(IFieldSymbol field) => field.ContainingType.Name + "." + field.Name;

    private static void Report(SymbolAnalysisContext context, RuleReporter reporter, ISymbol symbol, string name, string missing, string entryPoint) =>
        reporter.Report(context.ReportDiagnostic, BfiCatalog.DurablePosition, RoslynSymbols.SourceLocationOrNone(symbol), name, missing, entryPoint);
}
