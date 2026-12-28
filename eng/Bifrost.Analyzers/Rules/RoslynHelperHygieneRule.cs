// =============================================================================
// <copyright file="RoslynHelperHygieneRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI025 (U-21): keeps Roslyn plumbing in <c>RoslynUnwrap</c> and <c>RoslynSymbols</c>
/// (<c>src/Shared/Analyzers/</c>). Outside the owner types of the scope, it rejects four things, and each diagnostic
/// names the helper that replaces the code.
/// </summary>
/// <remarks>
/// <para>
/// 1. A read of one element of <c>ISymbol.Locations</c> or <c>ISymbol.DeclaringSyntaxReferences</c>. Use
/// <c>RoslynSymbols.SourceLocationOrNone</c> or <c>RoslynSymbols.TryGetFirstSyntax</c>. The first location can be
/// absent or in metadata, and <c>SingleOrDefault</c> throws on a partial declaration.
/// </para>
/// <para>
/// 2. A read of one element of <c>AttributeData.ConstructorArguments</c> or <c>AttributeData.NamedArguments</c>. Use
/// <c>RoslynSymbols.TryGetConstructorArg</c> or <c>RoslynSymbols.TryGetNamedArg</c>, which check the range and
/// <c>TypedConstantKind.Error</c>.
/// </para>
/// <para>
/// 3. A reference to <c>SpecialType.System_Nullable_T</c> in a member body that also reads one element of
/// <c>INamedTypeSymbol.TypeArguments</c>. Use <c>RoslynSymbols.UnwrapNullable</c>.
/// </para>
/// <para>
/// 4. A test for a transparent wrapper that drives a walk: see <see cref="RoslynHelperHygieneUnwrapShapes"/>. The
/// wrappers are <c>ParenthesizedExpressionSyntax</c>, <c>CastExpressionSyntax</c>, <c>CheckedExpressionSyntax</c>,
/// <c>IConversionOperation</c> and <c>IParenthesizedOperation</c>, and their <c>SyntaxKind</c> and
/// <c>OperationKind</c> members. Use the <c>RoslynUnwrap</c> method for the direction of the walk.
/// </para>
/// <para>
/// The plan gives one example for each clause. Where it leaves the edge open, the rule takes the strictest reading
/// that the two owners can still satisfy:
/// </para>
/// <list type="bullet">
/// <item>"A read of one element" is an indexer with any index, an index from the end, <c>ItemRef</c>, a list pattern
/// that binds or tests an element, and <c>First</c>, <c>Single</c>, <c>Last</c>, <c>ElementAt</c> and their
/// <c>OrDefault</c> forms, with or without a predicate. A length check before the index does not make it valid: the
/// helpers also check the source and the error kind. A <c>foreach</c>, <c>Length</c> and <c>IsEmpty</c> stay
/// valid.</item>
/// <item>A local that is initialized with the collection is the collection, so
/// <c>var locations = symbol.Locations; locations[0]</c> fails too. The rule follows one such local.</item>
/// <item>A <c>Nullable&lt;T&gt;</c> test alone is valid, because no helper answers that question alone. The test and the
/// type argument read need no shared variable: both in one member body are the unwrap. An index with a constant
/// other than zero does not count, because <c>Nullable&lt;T&gt;</c> has one argument.</item>
/// <item>A wrapper test alone is valid. It fails in a loop condition whatever the loop then does, and as the guard
/// of a loop step or of a recursive call. This covers <c>while (true) { if (x is ParenthesizedExpressionSyntax p)
/// { x = p.Expression; continue; } ... }</c>, which has no test in the loop condition.</item>
/// <item>The owners are exempt from every clause, and nothing else is: the wrapper list and the clause list are
/// constants of the rule, and the scope carries only <c>projects</c> and <c>owners</c>. An owner is matched by its
/// full metadata name, because the two files are compiled into each generator assembly.</item>
/// </list>
/// <para>
/// The rule registers nothing in a compilation that does not reference <c>Microsoft.CodeAnalysis</c>. Each callback
/// rejects a clean operation by a kind, a flag or a name before it compares a symbol, and it walks a body only after
/// it found a <c>System_Nullable_T</c> reference or a wrapper test.
/// </para>
/// </remarks>
internal static class RoslynHelperHygieneRule
{
    /// <summary>
    /// Gets the names of the string lists that the rule reads from the <c>lists</c> object of its scope with
    /// <see cref="RuleScope.List"/>. The scope file may carry no other list name for this rule.
    /// </summary>
    public static ImmutableArray<string> ListNames { get; } = ImmutableArray<string>.Empty;

    /// <summary>
    /// Gets the names of the values that the rule reads from the <c>settings</c> object of its scope with
    /// <see cref="RuleScope.Setting"/>. The scope file may carry no other setting name for this rule.
    /// </summary>
    public static ImmutableArray<string> SettingNames { get; } = ImmutableArray<string>.Empty;

    /// <summary>Registers BFI025 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="symbols">The shared symbol cache.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems, which the analyzer reports as the configuration diagnostic.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        RuleScope scope,
        BfiSymbolCache symbols,
        RuleReporter reporter,
        List<string> problems)
    {
        _ = problems;
        var roslyn = RoslynHelperHygieneSymbols.Create(symbols);
        if (roslyn is null)
        {
            return;
        }

        var checks = new Checks(roslyn, new HashSet<string>(scope.Owners, StringComparer.Ordinal), reporter);
        start.RegisterOperationAction(
            checks.Pick,
            OperationKind.PropertyReference,
            OperationKind.ImplicitIndexerReference,
            OperationKind.Invocation,
            OperationKind.ListPattern);
        start.RegisterOperationAction(checks.Constant, OperationKind.FieldReference);
        start.RegisterOperationAction(
            checks.WrapperTest,
            OperationKind.IsType,
            OperationKind.TypePattern,
            OperationKind.DeclarationPattern,
            OperationKind.RecursivePattern);
        start.RegisterOperationAction(checks.TryCast, OperationKind.Conversion);
    }

    private static string PickText(RoslynHelperHygieneSymbols.Source source, IOperation pick)
    {
        var collection = source switch
        {
            RoslynHelperHygieneSymbols.Source.Locations => "ISymbol.Locations",
            RoslynHelperHygieneSymbols.Source.SyntaxReferences => "ISymbol.DeclaringSyntaxReferences",
            RoslynHelperHygieneSymbols.Source.ConstructorArguments => "AttributeData.ConstructorArguments",
            _ => "AttributeData.NamedArguments",
        };
        return pick switch
        {
            IInvocationOperation invocation => collection + "." + invocation.TargetMethod.Name + "()",
            IListPatternOperation => collection + " is [...]",
            _ => collection + "[...]",
        };
    }

    private static string PickHelper(RoslynHelperHygieneSymbols.Source source) => source switch
    {
        RoslynHelperHygieneSymbols.Source.Locations => "RoslynSymbols.SourceLocationOrNone",
        RoslynHelperHygieneSymbols.Source.SyntaxReferences => "RoslynSymbols.TryGetFirstSyntax",
        RoslynHelperHygieneSymbols.Source.ConstructorArguments => "RoslynSymbols.TryGetConstructorArg",
        _ => "RoslynSymbols.TryGetNamedArg",
    };

    private static string WrapperHelper(RoslynHelperHygieneSymbols.Wrapper wrapper) => wrapper switch
    {
        RoslynHelperHygieneSymbols.Wrapper.Parentheses => "RoslynUnwrap.Parens, RoslynUnwrap.TransparentSyntax or RoslynUnwrap.OutwardTransparentRoot",
        RoslynHelperHygieneSymbols.Wrapper.TransparentSyntax => "RoslynUnwrap.TransparentSyntax or RoslynUnwrap.OutwardTransparentRoot",
        _ => "RoslynUnwrap.ImplicitConversions, RoslynUnwrap.AllConversions or RoslynUnwrap.FirstConsumingParent",
    };

    private static string ShapeText(RoslynHelperHygieneUnwrapShapes.Shape shape) => shape switch
    {
        RoslynHelperHygieneUnwrapShapes.Shape.LoopCondition => "loop condition that tests ",
        RoslynHelperHygieneUnwrapShapes.Shape.GuardedLoopStep => "loop step guarded by a test of ",
        _ => "recursion guarded by a test of ",
    };

    private static string WrapperName(IOperation test) => test switch
    {
        IIsTypeOperation isType => isType.TypeOperand.Name,
        IConversionOperation tryCast => tryCast.Type?.Name ?? "a wrapper",
        IFieldReferenceOperation kind => kind.Field.ContainingType.Name + "." + kind.Field.Name,
        ITypePatternOperation type => type.MatchedType.Name,
        IDeclarationPatternOperation declaration => declaration.MatchedType?.Name ?? "a wrapper",
        IRecursivePatternOperation recursive => recursive.MatchedType.Name,
        _ => "a wrapper",
    };

    /// <summary>The callbacks of one compilation. The state is read-only, so concurrent callbacks share it.</summary>
    private sealed class Checks
    {
        private readonly RoslynHelperHygieneSymbols roslyn;
        private readonly HashSet<string> owners;
        private readonly RuleReporter reporter;

        public Checks(RoslynHelperHygieneSymbols roslyn, HashSet<string> owners, RuleReporter reporter)
        {
            this.roslyn = roslyn;
            this.owners = owners;
            this.reporter = reporter;
        }

        public void Pick(OperationAnalysisContext context)
        {
            var source = this.roslyn.SourceOfPick(context.Operation, context.CancellationToken);
            if (source is RoslynHelperHygieneSymbols.Source.None or RoslynHelperHygieneSymbols.Source.TypeArguments)
            {
                return;
            }

            this.Report(context, PickText(source, context.Operation), PickHelper(source));
        }

        public void Constant(OperationAnalysisContext context)
        {
            var field = ((IFieldReferenceOperation)context.Operation).Field;
            if (!field.IsConst)
            {
                return;
            }

            if (!this.roslyn.IsNullableSpecialType(field))
            {
                this.WrapperTest(context);
                return;
            }

            if (this.roslyn.BodyPicksTypeArgument(context.Operation, context.CancellationToken))
            {
                this.Report(context, "SpecialType.System_Nullable_T with INamedTypeSymbol.TypeArguments[...]", "RoslynSymbols.UnwrapNullable");
            }
        }

        public void TryCast(OperationAnalysisContext context)
        {
            if (((IConversionOperation)context.Operation).IsTryCast)
            {
                this.WrapperTest(context);
            }
        }

        public void WrapperTest(OperationAnalysisContext context)
        {
            var wrapper = this.roslyn.WrapperTestOf(context.Operation);
            if (wrapper == RoslynHelperHygieneSymbols.Wrapper.None)
            {
                return;
            }

            var shape = RoslynHelperHygieneUnwrapShapes.ShapeOf(context.Operation, this.roslyn);
            if (shape != RoslynHelperHygieneUnwrapShapes.Shape.None)
            {
                this.Report(context, ShapeText(shape) + WrapperName(context.Operation), WrapperHelper(wrapper));
            }
        }

        private void Report(OperationAnalysisContext context, string symbol, string helper)
        {
            if (TypeNames.EnclosingIn(context.ContainingSymbol, this.owners) is not null)
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.RoslynHelperHygiene,
                context.Operation.Syntax.GetLocation(),
                symbol,
                context.ContainingSymbol.Name,
                helper);
        }
    }
}
