// =============================================================================
// <copyright file="RoslynHelperHygieneRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json.Nodes;
using System.Xml.Linq;
using Bifrost.Analyzers.Rules;
using Bifrost.Analyzers.Tests.Fixtures;
using Microsoft.CodeAnalysis;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// BFI025: Roslyn plumbing stays in <c>RoslynUnwrap</c> and <c>RoslynSymbols</c>. Each fixture compiles against the
/// real Roslyn assemblies and beside the real two helper files, under the real scope entry of the rule; only the
/// project of the entry changes, to the fixture assembly. So a helper that is renamed, or an owner that the scope
/// file misspells, fails these tests.
/// </summary>
public sealed class RoslynHelperHygieneRuleTests
{
    /// <summary>
    /// The BFI025 findings in the analyzer's own sources today. The analyzer does not load itself, so no build
    /// reports them. Layer 8 must drive this to zero when it moves <c>eng/Bifrost.Analyzers</c> to the helpers; do
    /// not raise the number.
    /// </summary>
    private const int AnalyzerSelfHostFindings = 32;

    private const string AnalyzerDirectory = "eng/Bifrost.Analyzers";

    private const string AnalyzerAssembly = "Bifrost.Analyzers";

    private const string Prelude = """
        using System.Collections.Generic;
        using System.Collections.Immutable;
        using System.Linq;
        using System.Threading;
        using Bifrost.Analyzers.Shared;
        using Microsoft.CodeAnalysis;
        using Microsoft.CodeAnalysis.CSharp;
        using Microsoft.CodeAnalysis.CSharp.Syntax;
        using Microsoft.CodeAnalysis.Operations;

        namespace Fixture;

        """;

    /// <summary>The global usings that the SDK adds to the analyzer project, which has implicit usings on.</summary>
    private const string ImplicitUsings = """
        global using System;
        global using System.Collections.Generic;
        global using System.IO;
        global using System.Linq;
        global using System.Net.Http;
        global using System.Threading;
        global using System.Threading.Tasks;
        """;

    private static readonly string[] HelperPaths = ["src/Shared/Analyzers/RoslynSymbols.cs", "src/Shared/Analyzers/RoslynUnwrap.cs"];

    private static readonly IReadOnlyList<(string Path, string Text)> Helpers =
        HelperPaths.Select(path => (path, File.ReadAllText(RepoRoot.File(path)))).ToList();

    /// <summary>A read of one element of <c>ISymbol.Locations</c> fails, whatever the receiver, the index or the method.</summary>
    /// <param name="expression">The read.</param>
    /// <param name="symbol">The text that the diagnostic gives for the read.</param>
    [Test]
    [Arguments("symbol.Locations[0]", "ISymbol.Locations[...]")]
    [Arguments("symbol.Locations[index]", "ISymbol.Locations[...]")]
    [Arguments("symbol.Locations[^1]", "ISymbol.Locations[...]")]
    [Arguments("method.Locations[0]", "ISymbol.Locations[...]")]
    [Arguments("symbol?.Locations[0]", "ISymbol.Locations[...]")]
    [Arguments("symbol.Locations.Length > 0 ? symbol.Locations[0] : Location.None", "ISymbol.Locations[...]")]
    [Arguments("symbol.Locations.ItemRef(0)", "ISymbol.Locations.ItemRef()")]
    [Arguments("symbol.Locations.First()", "ISymbol.Locations.First()")]
    [Arguments("symbol.Locations.FirstOrDefault()", "ISymbol.Locations.FirstOrDefault()")]
    [Arguments("symbol.Locations.FirstOrDefault(location => location.IsInSource)", "ISymbol.Locations.FirstOrDefault()")]
    [Arguments("symbol.Locations.Single()", "ISymbol.Locations.Single()")]
    [Arguments("symbol.Locations.SingleOrDefault()", "ISymbol.Locations.SingleOrDefault()")]
    [Arguments("symbol.Locations.Last()", "ISymbol.Locations.Last()")]
    [Arguments("symbol.Locations.ElementAt(0)", "ISymbol.Locations.ElementAt()")]
    [Arguments("Enumerable.First(symbol.Locations)", "ISymbol.Locations.First()")]
    [Arguments("symbol.Locations is [var first, ..] ? first : null", "ISymbol.Locations is [...]")]
    public async Task AReadOfOneSymbolLocationFails(string expression, string symbol)
    {
        var probe = await ProbeAsync($"public static object? Read(ISymbol symbol, IMethodSymbol method, int index) => {expression};");

        await AssertOneAsync(probe, "public static object? Read", symbol, "RoslynSymbols.SourceLocationOrNone");
    }

    /// <summary>A local that holds the collection is the collection.</summary>
    [Test]
    public async Task AReadThroughALocalThatHoldsTheLocationsFails()
    {
        var probe = await ProbeAsync("""
            public static Location Read(ISymbol symbol)
            {
                var locations = symbol.Locations;
                return locations[0];
            }
            """);

        await AssertOneAsync(probe, "locations[0]", "ISymbol.Locations[...]", "RoslynSymbols.SourceLocationOrNone");
    }

    /// <summary>The helper, a walk over every location, a count, and another array of locations are valid.</summary>
    /// <param name="expression">The valid expression.</param>
    [Test]
    [Arguments("RoslynSymbols.SourceLocationOrNone(symbol)")]
    [Arguments("symbol.Locations.Length")]
    [Arguments("symbol.Locations.IsEmpty")]
    [Arguments("symbol.Locations is []")]
    [Arguments("symbol.Locations is [_, ..]")]
    [Arguments("symbol.Locations.Where(location => location.IsInSource).Select(location => location.SourceSpan).ToList()")]
    [Arguments("symbol.Locations.Any(location => location.IsInSource)")]
    [Arguments("diagnostic.AdditionalLocations[0]")]
    [Arguments("own[0]")]
    [Arguments("own.First()")]
    [Arguments("names[0]")]
    [Arguments("method.Parameters[0]")]
    [Arguments("method.TypeArguments[0]")]
    public async Task AReadThatIsNotOneSymbolLocationIsValid(string expression)
    {
        var probe = await ProbeAsync($$"""
            public static object? Read(ISymbol symbol, IMethodSymbol method, Diagnostic diagnostic, List<string> names)
            {
                var own = ImmutableArray.Create(Location.None);
                foreach (var location in symbol.Locations)
                {
                    names.Add(location.ToString());
                }

                return {{expression}};
            }
            """);

        await AssertNoneAsync(probe);
    }

    /// <summary>A read of one syntax reference fails: <c>SingleOrDefault</c> throws on a partial declaration.</summary>
    /// <param name="expression">The read.</param>
    /// <param name="symbol">The text that the diagnostic gives for the read.</param>
    [Test]
    [Arguments("symbol.DeclaringSyntaxReferences[0].GetSyntax()", "ISymbol.DeclaringSyntaxReferences[...]")]
    [Arguments("symbol.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax(CancellationToken.None)", "ISymbol.DeclaringSyntaxReferences.SingleOrDefault()")]
    [Arguments("symbol.DeclaringSyntaxReferences.FirstOrDefault()?.GetSyntax()", "ISymbol.DeclaringSyntaxReferences.FirstOrDefault()")]
    [Arguments("symbol.DeclaringSyntaxReferences.First().GetSyntax()", "ISymbol.DeclaringSyntaxReferences.First()")]
    [Arguments("symbol.DeclaringSyntaxReferences.Single().SyntaxTree", "ISymbol.DeclaringSyntaxReferences.Single()")]
    public async Task AReadOfOneSyntaxReferenceFails(string expression, string symbol)
    {
        var probe = await ProbeAsync($"public static object? Read(ISymbol symbol) => {expression};");

        await AssertOneAsync(probe, "symbol.DeclaringSyntaxReferences", symbol, "RoslynSymbols.TryGetFirstSyntax");
    }

    /// <summary>The helper and a walk over every reference are valid.</summary>
    /// <param name="expression">The valid expression.</param>
    [Test]
    [Arguments("RoslynSymbols.TryGetFirstSyntax<MethodDeclarationSyntax>(symbol, CancellationToken.None, out var syntax) ? syntax : null")]
    [Arguments("symbol.DeclaringSyntaxReferences.Length")]
    [Arguments("symbol.DeclaringSyntaxReferences.Select(reference => reference.GetSyntax()).OfType<MethodDeclarationSyntax>().FirstOrDefault()")]
    [Arguments("symbol.DeclaringSyntaxReferences.Any(reference => reference.SyntaxTree.FilePath.Length > 0)")]
    public async Task AReadThatIsNotOneSyntaxReferenceIsValid(string expression)
    {
        var probe = await ProbeAsync($"public static object? Read(ISymbol symbol) => {expression};");

        await AssertNoneAsync(probe);
    }

    /// <summary>An index into the attribute arguments fails, with or without a length check before it.</summary>
    /// <param name="expression">The read.</param>
    /// <param name="symbol">The text that the diagnostic gives for the read.</param>
    /// <param name="helper">The helper that the diagnostic names.</param>
    [Test]
    [Arguments("attribute.ConstructorArguments[0].Value", "AttributeData.ConstructorArguments[...]", "RoslynSymbols.TryGetConstructorArg")]
    [Arguments("attribute.ConstructorArguments[index].Kind", "AttributeData.ConstructorArguments[...]", "RoslynSymbols.TryGetConstructorArg")]
    [Arguments("attribute.ConstructorArguments.Length == 1 ? attribute.ConstructorArguments[0].Value : null", "AttributeData.ConstructorArguments[...]", "RoslynSymbols.TryGetConstructorArg")]
    [Arguments("attribute.ConstructorArguments.FirstOrDefault().Value", "AttributeData.ConstructorArguments.FirstOrDefault()", "RoslynSymbols.TryGetConstructorArg")]
    [Arguments("attribute.ConstructorArguments.Single().Value", "AttributeData.ConstructorArguments.Single()", "RoslynSymbols.TryGetConstructorArg")]
    [Arguments("attribute.ConstructorArguments is [var first] ? first.Value : null", "AttributeData.ConstructorArguments is [...]", "RoslynSymbols.TryGetConstructorArg")]
    [Arguments("attribute.NamedArguments[0].Value.Value", "AttributeData.NamedArguments[...]", "RoslynSymbols.TryGetNamedArg")]
    [Arguments("attribute.NamedArguments.FirstOrDefault(pair => pair.Key == \"Name\").Value.Value", "AttributeData.NamedArguments.FirstOrDefault()", "RoslynSymbols.TryGetNamedArg")]
    [Arguments("attribute.NamedArguments.Single(pair => pair.Key == \"Name\").Value.Value", "AttributeData.NamedArguments.Single()", "RoslynSymbols.TryGetNamedArg")]
    public async Task AnUncheckedAttributeArgumentReadFails(string expression, string symbol, string helper)
    {
        var probe = await ProbeAsync($"public static object? Read(AttributeData attribute, int index) => {expression};");

        await AssertOneAsync(probe, "public static object? Read", symbol, helper);
    }

    /// <summary>The two helpers, a count and a walk over every argument are valid.</summary>
    /// <param name="expression">The valid expression.</param>
    [Test]
    [Arguments("RoslynSymbols.TryGetConstructorArg(attribute, 0, out var value) ? value.Value : null")]
    [Arguments("RoslynSymbols.TryGetNamedArg(attribute, \"Name\", out var value) ? value.Value : null")]
    [Arguments("attribute.ConstructorArguments.Length")]
    [Arguments("attribute.NamedArguments.Any(pair => pair.Key == \"Name\")")]
    [Arguments("attribute.NamedArguments.Select(pair => pair.Key).ToList()")]
    [Arguments("attribute.AttributeClass?.TypeArguments[0]")]
    [Arguments("constants[0].Value")]
    public async Task AnAttributeReadThroughTheHelpersIsValid(string expression)
    {
        var probe = await ProbeAsync($$"""
            public static object? Read(AttributeData attribute, ImmutableArray<TypedConstant> constants, List<string> names)
            {
                foreach (var argument in attribute.ConstructorArguments)
                {
                    names.Add(argument.Kind.ToString());
                }

                return {{expression}};
            }
            """);

        await AssertNoneAsync(probe);
    }

    /// <summary>A <c>Nullable&lt;T&gt;</c> test and a read of one type argument in one body are an inline unwrap.</summary>
    /// <param name="expression">The unwrap.</param>
    [Test]
    [Arguments("type is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T } nullable ? nullable.TypeArguments[0] : type")]
    [Arguments("named.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T ? named.TypeArguments[0] : named")]
    [Arguments("named.ConstructedFrom.SpecialType == SpecialType.System_Nullable_T ? named.TypeArguments.First() : named")]
    [Arguments("named.OriginalDefinition.SpecialType != SpecialType.System_Nullable_T ? named : named.TypeArguments[^1]")]
    [Arguments("named.OriginalDefinition.SpecialType is SpecialType.System_Nullable_T ? ((INamedTypeSymbol)type).TypeArguments.Single() : type")]
    [Arguments("type is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T, TypeArguments: [var inner] } ? inner : type")]
    [Arguments("named.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T && named.TypeArguments.Length == 1 ? named.TypeArguments[index] : named")]
    public async Task AnInlineNullableUnwrapFails(string expression)
    {
        var probe = await ProbeAsync($"public static ITypeSymbol Unwrap(ITypeSymbol type, INamedTypeSymbol named, int index) => {expression};");

        await AssertOneAsync(
            probe,
            "SpecialType.System_Nullable_T",
            "SpecialType.System_Nullable_T with INamedTypeSymbol.TypeArguments[...]",
            "RoslynSymbols.UnwrapNullable");
    }

    /// <summary>The test and the read need no shared variable, and a local that holds the arguments is the arguments.</summary>
    [Test]
    public async Task AnInlineNullableUnwrapInStatementsFails()
    {
        var probe = await ProbeAsync("""
            public static ITypeSymbol Unwrap(ITypeSymbol type)
            {
                if (type.OriginalDefinition.SpecialType != SpecialType.System_Nullable_T)
                {
                    return type;
                }

                var arguments = ((INamedTypeSymbol)type).TypeArguments;
                return arguments[0];
            }
            """);

        await AssertOneAsync(
            probe,
            "SpecialType.System_Nullable_T",
            "SpecialType.System_Nullable_T with INamedTypeSymbol.TypeArguments[...]",
            "RoslynSymbols.UnwrapNullable");
    }

    /// <summary>
    /// A test alone, a type argument read alone, another special type, and the second argument of a generic type are
    /// valid. So is the helper.
    /// </summary>
    /// <param name="expression">The valid expression.</param>
    [Test]
    [Arguments("type.IsReferenceType || type.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T ? type : named")]
    [Arguments("named.TypeArguments[0]")]
    [Arguments("named.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T && named.TypeArguments.Length == 1 ? named : type")]
    [Arguments("named.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T ? named : named.TypeArguments[1]")]
    [Arguments("named.OriginalDefinition.SpecialType == SpecialType.System_Collections_Generic_IEnumerable_T ? named.TypeArguments[0] : named")]
    [Arguments("RoslynSymbols.UnwrapNullable(type) ?? type")]
    public async Task ANullableTestOrATypeArgumentReadAloneIsValid(string expression)
    {
        var probe = await ProbeAsync($"public static ITypeSymbol Read(ITypeSymbol type, INamedTypeSymbol named) => {expression};");

        await AssertNoneAsync(probe);
    }

    /// <summary>A wrapper test in the condition of a loop fails, by type, by pattern, by cast or by kind.</summary>
    /// <param name="loop">The loop.</param>
    /// <param name="wrapper">The wrapper that the diagnostic names.</param>
    /// <param name="helper">A helper that the diagnostic names.</param>
    [Test]
    [Arguments("while (expression is ParenthesizedExpressionSyntax inner) { expression = inner.Expression; }", "ParenthesizedExpressionSyntax", "RoslynUnwrap.Parens")]
    [Arguments("while (expression is ParenthesizedExpressionSyntax) { expression = ((ParenthesizedExpressionSyntax)expression).Expression; }", "ParenthesizedExpressionSyntax", "RoslynUnwrap.Parens")]
    [Arguments("while (node.Parent is ParenthesizedExpressionSyntax) { node = node.Parent; }", "ParenthesizedExpressionSyntax", "RoslynUnwrap.OutwardTransparentRoot")]
    [Arguments("while (node is { Parent: ParenthesizedExpressionSyntax up }) { node = up; }", "ParenthesizedExpressionSyntax", "RoslynUnwrap.OutwardTransparentRoot")]
    [Arguments("do { expression = ((CastExpressionSyntax)expression).Expression; } while (expression is CastExpressionSyntax);", "CastExpressionSyntax", "RoslynUnwrap.TransparentSyntax")]
    [Arguments("for (; expression is CheckedExpressionSyntax inner; expression = inner.Expression) { }", "CheckedExpressionSyntax", "RoslynUnwrap.TransparentSyntax")]
    [Arguments("while (operation is IConversionOperation conversion) { operation = conversion.Operand; }", "IConversionOperation", "RoslynUnwrap.AllConversions")]
    [Arguments("while (operation is IConversionOperation { IsImplicit: true } conversion) { operation = conversion.Operand; }", "IConversionOperation", "RoslynUnwrap.ImplicitConversions")]
    [Arguments("while (current is IParenthesizedOperation or IConversionOperation { IsImplicit: true }) { current = current.Parent; }", "IParenthesizedOperation", "RoslynUnwrap.FirstConsumingParent")]
    [Arguments("while (current is IConversionOperation or IAwaitOperation or IConditionalOperation) { current = current.Parent; }", "IConversionOperation", "RoslynUnwrap.FirstConsumingParent")]
    [Arguments("while (operation as IConversionOperation is { } conversion) { operation = conversion.Operand; }", "IConversionOperation", "RoslynUnwrap.AllConversions")]
    [Arguments("while (node.IsKind(SyntaxKind.ParenthesizedExpression)) { node = ((ParenthesizedExpressionSyntax)node).Expression; }", "SyntaxKind.ParenthesizedExpression", "RoslynUnwrap.Parens")]
    [Arguments("while (node.RawKind == (int)SyntaxKind.SuppressNullableWarningExpression) { node = ((PostfixUnaryExpressionSyntax)node).Operand; }", "SyntaxKind.SuppressNullableWarningExpression", "RoslynUnwrap.TransparentSyntax")]
    [Arguments("while (node.Kind() is SyntaxKind.CheckedExpression or SyntaxKind.UncheckedExpression) { node = ((CheckedExpressionSyntax)node).Expression; }", "SyntaxKind.CheckedExpression", "RoslynUnwrap.TransparentSyntax")]
    [Arguments("while (operation.Kind == OperationKind.Conversion) { operation = ((IConversionOperation)operation).Operand; }", "OperationKind.Conversion", "RoslynUnwrap.AllConversions")]
    [Arguments("while (operation.Kind is OperationKind.Parenthesized) { operation = ((IParenthesizedOperation)operation).Operand; }", "OperationKind.Parenthesized", "RoslynUnwrap.AllConversions")]
    public async Task AWrapperTestInALoopConditionFails(string loop, string wrapper, string helper)
    {
        var probe = await ProbeAsync(Walk(loop));

        await AssertOneAsync(probe, wrapper, "loop condition that tests " + wrapper, helper);
    }

    /// <summary>
    /// The same walk without a test in the loop condition fails: the test guards the step that assigns the tested
    /// variable.
    /// </summary>
    /// <param name="loop">The loop.</param>
    /// <param name="wrapper">The wrapper that the diagnostic names.</param>
    [Test]
    [Arguments("while (true) { if (expression is ParenthesizedExpressionSyntax inner) { expression = inner.Expression; continue; } break; }", "ParenthesizedExpressionSyntax")]
    [Arguments("while (true) { if (expression is not ParenthesizedExpressionSyntax inner) { break; } expression = inner.Expression; }", "ParenthesizedExpressionSyntax")]
    [Arguments("while (true) { switch (operation) { case IConversionOperation conversion: operation = conversion.Operand; continue; } break; }", "IConversionOperation")]
    [Arguments("for (var i = 0; i < 4; i++) { expression = expression is ParenthesizedExpressionSyntax inner ? inner.Expression : expression; }", "ParenthesizedExpressionSyntax")]
    [Arguments("for (var i = 0; i < 4; i++) { expression = expression switch { CastExpressionSyntax cast => cast.Expression, _ => expression }; }", "CastExpressionSyntax")]
    [Arguments("while (true) { if (node.IsKind(SyntaxKind.CastExpression)) { node = ((CastExpressionSyntax)node).Expression; continue; } break; }", "SyntaxKind.CastExpression")]
    [Arguments("while (true) { if (node.Parent is ParenthesizedExpressionSyntax up) { node = up; continue; } break; }", "ParenthesizedExpressionSyntax")]
    [Arguments("foreach (var _ in node.ChildNodes()) { if (operation is IParenthesizedOperation wrapped) { operation = wrapped.Operand; } }", "IParenthesizedOperation")]
    public async Task AWrapperTestThatGuardsALoopStepFails(string loop, string wrapper)
    {
        var probe = await ProbeAsync(Walk(loop));

        await AssertOneAsync(probe, wrapper, "loop step guarded by a test of " + wrapper, "RoslynUnwrap.");
    }

    /// <summary>A recursive strip is the same walk without a loop.</summary>
    /// <param name="members">The members of the fixture type.</param>
    /// <param name="wrapper">The wrapper that the diagnostic names.</param>
    [Test]
    [Arguments("public static ExpressionSyntax Strip(ExpressionSyntax expression) => expression is ParenthesizedExpressionSyntax inner ? Strip(inner.Expression) : expression;", "ParenthesizedExpressionSyntax")]
    [Arguments("public static IOperation Strip(IOperation operation) { if (operation is IConversionOperation conversion) { return Strip(conversion.Operand); } return operation; }", "IConversionOperation")]
    [Arguments("public static ExpressionSyntax Strip(ExpressionSyntax expression) => expression switch { CastExpressionSyntax cast => Strip(cast.Expression), _ => expression };", "CastExpressionSyntax")]
    [Arguments("public static IOperation Outer(IOperation start) { return Strip(start); static IOperation Strip(IOperation operation) => operation is IParenthesizedOperation wrapped ? Strip(wrapped.Operand) : operation; }", "IParenthesizedOperation")]
    public async Task AWrapperTestThatGuardsARecursiveCallFails(string members, string wrapper)
    {
        var probe = await ProbeAsync(members);

        await AssertOneAsync(probe, wrapper, "recursion guarded by a test of " + wrapper, "RoslynUnwrap.");
    }

    /// <summary>
    /// A wrapper test that does not drive a walk is valid: one test, one step outside a loop, a classification in a
    /// loop, a strip of a variable of one iteration, a search that returns the wrapper, and a walk over other nodes
    /// that calls the helper.
    /// </summary>
    /// <param name="statement">The valid statement.</param>
    [Test]
    [Arguments("var wrapped = expression is ParenthesizedExpressionSyntax; names.Add(wrapped.ToString());")]
    [Arguments("if (expression is ParenthesizedExpressionSyntax inner) { expression = inner.Expression; }")]
    [Arguments("if (operation.Kind == OperationKind.Conversion) { operation = ((IConversionOperation)operation).Operand; }")]
    [Arguments("foreach (var child in node.ChildNodes()) { if (child is ParenthesizedExpressionSyntax) { node = child; } }")]
    [Arguments("foreach (var child in node.ChildNodes()) { var inner = child; if (inner is ParenthesizedExpressionSyntax wrapped) { inner = wrapped.Expression; } names.Add(inner.ToString()); }")]
    [Arguments("for (var up = operation.Parent; up is not null; up = up.Parent) { if (up is IConversionOperation { IsImplicit: false }) { return up; } }")]
    [Arguments("for (var up = node.Parent; up is not null; up = up.Parent) { if (up is ParenthesizedExpressionSyntax) { continue; } names.Add(up.ToString()); }")]
    [Arguments("while (current is IAwaitOperation or IConditionalOperation) { current = RoslynUnwrap.FirstConsumingParent(current); }")]
    [Arguments("while (expression is InvocationExpressionSyntax { Expression: var callee }) { expression = callee; }")]
    [Arguments("while (node.IsKind(SyntaxKind.ParenthesizedPattern) && node.Parent is { } up) { node = up; }")]
    [Arguments("while (names.Count < 4) { names.Add(names.Count.ToString()); } expression = RoslynUnwrap.Parens(expression) ?? expression;")]
    [Arguments("expression = RoslynUnwrap.TransparentSyntax(expression) ?? expression; node = RoslynUnwrap.OutwardTransparentRoot(node); operation = RoslynUnwrap.AllConversions(operation) ?? operation;")]
    [Arguments("while (names.Count < 4) { names.Add(node.DescendantNodes().Count(inner => inner is ParenthesizedExpressionSyntax).ToString()); }")]
    public async Task AWrapperTestThatDrivesNoWalkIsValid(string statement)
    {
        var probe = await ProbeAsync(Walk(statement));

        await AssertNoneAsync(probe);
    }

    /// <summary>A wrapper is matched by symbol, so a type of the same simple name in another namespace is not one.</summary>
    [Test]
    public async Task ATypeWithTheSimpleNameOfAWrapperIsNotAWrapper()
    {
        const string source = """
            namespace Fixture;

            public sealed class ParenthesizedExpressionSyntax
            {
                public object? Expression { get; init; }
            }

            public sealed class Attribute
            {
                public System.Collections.Immutable.ImmutableArray<object> ConstructorArguments { get; init; }

                public System.Collections.Immutable.ImmutableArray<object> Locations { get; init; }
            }

            public static class Probe
            {
                public static object? Strip(object? value)
                {
                    while (value is ParenthesizedExpressionSyntax inner)
                    {
                        value = inner.Expression;
                    }

                    return value;
                }

                public static object Read(Attribute attribute) => attribute.ConstructorArguments[0] ?? attribute.Locations[0];
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, RealScope(AnalyzerHarness.Project), productReferences: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    /// <summary>A project that does not reference Roslyn has nothing to check, and the rule does not fail in it.</summary>
    [Test]
    public async Task AProjectWithoutRoslynReportsNothing()
    {
        var result = await AnalyzerHarness.RunAsync(
            "public static class Probe { public static int First(int[] values) => values[0]; }",
            RealScope(AnalyzerHarness.Project));

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    /// <summary>
    /// The real helper files hold every forbidden shape, and the real scope entry names them as owners: beside a clean
    /// caller they report nothing. Without the owners the same files fail, so the exemption is what makes them valid.
    /// </summary>
    [Test]
    public async Task TheRealHelpersAreOwnersAndFailWithoutTheirExemption()
    {
        const string caller = "public static class Caller { public static Microsoft.CodeAnalysis.Location Of(Microsoft.CodeAnalysis.ISymbol symbol) => Bifrost.Analyzers.Shared.RoslynSymbols.SourceLocationOrNone(symbol); }";
        var withoutOwners = AnalyzerHarness.Scope(BfiCatalog.Bfi025, string.Empty);

        var owned = await AnalyzerHarness.RunAsync(caller, RealScope(AnalyzerHarness.Project), others: Helpers, productReferences: true);
        var unowned = await AnalyzerHarness.RunAsync(caller, withoutOwners, others: Helpers, productReferences: true);

        await Assert.That(owned.CompilerErrors).IsEmpty();
        await Assert.That(owned.Ids).IsEmpty();
        await Assert.That(unowned.CompilerErrors).IsEmpty();
        await Assert.That(unowned.Ids.Distinct()).IsEquivalentTo([BfiCatalog.Bfi025]);
        var messages = unowned.Diagnostics.Select(Message).ToList();
        await Assert.That(messages).Contains(message => message.Contains("'SpecialType.System_Nullable_T with INamedTypeSymbol.TypeArguments[...]'", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'loop condition that tests ParenthesizedExpressionSyntax'", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'loop condition that tests IParenthesizedOperation'", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("'loop step guarded by a test of IParenthesizedOperation'", StringComparison.Ordinal));
    }

    /// <summary>
    /// An owner is one exact type. A type nested in an owner is inside it; a type of the same simple name in another
    /// namespace is not an owner.
    /// </summary>
    [Test]
    public async Task OnlyTheNamedOwnerTypeIsExempt()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi025, """ "owners": ["Fixture.Shared.RoslynSymbols"] """);
        const string source = """
            using Microsoft.CodeAnalysis;

            namespace Fixture.Shared
            {
                public static class RoslynSymbols
                {
                    public static Location First(ISymbol symbol) => symbol.Locations[0];

                    public static class Nested
                    {
                        public static object? Argument(AttributeData attribute) => attribute.ConstructorArguments[0].Value;
                    }
                }
            }

            namespace Fixture.Other
            {
                public static class RoslynSymbols
                {
                    public static Location First(ISymbol symbol) => symbol.Locations[0];
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope, productReferences: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi025]);
        await Assert.That(result.Diagnostics[0].Location.GetLineSpan().StartLinePosition.Line + 1).IsEqualTo(LineOf(source, "namespace Fixture.Other") + 4);
    }

    /// <summary>
    /// The bugs that the plan cites for this rule (P13), as the tree had them before the helpers: the unwrap clone of
    /// <c>DuplicateAttemptStepKeyAnalyzer</c> that omitted <c>CastExpressionSyntax</c>, and its raw location index.
    /// The rule reports both, and it reports the clone although the loop condition is <c>true</c>.
    /// </summary>
    [Test]
    public async Task TheUnwrapCloneAndLocationIndexOfDuplicateAttemptStepKeyAnalyzerFail()
    {
        var probe = await ProbeAsync("""
            private static string SymbolKeyOf(ISymbol symbol) =>
                symbol.Kind + ":" + symbol.ToDisplayString() + "@" +
                (symbol.Locations.Length > 0 ? symbol.Locations[0].SourceSpan.Start.ToString(System.Globalization.CultureInfo.InvariantCulture) : string.Empty);

            private static ExpressionSyntax UnwrapReceiver(ExpressionSyntax expression)
            {
                while (true)
                {
                    if (expression is ParenthesizedExpressionSyntax paren)
                    {
                        expression = paren.Expression;
                    }
                    else if (expression is PostfixUnaryExpressionSyntax postfix &&
                             postfix.IsKind(SyntaxKind.SuppressNullableWarningExpression))
                    {
                        expression = postfix.Operand;
                    }
                    else
                    {
                        return expression;
                    }
                }
            }
            """);

        await Assert.That(probe.Result.CompilerErrors).IsEmpty();
        await Assert.That(probe.Result.Ids).IsEquivalentTo([BfiCatalog.Bfi025, BfiCatalog.Bfi025]);
        var byLine = probe.Result.Diagnostics.ToDictionary(Line, Message);
        await Assert.That(byLine[LineOf(probe.Source, "symbol.Locations[0]")]).Contains("use RoslynSymbols.SourceLocationOrNone instead");
        await Assert.That(byLine[LineOf(probe.Source, "ParenthesizedExpressionSyntax paren")])
            .Contains("'loop step guarded by a test of ParenthesizedExpressionSyntax' is raw Roslyn plumbing in UnwrapReceiver; use RoslynUnwrap.Parens, RoslynUnwrap.TransparentSyntax");
    }

    /// <summary>
    /// More sites of the same inventory row, as the tree had them: the parenthesis and conversion loops and the
    /// nullable unwrap of <c>ActionCompositionAnalyzer</c>, the attribute arguments of the imperative interpreter, and
    /// the syntax reference read that the generators still have. Each is one diagnostic.
    /// </summary>
    [Test]
    public async Task TheRawPlumbingOfTheGeneratorsFails()
    {
        var probe = await ProbeAsync("""
            private static ExpressionSyntax UnwrapParentheses(ExpressionSyntax expression)
            {
                while (expression is ParenthesizedExpressionSyntax parenthesized)
                {
                    expression = parenthesized.Expression;
                }

                return expression;
            }

            private static bool HasNonIdentityConversion(IOperation? operation)
            {
                while (operation is IConversionOperation conversion)
                {
                    if (!conversion.Conversion.IsIdentity)
                    {
                        return true;
                    }

                    operation = conversion.Operand;
                }

                return false;
            }

            private static ITypeSymbol UnwrapNullable(ITypeSymbol type, out bool nullable)
            {
                if (type is INamedTypeSymbol named
                    && named.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T
                    && named.TypeArguments.Length == 1)
                {
                    nullable = true;
                    return named.TypeArguments[0];
                }

                nullable = false;
                return type;
            }

            private static bool IsWorkflow(AttributeData attr) =>
                attr.ConstructorArguments.Length == 3 &&
                attr.ConstructorArguments[0].Value is string wfKey && !string.IsNullOrWhiteSpace(wfKey) &&
                attr.ConstructorArguments[1].Value is int version && version > 0;

            private static bool IsExpressionBodied(IMethodSymbol method, CancellationToken cancellationToken) =>
                method.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax(cancellationToken) is MethodDeclarationSyntax { ExpressionBody: not null };
            """);

        await Assert.That(probe.Result.CompilerErrors).IsEmpty();
        await Assert.That(probe.Result.Ids.Distinct()).IsEquivalentTo([BfiCatalog.Bfi025]);
        var places = probe.Result.Diagnostics
            .Select(diagnostic => Message(diagnostic).Split(" in ")[1].Split(';')[0] + " -> " + Message(diagnostic).Split("use ")[1].Split(' ')[0].TrimEnd(','))
            .Order(StringComparer.Ordinal)
            .ToList();
        await Assert.That(places).IsEquivalentTo(
        [
            "HasNonIdentityConversion -> RoslynUnwrap.ImplicitConversions",
            "IsExpressionBodied -> RoslynSymbols.TryGetFirstSyntax",
            "IsWorkflow -> RoslynSymbols.TryGetConstructorArg",
            "IsWorkflow -> RoslynSymbols.TryGetConstructorArg",
            "UnwrapNullable -> RoslynSymbols.UnwrapNullable",
            "UnwrapParentheses -> RoslynUnwrap.Parens",
        ]);
    }

    /// <summary>The same members after the move to the helpers are valid, so the rule has a way out for each finding.</summary>
    [Test]
    public async Task TheSameMembersOnTheHelpersAreValid()
    {
        var probe = await ProbeAsync("""
            private static string SymbolKeyOf(ISymbol symbol) =>
                symbol.Kind + ":" + symbol.ToDisplayString() + "@" + RoslynSymbols.SourceLocationOrNone(symbol).SourceSpan.Start;

            private static ExpressionSyntax UnwrapReceiver(ExpressionSyntax expression) =>
                RoslynUnwrap.TransparentSyntax(expression) ?? expression;

            private static bool HasNonIdentityConversion(IOperation? operation) =>
                RoslynUnwrap.AllConversions(operation) is { } inner && !ReferenceEquals(inner, operation);

            private static ITypeSymbol UnwrapNullable(ITypeSymbol type, out bool nullable)
            {
                nullable = type.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T;
                return RoslynSymbols.UnwrapNullable(type) ?? type;
            }

            private static bool IsWorkflow(AttributeData attr) =>
                attr.ConstructorArguments.Length == 3 &&
                RoslynSymbols.TryGetConstructorArg(attr, 0, out var key) && key.Value is string wfKey && !string.IsNullOrWhiteSpace(wfKey) &&
                RoslynSymbols.TryGetConstructorArg(attr, 1, out var number) && number.Value is int version && version > 0;

            private static bool IsExpressionBodied(IMethodSymbol method, CancellationToken cancellationToken) =>
                RoslynSymbols.TryGetFirstSyntax<MethodDeclarationSyntax>(method, cancellationToken, out var syntax) && syntax.ExpressionBody is not null;
            """);

        await AssertNoneAsync(probe);
    }

    /// <summary>A source suppression of the rule is itself reported, so the diagnostic has no way out in code.</summary>
    [Test]
    public async Task ASourceSuppressionOfTheRuleIsReportedAsTheConfigurationDiagnostic()
    {
        var probe = await ProbeAsync($$"""
            [System.Diagnostics.CodeAnalysis.SuppressMessage("Bifrost.Conventions", "{{BfiCatalog.Bfi025}}:Raw Roslyn plumbing")]
            #pragma warning disable {{BfiCatalog.Bfi025}}
            public static Location First(ISymbol symbol) => symbol.Locations[0];
            #pragma warning restore {{BfiCatalog.Bfi025}}
            """);

        await Assert.That(probe.Result.CompilerErrors).IsEmpty();
        var unsuppressed = probe.Result.Diagnostics.Where(diagnostic => !diagnostic.IsSuppressed).ToList();
        await Assert.That(unsuppressed.Select(diagnostic => diagnostic.Id)).IsEquivalentTo([BfiCatalog.Bfi000, BfiCatalog.Bfi000]);
        await Assert.That(unsuppressed.Select(Message))
            .Contains(message => message.Contains("disables " + BfiCatalog.Bfi025 + " with #pragma", StringComparison.Ordinal))
            .And.Contains(message => message.Contains("suppresses " + BfiCatalog.Bfi025, StringComparison.Ordinal));
    }

    /// <summary>
    /// The real scope entry is closed over the Roslyn components: every enrolled project that builds an analyzer or a
    /// generator is in it, the owners are the two helper types, and the entry carries no other way out.
    /// </summary>
    [Test]
    public async Task TheRepositoryScopeCoversEveryRoslynComponentAndNamesOnlyTheTwoOwners()
    {
        var rule = JsonNode.Parse(RepositoryScope.Text)!["rules"]![BfiCatalog.Bfi025]!.AsObject();
        var components = new[] { "src", "tests", "samples", "benchmarks", "verification", "eng" }
            .SelectMany(root => Directory.EnumerateFiles(Path.Combine(RepoRoot.Path, root), "*.csproj", SearchOption.AllDirectories))
            .Where(path => !IsBuildOutput(path) && !path.EndsWith(Path.Combine(AnalyzerDirectory, AnalyzerAssembly + ".csproj"), StringComparison.Ordinal))
            .Where(path => File.ReadAllText(path).Contains("<IsRoslynComponent>true</IsRoslynComponent>", StringComparison.Ordinal))
            .Select(path => Path.GetFileNameWithoutExtension(path))
            .Order(StringComparer.Ordinal)
            .ToList();

        await Assert.That(Strings(rule["projects"])).IsEquivalentTo(components);
        await Assert.That(components).IsEquivalentTo(["Bifrost.Generators", "Bifrost.Ontology.Generators"]);
        await Assert.That(Strings(rule["owners"])).IsEquivalentTo(["Bifrost.Analyzers.Shared.RoslynSymbols", "Bifrost.Analyzers.Shared.RoslynUnwrap"]);
        await Assert.That(rule.Select(property => property.Key).Except(["projects", "owners", "lists", "entryPoint"]).ToList()).IsEmpty();
        await Assert.That(rule["lists"]!.AsObject().Count).IsEqualTo(0);
        await Assert.That(RoslynHelperHygieneRule.ListNames).IsEmpty();
        await Assert.That(RoslynHelperHygieneRule.SettingNames).IsEmpty();
    }

    /// <summary>
    /// The analyzer project is Ring 4 and does not load itself, so this test is its build: it compiles every source
    /// file that <c>eng/Bifrost.Analyzers</c> compiles, with the files that the project links, into one compilation
    /// and runs the rule over it under the real owners.
    /// </summary>
    /// <remarks>
    /// The sources still hold raw plumbing, which Layer 8 of the stack moves to the helpers. Until then the test pins
    /// the exact number of findings, so a new one fails here at once and a fix must lower the number in the same
    /// change. The target is zero, and then the count check becomes <c>IsEmpty</c>.
    /// </remarks>
    [Test]
    public async Task TheAnalyzerSourcesHoldNoMoreRawRoslynPlumbingThanToday()
    {
        var sources = AnalyzerSources();

        var result = await AnalyzerHarness.RunAsync(
            ImplicitUsings,
            RealScope(AnalyzerAssembly),
            sourcePath: AnalyzerDirectory + "/obj/Bifrost.Analyzers.GlobalUsings.g.cs",
            others: sources,
            assemblyName: AnalyzerAssembly,
            productReferences: true);

        var findings = result.Diagnostics
            .Select(diagnostic => Path.GetRelativePath(AnalyzerHarness.Root, diagnostic.Location.GetLineSpan().Path).Replace('\\', '/') + "(" + Line(diagnostic) + "): " + Message(diagnostic))
            .Order(StringComparer.Ordinal)
            .ToList();
        await Assert.That(sources.Count).IsGreaterThan(40);
        await Assert.That(sources.Select(source => source.Path)).Contains(AnalyzerDirectory + "/Rules/RoslynHelperHygieneRule.cs");
        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids.Where(id => id != BfiCatalog.Bfi025).ToList()).IsEmpty();
        await Assert.That(findings.Where(finding => finding.Contains("/Rules/RoslynHelperHygiene", StringComparison.Ordinal)).ToList()).IsEmpty();
        await Assert.That(findings.Count)
            .IsEqualTo(AnalyzerSelfHostFindings)
            .Because("layer 8 must drive this to zero. Findings today:\n" + string.Join("\n", findings));
    }

    private static string Walk(string statement) => $$"""
        public static object? Walk(ExpressionSyntax expression, SyntaxNode node, IOperation operation, IOperation? current, List<string> names)
        {
            {{statement}}
            return (object?)expression ?? (object?)node ?? (object?)operation ?? current;
        }
        """;

    private static async Task<(string Source, FixtureResult Result)> ProbeAsync(string members)
    {
        var source = Prelude + "public static class Probe\n{\n" + members + "\n}\n";
        return (source, await AnalyzerHarness.RunAsync(source, RealScope(AnalyzerHarness.Project), others: Helpers, productReferences: true));
    }

    private static async Task AssertOneAsync((string Source, FixtureResult Result) probe, string marker, string symbol, string helper)
    {
        await Assert.That(probe.Result.CompilerErrors).IsEmpty().Because(probe.Source);
        await Assert.That(probe.Result.Ids).IsEquivalentTo([BfiCatalog.Bfi025]).Because(string.Join("\n", probe.Result.Diagnostics.Select(Message)) + "\n" + probe.Source);
        var diagnostic = probe.Result.Diagnostics[0];
        await Assert.That(diagnostic.Severity).IsEqualTo(DiagnosticSeverity.Error);
        await Assert.That(Message(diagnostic)).Contains("'" + symbol + "' is raw Roslyn plumbing in ");
        await Assert.That(Message(diagnostic)).Contains(helper);
        await Assert.That(Message(diagnostic)).Contains("U-21");
        await Assert.That(Line(diagnostic)).IsEqualTo(LineOf(probe.Source, marker));
    }

    private static async Task AssertNoneAsync((string Source, FixtureResult Result) probe)
    {
        await Assert.That(probe.Result.CompilerErrors).IsEmpty().Because(probe.Source);
        await Assert.That(probe.Result.Diagnostics.Select(Message)).IsEmpty().Because(probe.Source);
    }

    private static string Message(Diagnostic diagnostic) => diagnostic.GetMessage(CultureInfo.InvariantCulture);

    private static int Line(Diagnostic diagnostic) => diagnostic.Location.GetLineSpan().StartLinePosition.Line + 1;

    private static int LineOf(string source, string marker)
    {
        var index = source.IndexOf(marker, StringComparison.Ordinal);
        return index < 0
            ? throw new InvalidOperationException("The fixture does not contain '" + marker + "'.")
            : source.Take(index).Count(character => character == '\n') + 1;
    }

    private static List<string> Strings(JsonNode? array) => array!.AsArray().Select(item => item!.GetValue<string>()).ToList();

    private static bool IsBuildOutput(string path) =>
        Path.GetRelativePath(RepoRoot.Path, path)
            .Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar)
            .Any(part => part is "bin" or "obj" or "node_modules");

    /// <summary>Builds the real scope entry of the rule for one project: only <c>projects</c> changes.</summary>
    private static string RealScope(string project)
    {
        var entry = (JsonObject)JsonNode.Parse(RepositoryScope.Text)!["rules"]![BfiCatalog.Bfi025]!.DeepClone();
        entry["projects"] = new JsonArray(project);
        return new JsonObject { ["rules"] = new JsonObject { [BfiCatalog.Bfi025] = entry } }.ToJsonString();
    }

    /// <summary>
    /// Reads the compile items of the analyzer project: every source file under its directory, without the folders
    /// that the project removes (the marker attributes, which are source for other projects and exist in two
    /// alternative files), and with each file that the project links from elsewhere. So a new file of the analyzer is
    /// in the compilation without a change here.
    /// </summary>
    private static List<(string Path, string Text)> AnalyzerSources()
    {
        var directory = Path.Combine(RepoRoot.Path, AnalyzerDirectory);
        var project = XDocument.Load(Path.Combine(directory, AnalyzerAssembly + ".csproj"));
        var linked = project.Descendants("Compile")
            .Select(item => item.Attribute("Include")?.Value)
            .OfType<string>()
            .Select(include => Path.GetFullPath(Path.Combine(directory, include.Replace('\\', Path.DirectorySeparatorChar))));
        var removed = project.Descendants("Compile")
            .Select(item => item.Attribute("Remove")?.Value)
            .OfType<string>()
            .Select(remove => remove.EndsWith("/**", StringComparison.Ordinal)
                ? Path.Combine(directory, remove[..^2].Replace('/', Path.DirectorySeparatorChar))
                : throw new InvalidOperationException("The self-host test reads only a 'Folder/**' Compile Remove, not '" + remove + "'."))
            .ToList();
        return Directory.EnumerateFiles(directory, "*.cs", SearchOption.AllDirectories)
            .Where(path => !IsBuildOutput(path) && !removed.Any(folder => path.StartsWith(folder, StringComparison.Ordinal)))
            .Concat(linked)
            .Order(StringComparer.Ordinal)
            .Select(path => (Path.GetRelativePath(RepoRoot.Path, path).Replace('\\', '/'), File.ReadAllText(path)))
            .ToList();
    }
}
