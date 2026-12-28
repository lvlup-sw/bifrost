// =============================================================================
// <copyright file="RoslynSharedPrimitivesTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// Unit tests for shared <see cref="RoslynUnwrap"/> and <see cref="RoslynSymbols"/> helpers (BFI025).
/// </summary>
public sealed class RoslynSharedPrimitivesTests
{
    [Test]
    public async Task RoslynUnwrap_StripsParensCastsSuppressionsAndImplicitConversions()
    {
        SyntaxTree tree = CSharpSyntaxTree.ParseText(
            """
            internal static class Sample
            {
                public static object Wrap(string? s) => checked((object)((s!)));
            }
            """);
        var compilation = CSharpCompilation.Create(
            "TestAsm",
            [tree],
            [MetadataReference.CreateFromFile(typeof(object).Assembly.Location)],
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        var root = await tree.GetRootAsync();
        var method = root.DescendantNodes().OfType<MethodDeclarationSyntax>().Single();
        var expr = method.ExpressionBody?.Expression ?? throw new InvalidOperationException("Expected expression body.");

        var innerSyntax = RoslynUnwrap.TransparentSyntax(expr) ?? throw new InvalidOperationException("Expected unwrapped syntax.");
        await Assert.That(innerSyntax is IdentifierNameSyntax { Identifier.ValueText: "s" }).IsTrue()
            .Because($"got {innerSyntax.GetType().Name} ({innerSyntax.Kind()}): '{innerSyntax}'");

        var outerRoot = RoslynUnwrap.OutwardTransparentRoot(innerSyntax);
        await Assert.That(ReferenceEquals(outerRoot, expr)).IsTrue();

        var model = compilation.GetSemanticModel(tree);
        var op = model.GetOperation(((CheckedExpressionSyntax)expr).Expression);
        var unwrappedAll = RoslynUnwrap.AllConversions(op);
        await Assert.That(unwrappedAll?.Kind).IsEqualTo(OperationKind.ParameterReference);
    }

    /// <summary>The parentheses walk stops at a suppression, a cast and a checked context, and at the first consumer.</summary>
    /// <param name="text">The expression that holds the identifier <c>s</c>.</param>
    /// <param name="outermost">The text of the outermost parenthesized form.</param>
    [Test]
    [Arguments("s", "s")]
    [Arguments("((s))", "((s))")]
    [Arguments("((s))!", "((s))")]
    [Arguments("(((string)(s)))", "(s)")]
    [Arguments("(checked((s)))", "(s)")]
    [Arguments("((s).Length)", "(s)")]
    public async Task RoslynUnwrap_OutwardParensStripsParenthesesOnly(string text, string outermost)
    {
        var identifier = SyntaxFactory.ParseExpression(text).DescendantNodesAndSelf().OfType<IdentifierNameSyntax>().First();

        await Assert.That(RoslynUnwrap.OutwardParens(identifier).ToString()).IsEqualTo(outermost);
    }

    [Test]
    public async Task RoslynSymbols_HandlesMetadataLocationsNullableValueTypesAndAttributesSafely()
    {
        SyntaxTree tree = CSharpSyntaxTree.ParseText(
            """
            using System;
            [AttributeUsage(AttributeTargets.Class)]
            internal sealed class DemoAttribute : Attribute
            {
                public DemoAttribute(string tag) => Tag = tag;
                public string Tag { get; }
                public int Limit { get; set; }
            }

            [Demo("orders", Limit = 25)]
            internal sealed class Target
            {
                public int? Count { get; set; }
            }
            """);
        var compilation = CSharpCompilation.Create(
            "TestAsm",
            [tree],
            [MetadataReference.CreateFromFile(typeof(object).Assembly.Location)],
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        var objectSymbol = compilation.GetSpecialType(SpecialType.System_Object);
        await Assert.That(RoslynSymbols.SourceLocationOrNone(objectSymbol)).IsEqualTo(Location.None);

        var target = compilation.GetTypeByMetadataName("Target") ?? throw new InvalidOperationException("Expected Target symbol.");
        await Assert.That(RoslynSymbols.SourceLocationOrNone(target).IsInSource).IsTrue();

        var prop = (IPropertySymbol)target.GetMembers("Count").Single();
        var unwrapped = RoslynSymbols.UnwrapNullable(prop.Type);
        await Assert.That(unwrapped?.SpecialType).IsEqualTo(SpecialType.System_Int32);

        bool found = RoslynSymbols.TryGetAttribute(target, "DemoAttribute", out var attr);
        await Assert.That(found).IsTrue();
        await Assert.That(RoslynSymbols.TryGetConstructorArg(attr, 0, out var ctorVal)).IsTrue();
        await Assert.That(ctorVal.Value).IsEqualTo("orders");
        await Assert.That(RoslynSymbols.TryGetConstructorArg(attr, 5, out _)).IsFalse();
        await Assert.That(RoslynSymbols.TryGetNamedArg(attr, "Limit", out var namedVal)).IsTrue();
        await Assert.That(namedVal.Value).IsEqualTo(25);
    }
}
