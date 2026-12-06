// -----------------------------------------------------------------------
// <copyright file="SyntaxHelperTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Helpers;

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Strategos.Generators.Tests.Helpers;

/// <summary>
/// Unit tests for <see cref="SyntaxHelper"/>.
/// </summary>
[Property("Category", "Unit")]
public class SyntaxHelperTests
{
    // =============================================================================
    // A. IsMethodCall Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that IsMethodCall returns true when method name matches.
    /// </summary>
    [Test]
    public async Task IsMethodCall_MatchingMethodName_ReturnsTrue()
    {
        var invocation = ParseInvocation("obj.Then<Step>()");

        var result = SyntaxHelper.IsMethodCall(invocation, "Then");

        await Assert.That(result).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that IsMethodCall returns false when method name does not match.
    /// </summary>
    [Test]
    public async Task IsMethodCall_NonMatchingMethodName_ReturnsFalse()
    {
        var invocation = ParseInvocation("obj.Then<Step>()");

        var result = SyntaxHelper.IsMethodCall(invocation, "StartWith");

        await Assert.That(result).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that IsMethodCall returns false for simple invocation (not member access).
    /// </summary>
    [Test]
    public async Task IsMethodCall_SimpleInvocation_ReturnsFalse()
    {
        var invocation = ParseInvocation("Method()");

        var result = SyntaxHelper.IsMethodCall(invocation, "Method");

        await Assert.That(result).IsFalse();
    }

    // =============================================================================
    // B. GetMethodName Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetMethodName returns correct name for generic method.
    /// </summary>
    [Test]
    public async Task GetMethodName_GenericMethod_ReturnsIdentifier()
    {
        var memberAccess = ParseMemberAccess("obj.Then<Step>()");

        var result = SyntaxHelper.GetMethodName(memberAccess);

        await Assert.That(result).IsEqualTo("Then");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetMethodName returns correct name for simple method.
    /// </summary>
    [Test]
    public async Task GetMethodName_SimpleMethod_ReturnsIdentifier()
    {
        var memberAccess = ParseMemberAccess("obj.Create()");

        var result = SyntaxHelper.GetMethodName(memberAccess);

        await Assert.That(result).IsEqualTo("Create");
    }

    // =============================================================================
    // C. GetTypeNameFromSyntax Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetTypeNameFromSyntax returns correct name for identifier.
    /// </summary>
    [Test]
    public async Task GetTypeNameFromSyntax_IdentifierName_ReturnsName()
    {
        var typeSyntax = ParseTypeSyntax("ValidateOrder");

        var result = SyntaxHelper.GetTypeNameFromSyntax(typeSyntax);

        await Assert.That(result).IsEqualTo("ValidateOrder");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetTypeNameFromSyntax returns right part for qualified name.
    /// </summary>
    [Test]
    public async Task GetTypeNameFromSyntax_QualifiedName_ReturnsRightPart()
    {
        var typeSyntax = ParseTypeSyntax("MyNamespace.ValidateOrder");

        var result = SyntaxHelper.GetTypeNameFromSyntax(typeSyntax);

        await Assert.That(result).IsEqualTo("ValidateOrder");
    }

    // =============================================================================
    // D. ExtractPropertyPath Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExtractPropertyPath returns correct path for simple property.
    /// </summary>
    [Test]
    public async Task ExtractPropertyPath_SimpleProperty_ReturnsPath()
    {
        var memberAccess = ParsePropertyAccess("state.Type");

        var result = SyntaxHelper.ExtractPropertyPath(memberAccess);

        await Assert.That(result).IsEqualTo("Type");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExtractPropertyPath returns correct path for nested property.
    /// </summary>
    [Test]
    public async Task ExtractPropertyPath_NestedProperty_ReturnsPath()
    {
        var memberAccess = ParsePropertyAccess("state.Claim.Type");

        var result = SyntaxHelper.ExtractPropertyPath(memberAccess);

        await Assert.That(result).IsEqualTo("Claim.Type");
    }

    // =============================================================================
    // Private Helpers
    // =============================================================================

    private static InvocationExpressionSyntax ParseInvocation(string code)
    {
        var syntaxTree = CSharpSyntaxTree.ParseText($"class C {{ void M() {{ {code}; }} }}");
        return syntaxTree.GetRoot()
            .DescendantNodes()
            .OfType<InvocationExpressionSyntax>()
            .First();
    }

    private static MemberAccessExpressionSyntax ParseMemberAccess(string code)
    {
        var invocation = ParseInvocation(code);
        return (MemberAccessExpressionSyntax)invocation.Expression;
    }

    private static TypeSyntax ParseTypeSyntax(string typeName)
    {
        var syntaxTree = CSharpSyntaxTree.ParseText($"class C {{ {typeName} field; }}");
        return syntaxTree.GetRoot()
            .DescendantNodes()
            .OfType<FieldDeclarationSyntax>()
            .First()
            .Declaration
            .Type;
    }

    // Use First() because DescendantNodes visits outer expressions before inner
    private static MemberAccessExpressionSyntax ParsePropertyAccess(string expression)
    {
        var syntaxTree = CSharpSyntaxTree.ParseText($"class C {{ void M() {{ var x = {expression}; }} }}");
        return syntaxTree.GetRoot()
            .DescendantNodes()
            .OfType<MemberAccessExpressionSyntax>()
            .First();
    }
}
