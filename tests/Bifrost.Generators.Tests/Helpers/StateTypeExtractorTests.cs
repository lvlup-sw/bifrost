// -----------------------------------------------------------------------
// <copyright file="StateTypeExtractorTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Helpers;

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Strategos.Generators.Tests.Helpers;

/// <summary>
/// Unit tests for <see cref="StateTypeExtractor"/>.
/// </summary>
[Property("Category", "Unit")]
public class StateTypeExtractorTests
{
    // =============================================================================
    // A. Guard Clause Tests
    // =============================================================================

    // Act & Assert

    /// <summary>
    /// Verifies that Extract throws ArgumentNullException when context is null.
    /// </summary>
    [Test]
    public void Extract_NullContext_ThrowsArgumentNullException()
    {
        var exception = Assert.Throws<ArgumentNullException>(() =>
            StateTypeExtractor.Extract(null!));
    }

    // =============================================================================
    // B. State Type Extraction Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Extract returns the state type name from Workflow&lt;TState&gt;.Create().
    /// </summary>
    [Test]
    public async Task Extract_WorkflowWithStateType_ReturnsStateTypeName()
    {
        const string code = @"
            public class OrderState { }
            public class OrderWorkflow
            {
                public void Define()
                {
                    Workflow<OrderState>.Create(""order"")
                        .StartWith<ValidateOrder>()
                        .Finally<CompleteOrder>();
                }
            }";
        var context = CreateContext(code);

        var result = StateTypeExtractor.Extract(context);

        await Assert.That(result).IsEqualTo("OrderState");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Extract returns null when no Create call exists.
    /// </summary>
    [Test]
    public async Task Extract_NoCreateCall_ReturnsNull()
    {
        const string code = @"
            public class SomeWorkflow
            {
                public void Define()
                {
                    builder.StartWith<ValidateOrder>();
                }
            }";
        var context = CreateContext(code);

        var result = StateTypeExtractor.Extract(context);

        await Assert.That(result).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Extract returns null when Create is not on a generic type.
    /// </summary>
    [Test]
    public async Task Extract_CreateOnNonGenericType_ReturnsNull()
    {
        const string code = @"
            public class SomeWorkflow
            {
                public void Define()
                {
                    Builder.Create(""order"")
                        .StartWith<ValidateOrder>();
                }
            }";
        var context = CreateContext(code);

        var result = StateTypeExtractor.Extract(context);

        await Assert.That(result).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Extract handles qualified state type names.
    /// </summary>
    [Test]
    public async Task Extract_QualifiedTypeName_ReturnsSimpleName()
    {
        const string code = @"
            namespace MyNamespace
            {
                public class OrderState { }
            }
            public class OrderWorkflow
            {
                public void Define()
                {
                    Workflow<MyNamespace.OrderState>.Create(""order"")
                        .StartWith<ValidateOrder>()
                        .Finally<CompleteOrder>();
                }
            }";
        var context = CreateContext(code);

        var result = StateTypeExtractor.Extract(context);

        await Assert.That(result).IsEqualTo("OrderState");
    }

    // =============================================================================
    // Private Helpers
    // =============================================================================

    private static FluentDslParseContext CreateContext(string source)
    {
        var syntaxTree = CSharpSyntaxTree.ParseText(source);
        var compilation = CSharpCompilation.Create(
            "Strategos.Generators.Tests",
            new[] { syntaxTree },
            new[] { MetadataReference.CreateFromFile(typeof(object).Assembly.Location) },
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        var semanticModel = compilation.GetSemanticModel(syntaxTree);
        var typeDeclaration = syntaxTree.GetRoot();

        return FluentDslParseContext.Create(typeDeclaration, semanticModel, null, CancellationToken.None);
    }
}
