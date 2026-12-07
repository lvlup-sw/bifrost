// -----------------------------------------------------------------------
// <copyright file="LoopExtractorTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Helpers;

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Strategos.Generators.Tests.Helpers;

/// <summary>
/// Unit tests for <see cref="LoopExtractor"/>.
/// </summary>
[Property("Category", "Unit")]
public class LoopExtractorTests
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
            LoopExtractor.Extract(null!));
    }

    // =============================================================================
    // B. Loop Extraction Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Extract returns empty list when no Finally call exists.
    /// </summary>
    [Test]
    public async Task Extract_NoFinallyCall_ReturnsEmptyList()
    {
        const string code = @"
            public class Workflow
            {
                public void Define()
                {
                    builder.StartWith<Step1>().Then<Step2>();
                }
            }";
        var context = CreateContext(code, "TestWorkflow");

        var result = LoopExtractor.Extract(context);

        await Assert.That(result).IsEmpty();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Extract returns empty list when no loops exist.
    /// </summary>
    [Test]
    public async Task Extract_LinearWorkflow_ReturnsEmptyList()
    {
        const string code = @"
            public class Workflow
            {
                public void Define()
                {
                    builder.StartWith<Step1>()
                        .Then<Step2>()
                        .Finally<Step3>();
                }
            }";
        var context = CreateContext(code, "TestWorkflow");

        var result = LoopExtractor.Extract(context);

        await Assert.That(result).IsEmpty();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Extract extracts loop name.
    /// </summary>
    [Test]
    public async Task Extract_WithLoop_ExtractsLoopName()
    {
        const string code = @"
            public class Workflow
            {
                public void Define()
                {
                    builder.StartWith<Init>()
                        .RepeatUntil(
                            state => state.Done,
                            ""Retry"",
                            loop => loop.Then<RetryStep>())
                        .Finally<Complete>();
                }
            }";
        var context = CreateContext(code, "TestWorkflow");

        var result = LoopExtractor.Extract(context);

        await Assert.That(result.Count).IsEqualTo(1);
        await Assert.That(result[0].LoopName).IsEqualTo("Retry");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Extract generates correct condition ID.
    /// </summary>
    [Test]
    public async Task Extract_WithLoop_GeneratesConditionId()
    {
        const string code = @"
            public class Workflow
            {
                public void Define()
                {
                    builder.StartWith<Init>()
                        .RepeatUntil(
                            state => state.Done,
                            ""Retry"",
                            loop => loop.Then<RetryStep>())
                        .Finally<Complete>();
                }
            }";
        var context = CreateContext(code, "OrderWorkflow");

        var result = LoopExtractor.Extract(context);

        await Assert.That(result[0].ConditionId).IsEqualTo("OrderWorkflow-Retry");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Extract extracts max iterations.
    /// </summary>
    [Test]
    public async Task Extract_WithMaxIterations_ExtractsMaxIterations()
    {
        const string code = @"
            public class Workflow
            {
                public void Define()
                {
                    builder.StartWith<Init>()
                        .RepeatUntil(
                            state => state.Done,
                            ""Retry"",
                            loop => loop.Then<RetryStep>(),
                            5)
                        .Finally<Complete>();
                }
            }";
        var context = CreateContext(code, "TestWorkflow");

        var result = LoopExtractor.Extract(context);

        await Assert.That(result[0].MaxIterations).IsEqualTo(5);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Extract defaults max iterations to 10.
    /// </summary>
    [Test]
    public async Task Extract_WithoutMaxIterations_DefaultsTo10()
    {
        const string code = @"
            public class Workflow
            {
                public void Define()
                {
                    builder.StartWith<Init>()
                        .RepeatUntil(
                            state => state.Done,
                            ""Retry"",
                            loop => loop.Then<RetryStep>())
                        .Finally<Complete>();
                }
            }";
        var context = CreateContext(code, "TestWorkflow");

        var result = LoopExtractor.Extract(context);

        await Assert.That(result[0].MaxIterations).IsEqualTo(10);
    }

    // =============================================================================
    // Private Helpers
    // =============================================================================

    private static FluentDslParseContext CreateContext(string source, string workflowName)
    {
        var syntaxTree = CSharpSyntaxTree.ParseText(source);
        var compilation = CSharpCompilation.Create(
            "Strategos.Generators.Tests",
            new[] { syntaxTree },
            new[] { MetadataReference.CreateFromFile(typeof(object).Assembly.Location) },
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        var semanticModel = compilation.GetSemanticModel(syntaxTree);
        var typeDeclaration = syntaxTree.GetRoot();

        return FluentDslParseContext.Create(typeDeclaration, semanticModel, workflowName, CancellationToken.None);
    }
}
