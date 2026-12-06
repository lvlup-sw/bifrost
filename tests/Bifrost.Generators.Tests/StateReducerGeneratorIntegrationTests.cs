// -----------------------------------------------------------------------
// <copyright file="StateReducerGeneratorIntegrationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Tests.Fixtures;

namespace Strategos.Generators.Tests;

/// <summary>
/// Integration tests for the <see cref="StateReducerIncrementalGenerator"/>.
/// </summary>
[Property("Category", "Integration")]
public class StateReducerGeneratorIntegrationTests
{
    // =============================================================================
    // A. Attribute Detection Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generator produces output when a record has [WorkflowState] attribute.
    /// </summary>
    [Test]
    public async Task Generator_RecordWithWorkflowStateAttribute_ProducesOutput()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithStandardProperties);

        await Assert.That(result.GeneratedTrees).HasCount().GreaterThanOrEqualTo(1);
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generator produces no output when no [WorkflowState] attribute is present.
    /// </summary>
    [Test]
    public async Task Generator_RecordWithoutAttribute_ProducesNothing()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithoutAttribute);

        await Assert.That(result.GeneratedTrees).IsEmpty();
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generator works with structs as well as classes/records.
    /// </summary>
    [Test]
    public async Task Generator_StructWithWorkflowStateAttribute_ProducesOutput()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StructWithWorkflowState);

        await Assert.That(result.GeneratedTrees).HasCount().GreaterThanOrEqualTo(1);
    }

    // Arrange & Act
    //
    // Assert - Should have no error-level diagnostics

    /// <summary>
    /// Verifies that no diagnostics (errors) are produced for valid input.
    /// </summary>
    [Test]
    public async Task Generator_ValidState_ProducesNoDiagnostics()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithStandardProperties);

        var errors = result.Diagnostics
            .Where(d => d.Severity == DiagnosticSeverity.Error)
            .ToList();
        await Assert.That(errors).IsEmpty();
    }

    // =============================================================================
    // B. Generated Reducer Structure Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generated file name matches the state type.
    /// </summary>
    [Test]
    public async Task Generator_ProducesCorrectFileName()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithStandardProperties);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "OrderStateReducer.g.cs");

        await Assert.That(generatedSource).IsNotEmpty();
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generated reducer class is static.
    /// </summary>
    [Test]
    public async Task Generator_ProducesStaticReducerClass()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithStandardProperties);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "OrderStateReducer.g.cs");

        await Assert.That(generatedSource).Contains("public static partial class OrderStateReducer");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generated reducer uses the correct namespace.
    /// </summary>
    [Test]
    public async Task Generator_ExtractsNamespace_FromDeclaration()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithStandardProperties);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "OrderStateReducer.g.cs");

        await Assert.That(generatedSource).Contains("namespace TestNamespace");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that nested namespaces are handled correctly.
    /// </summary>
    [Test]
    public async Task Generator_NestedNamespace_HandlesCorrectly()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithNestedNamespace);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "DomainStateReducer.g.cs");

        await Assert.That(generatedSource).Contains("namespace Company.Product.Domain");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the generated reducer contains a Reduce method.
    /// </summary>
    [Test]
    public async Task Generator_ProducesReduceMethod()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithStandardProperties);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "OrderStateReducer.g.cs");

        await Assert.That(generatedSource).Contains("public static OrderState Reduce(");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the Reduce method has correct parameters.
    /// </summary>
    [Test]
    public async Task Generator_ReduceMethod_HasCorrectParameters()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithStandardProperties);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "OrderStateReducer.g.cs");

        await Assert.That(generatedSource).Contains("OrderState current");
        await Assert.That(generatedSource).Contains("OrderState update");
    }

    // =============================================================================
    // C. Property Kind Detection Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that standard properties generate overwrite assignment.
    /// </summary>
    [Test]
    public async Task Generator_StandardProperty_GeneratesOverwriteAssignment()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithStandardProperties);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "OrderStateReducer.g.cs");

        await Assert.That(generatedSource).Contains("Status = update.Status");
        await Assert.That(generatedSource).Contains("Total = update.Total");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that [Append] properties generate Concat expression.
    /// </summary>
    [Test]
    public async Task Generator_AppendProperty_GeneratesConcatExpression()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithAppendProperty);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "OrderStateReducer.g.cs");

        await Assert.That(generatedSource).Contains("current.Items.Concat(update.Items)");
        await Assert.That(generatedSource).Contains(".ToList()");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that [Merge] properties generate MergeDictionaries call.
    /// </summary>
    [Test]
    public async Task Generator_MergeProperty_GeneratesMergeDictionariesCall()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithMergeProperty);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "OrderStateReducer.g.cs");

        await Assert.That(generatedSource).Contains("MergeDictionaries(current.Metadata, update.Metadata)");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that [Merge] properties generate the MergeDictionaries helper method.
    /// </summary>
    [Test]
    public async Task Generator_MergeProperty_GeneratesMergeDictionariesHelper()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithMergeProperty);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "OrderStateReducer.g.cs");

        await Assert.That(generatedSource).Contains("private static ImmutableDictionary<TKey, TValue> MergeDictionaries<TKey, TValue>");
    }

    // Arrange & Act
    //
    // Assert - Standard properties
    //
    // Assert - Append properties
    //
    // Assert - Merge properties

    /// <summary>
    /// Verifies that mixed property kinds generate correct assignments.
    /// </summary>
    [Test]
    public async Task Generator_MixedPropertyKinds_GeneratesCorrectAssignments()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithMixedProperties);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "ComplexStateReducer.g.cs");

        await Assert.That(generatedSource).Contains("Status = update.Status");
        await Assert.That(generatedSource).Contains("Count = update.Count");

        await Assert.That(generatedSource).Contains("current.Items.Concat(update.Items)");
        await Assert.That(generatedSource).Contains("current.Scores.Concat(update.Scores)");

        await Assert.That(generatedSource).Contains("MergeDictionaries(current.Tags, update.Tags)");
    }

    // =============================================================================
    // D. Edge Case Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that empty state generates valid reducer with no property assignments.
    /// </summary>
    [Test]
    public async Task Generator_EmptyState_GeneratesValidReducer()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.EmptyState);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "EmptyStateReducer.g.cs");

        await Assert.That(generatedSource).Contains("public static partial class EmptyStateReducer");
        await Assert.That(generatedSource).Contains("return current with");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that generated code includes auto-generated header.
    /// </summary>
    [Test]
    public async Task Generator_IncludesAutoGeneratedHeader()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithStandardProperties);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "OrderStateReducer.g.cs");

        await Assert.That(generatedSource).Contains("// <auto-generated/>");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that generated code includes nullable enable directive.
    /// </summary>
    [Test]
    public async Task Generator_IncludesNullableEnable()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithStandardProperties);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "OrderStateReducer.g.cs");

        await Assert.That(generatedSource).Contains("#nullable enable");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that generated code carries the centrally-stamped coverage attributes
    /// (<c>[GeneratedCode("LevelUp.Strategos", ...)]</c> and <c>[ExcludeFromCodeCoverage]</c>).
    /// </summary>
    [Test]
    public async Task Generator_IncludesCoverageStampingAttributes()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithStandardProperties);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "OrderStateReducer.g.cs");

        await Assert.That(generatedSource).Contains("GeneratedCode(\"LevelUp.Strategos\"");
        await Assert.That(generatedSource).Contains("ExcludeFromCodeCoverage");
    }

    // =============================================================================
    // E. Performance Optimization Tests (A.10 - Metadata Caching)
    // =============================================================================

    // Arrange & Act
    //
    // Assert - Reducer class structure
    //
    // Assert - Standard property
    //
    // Assert - All [Append] properties generate Concat expressions
    //
    // Assert - All [Merge] properties generate MergeDictionaries calls
    //
    // Assert - No diagnostics (errors)

    /// <summary>
    /// Verifies that the generator correctly handles multiple collection properties.
    /// This test ensures the cached WellKnownTypes optimization preserves correct behavior
    /// when processing multiple [Append] and [Merge] properties.
    /// </summary>
    [Test]
    public async Task Generator_ManyCollectionProperties_GeneratesCorrectReducer()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithManyCollections);
        var generatedSource = GeneratorTestHelper.GetGeneratedSource(result, "MultiCollectionStateReducer.g.cs");

        await Assert.That(generatedSource).Contains("public static partial class MultiCollectionStateReducer");

        await Assert.That(generatedSource).Contains("Name = update.Name");

        await Assert.That(generatedSource).Contains("current.Items1.Concat(update.Items1)");
        await Assert.That(generatedSource).Contains("current.Items2.Concat(update.Items2)");
        await Assert.That(generatedSource).Contains("current.Items3.Concat(update.Items3)");

        await Assert.That(generatedSource).Contains("MergeDictionaries(current.Dict1, update.Dict1)");
        await Assert.That(generatedSource).Contains("MergeDictionaries(current.Dict2, update.Dict2)");

        var errors = result.Diagnostics
            .Where(d => d.Severity == DiagnosticSeverity.Error)
            .ToList();
        await Assert.That(errors).IsEmpty();
    }
}
