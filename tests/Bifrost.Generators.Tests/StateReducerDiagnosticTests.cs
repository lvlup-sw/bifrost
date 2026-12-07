// -----------------------------------------------------------------------
// <copyright file="StateReducerDiagnosticTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Diagnostics;
using Strategos.Generators.Tests.Fixtures;

namespace Strategos.Generators.Tests;

/// <summary>
/// Tests for state reducer generator diagnostics.
/// </summary>
[Property("Category", "Unit")]
public class StateReducerDiagnosticTests
{
    // =============================================================================
    // A. Diagnostic Descriptor Tests
    // =============================================================================

    // Assert

    /// <summary>
    /// Verifies that AGSR001 diagnostic has correct ID.
    /// </summary>
    [Test]
    public async Task AppendOnNonCollectionDiagnostic_HasCorrectId()
    {
        await Assert.That(StateReducerDiagnostics.AppendOnNonCollection.Id).IsEqualTo("AGSR001");
    }

    // Assert

    /// <summary>
    /// Verifies that AGSR001 diagnostic has Error severity.
    /// </summary>
    [Test]
    public async Task AppendOnNonCollectionDiagnostic_IsError()
    {
        await Assert.That(StateReducerDiagnostics.AppendOnNonCollection.DefaultSeverity)
            .IsEqualTo(DiagnosticSeverity.Error);
    }

    // Assert

    /// <summary>
    /// Verifies that AGSR002 diagnostic has correct ID.
    /// </summary>
    [Test]
    public async Task MergeOnNonDictionaryDiagnostic_HasCorrectId()
    {
        await Assert.That(StateReducerDiagnostics.MergeOnNonDictionary.Id).IsEqualTo("AGSR002");
    }

    // Assert

    /// <summary>
    /// Verifies that AGSR002 diagnostic has Error severity.
    /// </summary>
    [Test]
    public async Task MergeOnNonDictionaryDiagnostic_IsError()
    {
        await Assert.That(StateReducerDiagnostics.MergeOnNonDictionary.DefaultSeverity)
            .IsEqualTo(DiagnosticSeverity.Error);
    }

    // =============================================================================
    // B. Diagnostic Generation Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that [Append] on a non-collection property produces AGSR001 diagnostic.
    /// </summary>
    [Test]
    public async Task Generator_AppendOnNonCollection_ProducesDiagnostic()
    {
        var source = """
            using Strategos.Attributes;

            namespace TestNamespace;

            [WorkflowState]
            public record BadState
            {
                [Append]
                public string NotACollection { get; init; } = "";
            }
            """;

        var result = GeneratorTestHelper.RunStateReducerGenerator(source);

        var agsr001 = result.Diagnostics.FirstOrDefault(d => d.Id == "AGSR001");
        await Assert.That(agsr001).IsNotNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that [Merge] on a non-dictionary property produces AGSR002 diagnostic.
    /// </summary>
    [Test]
    public async Task Generator_MergeOnNonDictionary_ProducesDiagnostic()
    {
        var source = """
            using System.Collections.Generic;
            using Strategos.Attributes;

            namespace TestNamespace;

            [WorkflowState]
            public record BadState
            {
                [Merge]
                public IReadOnlyList<string> NotADictionary { get; init; } = [];
            }
            """;

        var result = GeneratorTestHelper.RunStateReducerGenerator(source);

        var agsr002 = result.Diagnostics.FirstOrDefault(d => d.Id == "AGSR002");
        await Assert.That(agsr002).IsNotNull();
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that valid state produces no diagnostics.
    /// </summary>
    [Test]
    public async Task Generator_ValidState_ProducesNoDiagnostics()
    {
        var result = GeneratorTestHelper.RunStateReducerGenerator(SourceTexts.StateWithMixedProperties);

        await Assert.That(result.Diagnostics).IsEmpty();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that diagnostic for [Append] on non-collection includes property name.
    /// </summary>
    [Test]
    public async Task Generator_AppendOnNonCollection_DiagnosticIncludesPropertyName()
    {
        var source = """
            using Strategos.Attributes;

            namespace TestNamespace;

            [WorkflowState]
            public record BadState
            {
                [Append]
                public int MyIntProperty { get; init; }
            }
            """;

        var result = GeneratorTestHelper.RunStateReducerGenerator(source);

        var agsr001 = result.Diagnostics.FirstOrDefault(d => d.Id == "AGSR001");
        await Assert.That(agsr001).IsNotNull();
        await Assert.That(agsr001!.GetMessage()).Contains("MyIntProperty");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that diagnostic for [Merge] on non-dictionary includes property name.
    /// </summary>
    [Test]
    public async Task Generator_MergeOnNonDictionary_DiagnosticIncludesPropertyName()
    {
        var source = """
            using Strategos.Attributes;

            namespace TestNamespace;

            [WorkflowState]
            public record BadState
            {
                [Merge]
                public string MyStringProperty { get; init; } = "";
            }
            """;

        var result = GeneratorTestHelper.RunStateReducerGenerator(source);

        var agsr002 = result.Diagnostics.FirstOrDefault(d => d.Id == "AGSR002");
        await Assert.That(agsr002).IsNotNull();
        await Assert.That(agsr002!.GetMessage()).Contains("MyStringProperty");
    }

    /// <summary>
    /// Verifies that AGSR003 and AGSR004 diagnostics are informational nudges on mutable collection contracts.
    /// </summary>
    [Test]
    public async Task Generator_MutableAppendAndMergeTypes_ProduceInformationalGuidanceOnly()
    {
        var source = """
            using System.Collections.Generic;
            using Strategos.Attributes;

            namespace TestNamespace;

            [WorkflowState]
            public record MutableState
            {
                [Append]
                public List<string> MutableItems { get; init; } = [];

                [Append]
                public int[] RawScores { get; init; } = [];

                [Merge]
                public Dictionary<string, int> MutableMap { get; init; } = [];

                [Merge]
                public IDictionary<string, string> InterfaceMap { get; init; } = new Dictionary<string, string>();
            }
            """;

        var result = GeneratorTestHelper.RunStateReducerGenerator(source);

        await Assert.That(StateReducerDiagnostics.AppendOnMutableCollection.DefaultSeverity)
            .IsEqualTo(DiagnosticSeverity.Info);
        await Assert.That(StateReducerDiagnostics.MergeOnMutableDictionary.DefaultSeverity)
            .IsEqualTo(DiagnosticSeverity.Info);

        var agsr003 = result.Diagnostics.Where(d => d.Id == "AGSR003").ToArray();
        var agsr004 = result.Diagnostics.Where(d => d.Id == "AGSR004").ToArray();
        var nonInfo = result.Diagnostics.Where(d => d.Severity != DiagnosticSeverity.Info).ToArray();

        await Assert.That(agsr003.Length).IsEqualTo(2);
        await Assert.That(agsr004.Length).IsEqualTo(2);
        await Assert.That(nonInfo).IsEmpty();
    }
}
