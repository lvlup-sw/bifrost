// =============================================================================
// <copyright file="TaskCategoryClassifierAllocationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Selection;

namespace Strategos.Tests.Selection;

/// <summary>
/// Verifies zero-allocation SIMD <see cref="TaskCategoryClassifier"/> behavior and multi-word keyword parity.
/// </summary>
[Property("Category", "Unit")]
public sealed class TaskCategoryClassifierAllocationTests
{
    /// <summary>
    /// Verifies that TaskCategoryClassifier.Classify allocates 0 bytes across upper/mixed-case
    /// matching, multi-word keywords, and non-matching inputs.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Classify_AcrossMixedCaseAndUnmatchedInputs_AllocatesZeroBytes()
    {
        var classifier = new TaskCategoryClassifier();
        string[] samples =
        [
            "Implement a new feature with unit tests",
            "CALCULATE CORRELATION AND REGRESSION METRICS",
            "Browse the documentation website online",
            "Read the XML and PDF filesystem documents",
            "Evaluate and compare logic options",
            "Please GENERATE TEXT for the newsletter",
            "Unmatched plain conversational greeting without keywords",
        ];

        foreach (var sample in samples)
        {
            _ = classifier.Classify(sample);
        }

        var categories = new TaskCategory[samples.Length];
        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var round = 0; round < 50; round++)
        {
            for (var i = 0; i < samples.Length; i++)
            {
                categories[i] = classifier.Classify(samples[i]);
            }
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        await Assert.That(allocated).IsEqualTo(0);
        await Assert.That(categories[0]).IsEqualTo(TaskCategory.CodeGeneration);
        await Assert.That(categories[1]).IsEqualTo(TaskCategory.DataAnalysis);
        await Assert.That(categories[2]).IsEqualTo(TaskCategory.WebSearch);
        await Assert.That(categories[3]).IsEqualTo(TaskCategory.FileOperation);
        await Assert.That(categories[4]).IsEqualTo(TaskCategory.Reasoning);
        await Assert.That(categories[5]).IsEqualTo(TaskCategory.TextGeneration);
        await Assert.That(categories[6]).IsEqualTo(TaskCategory.General);
    }
}
