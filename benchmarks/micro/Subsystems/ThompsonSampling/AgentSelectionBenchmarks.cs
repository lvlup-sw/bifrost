// =============================================================================
// <copyright file="AgentSelectionBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.Logging.Abstractions;

using Bifrost.Benchmarks.Fixtures;
using Bifrost.Infrastructure.Selection;
using Bifrost.Selection;

using BenchmarkDotNet.Attributes;

namespace Bifrost.Benchmarks.Subsystems.ThompsonSampling;

/// <summary>
/// Benchmarks for <see cref="ThompsonSamplingAgentSelector"/> agent selection performance.
/// </summary>
/// <remarks>
/// <para>
/// Measures the performance of the Thompson Sampling agent selection algorithm
/// across varying candidate pool sizes to understand selection overhead.
/// </para>
/// <para>
/// Key metrics:
/// <list type="bullet">
///   <item><description>Selection latency per candidate count</description></item>
///   <item><description>Memory allocations during selection</description></item>
///   <item><description>Scalability with increasing agent pools</description></item>
/// </list>
/// </para>
/// </remarks>
[MemoryDiagnoser]
public class AgentSelectionBenchmarks
{
    private ThompsonSamplingAgentSelector _selector = null!;
    private ContextualAgentSelector _contextualSelector = null!;
    private AgentSelectionContext _context = null!;
    private IReadOnlyList<string> _agentIds = null!;

    /// <summary>
    /// Gets or sets the number of candidate agents for selection.
    /// </summary>
    [Params(5, 25, 100)]
    public int CandidateCount { get; set; }

    // Create a populated belief store with beliefs for all agents
    //
    // Create selector with a fixed seed for reproducible benchmarks
    //
    // Create agent IDs
    //
    // Create the selection context

    /// <summary>
    /// Sets up the benchmark by creating the selector with a populated belief store.
    /// </summary>
    [GlobalSetup]
    public async Task SetupAsync()
    {
        var beliefStore = await TestAgents.CreatePopulatedBeliefStoreAsync(CandidateCount, categoriesPerAgent: 5);

        _selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);
        _contextualSelector = new ContextualAgentSelector(
            beliefStore,
            new KeywordTaskFeatureExtractor(NullLogger<KeywordTaskFeatureExtractor>.Instance),
            new DefaultBeliefPriorFactory(),
            randomSeed: 42);

        _agentIds = TestAgents.CreateAgentIds(CandidateCount);

        _context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "benchmark-step",
            TaskDescription = "Implement a new feature with unit tests",
            AvailableAgents = _agentIds,
        };
    }

    /// <summary>
    /// Benchmarks the baseline agent selection operation.
    /// </summary>
    /// <returns>A task representing the async operation.</returns>
    /// <remarks>
    /// Measures the full selection cycle including belief lookups and Beta sampling
    /// for all candidate agents.
    /// </remarks>
    [Benchmark(Baseline = true)]
    public async Task<Bifrost.Primitives.Result<AgentSelection>> SelectAgent()
    {
        return await _selector.SelectAgentAsync(_context);
    }

    /// <summary>
    /// Benchmarks contextual agent selection with feature extraction and configurable priors.
    /// </summary>
    /// <returns>A task representing the async operation.</returns>
    [Benchmark]
    public async Task<Bifrost.Primitives.Result<AgentSelection>> SelectContextualAgent()
    {
        return await _contextualSelector.SelectAgentAsync(_context);
    }
}
