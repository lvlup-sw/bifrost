// =============================================================================
// <copyright file="StateReducerBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;

using BenchmarkDotNet.Attributes;

namespace Strategos.Benchmarks.Subsystems.StateReduction;

/// <summary>
/// Single-step, empty-delta, unmodified-with, and same-instance benchmarks for <c>StateReducerEmitter</c>.
/// </summary>
[MemoryDiagnoser]
public class StateReducerBenchmarks
{
    private Func<StateReductionAppendState, StateReductionAppendState, StateReductionAppendState> reduceAppend = null!;
    private Func<StateReductionMergeState, StateReductionMergeState, StateReductionMergeState> reduceMerge = null!;

    private StateReductionAppendState populatedAppend = null!;
    private StateReductionAppendState appendSingleDelta = null!;
    private StateReductionAppendState appendEmptyDelta = null!;
    private StateReductionAppendState appendUnmodifiedWith = null!;

    private StateReductionMergeState populatedMerge = null!;
    private StateReductionMergeState mergeSingleDelta = null!;
    private StateReductionMergeState mergeEmptyDelta = null!;

    /// <summary>
    /// Gets or sets the pre-populated collection size before applying a step update.
    /// </summary>
    [Params(10, 100, 1000)]
    public int EntryCount { get; set; }

    /// <summary>
    /// Compiles live generated state reducers and pre-populates steady-state benchmark fixtures.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        reduceAppend = LiveStateReducerCompiler.ReduceAppend;
        reduceMerge = LiveStateReducerCompiler.ReduceMerge;

        var workflowId = Guid.NewGuid();
        var appendState = new StateReductionAppendState
        {
            WorkflowId = workflowId,
            Iteration = 0,
            Items = [],
        };

        for (var i = 0; i < EntryCount; i++)
        {
            appendState = reduceAppend(
                appendState,
                new StateReductionAppendState
                {
                    WorkflowId = workflowId,
                    Iteration = i + 1,
                    Items = [$"item-{i.ToString(CultureInfo.InvariantCulture)}"],
                });
        }

        populatedAppend = appendState;
        appendSingleDelta = new StateReductionAppendState
        {
            WorkflowId = workflowId,
            Iteration = EntryCount + 1,
            Items = ["item-next"],
        };
        appendEmptyDelta = new StateReductionAppendState
        {
            WorkflowId = workflowId,
            Iteration = EntryCount + 1,
            Items = [],
        };
        appendUnmodifiedWith = populatedAppend with
        {
            Iteration = EntryCount + 1,
        };

        var mergeState = new StateReductionMergeState
        {
            WorkflowId = workflowId,
            Iteration = 0,
            Metadata = ImmutableDictionary<string, int>.Empty,
        };

        for (var i = 0; i < EntryCount; i++)
        {
            mergeState = reduceMerge(
                mergeState,
                new StateReductionMergeState
                {
                    WorkflowId = workflowId,
                    Iteration = i + 1,
                    Metadata = new Dictionary<string, int>(1, StringComparer.Ordinal)
                    {
                        [$"key-{i.ToString(CultureInfo.InvariantCulture)}"] = i,
                    },
                });
        }

        populatedMerge = mergeState;
        mergeSingleDelta = new StateReductionMergeState
        {
            WorkflowId = workflowId,
            Iteration = EntryCount + 1,
            Metadata = new Dictionary<string, int>(1, StringComparer.Ordinal)
            {
                ["key-next"] = EntryCount,
            },
        };
        mergeEmptyDelta = new StateReductionMergeState
        {
            WorkflowId = workflowId,
            Iteration = EntryCount + 1,
            Metadata = ImmutableDictionary<string, int>.Empty,
        };
    }

    /// <summary>
    /// Reduces a single appended item onto a pre-populated <c>[Append]</c> state of size <see cref="EntryCount"/>.
    /// </summary>
    [Benchmark]
    public StateReductionAppendState Append_SingleStep()
    {
        return reduceAppend(populatedAppend, appendSingleDelta);
    }

    /// <summary>
    /// Reduces an empty <c>[Append]</c> delta onto a pre-populated state of size <see cref="EntryCount"/>.
    /// </summary>
    [Benchmark]
    public StateReductionAppendState Append_EmptyDelta()
    {
        return reduceAppend(populatedAppend, appendEmptyDelta);
    }

    /// <summary>
    /// Reduces a scalar-only <c>state with { Iteration = ... }</c> update leaving the <c>[Append]</c> reference untouched.
    /// </summary>
    [Benchmark]
    public StateReductionAppendState Append_UnmodifiedWithExpression()
    {
        return reduceAppend(populatedAppend, appendUnmodifiedWith);
    }

    /// <summary>
    /// Reduces a single merged key onto a pre-populated <c>[Merge]</c> dictionary state of size <see cref="EntryCount"/>.
    /// </summary>
    [Benchmark]
    public StateReductionMergeState Merge_SingleStep()
    {
        return reduceMerge(populatedMerge, mergeSingleDelta);
    }

    /// <summary>
    /// Reduces an empty <c>[Merge]</c> delta onto a pre-populated dictionary state of size <see cref="EntryCount"/>.
    /// </summary>
    [Benchmark]
    public StateReductionMergeState Merge_EmptyDelta()
    {
        return reduceMerge(populatedMerge, mergeEmptyDelta);
    }

    /// <summary>
    /// Reduces a same-instance pass-through update (<c>StepResult.FromState(state)</c>).
    /// </summary>
    [Benchmark]
    public StateReductionAppendState Reduce_SameInstanceNoOp()
    {
        return reduceAppend(populatedAppend, populatedAppend);
    }
}
