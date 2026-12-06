// =============================================================================
// <copyright file="StateReplayBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;

using BenchmarkDotNet.Attributes;

namespace Strategos.Benchmarks.Subsystems.StateReduction;

/// <summary>
/// Multi-step state replay, batch reduction, periodic snapshot checkpointing, and parallel fork fan-in
/// benchmarks for <c>StateReducerEmitter</c>.
/// </summary>
[MemoryDiagnoser]
public class StateReplayBenchmarks
{
    private const int PeriodicCheckpointInterval = 64;

    private Func<StateReductionAppendState, StateReductionAppendState, StateReductionAppendState> reduceAppend = null!;
    private Func<StateReductionMergeState, StateReductionMergeState, StateReductionMergeState> reduceMerge = null!;
    private Func<StateReductionMixedState, StateReductionMixedState, StateReductionMixedState> reduceMixed = null!;

    private ReduceBatchSpanDelegate<StateReductionAppendState> reduceBatchAppend = null!;
    private ReduceBatchSpanDelegate<StateReductionMergeState> reduceBatchMerge = null!;
    private ReduceBatchSpanDelegate<StateReductionMixedState> reduceBatchMixed = null!;
    private ReplayFromCheckpointDelegate<StateReductionMixedState> replayFromCheckpointMixed = null!;

    private StateReductionAppendState initialAppend = null!;
    private StateReductionAppendState[] appendUpdates = null!;

    private StateReductionMergeState initialMerge = null!;
    private StateReductionMergeState[] mergeUpdates = null!;

    private StateReductionMixedState initialMixed = null!;
    private StateReductionMixedState[] mixedAlternatingUpdates = null!;
    private StateReductionMixedState[] mixedDenseUpdates = null!;
    private int mixedCheckpointIndex;
    private StateReductionMixedState mixedCheckpointState = null!;

    private StateReductionMixedState forkPrePopulatedBase = null!;
    private StateReductionMixedState forkKickoffEmptyDelta = null!;
    private StateReductionMixedState[] forkBranchDeltas = null!;
    private StateReductionMixedState forkJoinEmptyDelta = null!;
    private StateReductionMixedState forkTerminalDelta = null!;

    /// <summary>
    /// Gets or sets the number of sequential workflow steps replayed.
    /// </summary>
    [Params(10, 100, 1000)]
    public int StepCount { get; set; }

    /// <summary>
    /// Pre-allocates deterministic step update sequences and periodic checkpoints so benchmark timings isolate reducer execution.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        reduceAppend = LiveStateReducerCompiler.ReduceAppend;
        reduceMerge = LiveStateReducerCompiler.ReduceMerge;
        reduceMixed = LiveStateReducerCompiler.ReduceMixed;
        reduceBatchAppend = LiveStateReducerCompiler.ReduceBatchAppend;
        reduceBatchMerge = LiveStateReducerCompiler.ReduceBatchMerge;
        reduceBatchMixed = LiveStateReducerCompiler.ReduceBatchMixed;
        replayFromCheckpointMixed = LiveStateReducerCompiler.ReplayFromCheckpointMixed;

        var workflowId = Guid.NewGuid();
        initialAppend = new StateReductionAppendState
        {
            WorkflowId = workflowId,
            Iteration = 0,
            Items = [],
        };
        appendUpdates = new StateReductionAppendState[StepCount];
        for (var i = 0; i < StepCount; i++)
        {
            appendUpdates[i] = new StateReductionAppendState
            {
                WorkflowId = workflowId,
                Iteration = i + 1,
                Items = [$"entry-{i.ToString(CultureInfo.InvariantCulture)}"],
            };
        }

        initialMerge = new StateReductionMergeState
        {
            WorkflowId = workflowId,
            Iteration = 0,
            Metadata = ImmutableDictionary<string, int>.Empty,
        };
        mergeUpdates = new StateReductionMergeState[StepCount];
        for (var i = 0; i < StepCount; i++)
        {
            mergeUpdates[i] = new StateReductionMergeState
            {
                WorkflowId = workflowId,
                Iteration = i + 1,
                Metadata = new Dictionary<string, int>(1, StringComparer.Ordinal)
                {
                    [$"metric-{i.ToString(CultureInfo.InvariantCulture)}"] = i,
                },
            };
        }

        initialMixed = new StateReductionMixedState
        {
            WorkflowId = workflowId,
            Iteration = 0,
            LastStep = "Init",
            AuditTrail = [],
            Metrics = ImmutableDictionary<string, int>.Empty,
        };
        mixedAlternatingUpdates = new StateReductionMixedState[StepCount];
        mixedDenseUpdates = new StateReductionMixedState[StepCount];
        for (var i = 0; i < StepCount; i++)
        {
            var isEmptyCollectionTurn = (i & 1) == 1;
            var indexText = i.ToString(CultureInfo.InvariantCulture);
            mixedAlternatingUpdates[i] = new StateReductionMixedState
            {
                WorkflowId = workflowId,
                Iteration = i + 1,
                LastStep = isEmptyCollectionTurn ? "EvaluateGuard" : "ExecuteWork",
                AuditTrail = isEmptyCollectionTurn ? [] : [$"audit-{indexText}"],
                Metrics = isEmptyCollectionTurn
                    ? ImmutableDictionary<string, int>.Empty
                    : new Dictionary<string, int>(1, StringComparer.Ordinal)
                    {
                        [$"turn-{indexText}"] = i,
                    },
            };
            mixedDenseUpdates[i] = new StateReductionMixedState
            {
                WorkflowId = workflowId,
                Iteration = i + 1,
                LastStep = "RepeatBody",
                AuditTrail = [$"repeat-{indexText}"],
                Metrics = new Dictionary<string, int>(1, StringComparer.Ordinal)
                {
                    [$"iter-{indexText}"] = i,
                },
            };
        }

        var (_, checkpointIdx, checkpointSnapshot) = LiveStateReducerCompiler.ReduceWithCheckpointsMixed(
            initialMixed,
            mixedDenseUpdates,
            PeriodicCheckpointInterval);
        mixedCheckpointIndex = checkpointIdx;
        mixedCheckpointState = checkpointSnapshot;

        var baseState = initialMixed;
        for (var i = 0; i < StepCount; i++)
        {
            baseState = reduceMixed(
                baseState,
                new StateReductionMixedState
                {
                    WorkflowId = workflowId,
                    Iteration = i + 1,
                    LastStep = "Seed",
                    AuditTrail = [$"seed-{i.ToString(CultureInfo.InvariantCulture)}"],
                    Metrics = new Dictionary<string, int>(1, StringComparer.Ordinal)
                    {
                        [$"seed-{i.ToString(CultureInfo.InvariantCulture)}"] = i,
                    },
                });
        }

        forkPrePopulatedBase = baseState;
        forkKickoffEmptyDelta = new StateReductionMixedState
        {
            WorkflowId = workflowId,
            Iteration = StepCount + 1,
            LastStep = "KickoffFork",
            AuditTrail = [],
            Metrics = ImmutableDictionary<string, int>.Empty,
        };
        forkBranchDeltas = new StateReductionMixedState[4];
        for (var arm = 0; arm < 4; arm++)
        {
            forkBranchDeltas[arm] = new StateReductionMixedState
            {
                WorkflowId = workflowId,
                Iteration = StepCount + 1,
                LastStep = $"Arm{arm.ToString(CultureInfo.InvariantCulture)}",
                AuditTrail = [$"arm-{arm.ToString(CultureInfo.InvariantCulture)}-done"],
                Metrics = new Dictionary<string, int>(1, StringComparer.Ordinal)
                {
                    [$"arm-{arm.ToString(CultureInfo.InvariantCulture)}"] = arm + 1,
                },
            };
        }

        forkJoinEmptyDelta = new StateReductionMixedState
        {
            WorkflowId = workflowId,
            Iteration = StepCount + 2,
            LastStep = "JoinFork",
            AuditTrail = [],
            Metrics = ImmutableDictionary<string, int>.Empty,
        };
        forkTerminalDelta = new StateReductionMixedState
        {
            WorkflowId = workflowId,
            Iteration = StepCount + 3,
            LastStep = "Complete",
            AuditTrail = ["workflow-complete"],
            Metrics = ImmutableDictionary<string, int>.Empty,
        };
    }

    /// <summary>
    /// Folds <see cref="StepCount"/> sequential <c>[Append]</c> updates from an empty state.
    /// </summary>
    [Benchmark]
    public StateReductionAppendState Replay_Append_MultiIteration()
    {
        var state = initialAppend;
        var updates = appendUpdates;
        for (var i = 0; i < updates.Length; i++)
        {
            state = reduceAppend(state, updates[i]);
        }

        return state;
    }

    /// <summary>
    /// Folds <see cref="StepCount"/> <c>[Append]</c> updates using generated <c>ReduceBatch</c>.
    /// </summary>
    [Benchmark]
    public StateReductionAppendState Replay_Append_Batch() =>
        reduceBatchAppend(initialAppend, appendUpdates);

    /// <summary>
    /// Folds <see cref="StepCount"/> sequential <c>[Merge]</c> dictionary updates from an empty state.
    /// </summary>
    [Benchmark]
    public StateReductionMergeState Replay_Merge_MultiIteration()
    {
        var state = initialMerge;
        var updates = mergeUpdates;
        for (var i = 0; i < updates.Length; i++)
        {
            state = reduceMerge(state, updates[i]);
        }

        return state;
    }

    /// <summary>
    /// Folds <see cref="StepCount"/> <c>[Merge]</c> dictionary updates using generated <c>ReduceBatch</c>.
    /// </summary>
    [Benchmark]
    public StateReductionMergeState Replay_Merge_Batch() =>
        reduceBatchMerge(initialMerge, mergeUpdates);

    /// <summary>
    /// Folds <see cref="StepCount"/> mixed <c>[Append]</c> + <c>[Merge]</c> updates where alternating steps carry empty deltas.
    /// </summary>
    [Benchmark]
    public StateReductionMixedState Replay_Mixed_AlternatingDeltas()
    {
        var state = initialMixed;
        var updates = mixedAlternatingUpdates;
        for (var i = 0; i < updates.Length; i++)
        {
            state = reduceMixed(state, updates[i]);
        }

        return state;
    }

    /// <summary>
    /// Folds <see cref="StepCount"/> mixed <c>[Append]</c> + <c>[Merge]</c> updates using generated <c>ReduceBatch</c>.
    /// </summary>
    [Benchmark]
    public StateReductionMixedState Replay_Mixed_Batch() =>
        reduceBatchMixed(initialMixed, mixedAlternatingUpdates);

    /// <summary>
    /// Cold-rehydrates a <see cref="StepCount"/>-step <c>RepeatUntil</c> stream from its periodic snapshot checkpoint.
    /// </summary>
    [Benchmark]
    public StateReductionMixedState Replay_Mixed_CheckpointedRehydration() =>
        replayFromCheckpointMixed(mixedCheckpointState, mixedCheckpointIndex, mixedDenseUpdates);

    /// <summary>
    /// Folds a 4-way fork/join fan-in (kickoff + 4 arm completions + join + terminal) onto a state of size <see cref="StepCount"/>.
    /// </summary>
    [Benchmark]
    public StateReductionMixedState ForkJoin_4Way_FanIn()
    {
        var state = reduceMixed(forkPrePopulatedBase, forkKickoffEmptyDelta);
        var arms = forkBranchDeltas;
        for (var i = 0; i < arms.Length; i++)
        {
            state = reduceMixed(state, arms[i]);
        }

        state = reduceMixed(state, forkJoinEmptyDelta);
        return reduceMixed(state, forkTerminalDelta);
    }
}
