// -----------------------------------------------------------------------
// <copyright file="StateReducerPerformanceSemanticsTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;
using System.Reflection;

using Microsoft.CodeAnalysis.Emit;
using Strategos.Definitions;
using Strategos.Generators.Emitters;
using Strategos.Generators.Models;
using Strategos.Generators.Tests.Fixtures;

namespace Strategos.Generators.Tests;

/// <summary>
/// Runtime semantics tests for optimized <see cref="StateReducerEmitter"/> and <see cref="TransitionsEmitter"/> outputs.
/// </summary>
[Property("Category", "Integration")]
public sealed class StateReducerPerformanceSemanticsTests
{
    /// <summary>
    /// Verifies that reducing an identical state instance short-circuits for reference and value types.
    /// </summary>
    [Test]
    public async Task Reduce_SameInstance_ReferenceAndStructStates_PreservesSemantics()
    {
        const string source = """
            using System.Collections.Generic;
            using Strategos.Abstractions;
            using Strategos.Attributes;

            namespace TestNamespace;

            [WorkflowState]
            public sealed record ReferenceState : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
                public int Counter { get; init; }
                [Append]
                public IReadOnlyList<string> Items { get; init; } = [];
                [Merge]
                public IReadOnlyDictionary<string, int> Metrics { get; init; } = new Dictionary<string, int>();
            }

            [WorkflowState]
            public readonly record struct ValueState : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
                public int Counter { get; init; }
            }

            public static class Harness
            {
                public static bool CheckReferenceIdentity()
                {
                    var id = Guid.NewGuid();
                    var state = new ReferenceState
                    {
                        WorkflowId = id,
                        Counter = 7,
                        Items = ["alpha", "beta"],
                        Metrics = new Dictionary<string, int> { ["k"] = 1 },
                    };

                    var reduced = ReferenceStateReducer.Reduce(state, state);
                    return ReferenceEquals(state, reduced) && reduced.Counter == 7 && reduced.Items.Count == 2;
                }

                public static int CheckValueStruct()
                {
                    var state = new ValueState { WorkflowId = Guid.NewGuid(), Counter = 11 };
                    var updated = new ValueState { WorkflowId = state.WorkflowId, Counter = 42 };
                    var same = ValueStateReducer.Reduce(state, state);
                    var next = ValueStateReducer.Reduce(same, updated);
                    return (same.Counter * 100) + next.Counter;
                }
            }
            """;

        var assembly = CompileWithStateReducers(source);
        var harness = assembly.GetType("TestNamespace.Harness", throwOnError: true)!;

        var sameRef = (bool)harness.GetMethod("CheckReferenceIdentity")!.Invoke(null, null)!;
        var valueResult = (int)harness.GetMethod("CheckValueStruct")!.Invoke(null, null)!;

        await Assert.That(sameRef).IsTrue();
        await Assert.That(valueResult).IsEqualTo(1142);
    }

    /// <summary>
    /// Verifies persistent multi-chunk append list indexing, immutability across branched snapshots,
    /// empty-delta preservation, and unmodified <c>with</c>-expression deduplication.
    /// </summary>
    [Test]
    public async Task Reduce_AppendReadOnlyList_MultiChunkBranchingAndUnmodifiedWith_PreservesImmutability()
    {
        const string source = """
            using System.Collections.Generic;
            using System.Linq;
            using Strategos.Abstractions;
            using Strategos.Attributes;

            namespace TestNamespace;

            [WorkflowState]
            public sealed record ChunkedState : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
                public int Step { get; init; }
                [Append]
                public IReadOnlyList<string> Items { get; init; } = [];
            }

            public static class Harness
            {
                public static string Exercise()
                {
                    var id = Guid.NewGuid();
                    var state = new ChunkedState { WorkflowId = id, Step = 0, Items = ["item-0", "item-1"] };

                    for (var i = 2; i < 100; i++)
                    {
                        var delta = new ChunkedState { WorkflowId = id, Step = i, Items = [$"item-{i}"] };
                        state = ChunkedStateReducer.Reduce(state, delta);
                    }

                    var beforeEmptyRef = state.Items;
                    state = ChunkedStateReducer.Reduce(state, new ChunkedState { WorkflowId = id, Step = 101, Items = [] });
                    if (!ReferenceEquals(beforeEmptyRef, state.Items))
                    {
                        return "empty-delta-reallocated";
                    }

                    var scalarOnly = state with { Step = 102 };
                    state = ChunkedStateReducer.Reduce(state, scalarOnly);
                    if (!ReferenceEquals(beforeEmptyRef, state.Items) || state.Items.Count != 100)
                    {
                        return $"with-expression-duplicated:{state.Items.Count}";
                    }

                    var branchA = ChunkedStateReducer.Reduce(
                        state,
                        new ChunkedState { WorkflowId = id, Step = 103, Items = ["branch-a1", "branch-a2"] });
                    var branchB = ChunkedStateReducer.Reduce(
                        state,
                        new ChunkedState { WorkflowId = id, Step = 104, Items = ["branch-b1"] });

                    if (state.Items.Count != 100 || branchA.Items.Count != 102 || branchB.Items.Count != 101)
                    {
                        return $"branch-counts:{state.Items.Count},{branchA.Items.Count},{branchB.Items.Count}";
                    }

                    if (branchA.Items[100] != "branch-a1" || branchA.Items[101] != "branch-a2" || branchB.Items[100] != "branch-b1")
                    {
                        return "branch-elements-corrupted";
                    }

                    for (var i = 0; i < 100; i++)
                    {
                        var expected = $"item-{i}";
                        if (state.Items[i] != expected || branchA.Items[i] != expected || branchB.Items[i] != expected)
                        {
                            return $"index-mismatch:{i}";
                        }
                    }

                    var enumerated = state.Items.ToArray();
                    if (enumerated.Length != 100 || enumerated[0] != "item-0" || enumerated[99] != "item-99")
                    {
                        return "enumeration-mismatch";
                    }

                    var asList = (IList<string>)state.Items;
                    if (!asList.IsReadOnly || !asList.Contains("item-65") || asList.IndexOf("item-65") != 65)
                    {
                        return "ilist-read-mismatch";
                    }

                    var copied = new string[102];
                    asList.CopyTo(copied, 1);
                    if (copied[1] != "item-0" || copied[100] != "item-99")
                    {
                        return "copyto-mismatch";
                    }

                    var threwReadOnly = false;
                    try
                    {
                        asList.Add("illegal");
                    }
                    catch (NotSupportedException)
                    {
                        threwReadOnly = true;
                    }

                    return threwReadOnly ? "ok" : "mutable-list-allowed-add";
                }
            }
            """;

        var assembly = CompileWithStateReducers(source);
        var harness = assembly.GetType("TestNamespace.Harness", throwOnError: true)!;
        var outcome = (string)harness.GetMethod("Exercise")!.Invoke(null, null)!;

        await Assert.That(outcome).IsEqualTo("ok");
    }

    /// <summary>
    /// Verifies append semantics across <see cref="ImmutableList{T}"/>, <see cref="IImmutableList{T}"/>,
    /// <see cref="ImmutableArray{T}"/>, <see cref="List{T}"/>, arrays, and <see cref="IEnumerable{T}"/>.
    /// </summary>
    [Test]
    public async Task Reduce_AppendAllSupportedCollectionShapes_PreservesOrderAndNoOpGuards()
    {
        const string source = """
            using System.Collections.Generic;
            using System.Collections.Immutable;
            using System.Linq;
            using Strategos.Abstractions;
            using Strategos.Attributes;

            namespace TestNamespace;

            [WorkflowState]
            public sealed record AllCollectionsState : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
                public int Revision { get; init; }
                [Append]
                public ImmutableList<int> ImmList { get; init; } = ImmutableList<int>.Empty;
                [Append]
                public IImmutableList<int> ImmInterface { get; init; } = ImmutableList<int>.Empty;
                [Append]
                public ImmutableArray<int> ImmArray { get; init; } = ImmutableArray<int>.Empty;
                [Append]
                public List<int> MutableList { get; init; } = [];
                [Append]
                public int[] RawArray { get; init; } = [];
                [Append]
                public IEnumerable<int> Sequence { get; init; } = [];
            }

            public static class Harness
            {
                public static string Exercise()
                {
                    var id = Guid.NewGuid();
                    var s0 = new AllCollectionsState
                    {
                        WorkflowId = id,
                        Revision = 1,
                        ImmList = [1, 2],
                        ImmInterface = ImmutableList.Create(1, 2),
                        ImmArray = [1, 2],
                        MutableList = [1, 2],
                        RawArray = [1, 2],
                        Sequence = new[] { 1, 2 },
                    };

                    var s1 = AllCollectionsStateReducer.Reduce(s0, s0 with { Revision = 2 });
                    if (s1.ImmList.Count != 2
                        || s1.ImmInterface.Count != 2
                        || s1.ImmArray.Length != 2
                        || s1.MutableList.Count != 2
                        || s1.RawArray.Length != 2
                        || s1.Sequence.Count() != 2)
                    {
                        return "with-expression-duplicated";
                    }

                    var emptyDelta = new AllCollectionsState { WorkflowId = id, Revision = 3 };
                    var s2 = AllCollectionsStateReducer.Reduce(s1, emptyDelta);
                    if (!ReferenceEquals(s1.ImmList, s2.ImmList)
                        || !ReferenceEquals(s1.ImmInterface, s2.ImmInterface))
                    {
                        return "immutable-empty-delta-reallocated";
                    }

                    if (ReferenceEquals(s1.MutableList, s2.MutableList)
                        || ReferenceEquals(s1.RawArray, s2.RawArray)
                        || !s2.MutableList.SequenceEqual([1, 2])
                        || !s2.RawArray.SequenceEqual([1, 2]))
                    {
                        return "mutable-snapshot-isolation-broken";
                    }

                    var appendDelta = new AllCollectionsState
                    {
                        WorkflowId = id,
                        Revision = 4,
                        ImmList = [3, 4],
                        ImmInterface = ImmutableList.Create(3, 4),
                        ImmArray = [3, 4],
                        MutableList = [3, 4],
                        RawArray = [3, 4],
                        Sequence = Enumerable.Range(3, 2),
                    };

                    var s3 = AllCollectionsStateReducer.Reduce(s2, appendDelta);
                    var expected = new[] { 1, 2, 3, 4 };
                    if (!s3.ImmList.SequenceEqual(expected)
                        || !s3.ImmInterface.SequenceEqual(expected)
                        || !s3.ImmArray.SequenceEqual(expected)
                        || !s3.MutableList.SequenceEqual(expected)
                        || !s3.RawArray.SequenceEqual(expected)
                        || !s3.Sequence.SequenceEqual(expected))
                    {
                        return "append-order-mismatch";
                    }

                    return "ok";
                }
            }
            """;

        var assembly = CompileWithStateReducers(source);
        var harness = assembly.GetType("TestNamespace.Harness", throwOnError: true)!;
        var outcome = (string)harness.GetMethod("Exercise")!.Invoke(null, null)!;

        await Assert.That(outcome).IsEqualTo("ok");
    }

    /// <summary>
    /// Verifies dictionary merge structural sharing across empty deltas, <c>with</c>-expressions,
    /// single-key overwrites, and multi-key updates from mutable, immutable, and custom dictionary types.
    /// </summary>
    [Test]
    public async Task Reduce_MergeDictionaries_SingleMultiAndEmptyDeltas_PreservesLastWriteWins()
    {
        const string source = """
            using System.Collections;
            using System.Collections.Generic;
            using System.Collections.Immutable;
            using Strategos.Abstractions;
            using Strategos.Attributes;

            namespace TestNamespace;

            [WorkflowState]
            public sealed record DictState : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
                public int Step { get; init; }
                [Merge]
                public IReadOnlyDictionary<string, string> Metadata { get; init; } = ImmutableDictionary<string, string>.Empty;
                [Merge]
                public Dictionary<string, int> ConcreteCounts { get; init; } = [];
                [Merge]
                public IDictionary<string, int> InterfaceCounts { get; init; } = new Dictionary<string, int>();
            }

            public sealed class CustomReadOnlyDict(IReadOnlyDictionary<string, string> inner) : IReadOnlyDictionary<string, string>
            {
                public string this[string key] => inner[key];
                public IEnumerable<string> Keys => inner.Keys;
                public IEnumerable<string> Values => inner.Values;
                public int Count => inner.Count;
                public bool ContainsKey(string key) => inner.ContainsKey(key);
                public bool TryGetValue(string key, out string value) => inner.TryGetValue(key, out value!);
                public IEnumerator<KeyValuePair<string, string>> GetEnumerator() => inner.GetEnumerator();
                IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
            }

            public static class Harness
            {
                public static string Exercise()
                {
                    var id = Guid.NewGuid();
                    var s0 = new DictState
                    {
                        WorkflowId = id,
                        Step = 0,
                        Metadata = new Dictionary<string, string> { ["a"] = "1", ["b"] = "2" },
                        ConcreteCounts = new Dictionary<string, int> { ["x"] = 1 },
                        InterfaceCounts = new Dictionary<string, int> { ["x"] = 10 },
                    };

                    var s1 = DictStateReducer.Reduce(
                        s0,
                        new DictState { WorkflowId = id, Step = 1, Metadata = new Dictionary<string, string>() });
                    if (ReferenceEquals(s0.ConcreteCounts, s1.ConcreteCounts) || s1.ConcreteCounts["x"] != 1)
                    {
                        return "concrete-dict-isolation-broken";
                    }

                    var sConcreteUpdated = DictStateReducer.Reduce(
                        s1,
                        new DictState
                        {
                            WorkflowId = id,
                            Step = 1,
                            ConcreteCounts = new Dictionary<string, int> { ["x"] = 2, ["y"] = 3 },
                            InterfaceCounts = new Dictionary<string, int> { ["x"] = 20, ["z"] = 30 },
                        });
                    if (sConcreteUpdated.ConcreteCounts["x"] != 2
                        || sConcreteUpdated.ConcreteCounts["y"] != 3
                        || s1.ConcreteCounts["x"] != 1
                        || sConcreteUpdated.InterfaceCounts["x"] != 20
                        || sConcreteUpdated.InterfaceCounts["z"] != 30)
                    {
                        return "mutable-dict-merge-failed";
                    }
                    var immutableRef = s1.Metadata;
                    if (immutableRef is not ImmutableDictionary<string, string> || immutableRef.Count != 2)
                    {
                        return "not-immutable-dict";
                    }

                    var s2 = DictStateReducer.Reduce(
                        s1,
                        new DictState { WorkflowId = id, Step = 2, Metadata = ImmutableDictionary<string, string>.Empty });
                    if (!ReferenceEquals(immutableRef, s2.Metadata))
                    {
                        return "empty-delta-rebuilt";
                    }

                    var s3 = DictStateReducer.Reduce(s2, s2 with { Step = 3 });
                    if (!ReferenceEquals(immutableRef, s3.Metadata))
                    {
                        return "with-expression-rebuilt";
                    }

                    var s4 = DictStateReducer.Reduce(
                        s3,
                        new DictState
                        {
                            WorkflowId = id,
                            Step = 4,
                            Metadata = new Dictionary<string, string> { ["b"] = "2-updated" },
                        });
                    if (s4.Metadata.Count != 2 || s4.Metadata["a"] != "1" || s4.Metadata["b"] != "2-updated" || s1.Metadata["b"] != "2")
                    {
                        return "single-key-overwrite-failed";
                    }

                    var s5 = DictStateReducer.Reduce(
                        s4,
                        new DictState
                        {
                            WorkflowId = id,
                            Step = 5,
                            Metadata = ImmutableDictionary<string, string>.Empty.Add("c", "3").Add("a", "1-imm"),
                        });
                    var s6 = DictStateReducer.Reduce(
                        s5,
                        new DictState
                        {
                            WorkflowId = id,
                            Step = 6,
                            Metadata = new CustomReadOnlyDict(new Dictionary<string, string> { ["d"] = "4", ["c"] = "3-custom" }),
                        });

                    if (s6.Metadata.Count != 4
                        || s6.Metadata["a"] != "1-imm"
                        || s6.Metadata["b"] != "2-updated"
                        || s6.Metadata["c"] != "3-custom"
                        || s6.Metadata["d"] != "4")
                    {
                        return "multi-key-merge-failed";
                    }

                    return "ok";
                }
            }
            """;

        var assembly = CompileWithStateReducers(source);
        var harness = assembly.GetType("TestNamespace.Harness", throwOnError: true)!;
        var outcome = (string)harness.GetMethod("Exercise")!.Invoke(null, null)!;

        await Assert.That(outcome).IsEqualTo("ok");
    }

    /// <summary>
    /// Verifies compiled <see cref="TransitionsEmitter"/> lookup across all valid and invalid phase pairs.
    /// </summary>
    [Test]
    public async Task TransitionsEmitter_FrozenDictionaryBacking_ValidatesAllPhasePairs()
    {
        var model = new WorkflowModel(
            WorkflowName: "order-flow",
            PascalName: "OrderFlow",
            Namespace: "TestNamespace",
            StepNames: ["Validate", "Process", "Reject", "Ship"],
            StateTypeName: "OrderState",
            Branches:
            [
                new BranchModel(
                    BranchId: "order-flow-Branch0-IsValid",
                    PreviousStepName: "Validate",
                    DiscriminatorPropertyPath: "IsValid",
                    DiscriminatorTypeName: "bool",
                    IsEnumDiscriminator: false,
                    IsMethodDiscriminator: false,
                    Cases:
                    [
                        new BranchCaseModel("true", "IsValid_true", ["Process"], IsTerminal: false),
                        new BranchCaseModel("false", "IsValid_false", ["Reject"], IsTerminal: true),
                    ],
                    RejoinStepName: "Ship"),
            ]);
        var phaseSource = PhaseEnumEmitter.Emit(model);
        var transitionsSource = TransitionsEmitter.Emit(model);

        var compilation = CSharpCompilation.Create(
            assemblyName: "TransitionsRuntimeTest_" + Guid.NewGuid().ToString("N"),
            syntaxTrees:
            [
                CSharpSyntaxTree.ParseText(phaseSource),
                CSharpSyntaxTree.ParseText(transitionsSource),
            ],
            references: GeneratorTestHelper.GetCompileGraphReferences(),
            options: new CSharpCompilationOptions(
                OutputKind.DynamicallyLinkedLibrary,
                optimizationLevel: OptimizationLevel.Release));

        var assembly = EmitAssembly(compilation);
        var phaseType = assembly.GetType("TestNamespace.OrderFlowPhase", throwOnError: true)!;
        var transitionsType = assembly.GetType("TestNamespace.OrderFlowTransitions", throwOnError: true)!;
        var isValidMethod = transitionsType.GetMethod("IsValidTransition", BindingFlags.Public | BindingFlags.Static)!;
        var validField = transitionsType.GetField("ValidTransitions", BindingFlags.Public | BindingFlags.Static)!;
        var validDict = validField.GetValue(null)!;

        var allPhases = Enum.GetValues(phaseType).Cast<object>().ToArray();
        var tryGetValue = validDict.GetType().GetMethod("TryGetValue")!;

        foreach (var from in allPhases)
        {
            var args = new object?[] { from, null };
            var hasEntry = (bool)tryGetValue.Invoke(validDict, args)!;
            var targets = hasEntry && args[1] is Array targetArray
                ? targetArray.Cast<object>().ToHashSet()
                : [];

            foreach (var to in allPhases)
            {
                var actual = (bool)isValidMethod.Invoke(null, [from, to])!;
                var expected = targets.Contains(to);
                await Assert.That(actual).IsEqualTo(expected);
            }
        }
    }

    /// <summary>
    /// Verifies that generated <c>ReduceBatch</c> (<c>ReadOnlySpan</c>, array, <c>List</c>, and lazy
    /// <c>IEnumerable</c>) produces bit-for-bit equivalent state to sequential <c>Reduce</c> across
    /// all collection, dictionary, scalar, and struct state shapes.
    /// </summary>
    [Test]
    public async Task ReduceBatch_SpanAndLazyEnumerable_MatchesSequentialReduceAcrossAllShapes()
    {
        const string source = """
            using System.Collections.Generic;
            using System.Collections.Immutable;
            using System.Linq;
            using Strategos.Abstractions;
            using Strategos.Attributes;

            namespace TestNamespace;

            [WorkflowState]
            public sealed record BatchRichState : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
                public int Step { get; init; }
                public string Tag { get; init; } = string.Empty;
                [Append]
                public IReadOnlyList<string> ReadOnlyItems { get; init; } = [];
                [Append]
                public ImmutableList<int> ImmList { get; init; } = ImmutableList<int>.Empty;
                [Append]
                public IImmutableList<int> ImmInterface { get; init; } = ImmutableList<int>.Empty;
                [Append]
                public ImmutableArray<int> ImmArray { get; init; } = ImmutableArray<int>.Empty;
                [Append]
                public List<int> MutableList { get; init; } = [];
                [Append]
                public int[] RawArray { get; init; } = [];
                [Append]
                public IEnumerable<int> Sequence { get; init; } = [];
                [Merge]
                public IReadOnlyDictionary<string, int> ReadOnlyDict { get; init; } = ImmutableDictionary<string, int>.Empty;
                [Merge]
                public Dictionary<string, int> ConcreteDict { get; init; } = [];
                [Merge]
                public IDictionary<string, int> InterfaceDict { get; init; } = new Dictionary<string, int>();
            }

            [WorkflowState]
            public readonly record struct BatchValueState : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
                public int Total { get; init; }
            }

            public static class BatchHarness
            {
                public static string Exercise()
                {
                    var id = Guid.NewGuid();
                    var initial = new BatchRichState
                    {
                        WorkflowId = id,
                        Step = 0,
                        Tag = "seed",
                        ReadOnlyItems = ["seed-0", "seed-1"],
                        ImmList = [100],
                        ImmInterface = ImmutableList.Create(200),
                        ImmArray = [300],
                        MutableList = [400],
                        RawArray = [500],
                        Sequence = new[] { 600 },
                        ReadOnlyDict = ImmutableDictionary<string, int>.Empty.Add("init", 1),
                        ConcreteDict = new Dictionary<string, int> { ["init"] = 1 },
                        InterfaceDict = new Dictionary<string, int> { ["init"] = 1 },
                    };

                    if (!ReferenceEquals(BatchRichStateReducer.ReduceBatch(initial, ReadOnlySpan<BatchRichState>.Empty), initial))
                    {
                        return "empty-span-did-not-return-initial";
                    }

                    if (!ReferenceEquals(BatchRichStateReducer.ReduceBatch(initial, [initial, initial]), initial))
                    {
                        return "all-same-instance-did-not-return-initial";
                    }

                    var updates = new List<BatchRichState>(160);
                    updates.Add(initial);
                    for (var i = 1; i <= 150; i++)
                    {
                        var emptyTurn = (i % 3) == 0;
                        updates.Add(new BatchRichState
                        {
                            WorkflowId = id,
                            Step = i,
                            Tag = $"step-{i}",
                            ReadOnlyItems = emptyTurn ? [] : [$"ro-{i}", $"ro-{i}-b"],
                            ImmList = emptyTurn ? ImmutableList<int>.Empty : [i],
                            ImmInterface = emptyTurn ? ImmutableList<int>.Empty : ImmutableList.Create(i * 2),
                            ImmArray = emptyTurn ? ImmutableArray<int>.Empty : [i * 3],
                            MutableList = emptyTurn ? [] : [i * 4],
                            RawArray = emptyTurn ? [] : [i * 5],
                            Sequence = emptyTurn ? Array.Empty<int>() : YieldSingle(i * 6),
                            ReadOnlyDict = emptyTurn
                                ? ImmutableDictionary<string, int>.Empty
                                : new Dictionary<string, int> { [$"k-{i % 17}"] = i },
                            ConcreteDict = emptyTurn
                                ? []
                                : new Dictionary<string, int> { [$"c-{i % 17}"] = i * 10 },
                            InterfaceDict = emptyTurn
                                ? new Dictionary<string, int>()
                                : new Dictionary<string, int> { [$"m-{i % 17}"] = i * 20 },
                        });
                    }

                    var expected = initial;
                    foreach (var u in updates)
                    {
                        expected = BatchRichStateReducer.Reduce(expected, u);
                    }

                    var fromSpan = BatchRichStateReducer.ReduceBatch(initial, updates.ToArray().AsSpan());
                    var fromList = BatchRichStateReducer.ReduceBatch(initial, updates);
                    var fromLazy = BatchRichStateReducer.ReduceBatch(initial, YieldUpdates(updates));

                    var cmpSpan = Compare(expected, fromSpan, "span");
                    if (cmpSpan != "ok")
                    {
                        return cmpSpan;
                    }

                    var cmpList = Compare(expected, fromList, "list");
                    if (cmpList != "ok")
                    {
                        return cmpList;
                    }

                    var cmpLazy = Compare(expected, fromLazy, "lazy");
                    if (cmpLazy != "ok")
                    {
                        return cmpLazy;
                    }

                    var valInit = new BatchValueState { WorkflowId = id, Total = 5 };
                    var valSpan = BatchValueStateReducer.ReduceBatch(
                        valInit,
                        [
                            new BatchValueState { WorkflowId = id, Total = 12 },
                            new BatchValueState { WorkflowId = id, Total = 77 },
                        ]);
                    if (valSpan.Total != 77)
                    {
                        return $"value-struct-mismatch:{valSpan.Total}";
                    }

                    return "ok";
                }

                private static IEnumerable<int> YieldSingle(int value)
                {
                    yield return value;
                }

                private static IEnumerable<BatchRichState> YieldUpdates(List<BatchRichState> items)
                {
                    for (var i = 0; i < items.Count; i++)
                    {
                        yield return items[i];
                    }
                }

                private static string Compare(BatchRichState expected, BatchRichState actual, string label)
                {
                    if (expected.Step != actual.Step || expected.Tag != actual.Tag)
                    {
                        return $"{label}:scalar";
                    }

                    if (!expected.ReadOnlyItems.SequenceEqual(actual.ReadOnlyItems))
                    {
                        return $"{label}:ReadOnlyItems:{expected.ReadOnlyItems.Count}!={actual.ReadOnlyItems.Count}";
                    }

                    if (!expected.ImmList.SequenceEqual(actual.ImmList)
                        || !expected.ImmInterface.SequenceEqual(actual.ImmInterface)
                        || !expected.ImmArray.SequenceEqual(actual.ImmArray)
                        || !expected.MutableList.SequenceEqual(actual.MutableList)
                        || !expected.RawArray.SequenceEqual(actual.RawArray)
                        || !expected.Sequence.SequenceEqual(actual.Sequence))
                    {
                        return $"{label}:collections";
                    }

                    if (expected.ReadOnlyDict.Count != actual.ReadOnlyDict.Count
                        || expected.ReadOnlyDict.Any(kvp => !actual.ReadOnlyDict.TryGetValue(kvp.Key, out var v) || v != kvp.Value))
                    {
                        return $"{label}:ReadOnlyDict";
                    }

                    if (expected.ConcreteDict.Count != actual.ConcreteDict.Count
                        || expected.ConcreteDict.Any(kvp => !actual.ConcreteDict.TryGetValue(kvp.Key, out var v) || v != kvp.Value))
                    {
                        return $"{label}:ConcreteDict";
                    }

                    if (expected.InterfaceDict.Count != actual.InterfaceDict.Count
                        || expected.InterfaceDict.Any(kvp => !actual.InterfaceDict.TryGetValue(kvp.Key, out var v) || v != kvp.Value))
                    {
                        return $"{label}:InterfaceDict";
                    }

                    return "ok";
                }
            }
            """;

        var assembly = CompileWithStateReducers(source);
        var harness = assembly.GetType("TestNamespace.BatchHarness", throwOnError: true)!;
        var outcome = (string)harness.GetMethod("Exercise")!.Invoke(null, null)!;

        await Assert.That(outcome).IsEqualTo("ok");
    }

    /// <summary>
    /// Verifies that <c>ReduceWithCheckpoints</c> and <c>ReplayFromCheckpoint</c> rehydrate 1,000+ step
    /// <c>RepeatUntil</c> streams identically to full sequential replay while keeping persisted checkpoints
    /// immutable across repeated concurrent-style replays.
    /// </summary>
    [Test]
    public async Task ReduceWithCheckpoints_AndReplayFromCheckpoint_RehydratesLongStreamWithoutMutatingCheckpoint()
    {
        const string source = """
            using System.Collections.Generic;
            using System.Collections.Immutable;
            using System.Linq;
            using Strategos.Abstractions;
            using Strategos.Attributes;

            namespace TestNamespace;

            [WorkflowState]
            public sealed record LongReplayState : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
                public int Iteration { get; init; }
                [Append]
                public IReadOnlyList<string> Log { get; init; } = [];
                [Merge]
                public IReadOnlyDictionary<string, int> Counters { get; init; } = ImmutableDictionary<string, int>.Empty;
            }

            public static class CheckpointHarness
            {
                public static string Exercise()
                {
                    if (LongReplayStateReducer.DefaultSnapshotCheckpointInterval != 64
                        || LongReplayStateReducer.ShouldCheckpoint(0)
                        || LongReplayStateReducer.ShouldCheckpoint(63)
                        || !LongReplayStateReducer.ShouldCheckpoint(64)
                        || !LongReplayStateReducer.ShouldCheckpoint(128))
                    {
                        return "checkpoint-boundary-predicate-failed";
                    }

                    var id = Guid.NewGuid();
                    var initial = new LongReplayState
                    {
                        WorkflowId = id,
                        Iteration = 0,
                        Log = ["init"],
                        Counters = ImmutableDictionary<string, int>.Empty.Add("seed", 1),
                    };

                    var stream = new LongReplayState[1050];
                    var sequential = initial;
                    for (var i = 0; i < stream.Length; i++)
                    {
                        stream[i] = new LongReplayState
                        {
                            WorkflowId = id,
                            Iteration = i + 1,
                            Log = [$"step-{i}"],
                            Counters = new Dictionary<string, int>(1) { [$"bucket-{i % 29}"] = i },
                        };
                        sequential = LongReplayStateReducer.Reduce(sequential, stream[i]);
                    }

                    var (folded, checkpointIndex, checkpointState) = LongReplayStateReducer.ReduceWithCheckpoints(initial, stream, 64);
                    if (checkpointIndex != 1024)
                    {
                        return $"unexpected-checkpoint-index:{checkpointIndex}";
                    }

                    var (_, oddIndex, oddCheckpoint) = LongReplayStateReducer.ReduceWithCheckpoints(initial, stream, 50);
                    if (oddIndex != 1050 && oddIndex != 1000)
                    {
                        return $"unexpected-odd-index:{oddIndex}";
                    }

                    var (_, partialTailIndex, partialTailCheckpoint) = LongReplayStateReducer.ReduceWithCheckpoints(
                        initial,
                        stream.AsSpan(0, 1035),
                        50);
                    var replayA = LongReplayStateReducer.ReplayFromCheckpoint(partialTailCheckpoint, partialTailIndex, stream.AsSpan(0, 1035));
                    var replayB = LongReplayStateReducer.ReplayFromCheckpoint(partialTailCheckpoint, partialTailIndex, stream.AsSpan(0, 1035));
                    if (partialTailCheckpoint.Log.Count != 1 + partialTailIndex
                        || !replayA.Log.SequenceEqual(replayB.Log))
                    {
                        return "partial-tail-checkpoint-mutated";
                    }

                    var rehydrated = LongReplayStateReducer.ReplayFromCheckpoint(checkpointState, checkpointIndex, stream);
                    if (rehydrated.Iteration != sequential.Iteration
                        || !rehydrated.Log.SequenceEqual(sequential.Log)
                        || ! folded.Log.SequenceEqual(sequential.Log)
                        || rehydrated.Counters.Count != sequential.Counters.Count
                        || rehydrated.Counters.Any(kvp => sequential.Counters[kvp.Key] != kvp.Value))
                    {
                        return "rehydrated-mismatch";
                    }

                    return "ok";
                }
            }
            """;

        var assembly = CompileWithStateReducers(source);
        var harness = assembly.GetType("TestNamespace.CheckpointHarness", throwOnError: true)!;
        var outcome = (string)harness.GetMethod("Exercise")!.Invoke(null, null)!;

        await Assert.That(outcome).IsEqualTo("ok");
    }

    /// <summary>
    /// Verifies that <c>ReduceBatch</c> matches sequential <c>Reduce</c> on non-default dictionary
    /// key comparers (<see cref="StringComparer.OrdinalIgnoreCase"/>), <c>IDictionary&lt;TKey, TValue&gt;</c>
    /// immutability and custom non-read-only dictionary implementations, empty-seed <c>IReadOnlyDictionary</c>
    /// comparer adoption, and zero-property span null validation.
    /// </summary>
    [Test]
    public async Task ReduceBatch_CustomComparersMutableInterfaceAndZeroPropertyNullGuard_MatchesSequentialReduce()
    {
        const string source = """
            using System.Collections;
            using System.Collections.Generic;
            using System.Collections.Immutable;
            using System.Linq;
            using Strategos.Abstractions;
            using Strategos.Attributes;

            namespace TestNamespace;

            [WorkflowState]
            public sealed record ComparerMergeState : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
                [Merge]
                public IDictionary<string, int> MutableIface { get; init; } = ImmutableDictionary<string, int>.Empty;
                [Merge]
                public IReadOnlyDictionary<string, int> ReadOnlyIface { get; init; } = ImmutableDictionary<string, int>.Empty;
            }

            [WorkflowState]
            public sealed record ZeroPropertyMarkerState;

            public sealed class CustomMutableOnlyDict : IDictionary<string, int>
            {
                private readonly Dictionary<string, int> _inner = new(StringComparer.Ordinal);
                public int this[string key] { get => _inner[key]; set => _inner[key] = value; }
                public ICollection<string> Keys => _inner.Keys;
                public ICollection<int> Values => _inner.Values;
                public int Count => _inner.Count;
                public bool IsReadOnly => false;
                public void Add(string key, int value) => _inner.Add(key, value);
                public void Add(KeyValuePair<string, int> item) => _inner[item.Key] = item.Value;
                public void Clear() => _inner.Clear();
                public bool Contains(KeyValuePair<string, int> item) => ((ICollection<KeyValuePair<string, int>>)_inner).Contains(item);
                public bool ContainsKey(string key) => _inner.ContainsKey(key);
                public void CopyTo(KeyValuePair<string, int>[] array, int arrayIndex) => ((ICollection<KeyValuePair<string, int>>)_inner).CopyTo(array, arrayIndex);
                public IEnumerator<KeyValuePair<string, int>> GetEnumerator() => _inner.GetEnumerator();
                public bool Remove(string key) => _inner.Remove(key);
                public bool Remove(KeyValuePair<string, int> item) => ((ICollection<KeyValuePair<string, int>>)_inner).Remove(item);
                public bool TryGetValue(string key, out int value) => _inner.TryGetValue(key, out value);
                IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
            }

            public static class ComparerEquivalenceHarness
            {
                public static string Exercise()
                {
                    var id = Guid.NewGuid();
                    var initial = new ComparerMergeState
                    {
                        WorkflowId = id,
                        MutableIface = ImmutableDictionary.Create<string, int>(StringComparer.OrdinalIgnoreCase).Add("Key", 1),
                        ReadOnlyIface = ImmutableDictionary<string, int>.Empty,
                    };

                    var updates = new[]
                    {
                        new ComparerMergeState
                        {
                            WorkflowId = id,
                            MutableIface = ImmutableDictionary.Create<string, int>(StringComparer.OrdinalIgnoreCase).Add("key", 2),
                            ReadOnlyIface = ImmutableDictionary.Create<string, int>(StringComparer.OrdinalIgnoreCase).Add("Alpha", 10),
                        },
                        new ComparerMergeState
                        {
                            WorkflowId = id,
                            MutableIface = new Dictionary<string, int> { ["KEY"] = 3 },
                            ReadOnlyIface = new Dictionary<string, int> { ["alpha"] = 20 },
                        },
                        new ComparerMergeState
                        {
                            WorkflowId = id,
                            MutableIface = new Dictionary<string, int> { ["kEy"] = 4 },
                            ReadOnlyIface = new Dictionary<string, int> { ["ALPHA"] = 30 },
                        },
                    };

                    var seq = initial;
                    for (var i = 0; i < updates.Length; i++)
                    {
                        seq = ComparerMergeStateReducer.Reduce(seq, updates[i]);
                    }

                    var spanBatch = ComparerMergeStateReducer.ReduceBatch(initial, updates.AsSpan());
                    var enumBatch = ComparerMergeStateReducer.ReduceBatch(initial, updates.Where(static _ => true));

                    if (seq.MutableIface.Count != 1
                        || !seq.MutableIface.IsReadOnly
                        || spanBatch.MutableIface.Count != 1
                        || !spanBatch.MutableIface.IsReadOnly
                        || spanBatch.MutableIface["key"] != 4
                        || enumBatch.MutableIface.Count != 1
                        || !enumBatch.MutableIface.IsReadOnly
                        || enumBatch.MutableIface["KEY"] != 4)
                    {
                        return $"mutable-iface-mismatch:seq=({seq.MutableIface.Count},{seq.MutableIface.IsReadOnly}),span=({spanBatch.MutableIface.Count},{spanBatch.MutableIface.IsReadOnly})";
                    }

                    if (seq.ReadOnlyIface.Count != 1
                        || spanBatch.ReadOnlyIface.Count != 1
                        || spanBatch.ReadOnlyIface["alpha"] != 30
                        || enumBatch.ReadOnlyIface.Count != 1
                        || enumBatch.ReadOnlyIface["ALPHA"] != 30)
                    {
                        return $"readonly-iface-mismatch:seq={seq.ReadOnlyIface.Count},span={spanBatch.ReadOnlyIface.Count},enum={enumBatch.ReadOnlyIface.Count}";
                    }

                    var customSeed = new CustomMutableOnlyDict { ["a"] = 1 };
                    var customDelta = new CustomMutableOnlyDict { ["b"] = 2 };
                    var customInitial = new ComparerMergeState { WorkflowId = id, MutableIface = customSeed };
                    var customUpdates = new[]
                    {
                        new ComparerMergeState { WorkflowId = id, MutableIface = new Dictionary<string, int> { ["c"] = 3 } },
                        new ComparerMergeState { WorkflowId = id, MutableIface = customDelta },
                    };
                    var customSeq = ComparerMergeStateReducer.Reduce(
                        ComparerMergeStateReducer.Reduce(customInitial, customUpdates[0]),
                        customUpdates[1]);
                    var customBatch = ComparerMergeStateReducer.ReduceBatch(customInitial, customUpdates.AsSpan());
                    if (customBatch.MutableIface.Count != customSeq.MutableIface.Count
                        || customBatch.MutableIface.IsReadOnly != customSeq.MutableIface.IsReadOnly
                        || customBatch.MutableIface["a"] != 1
                        || customBatch.MutableIface["b"] != 2
                        || customBatch.MutableIface["c"] != 3)
                    {
                        return "custom-mutable-only-dict-mismatch";
                    }

                    var emptySeed = new ZeroPropertyMarkerState();
                    var emptyArrayWithNull = new ZeroPropertyMarkerState[] { new(), null! };
                    var threwOnSpanNull = false;
                    try
                    {
                        _ = ZeroPropertyMarkerStateReducer.ReduceBatch(emptySeed, emptyArrayWithNull.AsSpan());
                    }
                    catch (ArgumentNullException)
                    {
                        threwOnSpanNull = true;
                    }

                    return threwOnSpanNull ? "ok" : "zero-property-span-did-not-throw";
                }
            }
            """;

        var assembly = CompileWithStateReducers(source);
        var harness = assembly.GetType("TestNamespace.ComparerEquivalenceHarness", throwOnError: true)!;
        var outcome = (string)harness.GetMethod("Exercise")!.Invoke(null, null)!;

        await Assert.That(outcome).IsEqualTo("ok");
    }

    private static System.Reflection.Assembly CompileWithStateReducers(string source)
    {
        var baseCompilation = CSharpCompilation.Create(
            assemblyName: "StateReducerPerfSemantics_" + Guid.NewGuid().ToString("N"),
            syntaxTrees:
            [
                CSharpSyntaxTree.ParseText("global using System;"),
                CSharpSyntaxTree.ParseText(source),
            ],
            references: GeneratorTestHelper.GetCompileGraphReferences(),
            options: new CSharpCompilationOptions(
                OutputKind.DynamicallyLinkedLibrary,
                optimizationLevel: OptimizationLevel.Release));

        GeneratorDriver driver = CSharpGeneratorDriver.Create(new StateReducerIncrementalGenerator());
        driver.RunGeneratorsAndUpdateCompilation(baseCompilation, out var outputCompilation, out var generatorDiagnostics);

        var errors = generatorDiagnostics
            .Concat(outputCompilation.GetDiagnostics())
            .Where(static d => d.Severity == DiagnosticSeverity.Error)
            .ToArray();
        if (errors.Length > 0)
        {
            throw new InvalidOperationException(
                string.Join(" | ", errors.Select(static d => $"{d.Id}: {d.GetMessage()}")));
        }

        return EmitAssembly(outputCompilation);
    }

    private static System.Reflection.Assembly EmitAssembly(Compilation compilation)
    {
        using var peStream = new MemoryStream();
        EmitResult emitResult = compilation.Emit(peStream);
        if (!emitResult.Success)
        {
            var errors = emitResult.Diagnostics
                .Where(static d => d.Severity == DiagnosticSeverity.Error)
                .Select(static d => $"{d.Id}: {d.GetMessage()}");
            throw new InvalidOperationException("Compilation failed: " + string.Join(" | ", errors));
        }

        peStream.Position = 0;
        return System.Reflection.Assembly.Load(peStream.ToArray());
    }
}
