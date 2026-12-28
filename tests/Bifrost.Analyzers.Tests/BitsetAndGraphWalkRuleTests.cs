// =============================================================================
// <copyright file="BitsetAndGraphWalkRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Bifrost.Analyzers.Rules;
using Bifrost.Analyzers.Tests.Fixtures;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// The bitset and graph walk rule (U-21): an open-coded bit-scan loop, a worklist walk with a visited set over a
/// model type, and a recursive walk with a visited set over a model type fail outside the shared collection owners.
/// Each clause has a failing fixture with its message and line, and a legal neighbour. The fixtures named after a
/// product file are trimmed copies of the code that the plan cites for this rule.
/// </summary>
public sealed class BitsetAndGraphWalkRuleTests
{
    private const string ModelsPath = "src/Fixture.Product/Models.cs";
    private const string OwnersPath = "src/Fixture.Product/Owners.cs";
    private const string WorkflowOwner = "Bifrost.Collections.WorkflowGraphWalk";
    private const string GeneratorModelNamespace = "Bifrost.Generators.ServiceModel.";
    private const string ProductModelNamespace = "Bifrost.Services.";

    /// <summary>The model types of the fixtures: a node with edges, and a symbol interface with a derived interface.</summary>
    private const string Models = """
        namespace Fixture
        {
            using System.Collections.Generic;

            public sealed class EdgeDefinition
            {
                public string? Target { get; set; }
            }

            public sealed class NodeDefinition
            {
                public string Key { get; set; } = string.Empty;

                public List<EdgeDefinition> Edges { get; } = new();
            }

            public interface ITypeSymbol
            {
                IEnumerable<ITypeSymbol> TypeArguments { get; }
            }

            public interface INamedTypeSymbol : ITypeSymbol
            {
            }
        }
        """;

    /// <summary>
    /// The owners of the fixtures. Each holds the code that its list permits: a bit-scan loop, a worklist walk over a
    /// model type, and a recursive walk over a model type. Every fixture compiles them, so each test also proves that
    /// an owner is exempt.
    /// </summary>
    private const string Owners = """
        namespace Fixture
        {
            using System.Collections.Generic;
            using System.Diagnostics.CodeAnalysis;
            using System.Numerics;

            public static class BitMask64
            {
                public static List<int> SetBits(ulong mask)
                {
                    var bits = new List<int>();
                    while (mask != 0)
                    {
                        bits.Add(BitOperations.TrailingZeroCount(mask));
                        mask &= mask - 1;
                    }

                    return bits;
                }
            }

            public sealed class BoundedGraphWalk<T>
                where T : notnull
            {
                private readonly HashSet<T> visited = new();
                private readonly Queue<T> frontier = new();

                public static int CountReachable(NodeDefinition root, Dictionary<string, NodeDefinition> nodes)
                {
                    var seen = new HashSet<NodeDefinition>();
                    var pending = new Queue<NodeDefinition>();
                    pending.Enqueue(root);
                    while (pending.Count > 0)
                    {
                        var current = pending.Dequeue();
                        if (!seen.Add(current))
                        {
                            continue;
                        }

                        foreach (var edge in current.Edges)
                        {
                            if (edge.Target is { } target && nodes.TryGetValue(target, out var next))
                            {
                                pending.Enqueue(next);
                            }
                        }
                    }

                    return seen.Count;
                }

                public bool TryEnqueue(T node)
                {
                    if (!this.visited.Add(node))
                    {
                        return false;
                    }

                    this.frontier.Enqueue(node);
                    return true;
                }

                public bool TryDequeue([MaybeNullWhen(false)] out T node) => this.frontier.TryDequeue(out node);
            }

            public static class DirectedCycleDetector
            {
                public static bool Reaches(NodeDefinition from, string goal, Dictionary<string, NodeDefinition> nodes, HashSet<string> visited)
                {
                    if (from.Key == goal)
                    {
                        return true;
                    }

                    if (!visited.Add(from.Key))
                    {
                        return false;
                    }

                    foreach (var edge in from.Edges)
                    {
                        if (edge.Target is { } target && nodes.TryGetValue(target, out var next) && Reaches(next, goal, nodes, visited))
                        {
                            return true;
                        }
                    }

                    return false;
                }
            }
        }
        """;

    /// <summary>The node model of the product, as far as the trimmed product fixtures read it.</summary>
    private const string ProductModels = """
        namespace Bifrost.Services
        {
            using System.Collections.Immutable;

            public enum NodeKind
            {
                End,
                Step,
                Sleep,
            }

            public enum EdgeKind { Next, Success, Failure }

            public sealed record EdgeDefinition(string Label, string? Target = null, EdgeKind Kind = EdgeKind.Next);

            public sealed record NodeDefinition(string Key, NodeKind Kind, ImmutableArray<EdgeDefinition> Edges);
        }

        namespace Bifrost.Ontology.Descriptors
        {
            using System.Collections.Generic;

            public enum DerivationSourceKind
            {
                Local,
                External,
            }

            public sealed record DerivationSource(DerivationSourceKind Kind, string? PropertyName);

            public sealed record PropertyDescriptor(string Name, IReadOnlyList<DerivationSource> DerivedFrom);
        }
        """;

    private static readonly string Scope = ScopeWith("""["Fixture.BitMask64"]""", """["Fixture.BoundedGraphWalk`1", "Fixture.DirectedCycleDetector"]""");

    private static readonly string[] SharedOwnerSources =
    [
        "src/Shared/Collections/BitMask64.cs",
        "src/Shared/Collections/BoundedGraphWalk.cs",
        "src/Shared/Collections/WorkflowGraphWalk.cs",
        "src/Shared/Collections/DirectedCycleDetector.cs",
        "src/Shared/Buffers/PooledArrayLease.cs",
        "src/Shared/Buffers/PooledLeaseToken.cs",
    ];

    /// <summary>
    /// The plain loop that P10 counts: a <c>while</c> over a word that scans the lowest set bit and clears it at the
    /// end of the body.
    /// </summary>
    [Test]
    public async Task AWhileLoopThatScansAndClearsTheLowestBitFails()
    {
        const string source = """
            using System.Numerics;
            namespace Fixture;
            public static class Scanner
            {
                public static int Sum(ulong word)
                {
                    int sum = 0;
                    while (word != 0)
                    {
                        sum += BitOperations.TrailingZeroCount(word);
                        word &= word - 1;
                    }

                    return sum;
                }
            }
            """;

        var result = await RunAsync(source);

        await AssertOneAsync(
            result,
            source,
            "BitOperations.TrailingZeroCount(word)",
            "'BitOperations.TrailingZeroCount(word) with a bit clear of word in a while loop'",
            "in Scanner.Sum",
            "use BitMask64.SetBits instead");
    }

    /// <summary>Each way to remove a bit from the scanned variable makes the loop a bit-scan loop.</summary>
    /// <param name="clear">The statements that clear the bit.</param>
    [Test]
    [Arguments("x &= x - 1;")]
    [Arguments("x ^= 1UL << bit;")]
    [Arguments("x &= ~(1UL << bit);")]
    [Arguments("x = x & (x - 1);")]
    [Arguments("x = (x ^ (1UL << bit));")]
    [Arguments("x -= 1UL << bit;")]
    [Arguments("x -= x & (~x + 1);")]
    [Arguments("x = x - (1UL << bit);")]
    [Arguments("var next = x & (x - 1); x = next;")]
    [Arguments("ulong lowest = 1UL << bit; x -= lowest;")]
    [Arguments("x = System.Runtime.Intrinsics.X86.Bmi1.X64.ResetLowestSetBit(x);")]
    public async Task ABitScanLoopFailsForEachWayToClearABit(string clear)
    {
        var source = ScanLoop("BitOperations.TrailingZeroCount(x)", clear);

        var result = await RunAsync(source);

        await AssertOneAsync(result, source, "int bit = ", "with a bit clear of x in a while loop");
    }

    /// <summary>The scan is any integer bit scan: trailing or leading zero count or the binary logarithm, of any owner.</summary>
    /// <param name="scan">The scan expression.</param>
    /// <param name="named">The name that the diagnostic gives the scan.</param>
    [Test]
    [Arguments("BitOperations.TrailingZeroCount(x)", "BitOperations.TrailingZeroCount(x)")]
    [Arguments("63 - BitOperations.LeadingZeroCount(x)", "BitOperations.LeadingZeroCount(x)")]
    [Arguments("BitOperations.Log2(x)", "BitOperations.Log2(x)")]
    [Arguments("(int)ulong.TrailingZeroCount(x)", "UInt64.TrailingZeroCount(x)")]
    [Arguments("(int)System.Runtime.Intrinsics.X86.Bmi1.X64.TrailingZeroCount(x)", "X64.TrailingZeroCount(x)")]
    [Arguments("BitOperations.TrailingZeroCount((long)x)", "BitOperations.TrailingZeroCount(x)")]
    public async Task ABitScanLoopFailsForEachBitScan(string scan, string named)
    {
        var source = ScanLoop(scan, "x &= ~(1UL << bit);");

        var result = await RunAsync(source);

        await AssertOneAsync(result, source, "int bit = ", "'" + named + " with a bit clear of x");
    }

    /// <summary>
    /// The loop form does not matter: a <c>for</c> loop that clears in its incrementor, a <c>do</c> loop, an endless
    /// loop with a <c>break</c>, a field, an array element, a <c>foreach</c> in step with the bits, and a clear in an
    /// outer loop all iterate the set bits by hand. A call of another <c>Interlocked</c> method, or a
    /// compare-and-swap of another variable, does not make the loop atomic.
    /// </summary>
    /// <param name="body">The loop.</param>
    /// <param name="loop">The loop word of the diagnostic.</param>
    [Test]
    [Arguments("for (ulong bits = x; bits != 0; bits &= bits - 1) { sum += BitOperations.TrailingZeroCount(bits); }", "for")]
    [Arguments("do { sum += BitOperations.TrailingZeroCount(x); x &= x - 1; } while (x != 0);", "do")]
    [Arguments("while (true) { if (x == 0) { break; } sum += BitOperations.TrailingZeroCount(x); x &= x - 1; }", "while")]
    [Arguments("while (this.remaining != 0) { sum += BitOperations.TrailingZeroCount(this.remaining); this.remaining &= this.remaining - 1; }", "while")]
    [Arguments("for (int w = 0; w < words.Length; w++) { while (words[w] != 0) { sum += BitOperations.TrailingZeroCount(words[w]); words[w] &= words[w] - 1; } }", "while")]
    [Arguments("for (int w = 0; w < words.Length; w++) { ulong word = words[w]; while (word != 0) { sum += BitOperations.TrailingZeroCount(word); word &= word - 1; } }", "while")]
    [Arguments("foreach (var word in words) { sum += BitOperations.TrailingZeroCount(x) + (int)word; x &= x - 1; }", "foreach")]
    [Arguments("while (x != 0) { foreach (var word in words) { sum += BitOperations.TrailingZeroCount(x) + (int)word; } x &= x - 1; }", "while")]
    [Arguments("while (x != 0) { sum += BitOperations.TrailingZeroCount(x); Interlocked.Increment(ref this.hits); x &= x - 1; }", "while")]
    [Arguments("while (x != 0) { sum += BitOperations.TrailingZeroCount(x); Interlocked.CompareExchange(ref this.hits, 1, 0); x &= x - 1; }", "while")]
    [Arguments("while (x != 0) { sum += BitOperations.TrailingZeroCount(x); Action later = () => Interlocked.CompareExchange(ref x, 1, 0); x &= x - 1; }", "while")]
    [Arguments("while (remaining != 0) { sum += BitOperations.TrailingZeroCount(remaining); this.remaining &= this.remaining - 1; }", "while")]
    public async Task ABitScanLoopFailsInEachLoopForm(string body, string loop)
    {
        var source = ScannerBody(body);

        var result = await RunAsync(source);

        await AssertOneAsync(result, source, "BitOperations.TrailingZeroCount", "in a " + loop + " loop", "in Scanner.Run");
    }

    /// <summary>
    /// The neighbours stay legal: a scan with no loop or no clear, a clear with no scan, a variable that each pass
    /// declares, a shift, a clear of another variable, a floating-point logarithm, the canonical iterator, and an
    /// atomic compare-and-swap loop over the scanned variable.
    /// </summary>
    /// <param name="body">The statements.</param>
    [Test]
    [Arguments("for (int i = 0; i < words.Length; i++) { if (words[i] != 0) { return (i << 6) + BitOperations.TrailingZeroCount(words[i]); } }")]
    [Arguments("sum = x == 0 ? -1 : BitOperations.TrailingZeroCount(x);")]
    [Arguments("while (x != 0) { sum++; x &= x - 1; }")]
    [Arguments("foreach (var word in words) { ulong w = word; sum += BitOperations.TrailingZeroCount(w); w &= w - 1; sum += (int)(w & 1); }")]
    [Arguments("while (x != 0) { x >>= BitOperations.TrailingZeroCount(x); x >>= 1; sum++; }")]
    [Arguments("while (y != 0) { sum += BitOperations.TrailingZeroCount(x); y &= y - 1; }")]
    [Arguments("var other = new Scanner(); while (remaining != 0) { sum += BitOperations.TrailingZeroCount(other.remaining); remaining &= remaining - 1; }")]
    [Arguments("while (x != 0) { sum += BitOperations.TrailingZeroCount(x); Action later = () => x &= x - 1; x >>= 1; }")]
    [Arguments("while (x != 0) { sum += BitOperations.TrailingZeroCount(x); void Later() { x &= x - 1; } x >>= 1; }")]
    [Arguments("int i = 0; while (i + 1 < words.Length) { sum += BitOperations.TrailingZeroCount(words[i]); i++; words[i] &= words[i] - 1; }")]
    [Arguments("double d = x; while (d > 1) { d = double.Log2(d); sum++; }")]
    [Arguments("foreach (int bit in BitMask64.SetBits(x)) { sum += bit; }")]
    [Arguments("while (this.remaining != 0) { ulong seen = this.remaining; int bit = BitOperations.TrailingZeroCount(seen); if (Interlocked.CompareExchange(ref this.remaining, seen & (seen - 1), seen) == seen) { sum += bit; } }")]
    [Arguments("ulong observed = Volatile.Read(ref this.remaining); while (observed != 0) { int bit = BitOperations.TrailingZeroCount(observed); if (Interlocked.CompareExchange(ref this.remaining, observed & (observed - 1), observed) == observed) { return bit; } observed &= observed - 1; }")]
    public async Task ANeighbourOfABitScanLoopIsValid(string body)
    {
        var result = await RunAsync(ScannerBody(body));

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    /// <summary>
    /// P10 cites <c>LocalPool.cs</c>, <c>MoveAllTo</c>: a word loop around a bit loop whose clear is the last
    /// statement, so a <c>continue</c> above it would never end. The copy fails under the repository scope, and the
    /// form that layer 2 gave it, over the real <c>BitMask64</c>, is valid.
    /// </summary>
    [Test]
    public async Task TheLocalPoolMoveAllToLoopFailsUnderTheRepositoryScopeAndItsBitMask64FormIsValid()
    {
        const string before = """
            using System;
            using System.Numerics;
            namespace Bifrost.Execution;
            internal sealed class ConcurrentKeyQueue
            {
                private ulong[]? occupied;

                internal void MoveAllTo(ConcurrentKeyQueue target)
                {
                    var words = this.occupied ?? throw new InvalidOperationException();
                    for (int w = 0; w < words.Length; w++)
                    {
                        ulong word = words[w];
                        while (word != 0)
                        {
                            int bit = BitOperations.TrailingZeroCount(word);
                            this.MoveStripeTo((w << 6) + bit, target);
                            word &= word - 1;
                        }
                    }
                }

                private void MoveStripeTo(int stripe, ConcurrentKeyQueue target) => target.occupied = this.occupied;
            }
            """;
        const string after = """
            using System;
            using Bifrost.Collections;
            namespace Bifrost.Execution;
            internal sealed class ConcurrentKeyQueue
            {
                private ulong[]? occupied;

                internal void MoveAllTo(ConcurrentKeyQueue target)
                {
                    var words = this.occupied ?? throw new InvalidOperationException();
                    foreach (int stripe in BitMask64.SetBits(words.AsSpan()))
                    {
                        this.MoveStripeTo(stripe, target);
                    }
                }

                private void MoveStripeTo(int stripe, ConcurrentKeyQueue target) => target.occupied = this.occupied;
            }
            """;

        var bad = await RunRealAsync(before);
        var good = await RunRealAsync(after, withSharedOwners: true);

        await AssertOneAsync(
            bad,
            before,
            "BitOperations.TrailingZeroCount(word)",
            "BitOperations.TrailingZeroCount(word) with a bit clear of word in a while loop",
            "in ConcurrentKeyQueue.MoveAllTo",
            "BitMask64.SetBits");
        await Assert.That(good.CompilerErrors).IsEmpty();
        await Assert.That(good.Ids).IsEmpty();
    }

    /// <summary>
    /// P10 also counts <c>ConcurrentPriorityQueue</c>. Its occupancy routing still scans a rotated word by hand, and
    /// the counter increment of its test hook is not a compare-and-swap, so the copy fails under the repository scope.
    /// </summary>
    [Test]
    public async Task TheConcurrentPriorityQueueOccupancyRoutingFailsUnderTheRepositoryScope()
    {
        const string source = """
            using System.Numerics;
            using System.Threading;
            namespace Bifrost.Concurrency;
            internal sealed class ConcurrentPriorityQueue
            {
                private readonly ulong[] occupancy = new ulong[4];
                private long debugRoutingHitCount;

                private bool TryRouteViaOccupancy(int startStripe, out int element)
                {
                    int wordCount = this.occupancy.Length;
                    int startBit = startStripe & 63;
                    for (int word = 0; word < wordCount; word++)
                    {
                        ulong rotated = BitOperations.RotateRight(Volatile.Read(ref this.occupancy[word]), startBit);
                        int wordBase = word << 6;
                        while (rotated != 0)
                        {
                            int bit = (BitOperations.TrailingZeroCount(rotated) + startBit) & 63;
                            if (this.TryPopFrom(wordBase + bit, out element))
                            {
                                Interlocked.Increment(ref this.debugRoutingHitCount);
                                return true;
                            }

                            rotated &= rotated - 1;
                        }
                    }

                    element = 0;
                    return false;
                }

                private bool TryPopFrom(int stripe, out int element)
                {
                    element = stripe;
                    return stripe > 0;
                }
            }
            """;

        var result = await RunRealAsync(source);

        await AssertOneAsync(result, source, "BitOperations.TrailingZeroCount(rotated)", "with a bit clear of rotated in a while loop", "BitMask64.SetBitsRotated");
    }

    /// <summary>A queue or a stack of a model type with a visited set fails at the call that takes the next item.</summary>
    /// <param name="type">The worklist type.</param>
    /// <param name="add">The method that adds an item.</param>
    /// <param name="head">The loop head and the statement that takes the next item.</param>
    [Test]
    [Arguments("Queue<NodeDefinition>", "Enqueue", "while (work.Count > 0) { var current = work.Dequeue();")]
    [Arguments("Queue<NodeDefinition>", "Enqueue", "while (work.TryDequeue(out var current)) {")]
    [Arguments("Stack<NodeDefinition>", "Push", "while (work.Count > 0) { var current = work.Pop();")]
    [Arguments("Stack<NodeDefinition>", "Push", "while (work.TryPop(out var current)) {")]
    public async Task AWorklistOfAModelTypeWithAVisitedSetFails(string type, string add, string head)
    {
        var source = $$"""
            using System.Collections.Generic;
            namespace Fixture;
            public static class Walker
            {
                public static int Count(NodeDefinition root, Dictionary<string, NodeDefinition> nodes)
                {
                    var visited = new HashSet<NodeDefinition>();
                    var work = new {{type}}();
                    work.{{add}}(root);
                    {{head}}
                        if (!visited.Add(current))
                        {
                            continue;
                        }

                        foreach (var edge in current.Edges)
                        {
                            if (edge.Target is { } target && nodes.TryGetValue(target, out var next))
                            {
                                work.{{add}}(next);
                            }
                        }
                    }

                    return visited.Count;
                }
            }
            """;

        var result = await RunAsync(source);

        await AssertOneAsync(
            result,
            source,
            "while (work.",
            "'" + type + " worklist with visited set 'visited' over NodeDefinition'",
            "in Walker.Count",
            "use BoundedGraphWalk instead");
    }

    /// <summary>
    /// The model type is found through a tuple component and through an interface that it implements, so a stack of
    /// named type symbols with their depth, deduplicated by name, is a model walk.
    /// </summary>
    [Test]
    public async Task AWorklistOfTuplesOverADerivedModelInterfaceFails()
    {
        const string source = """
            using System.Collections.Generic;
            namespace Fixture;
            public static class SymbolWalker
            {
                public static int Walk(INamedTypeSymbol root)
                {
                    var seen = new HashSet<string>();
                    var pending = new Stack<(INamedTypeSymbol Symbol, int Depth)>();
                    pending.Push((root, 0));
                    var total = 0;
                    while (pending.Count > 0)
                    {
                        var (symbol, depth) = pending.Pop();
                        if (seen.Add(symbol.ToString() ?? string.Empty))
                        {
                            total += depth;
                        }
                    }

                    return total;
                }
            }
            """;

        var result = await RunAsync(source);

        await AssertOneAsync(result, source, "pending.Pop()", "Stack<(INamedTypeSymbol Symbol, int Depth)> worklist with visited set 'seen' over ITypeSymbol");
    }

    [Test]
    public async Task ReadingScalarTypeMetadataDoesNotTurnAParserOrSolverIntoATypeGraph()
    {
        var result = await RunAsync("""
            using System.Collections.Generic;
            namespace Fixture;
            public static class Parser
            {
                private static ITypeSymbol? ReadType(int token) => null;
                public static int Parse(int token, HashSet<int> resolving)
                {
                    if (!resolving.Add(token) || ReadType(token) == null) return 0;
                    return Parse(token - 1, resolving);
                }

                public static void Walk()
                {
                    var seen = new HashSet<int>();
                    var pending = new Stack<int>();
                    pending.Push(1);
                    while (pending.Count != 0)
                    {
                        var item = pending.Pop();
                        if (!seen.Add(item)) continue;
                        ITypeSymbol? type = ReadType(item);
                    }
                }
            }
            """);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Diagnostics).IsEmpty();
    }

    /// <summary>
    /// Integer and string worklists that name no model type stay free, and so does a model worklist without a visited
    /// set: a dictionary that is only written is a result, one that is only read is a lookup table, and a set that
    /// is only read is a filter.
    /// </summary>
    [Test]
    public async Task ASolverWorklistAndAWorklistWithoutAVisitedSetAreValid()
    {
        const string source = """
            using System.Collections.Generic;
            namespace Fixture;
            public static class Solver
            {
                public static int Reach(int start, int[][] adjacency)
                {
                    var seen = new HashSet<int>();
                    var queue = new Queue<int>();
                    queue.Enqueue(start);
                    while (queue.TryDequeue(out var current))
                    {
                        if (!seen.Add(current))
                        {
                            continue;
                        }

                        foreach (var next in adjacency[current])
                        {
                            queue.Enqueue(next);
                        }
                    }

                    return seen.Count;
                }

                public static int Names(string start, Dictionary<string, string[]> links)
                {
                    var seen = new HashSet<string>();
                    var order = new Dictionary<string, int>();
                    var stack = new Stack<string>();
                    stack.Push(start);
                    while (stack.Count > 0)
                    {
                        var current = stack.Pop();
                        if (!seen.Add(current) || !order.TryAdd(current, order.Count) || !links.TryGetValue(current, out var targets))
                        {
                            continue;
                        }

                        foreach (var target in targets)
                        {
                            stack.Push(target);
                        }
                    }

                    return seen.Count;
                }

                public static Dictionary<string, int> Degrees(Queue<NodeDefinition> pending, Dictionary<string, NodeDefinition> nodes, HashSet<string> blocked)
                {
                    var degrees = new Dictionary<string, int>();
                    while (pending.Count > 0)
                    {
                        var node = pending.Dequeue();
                        if (blocked.Contains(node.Key) || !nodes.TryGetValue(node.Key, out var known) || !nodes.ContainsKey(known.Key))
                        {
                            continue;
                        }

                        degrees[node.Key] = node.Edges.Count;
                    }

                    return degrees;
                }
            }
            """;

        var result = await RunAsync(source);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    /// <summary>
    /// The walk of <c>WorkflowProofModel.CollectArmNodes</c> identifies nodes by their string key, so neither the
    /// queue nor the visited set names the model. The node lookup in the same callable does, and the walk fails. The
    /// helper that only enqueues is not a walk. The same walk through the owner is valid.
    /// </summary>
    [Test]
    public async Task AStringKeyedWalkThatReadsTheModelFailsAndTheOwnerFormIsValid()
    {
        const string before = """
            using System;
            using System.Collections.Generic;
            namespace Fixture;
            public static class WorkflowProofModel
            {
                public static List<string> CollectArmNodes(IReadOnlyDictionary<string, NodeDefinition> nodes, string entryKey, string joinKey)
                {
                    var visited = new HashSet<string>(StringComparer.Ordinal);
                    var ordered = new List<string>();
                    var queue = new Queue<string>();
                    queue.Enqueue(entryKey);
                    while (queue.Count > 0)
                    {
                        var current = queue.Dequeue();
                        if (string.Equals(current, joinKey, StringComparison.Ordinal) || !visited.Add(current))
                        {
                            continue;
                        }

                        if (!nodes.TryGetValue(current, out var node))
                        {
                            continue;
                        }

                        ordered.Add(current);
                        EnqueueArmTargets(queue, node, joinKey);
                    }

                    return ordered;
                }

                private static void EnqueueArmTargets(Queue<string> queue, NodeDefinition node, string joinKey)
                {
                    foreach (var edge in node.Edges)
                    {
                        if (edge.Target is { } target && !string.Equals(target, joinKey, StringComparison.Ordinal))
                        {
                            queue.Enqueue(target);
                        }
                    }
                }
            }
            """;
        const string after = """
            using System;
            using System.Collections.Generic;
            namespace Fixture;
            public static class WorkflowProofModel
            {
                public static List<string> CollectArmNodes(IReadOnlyDictionary<string, NodeDefinition> nodes, string entryKey, string joinKey)
                {
                    var ordered = new List<string>();
                    var walk = new BoundedGraphWalk<string>();
                    walk.TryEnqueue(entryKey);
                    while (walk.TryDequeue(out var current))
                    {
                        if (!nodes.TryGetValue(current, out var node))
                        {
                            continue;
                        }

                        ordered.Add(current);
                        EnqueueArmTargets(walk, node, joinKey);
                    }

                    return ordered;
                }

                private static void EnqueueArmTargets(BoundedGraphWalk<string> walk, NodeDefinition node, string joinKey)
                {
                    foreach (var edge in node.Edges)
                    {
                        if (edge.Target is { } target && !string.Equals(target, joinKey, StringComparison.Ordinal))
                        {
                            walk.TryEnqueue(target);
                        }
                    }
                }
            }
            """;

        var bad = await RunAsync(before);
        var good = await RunAsync(after);

        await AssertOneAsync(bad, before, "queue.Dequeue()", "Queue<string> worklist with visited set 'visited' over NodeDefinition", "in WorkflowProofModel.CollectArmNodes");
        await Assert.That(good.CompilerErrors).IsEmpty();
        await Assert.That(good.Ids).IsEmpty();
    }

    /// <summary>
    /// A dictionary is a visited map when the callable tests and writes it: the in-degree table of a Kahn peel
    /// (<c>TryGetValue</c> and an indexer assignment) and an order table filled with <c>TryAdd</c>.
    /// </summary>
    /// <param name="mark">The statements that fill the dictionary.</param>
    /// <param name="type">The dictionary type.</param>
    /// <param name="model">The model type that the diagnostic names.</param>
    [Test]
    [Arguments("foreach (var node in nodes.Values) { if (!seen.TryGetValue(node.Key, out var degree)) { seen[node.Key] = degree; } }", "Dictionary<string, int>", "NodeDefinition")]
    [Arguments("foreach (var node in nodes.Values) { if (!seen.ContainsKey(node.Key)) { seen.Add(node.Key, 0); } }", "Dictionary<string, int>", "NodeDefinition")]
    [Arguments("foreach (var node in nodes.Values) { seen.TryAdd(node, seen.Count); }", "Dictionary<NodeDefinition, int>", "NodeDefinition")]
    public async Task AWorklistWithAVisitedDictionaryFails(string mark, string type, string model)
    {
        var source = $$"""
            using System.Collections.Generic;
            namespace Fixture;
            public static class Cycles
            {
                public static int Peel(Dictionary<string, NodeDefinition> nodes)
                {
                    var seen = new {{type}}();
                    {{mark}}
                    var ready = new Queue<string>(nodes.Keys);
                    var removed = 0;
                    while (ready.Count > 0)
                    {
                        removed += ready.Dequeue().Length;
                    }

                    return removed - seen.Count;
                }
            }
            """;

        var result = await RunAsync(source);

        await AssertOneAsync(result, source, "ready.Dequeue()", "Queue<string> worklist with visited set 'seen' over " + model);
    }

    /// <summary>The callable includes its local functions and lambdas: the mark in a local function pairs with the removal in the method.</summary>
    [Test]
    public async Task AVisitedSetInALocalFunctionOfTheWalkFails()
    {
        const string source = """
            using System.Collections.Generic;
            namespace Fixture;
            public static class Walker
            {
                public static int Count(string entry, Dictionary<string, NodeDefinition> nodes)
                {
                    var seen = new HashSet<string>();
                    var queue = new Queue<string>();
                    Offer(entry);
                    while (queue.TryDequeue(out var key))
                    {
                        nodes[key].Edges.ForEach(edge => Offer(edge.Target ?? key));
                    }

                    return seen.Count;

                    void Offer(string key)
                    {
                        if (seen.Add(key))
                        {
                            queue.Enqueue(key);
                        }
                    }
                }
            }
            """;

        var result = await RunAsync(source);

        await AssertOneAsync(result, source, "queue.TryDequeue", "Queue<string> worklist with visited set 'seen' over NodeDefinition");
    }

    [Test]
    public async Task AnUnrelatedSetDoesNotHideTheModelSetOfAFieldWalk()
    {
        const string source = """
            using System.Collections.Generic;
            namespace Fixture;
            public sealed class Walker
            {
                private readonly HashSet<string> audit = new();
                private readonly HashSet<NodeDefinition> seen = new();
                private readonly Queue<string> pending = new();

                public void Add(NodeDefinition node)
                {
                    this.audit.Add(node.Key);
                    if (this.seen.Add(node)) this.pending.Enqueue(node.Key);
                }

                public string Next() => this.pending.Dequeue();
            }
            """;

        var result = await RunAsync(source);
        await AssertOneAsync(result, source, "this.pending.Dequeue", "worklist with visited set 'this.seen' over NodeDefinition");
    }

    /// <summary>
    /// A walker object keeps its worklist and its visited map in fields and fills them in another method, as
    /// <c>WorkflowSignalCatalog.ReaderShape</c> does. The pair fails when one of the two is of a model type. A lane
    /// queue beside a set of lease ids is not a walk, even in a type that names a model.
    /// </summary>
    [Test]
    public async Task AFieldHeldWorklistWithAFieldHeldVisitedMapOfAModelTypeFails()
    {
        const string source = """
            using System;
            using System.Collections.Generic;
            namespace Fixture;
            public sealed class ReaderShape
            {
                private readonly Dictionary<ITypeSymbol, int> indices = new();
                private readonly Queue<ITypeSymbol> pending = new();

                public static int Digest(ITypeSymbol root)
                {
                    var graph = new ReaderShape();
                    var total = graph.Index(root);
                    while (graph.pending.TryDequeue(out var reader))
                    {
                        total += graph.WriteNode(reader);
                    }

                    return total;
                }

                private int WriteNode(ITypeSymbol reader)
                {
                    var total = 0;
                    foreach (var argument in reader.TypeArguments)
                    {
                        total += this.Index(argument);
                    }

                    return total;
                }

                private int Index(ITypeSymbol reader)
                {
                    if (this.indices.TryGetValue(reader, out int index))
                    {
                        return index;
                    }

                    index = this.indices.Count;
                    this.indices.Add(reader, index);
                    this.pending.Enqueue(reader);
                    return index;
                }
            }

            public sealed class Lanes
            {
                private readonly Queue<string> ordinary = new();
                private readonly HashSet<Guid> renewed = new();

                public string? Next() => this.ordinary.TryDequeue(out var next) ? next : null;

                public void Renew(Guid lease, NodeDefinition node)
                {
                    if (this.renewed.Add(lease))
                    {
                        this.ordinary.Enqueue(node.Key);
                    }
                }
            }
            """;

        var result = await RunAsync(source);

        await AssertOneAsync(result, source, "graph.pending.TryDequeue", "Queue<ITypeSymbol> worklist with visited set 'this.indices' over ITypeSymbol", "in ReaderShape.Digest");
    }

    /// <summary>
    /// A list is a worklist when the walk pops its last or its first item, or appends to it inside a loop over its
    /// own count. Each loop gives one diagnostic. A removal at another index, and an append to another list, are not.
    /// </summary>
    [Test]
    public async Task AListUsedAsAWorklistFailsAndOtherListUseIsValid()
    {
        const string source = """
            using System.Collections.Generic;
            namespace Fixture;
            public static class ListWalker
            {
                public static int PopLast(NodeDefinition root, Dictionary<string, NodeDefinition> nodes)
                {
                    var seen = new HashSet<string>();
                    var pending = new List<NodeDefinition> { root };
                    while (pending.Count > 0)
                    {
                        var current = pending[pending.Count - 1];
                        pending.RemoveAt(pending.Count - 1);
                        if (!seen.Add(current.Key))
                        {
                            continue;
                        }

                        foreach (var edge in current.Edges)
                        {
                            if (edge.Target is { } target && nodes.TryGetValue(target, out var next))
                            {
                                pending.Add(next);
                            }
                        }
                    }

                    return seen.Count;
                }

                public static int PopFirst(NodeDefinition root, Dictionary<string, NodeDefinition> nodes)
                {
                    var seen = new HashSet<string>();
                    var fifo = new List<NodeDefinition> { root };
                    while (fifo.Count > 0)
                    {
                        var current = fifo[0];
                        fifo.RemoveAt(0);
                        if (seen.Add(current.Key) && current.Edges.Count > 0 && nodes.TryGetValue(current.Key, out var next))
                        {
                            fifo.Add(next);
                        }
                    }

                    return seen.Count;
                }

                public static List<string> Closure(string entry, Dictionary<string, NodeDefinition> nodes)
                {
                    var seen = new HashSet<string> { entry };
                    var order = new List<string> { entry };
                    for (var i = 0; i < order.Count; i++)
                    {
                        foreach (var edge in nodes[order[i]].Edges)
                        {
                            if (edge.Target is { } target && seen.Add(target))
                            {
                                order.Add(target);
                            }
                        }

                        if (order.Count > 1000)
                        {
                            order.AddRange(seen);
                        }
                    }

                    return order;
                }

                public static void Other(List<NodeDefinition> nodes, List<string> names, HashSet<string> seen, int index)
                {
                    nodes.RemoveAt(index);
                    for (var i = 0; i < nodes.Count; i++)
                    {
                        if (seen.Add(nodes[i].Key))
                        {
                            names.Add(nodes[i].Key);
                        }
                    }
                }
            }
            """;

        var result = await RunAsync(source);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi024, BfiCatalog.Bfi024, BfiCatalog.Bfi024]);
        await Assert.That(result.Diagnostics.Select(Line).Order().ToList())
            .IsEquivalentTo([LineOf(source, "pending.RemoveAt(pending.Count - 1)"), LineOf(source, "fifo.RemoveAt(0)"), LineOf(source, "order.Add(target)")]);
        await Assert.That(Messages(result)).IsEqualTo(string.Join('\n', [
            Text("List<NodeDefinition> worklist with visited set 'seen' over NodeDefinition", "ListWalker.PopFirst"),
            Text("List<NodeDefinition> worklist with visited set 'seen' over NodeDefinition", "ListWalker.PopLast"),
            Text("List<string> worklist with visited set 'seen' over NodeDefinition", "ListWalker.Closure"),
        ]));
    }

    /// <summary>
    /// P11 cites <c>EmbeddedWorkflowKernelService.cs</c>, <c>ComputeGraphEligibility</c>: a string queue and a string
    /// visited set over the node table, with the edge loop repeated in each case. The copy fails under the repository
    /// scope, and the form that layer 4 gave it, over the real <c>BoundedGraphWalk</c>, is valid.
    /// </summary>
    [Test]
    public async Task TheKernelGraphEligibilityWalkFailsUnderTheRepositoryScopeAndItsBoundedGraphWalkFormIsValid()
    {
        const string before = """
            using System;
            using System.Collections.Generic;
            using Bifrost.Services;
            namespace Bifrost.Durable.Workflow.Kernel;
            internal sealed class EmbeddedWorkflowKernelService
            {
                private static bool ComputeGraphEligibility(string entry, IReadOnlyDictionary<string, NodeDefinition> nodes)
                {
                    var hasCompensations = false;
                    var visited = new HashSet<string>(StringComparer.Ordinal);
                    var queue = new Queue<string>();
                    queue.Enqueue(entry);
                    visited.Add(entry);

                    while (queue.TryDequeue(out string? nodeKey))
                    {
                        if (!nodes.TryGetValue(nodeKey, out var node))
                        {
                            return false;
                        }

                        switch (node.Kind)
                        {
                            case NodeKind.End:
                                break;

                            case NodeKind.Step:
                                hasCompensations = true;
                                foreach (var edge in node.Edges)
                                {
                                    if (edge?.Target is { } target && visited.Add(target))
                                    {
                                        queue.Enqueue(target);
                                    }
                                }

                                break;

                            case NodeKind.Sleep:
                                foreach (var edge in node.Edges)
                                {
                                    if (edge?.Target is { } target && visited.Add(target))
                                    {
                                        queue.Enqueue(target);
                                    }
                                }

                                break;

                            default:
                                return false;
                        }
                    }

                    return !hasCompensations;
                }
            }
            """;
        const string after = """
            using System;
            using System.Collections.Generic;
            using System.Collections.Immutable;
            using Bifrost.Collections;
            using Bifrost.Services;
            namespace Bifrost.Durable.Workflow.Kernel;
            internal sealed class EmbeddedWorkflowKernelService
            {
                private static bool ComputeGraphEligibility(string entry, IReadOnlyDictionary<string, NodeDefinition> nodes)
                {
                    using var walk = BoundedGraphWalk<string>.Create(StringComparer.Ordinal, initialCapacity: Math.Max(8, nodes.Count));
                    walk.TryEnqueue(entry);
                    while (walk.TryDequeueBfs(out string? nodeKey))
                    {
                        if (!nodes.TryGetValue(nodeKey, out var node) || node.Kind == NodeKind.End)
                        {
                            return false;
                        }

                        walk.EnqueueTargets(node.Edges.AsSpan());
                    }

                    return true;
                }
            }
            """;

        var bad = await RunRealAsync(before);
        var good = await RunRealAsync(after, withSharedOwners: true);

        await AssertOneAsync(
            bad,
            before,
            "queue.TryDequeue",
            "Queue<string> worklist with visited set 'visited' over NodeDefinition",
            "in EmbeddedWorkflowKernelService.ComputeGraphEligibility",
            "BoundedGraphWalk, WorkflowGraphWalk, or DirectedCycleDetector");
        await Assert.That(good.CompilerErrors).IsEmpty();
        await Assert.That(good.Ids).IsEmpty();
    }

    /// <summary>A method that calls itself and takes a visited set of a model type fails at the recursive call.</summary>
    [Test]
    public async Task ARecursiveMethodThatTakesAVisitedSetOfAModelTypeFails()
    {
        const string source = """
            using System.Collections.Generic;
            namespace Fixture;
            public static class Recursive
            {
                public static void Visit(NodeDefinition node, HashSet<NodeDefinition> visited, Dictionary<string, NodeDefinition> nodes)
                {
                    if (!visited.Add(node))
                    {
                        return;
                    }

                    foreach (var edge in node.Edges)
                    {
                        if (edge.Target is { } target && nodes.TryGetValue(target, out var next))
                        {
                            Visit(next, visited, nodes);
                        }
                    }
                }

                public static int Collect(ITypeSymbol type, ISet<string> names)
                {
                    var total = 1;
                    foreach (var argument in type.TypeArguments)
                    {
                        total += Recursive.Collect(argument, names);
                    }

                    return total;
                }
            }
            """;

        var result = await RunAsync(source);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi024, BfiCatalog.Bfi024]);
        await Assert.That(result.Diagnostics.Select(Line).Order().ToList())
            .IsEquivalentTo([LineOf(source, "Visit(next, visited, nodes)"), LineOf(source, "Recursive.Collect(argument, names)")]);
        await Assert.That(Messages(result)).IsEqualTo(string.Join('\n', [
            Text("recursive call of Collect with visited set 'names' over ITypeSymbol", "Recursive.Collect"),
            Text("recursive call of Visit with visited set 'visited' over NodeDefinition", "Recursive.Visit"),
        ]));
    }

    /// <summary>
    /// A recursive callable also fails when it captures its visited set (a local function, a lambda held in a
    /// variable), keeps it in a field, or keeps a memo dictionary that it tests and writes. The node identity may be
    /// a string: the model that the callable reads ties the walk to it.
    /// </summary>
    /// <param name="type">The members of the fixture type.</param>
    /// <param name="call">The recursive call.</param>
    /// <param name="symbol">The symbol text of the diagnostic.</param>
    [Test]
    [Arguments(CapturedByALocalFunction, "Visit(target);", "recursive call of Visit with visited set 'visited' over NodeDefinition")]
    [Arguments(CapturedByALambda, "visit(target);", "recursive call of visit with visited set 'seen' over NodeDefinition")]
    [Arguments(HeldInAField, "this.Collect(argument);", "recursive call of Collect with visited set 'this.seen' over ITypeSymbol")]
    [Arguments(MemoDictionary, "Depth(target, nodes, memo)", "recursive call of Depth with visited set 'memo' over NodeDefinition")]
    public async Task ARecursiveCallableThatCapturesOrKeepsAVisitedSetFails(string type, string call, string symbol)
    {
        var source = "using System;\nusing System.Collections.Generic;\nnamespace Fixture;\n" + type;

        var result = await RunAsync(source);

        await AssertOneAsync(result, source, call, symbol);
    }

    /// <summary>
    /// The neighbours stay legal: a recursion over the model with no visited set, a recursion over integers with one,
    /// two methods that call each other, a set that each call declares for itself, a dictionary that is only read, and
    /// a call of another overload.
    /// </summary>
    [Test]
    public async Task ANeighbourOfARecursiveWalkIsValid()
    {
        const string source = """
            using System;
            using System.Collections.Generic;
            namespace Fixture;
            public static class Free
            {
                public static int Depth(NodeDefinition node, Dictionary<string, NodeDefinition> nodes)
                {
                    var deepest = 0;
                    foreach (var edge in node.Edges)
                    {
                        if (edge.Target is { } target && nodes.TryGetValue(target, out var next) && nodes.ContainsKey(next.Key))
                        {
                            deepest = Math.Max(deepest, Depth(next, nodes));
                        }
                    }

                    return deepest + 1;
                }

                public static void Flood(int cell, int[][] neighbors, HashSet<int> seen)
                {
                    if (!seen.Add(cell))
                    {
                        return;
                    }

                    foreach (var next in neighbors[cell])
                    {
                        Flood(next, neighbors, seen);
                    }
                }

                public static void Even(NodeDefinition node, HashSet<string> seen, Dictionary<string, NodeDefinition> nodes)
                {
                    if (seen.Add(node.Key))
                    {
                        Odd(node, seen, nodes);
                    }
                }

                public static void Odd(NodeDefinition node, HashSet<string> seen, Dictionary<string, NodeDefinition> nodes)
                {
                    foreach (var edge in node.Edges)
                    {
                        if (edge.Target is { } target && nodes.TryGetValue(target, out var next))
                        {
                            Even(next, seen, nodes);
                        }
                    }
                }

                public static int Labels(NodeDefinition node, Dictionary<string, NodeDefinition> nodes)
                {
                    var labels = new HashSet<string>();
                    foreach (var edge in node.Edges)
                    {
                        labels.Add(edge.Target ?? string.Empty);
                    }

                    var total = labels.Count;
                    foreach (var label in labels)
                    {
                        total += nodes.TryGetValue(label, out var next) ? Labels(next, nodes) : 0;
                    }

                    return total;
                }

                public static int Size(NodeDefinition node, HashSet<string> seen) => Size(node, seen, 0);

                public static int Size(NodeDefinition node, HashSet<string> seen, int extra) => node.Edges.Count + seen.Count + extra;
            }
            """;

        var result = await RunAsync(source);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    /// <summary>
    /// P11 cites <c>OntologyGraphBuilder.cs</c>, <c>ComputeTransitiveSources</c>: a recursive walk over derivation
    /// sources that removes each property from its visited set on the way back, so a diamond is walked once for each
    /// path. The copy fails under the repository scope, and the form that layer 3 gave it, over the real
    /// <c>BoundedGraphWalk</c> with a memo, is valid.
    /// </summary>
    [Test]
    public async Task TheOntologyDerivationWalkFailsUnderTheRepositoryScopeAndItsBoundedGraphWalkFormIsValid()
    {
        const string before = """
            using System;
            using System.Collections.Generic;
            using Bifrost.Ontology.Descriptors;
            namespace Bifrost.Ontology;
            internal static class OntologyGraphBuilder
            {
                private static void ComputeTransitiveSources(
                    string propertyName,
                    Dictionary<string, PropertyDescriptor> propertyLookup,
                    HashSet<DerivationSource> transitive,
                    HashSet<string> visited)
                {
                    if (!visited.Add(propertyName))
                    {
                        throw new InvalidOperationException($"Derivation cycle detected involving property '{propertyName}'.");
                    }

                    if (!propertyLookup.TryGetValue(propertyName, out var prop))
                    {
                        return;
                    }

                    foreach (var source in prop.DerivedFrom)
                    {
                        transitive.Add(source);

                        if (source.Kind == DerivationSourceKind.Local && source.PropertyName is not null)
                        {
                            ComputeTransitiveSources(source.PropertyName, propertyLookup, transitive, visited);
                        }
                    }

                    visited.Remove(propertyName);
                }
            }
            """;
        const string after = """
            using System;
            using System.Collections.Generic;
            using Bifrost.Collections;
            using Bifrost.Ontology.Descriptors;
            namespace Bifrost.Ontology;
            internal static class OntologyGraphBuilder
            {
                private static HashSet<DerivationSource> ComputeTransitiveSources(
                    PropertyDescriptor rootProp,
                    Dictionary<string, PropertyDescriptor> propertyLookup,
                    Dictionary<string, HashSet<DerivationSource>> memo)
                {
                    if (memo.TryGetValue(rootProp.Name, out var cachedRoot))
                    {
                        return cachedRoot;
                    }

                    var transitive = new HashSet<DerivationSource>();
                    using var walk = BoundedGraphWalk<string>.Create(StringComparer.Ordinal, Math.Max(propertyLookup.Count, 4));
                    walk.MarkVisited(rootProp.Name);
                    EnqueuePropertyDerivationSources(rootProp, memo, transitive, walk);
                    while (walk.TryDequeueBfs(out var nextPropName))
                    {
                        if (!propertyLookup.TryGetValue(nextPropName, out var nextProp))
                        {
                            continue;
                        }

                        EnqueuePropertyDerivationSources(nextProp, memo, transitive, walk);
                    }

                    memo[rootProp.Name] = transitive;
                    return transitive;
                }

                private static void EnqueuePropertyDerivationSources(
                    PropertyDescriptor prop,
                    Dictionary<string, HashSet<DerivationSource>> memo,
                    HashSet<DerivationSource> transitive,
                    BoundedGraphWalk<string> walk)
                {
                    for (var i = 0; i < prop.DerivedFrom.Count; i++)
                    {
                        var source = prop.DerivedFrom[i];
                        transitive.Add(source);
                        if (source.Kind != DerivationSourceKind.Local || source.PropertyName is not { } localName)
                        {
                            continue;
                        }

                        if (memo.TryGetValue(localName, out var cachedTarget))
                        {
                            transitive.UnionWith(cachedTarget);
                            continue;
                        }

                        walk.TryEnqueue(localName);
                    }
                }
            }
            """;

        var bad = await RunRealAsync(before);
        var good = await RunRealAsync(after, withSharedOwners: true);

        await AssertOneAsync(
            bad,
            before,
            "ComputeTransitiveSources(source.PropertyName",
            "recursive call of ComputeTransitiveSources with visited set 'visited' over PropertyDescriptor",
            "in OntologyGraphBuilder.ComputeTransitiveSources",
            "BoundedGraphWalk, WorkflowGraphWalk, or DirectedCycleDetector");
        await Assert.That(good.CompilerErrors).IsEmpty();
        await Assert.That(good.Ids).IsEmpty();
    }

    /// <summary>
    /// The owners are exempt by their list alone. With empty lists the bit-scan loop, the worklist walk and the
    /// recursive walk of the fixture owners all fail, and with the two lists swapped they fail too: an owner of one
    /// clause is not an owner of the other.
    /// </summary>
    /// <param name="bitsetOwners">The <c>bitsetOwners</c> list.</param>
    /// <param name="graphWalkOwners">The <c>graphWalkOwners</c> list.</param>
    [Test]
    [Arguments("[]", "[]")]
    [Arguments("""["Fixture.BoundedGraphWalk`1", "Fixture.DirectedCycleDetector"]""", """["Fixture.BitMask64"]""")]
    public async Task AnOwnerIsExemptOnlyThroughTheListOfItsClause(string bitsetOwners, string graphWalkOwners)
    {
        var withOwners = await RunAsync("namespace Fixture;");
        var without = await AnalyzerHarness.RunAsync(Owners, ScopeWith(bitsetOwners, graphWalkOwners), others: [(ModelsPath, Models)]);

        await Assert.That(withOwners.CompilerErrors).IsEmpty();
        await Assert.That(withOwners.Ids).IsEmpty();
        await Assert.That(without.CompilerErrors).IsEmpty();
        await Assert.That(without.Diagnostics.Select(Line).Order().ToList()).IsEquivalentTo(
        [
            LineOf(Owners, "BitOperations.TrailingZeroCount(mask)"),
            LineOf(Owners, "pending.Dequeue()"),
            LineOf(Owners, "Reaches(next, goal, nodes, visited)"),
        ]);
        await Assert.That(without.Ids.Distinct().ToList()).IsEquivalentTo([BfiCatalog.Bfi024]);
    }

    /// <summary>A type nested in an owner is the owner, so the enumerators of the real <c>BitMask64</c> are covered.</summary>
    [Test]
    public async Task CodeNestedInAnOwnerIsExempt()
    {
        const string source = """
            using System.Collections.Generic;
            using System.Numerics;
            namespace Fixture;
            public sealed class BitMask64Consumer
            {
                public static int Sum(ulong mask)
                {
                    int sum = 0;
                    foreach (var bit in BitMask64.SetBits(mask))
                    {
                        sum += bit;
                    }

                    return sum;
                }
            }

            public static partial class DirectedCycleDetector
            {
                private struct Frontier
                {
                    public static int Drain(Stack<NodeDefinition> pending, HashSet<NodeDefinition> seen)
                    {
                        while (pending.TryPop(out var node))
                        {
                            seen.Add(node);
                        }

                        ulong mask = (ulong)seen.Count;
                        while (mask != 0)
                        {
                            mask &= mask - (ulong)BitOperations.TrailingZeroCount(mask) - 1;
                        }

                        return seen.Count;
                    }
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, Scope, others: [(ModelsPath, Models), (OwnersPath, Owners.Replace("public static class DirectedCycleDetector", "public static partial class DirectedCycleDetector", StringComparison.Ordinal))]);

        await AssertOneAsync(result, source, "BitOperations.TrailingZeroCount(mask)", "with a bit clear of mask in a while loop", "in Frontier.Drain");
    }

    /// <summary>A source suppression cannot turn the rule off: the pragma and the attribute are reported themselves.</summary>
    [Test]
    public async Task ASourceSuppressionOfTheRuleIsReportedAsAConfigurationError()
    {
        var source = $$"""
            using System.Numerics;
            namespace Fixture;
            [System.Diagnostics.CodeAnalysis.SuppressMessage("Bifrost.Conventions", "{{BfiCatalog.Bfi024}}:Bit scan")]
            public static class Scanner
            {
                public static int Sum(ulong word)
                {
                    int sum = 0;
            #pragma warning disable {{BfiCatalog.Bfi024}}
                    while (word != 0)
                    {
                        sum += BitOperations.TrailingZeroCount(word);
                        word &= word - 1;
                    }
            #pragma warning restore {{BfiCatalog.Bfi024}}

                    return sum;
                }
            }
            """;

        var result = await RunAsync(source);

        await Assert.That(result.CompilerErrors).IsEmpty();
        var unsuppressed = result.Diagnostics.Where(diagnostic => !diagnostic.IsSuppressed).ToList();
        await Assert.That(unsuppressed.Select(diagnostic => diagnostic.Id)).IsEquivalentTo([BfiCatalog.Bfi000, BfiCatalog.Bfi000]);
        await Assert.That(unsuppressed.Select(Message))
            .Contains(message => message.Contains("disables " + BfiCatalog.Bfi024 + " with #pragma", StringComparison.Ordinal))
            .And.Contains(message => message.Contains("suppresses " + BfiCatalog.Bfi024, StringComparison.Ordinal));
    }

    /// <summary>
    /// An active rule without model types would check nothing of clauses B and C, and an <c>owners</c> key would be
    /// read by no clause, so both are configuration errors.
    /// </summary>
    /// <param name="properties">The scope properties.</param>
    /// <param name="problem">The reported problem.</param>
    [Test]
    [Arguments("", "is active but its list 'modelTypes' names no model type")]
    [Arguments("""
        "owners": ["Fixture.BitMask64"], "lists": { "modelTypes": ["Fixture.NodeDefinition"] }
        """, "takes its owners from the lists 'bitsetOwners' and 'graphWalkOwners'")]
    [Arguments("""
        "symbols": ["System.Numerics.BitOperations.TrailingZeroCount"], "lists": { "modelTypes": ["Fixture.NodeDefinition"] }
        """, "it reads no 'owners', 'symbols' or 'restrictions'")]
    public async Task AScopeThatTheRuleCannotHonourIsAConfigurationError(string properties, string problem)
    {
        var result = await AnalyzerHarness.RunAsync("namespace Fixture;", AnalyzerHarness.Scope(BfiCatalog.Bfi024, properties));

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
        await Assert.That(Message(result.Diagnostics[0])).Contains(problem);
    }

    /// <summary>
    /// The rule is active for every project under <c>src/</c>, which is Ring 1 and holds <c>Bifrost.Contracts</c>, and
    /// for no other. A new product project fails here until the rule covers it.
    /// </summary>
    [Test]
    public async Task TheRepositoryScopeActivatesTheRuleForEveryProductProject()
    {
        var product = Directory
            .EnumerateFiles(Path.Combine(RepoRoot.Path, "src"), "*.csproj", SearchOption.AllDirectories)
            .Where(path => !path.Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar).Any(part => part is "bin" or "obj"))
            .Select(path => Path.GetFileNameWithoutExtension(path))
            .Order(StringComparer.Ordinal)
            .ToList();

        var active = Strings(RepositoryRule()["projects"]);

        await Assert.That(active).IsEquivalentTo(product);
        await Assert.That(active).Contains("Bifrost.Contracts");
    }

    /// <summary>
    /// Every owner in the repository scope has its own source file under <c>src/Shared/Collections</c>.
    /// </summary>
    [Test]
    public async Task TheRepositoryOwnersAreTheSharedCollectionTypes()
    {
        var lists = RepositoryLists();
        var bitsetOwners = Strings(lists["bitsetOwners"]);
        var graphWalkOwners = Strings(lists["graphWalkOwners"]);
        var missing = bitsetOwners.Concat(graphWalkOwners)
            .Where(owner => !File.Exists(Path.Combine(RepoRoot.Path, "src", "Shared", "Collections", owner.Split('.', '`')[2] + ".cs")))
            .ToList();

        await Assert.That(bitsetOwners).IsEquivalentTo(["Bifrost.Collections.BitMask64"]);
        await Assert.That(graphWalkOwners).IsEquivalentTo(["Bifrost.Collections.BoundedGraphWalk`1", WorkflowOwner, "Bifrost.Collections.DirectedCycleDetector"]);
        await Assert.That(missing).IsEmpty();
        await Assert.That(BitsetAndGraphWalkRule.ListNames).IsEquivalentTo(lists.Select(list => list.Key).ToList());
    }

    /// <summary>
    /// A model type that no assembly declares would match nothing and say nothing. Each type of the repository scope
    /// resolves in the test host, and each generator twin of a service model type has its product type in the list,
    /// because the two come from one source file.
    /// </summary>
    [Test]
    public async Task EveryRepositoryModelTypeIsDeclared()
    {
        var models = Strings(RepositoryLists()["modelTypes"]);
        var host = CSharpCompilation.Create(
            "ModelProbe",
            references: (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") as string ?? string.Empty)
                .Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries)
                .Select(path => MetadataReference.CreateFromFile(path)));
        var twins = models.Where(model => model.StartsWith(GeneratorModelNamespace, StringComparison.Ordinal)).ToList();
        var ontology = Directory.EnumerateFiles(Path.Combine(RepoRoot.Path, "src", "Bifrost.Ontology"), "*.cs", SearchOption.AllDirectories)
            .Where(path => !path.Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar).Any(part => part is "bin" or "obj"))
            .Select(File.ReadAllText)
            .ToList();

        var undeclared = models
            .Except(twins)
            .Where(model => host.GetTypesByMetadataName(model).IsEmpty && !ontology.Any(text => Declares(text, model)))
            .ToList();
        var unpaired = twins.Where(twin => !models.Contains(ProductModelNamespace + twin[GeneratorModelNamespace.Length..])).ToList();

        await Assert.That(undeclared).IsEmpty();
        await Assert.That(unpaired).IsEmpty();
        await Assert.That(models).Contains("Microsoft.CodeAnalysis.ITypeSymbol").And.Contains("System.Text.Json.Serialization.Metadata.JsonTypeInfo");
    }

    /// <summary>
    /// The real owners hold no finding under the repository scope, and none even with the owner lists emptied: their
    /// iterators take one bit in each call and their frontier is a pooled array, so the exemption is a margin and not
    /// a need.
    /// </summary>
    /// <param name="keepOwners">Whether the owner lists of the repository scope stay.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task TheSharedCollectionOwnersHoldNoFinding(bool keepOwners)
    {
        var result = await RunRealAsync("namespace Probe;", withSharedOwners: true, keepOwners: keepOwners);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    private const string CapturedByALocalFunction = """
        public static class Reach
        {
            public static HashSet<string> From(string entry, Dictionary<string, NodeDefinition> nodes)
            {
                var visited = new HashSet<string>();
                Visit(entry);
                return visited;

                void Visit(string key)
                {
                    if (!visited.Add(key) || !nodes.TryGetValue(key, out var node))
                    {
                        return;
                    }

                    foreach (var edge in node.Edges)
                    {
                        if (edge.Target is { } target)
                        {
                            Visit(target);
                        }
                    }
                }
            }
        }
        """;

    private const string CapturedByALambda = """
        public static class Reach
        {
            public static int From(string entry, Dictionary<string, NodeDefinition> nodes)
            {
                var seen = new HashSet<string>();
                Action<string> visit = static _ => { };
                visit = key =>
                {
                    if (!seen.Add(key))
                    {
                        return;
                    }

                    foreach (var edge in nodes[key].Edges)
                    {
                        if (edge.Target is { } target)
                        {
                            visit(target);
                        }
                    }
                };
                visit(entry);
                return seen.Count;
            }
        }
        """;

    private const string HeldInAField = """
        public sealed class TypeCollector
        {
            private readonly HashSet<ITypeSymbol> seen = new();

            public void Collect(ITypeSymbol type)
            {
                if (!this.seen.Add(type))
                {
                    return;
                }

                foreach (var argument in type.TypeArguments)
                {
                    this.Collect(argument);
                }
            }
        }
        """;

    private const string MemoDictionary = """
        public static class Depths
        {
            public static int Depth(string key, Dictionary<string, NodeDefinition> nodes, Dictionary<string, int> memo)
            {
                if (memo.TryGetValue(key, out var known))
                {
                    return known;
                }

                var deepest = 0;
                foreach (var edge in nodes[key].Edges)
                {
                    if (edge.Target is { } target)
                    {
                        deepest = Math.Max(deepest, Depth(target, nodes, memo));
                    }
                }

                memo[key] = deepest + 1;
                return deepest + 1;
            }
        }
        """;

    private static string ScopeWith(string bitsetOwners, string graphWalkOwners) => AnalyzerHarness.Scope(BfiCatalog.Bfi024, $$"""
        "lists": {
          "bitsetOwners": {{bitsetOwners}},
          "graphWalkOwners": {{graphWalkOwners}},
          "modelTypes": ["Fixture.NodeDefinition", "Fixture.ITypeSymbol"]
        },
        "settings": { "bitsetEntryPoint": "BitMask64.SetBits", "graphWalkEntryPoint": "BoundedGraphWalk" }
        """);

    private static string ScanLoop(string scan, string clear) => $$"""
        using System.Numerics;
        namespace Fixture;
        public static class Scanner
        {
            public static int Sum(ulong x)
            {
                int sum = 0;
                while (x != 0)
                {
                    int bit = {{scan}};
                    sum += bit;
                    {{clear}}
                }

                return sum;
            }
        }
        """;

    private static string ScannerBody(string body) => $$"""
        using System;
        using System.Numerics;
        using System.Threading;
        namespace Fixture;
        public sealed class Scanner
        {
            private ulong remaining;
            private long hits;

            public int Run(ulong x, ulong y, ulong[] words)
            {
                int sum = (int)this.hits;
                {{body}}
                return sum + (int)(x + y + this.remaining) + words.Length;
            }
        }
        """;

    private static Task<FixtureResult> RunAsync(string source) =>
        AnalyzerHarness.RunAsync(source, Scope, others: [(ModelsPath, Models), (OwnersPath, Owners)]);

    /// <summary>
    /// Compiles a fixture under the block of the rule in the repository scope file, with only the project changed to
    /// the fixture assembly, and under the real exception list. The model types of the product are fixture
    /// declarations with the real names, because the rule matches a model type by its name.
    /// </summary>
    private static Task<FixtureResult> RunRealAsync(string source, bool withSharedOwners = false, bool keepOwners = true)
    {
        var entry = (JsonObject)RepositoryRule().DeepClone();
        entry["projects"] = new JsonArray(AnalyzerHarness.Project);
        if (!keepOwners)
        {
            var lists = entry["lists"]?.AsObject() ?? throw new InvalidOperationException("The block has no lists.");
            lists["bitsetOwners"] = new JsonArray();
            lists["graphWalkOwners"] = new JsonArray();
        }

        var others = new List<(string Path, string Text)> { ("src/Bifrost/Services/Models.cs", ProductModels) };
        if (withSharedOwners)
        {
            others.AddRange(SharedOwnerSources.Select(path => (path, File.ReadAllText(RepoRoot.File(path)))));
        }

        return AnalyzerHarness.RunAsync(
            source,
            new JsonObject { ["rules"] = new JsonObject { [BfiCatalog.Bfi024] = entry } }.ToJsonString(),
            exceptions: File.ReadAllText(RepoRoot.File(Bifrost.Analyzers.Configuration.ExceptionFile.RelativePath)),
            sourcePath: "src/Bifrost/Probe.cs",
            markers: withSharedOwners,
            others: others);
    }

    private static JsonObject RepositoryRule() =>
        JsonNode.Parse(RepositoryScope.Text)?["rules"]?[BfiCatalog.Bfi024]?.AsObject()
            ?? throw new InvalidOperationException("The repository scope file has no block for " + BfiCatalog.Bfi024 + ".");

    private static JsonObject RepositoryLists() =>
        RepositoryRule()["lists"]?.AsObject() ?? throw new InvalidOperationException("The block of " + BfiCatalog.Bfi024 + " has no lists.");

    private static List<string> Strings(JsonNode? array) =>
        (array?.AsArray() ?? throw new InvalidOperationException("The scope value is not an array."))
            .Select(item => item?.GetValue<string>() ?? throw new InvalidOperationException("The scope array holds a null."))
            .ToList();

    private static bool Declares(string text, string model)
    {
        var split = model.LastIndexOf('.');
        return text.Contains("namespace " + model[..split], StringComparison.Ordinal)
            && Regex.IsMatch(text, @"\b(class|record|interface|struct)\s+" + Regex.Escape(model[(split + 1)..]) + @"\b");
    }

    private static async Task AssertOneAsync(FixtureResult result, string source, string marker, params string[] fragments)
    {
        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi024]);
        await Assert.That(Line(result.Diagnostics[0])).IsEqualTo(LineOf(source, marker));
        var message = Message(result.Diagnostics[0]);
        foreach (var fragment in fragments)
        {
            await Assert.That(message).Contains(fragment);
        }
    }

    private static string Text(string symbol, string place) =>
        "'" + symbol + "' is an open-coded bitset loop or graph walk in " + place + "; use BoundedGraphWalk instead (U-21)";

    /// <summary>The messages of a result in ordinal order, one on each line.</summary>
    private static string Messages(FixtureResult result) =>
        string.Join('\n', result.Diagnostics.Select(Message).Order(StringComparer.Ordinal));

    private static string Message(Diagnostic diagnostic) => diagnostic.GetMessage(CultureInfo.InvariantCulture);

    private static int Line(Diagnostic diagnostic) => diagnostic.Location.GetLineSpan().StartLinePosition.Line + 1;

    /// <summary>Finds the one line of a fixture that holds a marker, counted from 1.</summary>
    private static int LineOf(string source, string marker)
    {
        var lines = source.Split('\n');
        var matches = Enumerable.Range(0, lines.Length).Where(index => lines[index].Contains(marker, StringComparison.Ordinal)).ToList();
        return matches.Count == 1
            ? matches[0] + 1
            : throw new InvalidOperationException("The marker '" + marker + "' is on " + matches.Count + " lines of the fixture.");
    }
}
