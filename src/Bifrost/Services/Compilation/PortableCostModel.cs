// =============================================================================
// <copyright file="PortableCostModel.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;
#if BIFROST_ANALYZER
using Bifrost.Generators.ServiceModel;
#else
using Bifrost.Services;
#endif

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel.Compilation;
#else
namespace Bifrost.Services.Compilation;
#endif

/// <summary>The evaluation limits of a format 4 program (DR-4). Publication and the evaluator use the same values.</summary>
internal static class PortableLimits
{
    /// <summary>The most expression nodes that one transition evaluates, with one node for each visit of the walk.</summary>
    internal const long MaximumNodes = 16_384;

    /// <summary>The most bytes that the evaluator writes in one transition.</summary>
    internal const long MaximumBytes = 4L * 1024 * 1024;

    /// <summary>The deepest nesting of an expression, and the longest path of member names.</summary>
    internal const int MaximumDepth = 32;

    /// <summary>The largest state, signal payload, job result or other application input, in UTF-8 bytes.</summary>
    internal const long MaximumInputBytes = 256 * 1024;

    /// <summary>The most arms of one fork.</summary>
    internal const int MaximumForkArms = 32;

    /// <summary>The most pure paths that the expired-dispatch fold joins in one transition.</summary>
    internal const int MaximumFoldHops = 64;

    /// <summary>The most nodes that one call of the walk visits before the state is written.</summary>
    internal const int SegmentNodes = 256;

    /// <summary>The most changed members that the evaluator holds before it writes the state into its work buffer.</summary>
    internal const int OverlayEntries = 64;

    /// <summary>The bytes that the host adds around an application input, such as the members of a child completion.</summary>
    internal const long InputEnvelopeBytes = 1024;
}

/// <summary>The worst case of one transition: the expression nodes that it evaluates and the bytes that it writes.</summary>
/// <param name="nodes">The nodes: the size of each evaluated program, and one for each visit of the walk.</param>
/// <param name="bytes">The bytes that the evaluator writes, for application inputs at their limit.</param>
internal readonly struct PortableHopBound(long nodes, long bytes)
{
    /// <summary>Gets the worst-case number of nodes.</summary>
    public long Nodes { get; } = nodes;

    /// <summary>Gets the worst-case number of bytes.</summary>
    public long Bytes { get; } = bytes;

    /// <summary>Gets a value that tells whether the transition fits the limits of <see cref="PortableLimits"/>.</summary>
    public bool Fits => this.Nodes <= PortableLimits.MaximumNodes && this.Bytes <= PortableLimits.MaximumBytes;

    /// <inheritdoc />
    public override string ToString() => string.Format(CultureInfo.InvariantCulture, "{0} nodes, {1} bytes", this.Nodes, this.Bytes);
}

/// <summary>The worst cases of the transitions of one workflow, by the place where a transition starts.</summary>
internal sealed class PortableWorkflowCost
{
    private readonly Dictionary<string, PortableHopBound> hops;

    internal PortableWorkflowCost(PortableHopBound entry, Dictionary<string, PortableHopBound> hops)
    {
        this.Entry = entry;
        this.hops = hops;
    }

    /// <summary>Gets the worst case of the transition that starts a run: the walk from the entry node.</summary>
    public PortableHopBound Entry { get; }

    /// <summary>Gives the worst case of the transition that leaves a node by one route.</summary>
    /// <param name="node">The key of the node that the run leaves.</param>
    /// <param name="kind">The kind of the route.</param>
    /// <returns>The worst case: the fold of a child or join, the reducer of the route, the walk, and the preparation at the next node.</returns>
    public PortableHopBound Hop(string node, EdgeKind kind) =>
        this.hops.TryGetValue(HopKey(node, kind), out var bound)
            ? bound
            : throw new KeyNotFoundException($"The node '{node}' has no route of kind {kind}.");

    internal static string HopKey(string node, EdgeKind kind) => node + "\u0001" + kind.ToString();
}

/// <summary>
/// The static cost model of format 4 (DR-4). Publication computes the worst case of each pure path and refuses a program
/// over the limits with <c>BF131</c>.
/// </summary>
/// <remarks>
/// <para>
/// A transition starts at the entry of a run or at a route of a node that waits. It evaluates the fold of a child or a
/// join, the reducer of the route, each step and guard of the walk, and the functions that prepare the node where the
/// walk stops. A loop of pure nodes runs at most its maximum of iterations, and the model assumes that it starts at zero.
/// </para>
/// <para>
/// The node count of a program is the number of operations that the evaluator compiles from it, so the count is exact.
/// The byte count is an upper bound of what the evaluator writes into its work buffer and of the strings that it joins.
/// Each bound is linear in the size of the state when the transition starts, and each application input is at most
/// <see cref="PortableLimits.MaximumInputBytes"/>. The bound includes the copies of the state that the evaluator makes
/// at the end of each segment of the walk, when its list of changed members is full, when an assignment sets a member
/// inside a changed member, and when an expression reads an object above a changed member.
/// </para>
/// <para>
/// The expired-dispatch fold joins at most <see cref="PortableLimits.MaximumFoldHops"/> transitions. It checks the bound of
/// the next transition against the budget that is left before it starts it, so the fold never fails on a limit.
/// </para>
/// </remarks>
internal static class PortableCostModel
{
    private const string LimitFault = "BF131";

    /// <summary>The deepest recursion of the path analysis. A deeper path is refused as too long to bound.</summary>
    private const int MaximumAnalysisDepth = 4096;

    private static readonly Form Input = Form.Constant(PortableLimits.MaximumInputBytes + PortableLimits.InputEnvelopeBytes);

    /// <summary>Checks every transition of a format 4 program against the limits.</summary>
    /// <param name="graph">The program, as the reader built it.</param>
    /// <returns>The first transition over a limit as <c>BF131</c>, or null.</returns>
    internal static CompilerDiagnostic? Check(ServiceDefinition graph)
    {
        var schemas = Schemas(graph);
        for (var p = 0; p < graph.Pools.Length; p++)
        {
            var pool = graph.Pools[p];
            if ((Standalone(pool.Tenant, schemas) ?? Standalone(pool.FairnessKey, schemas)) is { } fault)
            {
                return fault;
            }
        }

        foreach (var schedule in graph.Schedules)
        {
            if (Standalone(schedule.Input, schemas) is { } fault)
            {
                return fault;
            }
        }

        for (var w = 0; w < graph.Workflows.Length; w++)
        {
            var at = "/workflows/" + Index(w);
            var workflow = graph.Workflows[w];
            if ((Arms(workflow, at) ?? Compensations(workflow, schemas) ?? Migrations(workflow, at)) is { } fault)
            {
                return fault;
            }

            _ = Analyze(workflow, schemas, out var over);
            if (over is not null)
            {
                return Fault(over.Value.Node < 0 ? at + "/entry" : at + "/steps/" + Index(over.Value.Node), over.Value.Bound);
            }
        }

        return null;
    }

    /// <summary>Computes the worst case of each transition of a workflow.</summary>
    /// <param name="graph">The program, as the reader built it.</param>
    /// <param name="workflow">A workflow of the program.</param>
    /// <returns>The worst cases.</returns>
    internal static PortableWorkflowCost Analyze(ServiceDefinition graph, WorkflowDefinition workflow) => Analyze(workflow, Schemas(graph), out _);

    /// <summary>Gives the size in operations that the evaluator compiles from an expression.</summary>
    /// <param name="expression">The canonical text of the expression.</param>
    /// <param name="state">True for a position that gives the next state from the state.</param>
    /// <returns>The number of operations.</returns>
    internal static long Operations(string expression, bool state)
    {
        using var document = JsonDocument.Parse(expression);
        return state && IsStateForm(document.RootElement) ? StateOps(document.RootElement) : Ops(document.RootElement);
    }

    private static string EncodePath(string[] segments)
    {
        if (segments.Length == 0)
        {
            return string.Empty;
        }

        var builder = new System.Text.StringBuilder();
        for (var i = 0; i < segments.Length; i++)
        {
            var segment = segments[i];
            builder.Append(segment.Length.ToString(CultureInfo.InvariantCulture))
                .Append(':')
                .Append(segment)
                .Append(';');
        }

        return builder.ToString();
    }

    private static string Index(int value) => value.ToString(CultureInfo.InvariantCulture);

    private static CompilerDiagnostic Fault(string pointer, PortableHopBound bound) =>
        new(LimitFault, pointer, $"A transition from here can evaluate {bound}, over the limit of {PortableLimits.MaximumNodes} nodes and {PortableLimits.MaximumBytes} bytes.")
        {
            Source = new(null, null, null, pointer),
        };

    private static string Pointer(BindingReference binding) =>
        binding.Id.StartsWith(PortableServiceReader.ExpressionIdPrefix, StringComparison.Ordinal)
            ? binding.Id.Substring(PortableServiceReader.ExpressionIdPrefix.Length).Replace('.', '/')
            : binding.Id;

    /// <summary>Checks a program that runs on its own, such as a pool selector or a schedule input.</summary>
    private static CompilerDiagnostic? Standalone(BindingReference? binding, Dictionary<string, ShapeNode> schemas, bool state = false)
    {
        if (binding?.Expression is null)
        {
            return null;
        }

        var cost = Program(binding.Expression, state, evaluated: true, [], Input, Typed.For(binding, schemas));
        var bound = HopBound(cost);
        return bound.Fits ? null : Fault(Pointer(binding), bound);
    }

    private static CompilerDiagnostic? Arms(WorkflowDefinition workflow, string at)
    {
        for (var n = 0; n < workflow.Nodes.Length; n++)
        {
            var node = workflow.Nodes[n];
            if (node.Kind == NodeKind.Fork && node.Edges.Length > PortableLimits.MaximumForkArms)
            {
                return new(LimitFault, at + "/steps/" + Index(n), $"A fork has more than {PortableLimits.MaximumForkArms} arms.")
                {
                    Source = new(null, null, null, at + "/steps/" + Index(n)),
                };
            }
        }

        return null;
    }

    private static CompilerDiagnostic? Compensations(WorkflowDefinition workflow, Dictionary<string, ShapeNode> schemas)
    {
        foreach (var node in workflow.Nodes)
        {
            if (node.Compensation is not { } compensation)
            {
                continue;
            }

            if (Standalone(compensation.Function, schemas, state: true) is { } fault)
            {
                return fault;
            }

            if (compensation.Dispatch is { } dispatch
                && (Standalone(dispatch.Request, schemas) ?? Standalone(dispatch.Operation, schemas) ?? Standalone(dispatch.Deadline, schemas)
                    ?? Standalone(dispatch.OnSuccess, schemas, state: true)) is { } dispatchFault)
            {
                return dispatchFault;
            }
        }

        return null;
    }

    private static CompilerDiagnostic? Migrations(WorkflowDefinition workflow, string at)
    {
        var migrations = workflow.Migrations.IsDefault ? [] : workflow.Migrations;
        for (var m = 0; m < migrations.Length; m++)
        {
            var cost = Program(migrations[m].State, state: false, evaluated: true, [], Input, null);
            var bound = HopBound(cost);
            if (!bound.Fits)
            {
                return Fault(at + "/migrations/" + Index(m) + "/state", bound);
            }
        }

        return null;
    }

    /// <summary>Gives the worst case of a path that starts with an application state at its limit.</summary>
    /// <param name="cost">The path.</param>
    /// <param name="scalars">
    /// The most that the members of fixed size that some program sets in place can add to the state: the size of each,
    /// once. A program that sets such a member adds nothing more, because the member keeps its fixed size.
    /// </param>
    /// <param name="flushes">
    /// True when programs set 64 or more distinct paths in place, so the list of changed members can fill and the
    /// evaluator writes the state once for each 64 assignments.
    /// </param>
    private static PortableHopBound HopBound(PathCost cost, long scalars = 0, bool flushes = true)
    {
        var state = Saturate.Add(Input.B, scalars);
        var largest = cost.Largest.At(state);
        var copies = Saturate.Add(
            Saturate.Add(cost.Visits / PortableLimits.SegmentNodes, 1),
            flushes ? cost.Assignments / PortableLimits.OverlayEntries : 0);
        return new PortableHopBound(cost.Nodes, Saturate.Add(cost.Written.At(state), Saturate.Multiply(copies, largest)));
    }

    private static Dictionary<string, ShapeNode> Schemas(ServiceDefinition graph)
    {
        var schemas = new Dictionary<string, ShapeNode>(StringComparer.Ordinal);
        foreach (var schema in graph.Schemas.IsDefault ? [] : graph.Schemas)
        {
            if (schemas.ContainsKey(schema.Id))
            {
                continue;
            }

            using var shape = JsonDocument.Parse(schema.Shape);
            schemas.Add(schema.Id, ShapeNode.Read(shape.RootElement));
        }

        return schemas;
    }

    private static PortableWorkflowCost Analyze(WorkflowDefinition workflow, Dictionary<string, ShapeNode> schemas, out (int Node, PortableHopBound Bound)? over)
    {
        over = null;
        var walk = new WalkAnalysis(workflow, schemas);
        PortableHopBound entry;
        try
        {
            entry = walk.Entry();
        }
        catch (OverLimitException)
        {
            entry = new PortableHopBound(long.MaxValue, long.MaxValue);
        }

        if (!entry.Fits)
        {
            over = (-1, entry);
        }

        var hops = new Dictionary<string, PortableHopBound>(StringComparer.Ordinal);
        for (var n = 0; n < workflow.Nodes.Length; n++)
        {
            var node = workflow.Nodes[n];
            if (WalkAnalysis.IsPure(node))
            {
                continue;
            }

            foreach (var edge in node.Edges)
            {
                RecordNodeEdgeHop(walk, n, node.Key, edge, hops, ref over);
            }
        }

        return new PortableWorkflowCost(entry, hops);
    }

    private static void RecordNodeEdgeHop(
        WalkAnalysis walk,
        int nodeIndex,
        string nodeKey,
        EdgeDefinition edge,
        Dictionary<string, PortableHopBound> hops,
        ref (int Node, PortableHopBound Bound)? over)
    {
        PortableHopBound bound;
        try
        {
            bound = walk.Hop(nodeIndex, edge);
        }
        catch (OverLimitException)
        {
            bound = new PortableHopBound(long.MaxValue, long.MaxValue);
        }

        var key = PortableWorkflowCost.HopKey(nodeKey, edge.Kind);
        hops[key] = hops.TryGetValue(key, out var known)
            ? new PortableHopBound(Math.Max(known.Nodes, bound.Nodes), Math.Max(known.Bytes, bound.Bytes))
            : bound;
        if (!bound.Fits && over is null)
        {
            over = (nodeIndex, bound);
        }
    }

    private static bool IsWholeState(JsonElement expression) =>
        expression.GetProperty("kind").GetString() == "field"
        && expression.GetProperty("path").GetArrayLength() == 0
        && expression.GetProperty("input").GetString() == "state";

    /// <summary>Tells whether the evaluator changes the state in place for an expression, as its compiler decides.</summary>
    private static bool IsStateForm(JsonElement expression) => expression.GetProperty("kind").GetString() switch
    {
        "field" => IsWholeState(expression),
        "update" => IsWholeState(expression.GetProperty("target")),
        "if" => IsStateForm(expression.GetProperty("then")) && IsStateForm(expression.GetProperty("else")),
        _ => false,
    };

    /// <summary>Counts the operations of an expression that leaves one value.</summary>
    private static long Ops(JsonElement expression)
    {
        switch (expression.GetProperty("kind").GetString())
        {
            case "literal" or "field":
                return 1;
            case "unary" or "member":
                return 1 + Ops(expression.GetProperty("operand"));
            case "binary":
                return 1 + Ops(expression.GetProperty("left")) + Ops(expression.GetProperty("right"));
            case "all" or "any":
                long operands = 0;
                var count = 0;
                foreach (var operand in expression.GetProperty("operands").EnumerateArray())
                {
                    operands += Ops(operand);
                    count++;
                }

                return operands + count;
            case "if":
                return 2 + Ops(expression.GetProperty("condition")) + Ops(expression.GetProperty("then")) + Ops(expression.GetProperty("else"));
            case "object":
                long members = 1;
                foreach (var member in expression.GetProperty("members").EnumerateObject())
                {
                    members += Ops(member.Value);
                }

                return members;
            case "array":
                return 1 + Sum(expression.GetProperty("items"));
            case "text":
                return 1 + Sum(expression.GetProperty("parts"));
            default:
                long values = 1 + Ops(expression.GetProperty("target"));
                foreach (var assignment in expression.GetProperty("set").EnumerateArray())
                {
                    values += Ops(assignment.GetProperty("value"));
                }

                return values;
        }
    }

    private static long Sum(JsonElement items)
    {
        long total = 0;
        foreach (var item in items.EnumerateArray())
        {
            total += Ops(item);
        }

        return total;
    }

    /// <summary>Counts the operations of an expression that the evaluator applies to the state in place.</summary>
    private static long StateOps(JsonElement expression)
    {
        switch (expression.GetProperty("kind").GetString())
        {
            case "field":
                return 0;
            case "update":
                long values = 1;
                foreach (var assignment in expression.GetProperty("set").EnumerateArray())
                {
                    values += Ops(assignment.GetProperty("value"));
                }

                return values;
            default:
                return 2 + Ops(expression.GetProperty("condition")) + StateOps(expression.GetProperty("then")) + StateOps(expression.GetProperty("else"));
        }
    }

    /// <summary>
    /// Gives the cost of one program as a path. The state is the first input, and its size is the variable of each form.
    /// </summary>
    /// <param name="text">The canonical text of the expression.</param>
    /// <param name="state">True for a position that gives the next state from the state.</param>
    /// <param name="evaluated">True when the host reads the result as JSON, so the evaluator writes it.</param>
    /// <param name="assigned">The member paths that some program of the workflow sets in place.</param>
    /// <param name="other">The size of each input after the first.</param>
    /// <param name="typed">The pinned schemas of the inputs, or null.</param>
    /// <param name="scalarsCounted">
    /// True when the caller counts the members of fixed size that programs set in place once for the whole walk, so a
    /// program that sets one does not grow the state.
    /// </param>
    /// <param name="element">
    /// The size of one element of the second input when that input is an array of bounded elements, such as the arms of
    /// a join, or null.
    /// </param>
    private static PathCost Program(
        string text, bool state, bool evaluated, IReadOnlyList<string[]> assigned, Form other, Typed? typed, bool scalarsCounted = false, Form? element = null)
    {
        using var document = JsonDocument.Parse(text);
        var expression = document.RootElement;
        if (state && IsStateForm(expression))
        {
            long stateNodes = StateOps(expression);
            if (stateNodes > PortableLimits.MaximumNodes)
            {
                return new PathCost(stateNodes, Form.Zero, Form.Variable, Form.Variable, 0, 0);
            }

            var sizes = new Sizes(assigned, other, typed, scalarsCounted, element);
            var change = sizes.State(expression);
            var after = Form.Variable.Add(change.Growth);
            var written = evaluated ? change.Written.Add(after) : change.Written;
            return new PathCost(stateNodes, written, after, Form.Max(Form.Variable, after), 0, change.Assignments);
        }

        long nodes = Ops(expression);
        if (nodes > PortableLimits.MaximumNodes)
        {
            return new PathCost(nodes, Form.Zero, Form.Variable, Form.Variable, 0, 0);
        }

        var valueSizes = new Sizes(assigned, other, typed, scalarsCounted, element);
        var value = valueSizes.Value(expression);
        var bytes = value.Bytes.ToForm();
        var produced = evaluated ? value.Written.Add(bytes) : value.Written;
        var next = state ? bytes : Form.Variable;
        return new PathCost(nodes, produced, next, Form.Max(Form.Variable, next), 0, 0);
    }

    /// <summary>A form <c>A * x + B</c> over the size <c>x</c> of the state, with saturating arithmetic.</summary>
    private readonly struct Form(long a, long b)
    {
        public static readonly Form Zero = new(0, 0);

        public static readonly Form Variable = new(1, 0);

        public long A { get; } = a;

        public long B { get; } = b;

        public static Form Constant(long value) => new(0, value);

        public static Form Max(Form left, Form right) => new(Math.Max(left.A, right.A), Math.Max(left.B, right.B));

        public Form Add(Form other) => new(Saturate.Add(this.A, other.A), Saturate.Add(this.B, other.B));

        public Form Add(long value) => new(this.A, Saturate.Add(this.B, value));

        public Form Times(long factor) => new(Saturate.Multiply(this.A, factor), Saturate.Multiply(this.B, factor));

        /// <summary>Substitutes a form for the variable: this form of <paramref name="inner"/>.</summary>
        public Form Of(Form inner) => new(Saturate.Multiply(this.A, inner.A), Saturate.Add(Saturate.Multiply(this.A, inner.B), this.B));

        public long At(long x) => Saturate.Add(Saturate.Multiply(this.A, x), this.B);
    }

    /// <summary>Addition and multiplication that stop at a value far above every limit.</summary>
    private static class Saturate
    {
        private const long Ceiling = 1L << 52;

        public static long Add(long left, long right) => Math.Min(Ceiling, left + right);

        public static long Multiply(long left, long right)
        {
            if (left == 0 || right == 0)
            {
                return 0;
            }

            return left > Ceiling / right ? Ceiling : Math.Min(Ceiling, left * right);
        }
    }

    /// <summary>
    /// The cost of a path: the nodes, the bytes written, the size of the state at its end, the largest state on it, the
    /// visits of the walk and the assignments in place. Each form is over the size of the state at the start.
    /// </summary>
    private sealed class PathCost(long nodes, Form written, Form after, Form largest, long visits, long assignments)
    {
        public static readonly PathCost Zero = new(0, Form.Zero, Form.Variable, Form.Variable, 0, 0);

        public static readonly PathCost Visit = new(1, Form.Zero, Form.Variable, Form.Variable, 1, 0);

        public long Nodes { get; } = Math.Min(nodes, long.MaxValue / 4);

        public Form Written { get; } = written;

        public Form After { get; } = after;

        public Form Largest { get; } = largest;

        public long Visits { get; } = visits;

        public long Assignments { get; } = assignments;

        public static PathCost Max(PathCost left, PathCost right) => new(
            Math.Max(left.Nodes, right.Nodes),
            Form.Max(left.Written, right.Written),
            Form.Max(left.After, right.After),
            Form.Max(left.Largest, right.Largest),
            Math.Max(left.Visits, right.Visits),
            Math.Max(left.Assignments, right.Assignments));

        /// <summary>This path, then <paramref name="next"/>.</summary>
        public PathCost Then(PathCost next) => new(
            Saturate.Add(this.Nodes, next.Nodes),
            this.Written.Add(next.Written.Of(this.After)),
            next.After.Of(this.After),
            Form.Max(this.Largest, next.Largest.Of(this.After)),
            Saturate.Add(this.Visits, next.Visits),
            Saturate.Add(this.Assignments, next.Assignments));
    }

    /// <summary>
    /// A size bound that knows which parts of the state it copies. Each part is a member path of the state at the start
    /// of the program, with the number of times that it is copied. Parts that do not overlap are at most the state
    /// together, so the bound is <c>Base + x * Coverage</c>, where the coverage is the most copies of one byte.
    /// </summary>
    private sealed class Bound
    {
        public static readonly Bound None = new(Form.Zero, []);

        public Bound(Form @base, List<KeyValuePair<string[], long>> parts)
        {
            this.Base = @base;
            this.Parts = parts;
        }

        public Form Base { get; }

        public List<KeyValuePair<string[], long>> Parts { get; }

        public static Bound Constant(long value) => new(Form.Constant(value), []);

        public static Bound Of(Form value) => new(value, []);

        public static Bound Part(string[] path, long extra) => new(Form.Constant(extra), [new KeyValuePair<string[], long>(path, 1)]);

        /// <summary>Gives a bound of the larger of two values: each part with its larger count.</summary>
        public static Bound Max(Bound left, Bound right)
        {
            var parts = Aggregate(left.Parts, out var indexByKey);
            foreach (var part in Aggregate(right.Parts, out _))
            {
                var key = EncodePath(part.Key);
                if (!indexByKey.TryGetValue(key, out var index))
                {
                    indexByKey.Add(key, parts.Count);
                    parts.Add(part);
                }
                else if (parts[index].Value < part.Value)
                {
                    parts[index] = part;
                }
            }

            return new Bound(Form.Max(left.Base, right.Base), parts);
        }

        public Bound Add(Bound other)
        {
            if (other.Parts.Count == 0)
            {
                return new Bound(this.Base.Add(other.Base), this.Parts);
            }

            if (this.Parts.Count == 0)
            {
                return new Bound(this.Base.Add(other.Base), Aggregate(other.Parts, out _));
            }

            var parts = Aggregate(this.Parts, out var indexByKey);
            foreach (var part in other.Parts)
            {
                var key = EncodePath(part.Key);
                if (!indexByKey.TryGetValue(key, out var index))
                {
                    indexByKey.Add(key, parts.Count);
                    parts.Add(part);
                }
                else
                {
                    parts[index] = new KeyValuePair<string[], long>(parts[index].Key, Saturate.Add(parts[index].Value, part.Value));
                }
            }

            return new Bound(this.Base.Add(other.Base), parts);
        }

        public Bound Add(long value) => new(this.Base.Add(value), this.Parts);

        /// <summary>Gives the bound as a form over the size of the state.</summary>
        public Form ToForm()
        {
            var aggregated = this.Parts.Count > 1 ? Aggregate(this.Parts, out _) : this.Parts;
            long coverage = 0;
            foreach (var part in aggregated)
            {
                coverage = Math.Max(coverage, CountPrefixCopies(aggregated, part.Key));
            }

            return this.Base.Add(Form.Variable.Times(coverage));
        }

        private static long CountPrefixCopies(List<KeyValuePair<string[], long>> aggregated, string[] targetPath)
        {
            long copies = 0;
            foreach (var other in aggregated)
            {
                if (IsPrefix(other.Key, targetPath))
                {
                    copies = Saturate.Add(copies, other.Value);
                }
            }

            return copies;
        }

        private static List<KeyValuePair<string[], long>> Aggregate(
            List<KeyValuePair<string[], long>> source,
            out Dictionary<string, int> indexByKey)
        {
            var totals = new List<KeyValuePair<string[], long>>(source.Count);
            indexByKey = new Dictionary<string, int>(source.Count, StringComparer.Ordinal);
            foreach (var part in source)
            {
                var key = EncodePath(part.Key);
                if (!indexByKey.TryGetValue(key, out var index))
                {
                    indexByKey.Add(key, totals.Count);
                    totals.Add(part);
                }
                else
                {
                    totals[index] = new KeyValuePair<string[], long>(totals[index].Key, Saturate.Add(totals[index].Value, part.Value));
                }
            }

            return totals;
        }

        private static bool IsPrefix(string[] prefix, string[] path)
        {
            if (prefix.Length > path.Length)
            {
                return false;
            }

            for (var index = 0; index < prefix.Length; index++)
            {
                if (!StringComparer.Ordinal.Equals(prefix[index], path[index]))
                {
                    return false;
                }
            }

            return true;
        }
    }

    /// <summary>
    /// The bounds of one value: its written JSON size, its characters when it is a string, and the bytes written to make
    /// it. The evaluator quotes a string with the shortest escape of each character, so a string that it joins from
    /// parts of an input is never longer than those parts as written.
    /// </summary>
    private readonly struct Value(Bound bytes, Bound chars, Form written)
    {
        public Bound Bytes { get; } = bytes;

        public Bound Chars { get; } = chars;

        public Form Written { get; } = written;
    }

    /// <summary>The bounds of a change of the state in place.</summary>
    private readonly struct Change(Form growth, Form written, long assignments)
    {
        public Form Growth { get; } = growth;

        public Form Written { get; } = written;

        public long Assignments { get; } = assignments;
    }

    /// <summary>
    /// One node of a pinned schema, as far as the cost model needs it. A scalar that the type checker and the evaluator
    /// both keep in its form has a fixed largest size: an integer that is a JSON number, a Boolean, and a decimal, a
    /// duration or an instant string. A string length or an enum is not kept by the evaluator, so it bounds nothing.
    /// </summary>
    private sealed class ShapeNode
    {
        private ShapeNode(long? scalar, Dictionary<string, ShapeNode>? properties)
        {
            this.Scalar = scalar;
            this.Properties = properties;
        }

        public long? Scalar { get; }

        public Dictionary<string, ShapeNode>? Properties { get; }

        public static ShapeNode Read(JsonElement shape)
        {
            switch (shape.GetProperty("type").GetString())
            {
                case "object":
                    var properties = new Dictionary<string, ShapeNode>(StringComparer.Ordinal);
                    foreach (var member in shape.GetProperty("properties").EnumerateObject())
                    {
                        properties[member.Name] = Read(member.Value);
                    }

                    return new ShapeNode(null, properties);
                case "integer":
                    return new ShapeNode(25, null);
                case "boolean":
                    return new ShapeNode(5, null);
                case "string":
                    var format = shape.TryGetProperty("format", out var meaning) ? meaning.GetString() : null;
                    long? size = format switch
                    {
                        "decimal" => 34,
                        "duration" => 24,
                        "instant" => 28,
                        _ => null,
                    };
                    return new ShapeNode(size, null);
                default:
                    return new ShapeNode(null, null);
            }
        }
    }

    /// <summary>The pinned schemas of the application inputs of one position, by input name.</summary>
    private sealed class Typed(Dictionary<string, ShapeNode?> inputs)
    {
        /// <summary>Gives the typed inputs of a function position from the schema ids that the reader gave it.</summary>
        public static Typed? For(BindingReference binding, Dictionary<string, ShapeNode> schemas)
        {
            var inputs = new Dictionary<string, ShapeNode?>(StringComparer.Ordinal);
            var ids = binding.InputSchemas.IsDefault ? [] : binding.InputSchemas;
            if (ids.Length > 0 && schemas.TryGetValue(ids[0], out var first))
            {
                inputs["state"] = first;
                inputs["input"] = first;
            }

            if (ids.Length > 1 && schemas.TryGetValue(ids[1], out var second))
            {
                inputs["result"] = second;
                inputs["payload"] = second;
            }

            return inputs.Count == 0 ? null : new Typed(inputs);
        }

        /// <summary>Gives the largest size of a scalar member that a schema fixes, or null when nothing fixes it.</summary>
        public long? Bound(string input, string[] path)
        {
            if (!inputs.TryGetValue(input, out var node))
            {
                return null;
            }

            foreach (var segment in path)
            {
                if (node?.Properties is not { } properties || !properties.TryGetValue(segment, out node))
                {
                    return null;
                }
            }

            return node?.Scalar;
        }
    }

    /// <summary>The size rules of the expression language for the evaluator of the host.</summary>
    private sealed class Sizes(IReadOnlyList<string[]> assigned, Form other, Typed? typed, bool scalarsCounted, Form? element)
    {
        private const long ScalarBytes = 50;

        private static readonly Bound Truth = Bound.Constant(5);

        public Value Value(JsonElement expression)
        {
            switch (expression.GetProperty("kind").GetString())
            {
                case "literal":
                    return Literal(expression.GetProperty("value"));
                case "field":
                    return this.Field(expression);
                case "member":
                    var whole = this.Value(expression.GetProperty("operand"));
                    return new Value(whole.Bytes, whole.Chars, whole.Written);
                case "unary":
                    var operand = this.Value(expression.GetProperty("operand"));
                    switch (expression.GetProperty("op").GetString())
                    {
                        case "integer-to-string":
                            var digits = Bound.Of(operand.Bytes.ToForm().Add(2));
                            var characters = digits.Base;
                            return new Value(digits.Add(2), digits, operand.Written.Add(characters));
                        case "length":
                            return new Value(Bound.Constant(ScalarBytes), Bound.Constant(ScalarBytes), operand.Written);
                        default:
                            return new Value(Truth, Truth, operand.Written);
                    }

                case "binary":
                    var left = this.Value(expression.GetProperty("left"));
                    var right = this.Value(expression.GetProperty("right"));
                    var written = left.Written.Add(right.Written);
                    switch (expression.GetProperty("op").GetString())
                    {
                        case "add" or "subtract":
                            var sum = Bound.Of(Form.Max(left.Bytes.ToForm(), right.Bytes.ToForm()).Add(ScalarBytes));
                            return new Value(sum, sum, written);
                        case "index" when element is { } one && IsWholeInput(expression.GetProperty("left")):
                            var item = Bound.Of(one.Add(ScalarBytes));
                            return new Value(item, item, written);
                        case "index":
                            return new Value(left.Bytes, left.Chars, written);
                        default:
                            return new Value(Truth, Truth, written);
                    }

                case "all" or "any":
                    var tests = Form.Zero;
                    foreach (var item in expression.GetProperty("operands").EnumerateArray())
                    {
                        tests = tests.Add(this.Value(item).Written);
                    }

                    return new Value(Truth, Truth, tests);
                case "if":
                    var condition = this.Value(expression.GetProperty("condition"));
                    var then = this.Value(expression.GetProperty("then"));
                    var otherwise = this.Value(expression.GetProperty("else"));
                    return new Value(
                        Bound.Max(then.Bytes, otherwise.Bytes),
                        Bound.Max(then.Chars, otherwise.Chars),
                        condition.Written.Add(Form.Max(then.Written, otherwise.Written)));
                case "object":
                    var size = Bound.Constant(2);
                    var made = Form.Zero;
                    foreach (var member in expression.GetProperty("members").EnumerateObject())
                    {
                        var value = this.Value(member.Value);
                        size = size.Add(value.Bytes).Add(Name(member.Name) + 1);
                        made = made.Add(value.Written);
                    }

                    return new Value(size, size, made.Add(size.ToForm()));
                case "array":
                    var length = Bound.Constant(2);
                    var items = Form.Zero;
                    foreach (var item in expression.GetProperty("items").EnumerateArray())
                    {
                        var value = this.Value(item);
                        length = length.Add(value.Bytes).Add(1);
                        items = items.Add(value.Written);
                    }

                    return new Value(length, length, items.Add(length.ToForm()));
                case "text":
                    var chars = Bound.None;
                    var quoted = Bound.Constant(2);
                    var parts = Form.Zero;
                    foreach (var part in expression.GetProperty("parts").EnumerateArray())
                    {
                        var value = this.Value(part);
                        chars = chars.Add(value.Chars);
                        quoted = quoted.Add(value.Bytes);
                        parts = parts.Add(value.Written);
                    }

                    return new Value(quoted, chars, parts.Add(chars.ToForm()));
                default:
                    return this.Update(expression);
            }
        }

        /// <summary>Gives the growth of the state and the bytes written by an expression that changes the state in place.</summary>
        public Change State(JsonElement expression)
        {
            switch (expression.GetProperty("kind").GetString())
            {
                case "field":
                    return new Change(Form.Zero, Form.Zero, 0);
                case "update":
                    return this.StateUpdate(expression);
                default:
                    var condition = this.Value(expression.GetProperty("condition"));
                    var then = this.State(expression.GetProperty("then"));
                    var otherwise = this.State(expression.GetProperty("else"));
                    return new Change(
                        Form.Max(then.Growth, otherwise.Growth),
                        condition.Written.Add(Form.Max(then.Written, otherwise.Written)),
                        Math.Max(then.Assignments, otherwise.Assignments));
            }
        }

        private Change StateUpdate(JsonElement expression)
        {
            var growth = Bound.None;
            var written = Form.Zero;
            var nested = 0;
            long count = 0;
            foreach (var assignment in expression.GetProperty("set").EnumerateArray())
            {
                var path = Path(assignment.GetProperty("path"));
                var value = this.Value(assignment.GetProperty("value"));
                if (!scalarsCounted || typed?.Bound("state", path) is null)
                {
                    growth = growth.Add(value.Bytes).Add(PathBytes(path));
                }

                written = written.Add(value.Written);
                nested += this.UnderAssigned(path) ? 1 : 0;
                count++;
            }

            var after = Form.Variable.Add(growth.ToForm());
            return new Change(growth.ToForm(), written.Add(after.Times(nested)), count);
        }

        private static long Name(string name) => (6L * name.Length) + 3;

        /// <summary>Tells whether an expression reads the whole of an input that is not the state.</summary>
        private static bool IsWholeInput(JsonElement expression) =>
            expression.GetProperty("kind").GetString() == "field"
            && expression.GetProperty("path").GetArrayLength() == 0
            && expression.GetProperty("input").GetString() != "state";

        public static string[] Path(JsonElement path)
        {
            var segments = new string[path.GetArrayLength()];
            var index = 0;
            foreach (var segment in path.EnumerateArray())
            {
                segments[index++] = segment.GetString()!;
            }

            return segments;
        }

        public static long PathBytes(string[] path)
        {
            long total = 2;
            foreach (var segment in path)
            {
                total += Name(segment) + 2;
            }

            return total;
        }

        private static bool StartsWith(string[] path, string[] prefix)
        {
            if (prefix.Length > path.Length)
            {
                return false;
            }

            for (var index = 0; index < prefix.Length; index++)
            {
                if (!StringComparer.Ordinal.Equals(path[index], prefix[index]))
                {
                    return false;
                }
            }

            return true;
        }

        private static Value Literal(JsonElement value)
        {
            var type = value.GetProperty("type").GetString();
            if (type is "null" or "boolean")
            {
                return new Value(Truth, Truth, Form.Zero);
            }

            if (type == "integer")
            {
                return new Value(Bound.Constant(ScalarBytes), Bound.Constant(ScalarBytes), Form.Zero);
            }

            var length = value.GetProperty("value").GetString()!.Length + ScalarBytes;
            return new Value(Bound.Constant((6 * length) + 2), Bound.Constant(length), Form.Zero);
        }

        /// <summary>
        /// Gives the bounds of a member read. A scalar that its schema fixes has a fixed size. A member of the state is a
        /// part of the state. A read of the state at a path above a member that some program changes in place can copy
        /// the changed object into the work buffer.
        /// </summary>
        private Value Field(JsonElement expression)
        {
            var path = Path(expression.GetProperty("path"));
            var input = expression.GetProperty("input").GetString()!;
            if (typed?.Bound(input, path) is { } scalar)
            {
                return new Value(Bound.Constant(scalar), Bound.Constant(scalar), Form.Zero);
            }

            if (input != "state")
            {
                var outside = Bound.Of(other.Add(ScalarBytes));
                return new Value(outside, outside, Form.Zero);
            }

            var part = Bound.Part(path, 4);
            return new Value(part, part, this.AboveAssigned(path) ? Form.Variable : Form.Zero);
        }

        private bool AboveAssigned(string[] path)
        {
            foreach (var candidate in assigned)
            {
                if (candidate.Length > path.Length && StartsWith(candidate, path))
                {
                    return true;
                }
            }

            return false;
        }

        private bool UnderAssigned(string[] path)
        {
            foreach (var candidate in assigned)
            {
                if (candidate.Length < path.Length && StartsWith(path, candidate))
                {
                    return true;
                }
            }

            return false;
        }

        /// <summary>
        /// Gives the bounds of an update that copies its target. The evaluator writes the copy once, once more for each
        /// full list of members, and once more for each member that it sets inside a member that the same update sets.
        /// </summary>
        private Value Update(JsonElement expression)
        {
            var target = this.Value(expression.GetProperty("target"));
            var size = target.Bytes;
            var written = target.Written;
            var paths = new List<string[]>();
            var copies = 1L;
            foreach (var assignment in expression.GetProperty("set").EnumerateArray())
            {
                var path = Path(assignment.GetProperty("path"));
                var value = this.Value(assignment.GetProperty("value"));
                size = size.Add(value.Bytes).Add(PathBytes(path));
                written = written.Add(value.Written);
                if (HasProperPrefixIn(paths, path))
                {
                    copies++;
                }

                paths.Add(path);
            }

            copies += paths.Count / PortableLimits.OverlayEntries;
            return new Value(size, size, written.Add(size.ToForm().Times(copies)));
        }

        private static bool HasProperPrefixIn(List<string[]> paths, string[] path)
        {
            foreach (var earlier in paths)
            {
                if (earlier.Length < path.Length && StartsWith(path, earlier))
                {
                    return true;
                }
            }

            return false;
        }
    }

    /// <summary>The path analysis of one workflow: the worst case from a node to the place where the walk stops.</summary>
    private sealed class WalkAnalysis
    {
        private const int End = -1;

        private readonly WorkflowDefinition workflow;
        private readonly Dictionary<string, ShapeNode> schemas;
        private readonly Dictionary<string, int> slots = new(StringComparer.Ordinal);
        private readonly List<string[]> assigned = [];
        private readonly HashSet<string> distinct = new(StringComparer.Ordinal);
        private long scalars;
        private readonly Dictionary<string, Dictionary<int, PathCost>> memo = new(StringComparer.Ordinal);
        private int depth;

        public WalkAnalysis(WorkflowDefinition workflow, Dictionary<string, ShapeNode> schemas)
        {
            this.workflow = workflow;
            this.schemas = schemas;
            for (var index = 0; index < workflow.Nodes.Length; index++)
            {
                if (!this.slots.ContainsKey(workflow.Nodes[index].Key))
                {
                    this.slots.Add(workflow.Nodes[index].Key, index);
                }
            }

            foreach (var node in workflow.Nodes)
            {
                this.Collect(node.Kind is NodeKind.Step or NodeKind.Join ? node.Function : null);
                this.Collect(node.Subworkflow?.Completion);
                foreach (var edge in node.Edges)
                {
                    this.Collect(edge.Kind is EdgeKind.Case or EdgeKind.Iterate ? null : edge.Function);
                }
            }
        }

        public static bool IsPure(NodeDefinition node) => node.Kind is NodeKind.Step or NodeKind.Branch or NodeKind.Loop;

        /// <summary>Gives the worst case of the transition that starts a run.</summary>
        public PortableHopBound Entry() =>
            HopBound(this.Walk(this.workflow.Entry is { } entry && this.slots.TryGetValue(entry, out var slot) ? slot : End), this.scalars, this.Flushes);

        /// <summary>Gives the worst case of the transition that leaves a node that waits by one of its routes.</summary>
        public PortableHopBound Hop(int node, EdgeDefinition edge)
        {
            var definition = this.workflow.Nodes[node];
            var start = PathCost.Zero;
            if (edge.Kind == EdgeKind.Next && definition.Kind == NodeKind.Join)
            {
                start = start.Then(this.Reducer(definition.Function, Form.Constant(PortableLimits.MaximumForkArms).Times(Input.B), Input));
            }

            if (edge.Kind == EdgeKind.Next && definition.Subworkflow is { } call)
            {
                start = start.Then(this.Reducer(call.Completion, Input));
            }

            if (definition.Kind != NodeKind.Fork)
            {
                start = start.Then(this.Reducer(edge.Kind is EdgeKind.Case or EdgeKind.Iterate ? null : edge.Function, Input));
            }

            return HopBound(start.Then(this.Walk(this.Target(edge.Target))), this.scalars, this.Flushes);
        }

        /// <summary>Gets a value that tells whether programs set enough distinct paths in place to fill the list of changed members.</summary>
        private bool Flushes => this.distinct.Count >= PortableLimits.OverlayEntries;

        private void Collect(BindingReference? binding)
        {
            if (binding?.Expression is null)
            {
                return;
            }

            using var document = JsonDocument.Parse(binding.Expression);
            if (!IsStateForm(document.RootElement) || StateOps(document.RootElement) > PortableLimits.MaximumNodes)
            {
                return;
            }

            this.CollectState(document.RootElement, Typed.For(binding, this.schemas));
        }

        private void CollectState(JsonElement expression, Typed? typed)
        {
            switch (expression.GetProperty("kind").GetString())
            {
                case "update" when IsWholeState(expression.GetProperty("target")):
                    foreach (var assignment in expression.GetProperty("set").EnumerateArray())
                    {
                        this.RecordAssignedPath(Sizes.Path(assignment.GetProperty("path")), typed);
                    }

                    break;
                case "if":
                    this.CollectState(expression.GetProperty("then"), typed);
                    this.CollectState(expression.GetProperty("else"), typed);
                    break;
            }
        }

        private void RecordAssignedPath(string[] segments, Typed? typed)
        {
            var key = EncodePath(segments);
            if (!this.distinct.Add(key))
            {
                return;
            }

            this.assigned.Add(segments);
            if (typed?.Bound("state", segments) is { } size)
            {
                this.scalars = Saturate.Add(this.scalars, Saturate.Add(size, Sizes.PathBytes(segments)));
            }
        }

        private int Target(string? target) => target is not null && this.slots.TryGetValue(target, out var slot) ? slot : End;

        private PathCost Reducer(BindingReference? binding, Form other, Form? element = null) =>
            binding?.Expression is null
                ? PathCost.Zero
                : Program(binding.Expression, state: true, evaluated: true, this.assigned, other, Typed.For(binding, this.schemas), scalarsCounted: true, element);

        private PathCost Step(BindingReference? binding) =>
            binding?.Expression is null ? PathCost.Zero : Program(binding.Expression, state: true, evaluated: false, this.assigned, Input, Typed.For(binding, this.schemas), scalarsCounted: true);

        private PathCost Guard(BindingReference? binding) =>
            binding?.Expression is null ? PathCost.Zero : Program(binding.Expression, state: false, evaluated: false, this.assigned, Input, Typed.For(binding, this.schemas), scalarsCounted: true);

        /// <summary>Gives the functions that a host evaluates at a node where the walk stops.</summary>
        private PathCost Preparation(NodeDefinition node)
        {
            var cost = PathCost.Zero;
            foreach (var binding in new[] { node.Dispatch?.Request, node.Dispatch?.Operation, node.Dispatch?.Deadline, node.Subworkflow?.Input, node.Emit?.Projection })
            {
                cost = cost.Then(this.Evaluated(binding));
            }

            if (node.Kind == NodeKind.Sleep)
            {
                cost = cost.Then(this.Guard(node.Function));
            }

            return cost;
        }

        private PathCost Evaluated(BindingReference? binding) =>
            binding?.Expression is null ? PathCost.Zero : Program(binding.Expression, state: false, evaluated: true, this.assigned, Input, Typed.For(binding, this.schemas), scalarsCounted: true);

        /// <summary>Gives the worst case of the walk from a node to the end of the transition.</summary>
        private PathCost Walk(int start)
        {
            var outcomes = this.Explore(start, string.Empty);
            return outcomes.TryGetValue(End, out var cost) ? cost : PathCost.Zero;
        }

        /// <summary>
        /// Gives the worst cases of the paths from a node: to the end of the transition, and back to each loop that is
        /// active, by the slot of that loop.
        /// </summary>
        /// <param name="node">The slot of the node, or <see cref="End"/>.</param>
        /// <param name="active">The slots of the loops whose body the path is in, as a key.</param>
        private Dictionary<int, PathCost> Explore(int node, string active)
        {
            if (node == End)
            {
                return new Dictionary<int, PathCost> { [End] = PathCost.Zero };
            }

            var key = Index(node) + "|" + active;
            if (this.memo.TryGetValue(key, out var known))
            {
                return known;
            }

            if (this.depth >= MaximumAnalysisDepth)
            {
                throw new OverLimitException();
            }

            using var scope = new DepthScope(this);
            var result = this.Compute(node, active);
            this.memo[key] = result;
            return result;
        }

#if !BIFROST_ANALYZER
        [Bifrost.Conventions.ResourcePrimitive]
#else
        [Bifrost.Generators.Conventions.ResourcePrimitive]
#endif
        private readonly struct DepthScope : IDisposable
        {
            private readonly WalkAnalysis owner;

            public DepthScope(WalkAnalysis owner)
            {
                owner.depth++;
                this.owner = owner;
            }

            public void Dispose() => this.owner.depth--;
        }

        private Dictionary<int, PathCost> Compute(int node, string active)
        {
            var definition = this.workflow.Nodes[node];
            switch (definition.Kind)
            {
                case NodeKind.Step:
                    var step = PathCost.Visit.Then(this.Step(definition.Function));
                    return Prefix(step, this.Explore(this.Target(Single(definition, EdgeKind.Next)?.Target), active));
                case NodeKind.Branch:
                    var result = new Dictionary<int, PathCost>();
                    var guards = PathCost.Visit;
                    foreach (var edge in definition.Edges)
                    {
                        if (edge.Kind != EdgeKind.Case)
                        {
                            continue;
                        }

                        guards = guards.Then(this.Guard(edge.Function));
                        Merge(result, Prefix(guards, this.Explore(this.Target(edge.Target), active)));
                    }

                    Merge(result, Prefix(guards, this.Explore(this.Target(Single(definition, EdgeKind.Otherwise)?.Target), active)));
                    return result;
                case NodeKind.Loop:
                    var marker = "," + Index(node) + ",";
                    return ("," + active).Contains(marker)
                        ? new Dictionary<int, PathCost> { [node] = PathCost.Zero }
                        : this.Loop(node, definition, active);
                default:
                    return new Dictionary<int, PathCost> { [End] = this.Preparation(definition) };
            }
        }

        /// <summary>
        /// Gives the worst cases of a loop that the walk enters with no iteration done. Each iteration evaluates the
        /// guard and the body. After its maximum the loop exits without the guard.
        /// </summary>
        private Dictionary<int, PathCost> Loop(int node, NodeDefinition loop, string active)
        {
            var guard = PathCost.Visit.Then(this.Guard(Single(loop, EdgeKind.Iterate)?.Function));
            var body = this.Explore(this.Target(Single(loop, EdgeKind.Iterate)?.Target), active + Index(node) + ",");
            var exit = this.Explore(this.Target(Single(loop, EdgeKind.Exit)?.Target), active);
            var returns = body.TryGetValue(node, out var iteration) ? iteration : null;
            var leaves = new Dictionary<int, PathCost>(body);
            leaves.Remove(node);
            var result = new Dictionary<int, PathCost>();
            var done = PathCost.Zero;
            var maximum = loop.MaxIterations ?? 0;
            for (var count = 0; count < maximum; count++)
            {
                var tested = done.Then(guard);
                Merge(result, Prefix(tested, exit));
                Merge(result, Prefix(tested, leaves));
                if (returns is null)
                {
                    return result;
                }

                done = tested.Then(returns);
                if (done.Nodes <= PortableLimits.MaximumNodes)
                {
                    continue;
                }

                Merge(result, new Dictionary<int, PathCost> { [End] = done });
                return result;
            }

            Merge(result, Prefix(done.Then(PathCost.Visit), exit));
            return result;
        }

        private static EdgeDefinition? Single(NodeDefinition node, EdgeKind kind)
        {
            foreach (var edge in node.Edges)
            {
                if (edge.Kind == kind)
                {
                    return edge;
                }
            }

            return null;
        }

        private static Dictionary<int, PathCost> Prefix(PathCost first, Dictionary<int, PathCost> rest)
        {
            var result = new Dictionary<int, PathCost>(rest.Count);
            foreach (var outcome in rest)
            {
                result[outcome.Key] = first.Then(outcome.Value);
            }

            return result;
        }

        private static void Merge(Dictionary<int, PathCost> into, Dictionary<int, PathCost> from)
        {
            foreach (var outcome in from)
            {
                into[outcome.Key] = into.TryGetValue(outcome.Key, out var known) ? PathCost.Max(known, outcome.Value) : outcome.Value;
            }
        }
    }

    /// <summary>A path that is too long for the analysis to bound.</summary>
    private sealed class OverLimitException : Exception;
}
