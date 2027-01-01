// -----------------------------------------------------------------------
// <copyright file="PortableFrame.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Globalization;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution.Portable;

/// <summary>Counts the work of the evaluator, so a test can prove how often a state is written and parsed.</summary>
internal sealed class PortableCounters
{
    private long writes;
    private long parses;

    /// <summary>Gets the number of results that the evaluator wrote as JSON text.</summary>
    public long Writes => Interlocked.Read(ref this.writes);

    /// <summary>Gets the number of results that the evaluator parsed into a JSON value for its host.</summary>
    public long Parses => Interlocked.Read(ref this.parses);

    /// <summary>Records one result that was written and parsed.</summary>
    public void Wrote()
    {
        Interlocked.Increment(ref this.writes);
        Interlocked.Increment(ref this.parses);
    }
}

/// <summary>
/// The budget of one transition (DR-4): the expression nodes that it evaluated and the bytes that its evaluator wrote.
/// A host begins a budget when a transition starts, and each frame on the same thread charges it.
/// </summary>
/// <remarks>
/// The node charge of a program is its size in operations, and the walk charges one node for each visit. The byte
/// charge is what a frame wrote into its work buffer and the characters that it joined. A frame stops with
/// <see cref="PortableFaultKind.Limit"/> before it writes past the bytes that are left. Publication refuses a program whose
/// worst transition is over a limit, so an accepted program meets this check only when a host joins transitions, as the
/// expired-dispatch fold does. Such a host asks <see cref="Fits"/> with the bound of the next transition before it starts it.
/// </remarks>
internal sealed class PortableBudget
{
    [ThreadStatic]
    private static PortableBudget? current;

    /// <summary>Gets the budget of the transition that runs on this thread, or null when no host began one.</summary>
    public static PortableBudget? Current => current;

    /// <summary>Gets the nodes that the transition evaluated.</summary>
    public long Nodes { get; private set; }

    /// <summary>Gets the bytes that the evaluator wrote in the transition.</summary>
    public long Bytes { get; private set; }

    /// <summary>Gets the bytes that are left.</summary>
    internal long RemainingBytes => PortableLimits.MaximumBytes - this.Bytes;

    /// <summary>Restores the host budget after a synchronous fold over expired dispatches.</summary>
    internal static RolloverScope TrackRollovers() => new(current);

    [Bifrost.Conventions.MustScopeResource]
    [Bifrost.Conventions.ResourcePrimitive]
    internal readonly struct RolloverScope(PortableBudget? original) : IDisposable
    {
        /// <summary>The next hop starts a fresh transition. Earlier charges stay on the previous budget.</summary>
        internal void Restart() => current = new PortableBudget();

        public void Dispose() => current = original;
    }

    /// <summary>Begins the budget of a transition on this thread. Dispose the result when the transition ends.</summary>
    /// <returns>The scope of the budget.</returns>
    public static Scope Begin() => new PortableBudget().Enter();

    /// <summary>
    /// Makes this budget the budget of this thread until the scope ends. A host whose transition has an await between
    /// two of its parts, such as the request of a dispatch and the reducer of its outcome, enters the same budget for each
    /// synchronous part, so that each part charges one budget.
    /// </summary>
    /// <returns>The scope. Dispose it on the same thread, before the next await.</returns>
    public Scope Enter()
    {
        var previous = current;
        current = this;
        return new Scope(this, previous);
    }

    /// <summary>Tells whether a transition with this worst case can still run in this budget.</summary>
    /// <param name="bound">The worst case that publication computed for the transition.</param>
    /// <returns>True when the nodes and the bytes both fit.</returns>
    public bool Fits(PortableHopBound bound) =>
        this.Nodes + bound.Nodes <= PortableLimits.MaximumNodes && this.Bytes + bound.Bytes <= PortableLimits.MaximumBytes;

    /// <summary>Charges evaluated nodes.</summary>
    /// <param name="nodes">The nodes.</param>
    /// <exception cref="PortableEvaluationException">The transition is over its node limit.</exception>
    internal void ChargeNodes(long nodes)
    {
        this.Nodes += nodes;
        if (this.Nodes > PortableLimits.MaximumNodes)
        {
            throw new PortableEvaluationException(PortableFaultKind.Limit, $"The transition evaluated more than {PortableLimits.MaximumNodes} nodes.");
        }
    }

    /// <summary>Charges the bytes that a frame wrote. A frame never writes more than the bytes that were left when it began.</summary>
    /// <param name="bytes">The bytes.</param>
    internal void ChargeBytes(long bytes) => this.Bytes += bytes;

    /// <summary>The scope of a budget on its thread.</summary>
    /// <param name="budget">The budget.</param>
    /// <param name="previous">The budget that was current before the scope began.</param>
    internal readonly struct Scope(PortableBudget budget, PortableBudget? previous) : IDisposable
    {
        /// <summary>Gets the budget.</summary>
        public PortableBudget Budget { get; } = budget;

        /// <summary>Ends the scope and restores the budget that was current before it.</summary>
        public void Dispose()
        {
            if (this.Budget is not null && ReferenceEquals(current, this.Budget))
            {
                current = previous;
            }
        }
    }
}

/// <summary>
/// The evaluator of portable expressions. A frame holds the inputs of one transition, the values of the expression
/// that runs, a work buffer for the JSON text that expressions make, and the members of the state that changed.
/// </summary>
/// <remarks>
/// The state is read from the parsed JSON value of the host and is never parsed again. An update of the state goes to
/// an overlay: a short list of member paths with their new values. A later function reads through the overlay. When the
/// transition ends, <see cref="State"/> writes the new state once: it copies each unchanged member as bytes and
/// writes each changed member in the form that the pinned schema gives it. The cost of a pure node is therefore the
/// cost of its operators, and it adds no object to the heap when its values are numbers, Booleans or fields.
/// A frame is not safe for use by two threads. <see cref="Rent"/> gives each thread its own.
/// </remarks>
internal sealed class PortableFrame
{
    private const int MaximumEntries = PortableLimits.OverlayEntries;
    private const int RetainedBuffer = 1 << 20;

    private static readonly JsonElement NullElement = Constant("null"u8);
    private static readonly JsonElement TrueElement = Constant("true"u8);
    private static readonly JsonElement FalseElement = Constant("false"u8);

    [ThreadStatic]
    private static PortableFrame? spare;

    private readonly byte[][] trail = new byte[PortableProgram.MaximumDepth + 1][];
    private readonly Entry[] entries = new Entry[MaximumEntries];
    private readonly Entry[] local = new Entry[MaximumEntries];
    private readonly Entry[] saved = new Entry[MaximumEntries];
    private PortableValue[] stack = new PortableValue[16];
    private byte[] buffer = new byte[1024];
    private StringBuilder? text;
    private PortableCounters? counters;
    private JsonElement first;
    private JsonElement second;
    private Execution.Continuation.JoinArmOutcome[]? joinArms;
    private int joinArmCount = -1;
    private PortableValue root;
    private PortableShape? rootShape;
    private bool replaced;
    private int count;
    private int used;
    private int deepest;
    private long joined;
    private long cap = PortableLimits.MaximumBytes;
    private PortableBudget? budget;

    /// <summary>Gets the number of properties visited in buffered member lookups on this frame rental.</summary>
    internal int MemberReads { get; private set; }

    private bool Changed => this.replaced || this.count != 0;

    /// <summary>Gives a frame for one transition. The same thread gets the same frame again after <see cref="Return"/>.</summary>
    /// <param name="counters">The counters of the plan.</param>
    /// <param name="first">The first input. For a function that reads the state, it is the state.</param>
    /// <param name="second">The second input, or the default value when the position has one input.</param>
    /// <returns>The frame.</returns>
    public static PortableFrame Rent(PortableCounters counters, JsonElement first, JsonElement second = default)
    {
        var frame = spare ?? new PortableFrame();
        spare = null;
        frame.counters = counters;
        frame.first = first;
        frame.second = second;
        frame.joinArmCount = -1;
        frame.root = PortableValue.Json(first);
        frame.budget = PortableBudget.Current;
        frame.cap = frame.budget?.RemainingBytes ?? PortableLimits.MaximumBytes;
        return frame;
    }

    /// <summary>Gives a frame for a join merge directly over completed arm outcomes without JSON serialization.</summary>
    /// <param name="counters">The counters of the plan.</param>
    /// <param name="seed">The workflow state entering the fork.</param>
    /// <param name="arms">Completed arm outcomes in declared order.</param>
    /// <returns>The frame.</returns>
    public static PortableFrame RentForJoin(
        PortableCounters counters,
        JsonElement seed,
        ReadOnlySpan<Execution.Continuation.JoinArmOutcome> arms)
    {
        var frame = spare ?? new PortableFrame();
        spare = null;
        frame.counters = counters;
        frame.first = seed;
        frame.second = default;
        if (arms.Length > 0)
        {
            if (frame.joinArms is null || frame.joinArms.Length < arms.Length)
            {
                frame.joinArms = new Execution.Continuation.JoinArmOutcome[Math.Max(arms.Length, 8)];
            }

            arms.CopyTo(frame.joinArms);
        }

        frame.joinArmCount = arms.Length;
        frame.root = PortableValue.Json(seed);
        frame.budget = PortableBudget.Current;
        frame.cap = frame.budget?.RemainingBytes ?? PortableLimits.MaximumBytes;
        return frame;
    }

    /// <summary>Clears the frame and keeps it for the next transition of this thread.</summary>
    public void Return()
    {
        Array.Clear(this.entries, 0, this.count);
        Array.Clear(this.stack, 0, Math.Min(this.deepest, this.stack.Length));
        Array.Clear(this.trail);
        if (this.joinArmCount > 0 && this.joinArms is not null)
        {
            Array.Clear(this.joinArms, 0, this.joinArmCount);
        }

        if (this.buffer.Length > RetainedBuffer)
        {
            this.buffer = new byte[1024];
        }

        this.budget?.ChargeBytes(this.used + this.joined);
        this.budget = null;
        this.joined = 0;
        this.cap = PortableLimits.MaximumBytes;
        this.counters = null;
        this.first = default;
        this.second = default;
        this.joinArmCount = -1;
        this.root = default;
        this.rootShape = null;
        this.replaced = false;
        this.count = 0;
        this.used = 0;
        this.deepest = 0;
        this.MemberReads = 0;
        spare = this;
    }

    /// <summary>Evaluates a guard against the state as the earlier functions of this transition left it.</summary>
    /// <param name="program">The guard.</param>
    /// <returns>The Boolean result.</returns>
    public bool Test(PortableProgram program)
    {
        this.Run(program);
        return Truth(in this.stack[0]);
    }

    /// <summary>Applies a function that gives the next state. The state changes in the frame, and nothing is written yet.</summary>
    /// <param name="program">The function.</param>
    public void Apply(PortableProgram program)
    {
        if (this.Run(program) == 0)
        {
            return;
        }

        this.Check(in this.stack[0], program.Result);
        Array.Clear(this.entries, 0, this.count);
        this.count = 0;
        this.root = this.stack[0];
        this.rootShape = program.Result;
        this.replaced = true;
    }

    /// <summary>Gives the state after the functions of this transition. It writes and parses the state at most once.</summary>
    /// <returns>The state. It is the first input itself when no function changed it.</returns>
    public JsonElement State()
    {
        if (!this.Changed)
        {
            return this.first;
        }

        if (this.count == 0)
        {
            return this.ToElement(in this.root, this.rootShape);
        }

        int start = this.used;
        this.WriteMerged(this.Source(in this.root), this.entries.AsSpan(0, this.count), 0, 0);
        return this.Parse(start);
    }

    /// <summary>Evaluates one function to its JSON result.</summary>
    /// <param name="program">The function.</param>
    /// <returns>The result. A result that is a part of an input is that part itself, so it can depend on the document of the input.</returns>
    public JsonElement Evaluate(PortableProgram program) =>
        this.Run(program) == 0 ? this.State() : this.ToElement(in this.stack[0], program.Result);

    /// <summary>Evaluates a function that gives a duration.</summary>
    /// <param name="program">The function.</param>
    /// <returns>The duration.</returns>
    /// <exception cref="PortableEvaluationException">The result is not a duration.</exception>
    public TimeSpan Span(PortableProgram program)
    {
        this.Run(program);
        var value = this.stack[0];
        if (value.Kind == PortableValueKind.Text && this.TryBytes(in value, out var bytes) && PortableText.TryReadDuration(bytes, out long read))
        {
            value = PortableValue.Duration(read);
        }

        return value.Kind == PortableValueKind.Duration
            ? TimeSpan.FromTicks(value.Milliseconds * TimeSpan.TicksPerMillisecond)
            : throw Fault(PortableFaultKind.Type, "The function must give a duration.");
    }

    internal DateTimeOffset Instant(PortableProgram program)
    {
        this.Run(program);
        var value = this.stack[0];
        if (value.Kind == PortableValueKind.Text && this.TryBytes(in value, out var bytes) && PortableText.TryReadInstant(bytes, out long read))
        {
            value = PortableValue.Instant(read);
        }

        if (value.Kind != PortableValueKind.Instant)
        {
            throw Fault(PortableFaultKind.Type, "The function must give an instant.");
        }

        long maxMilliseconds = DateTimeOffset.MaxValue.UtcTicks / TimeSpan.TicksPerMillisecond;
        if (value.Milliseconds < 0 || value.Milliseconds > maxMilliseconds)
        {
            throw Fault(PortableFaultKind.Overflow, "The instant is outside the supported range.");
        }

        return new DateTimeOffset(value.Milliseconds * TimeSpan.TicksPerMillisecond, TimeSpan.Zero);
    }

    private static PortableEvaluationException Fault(PortableFaultKind kind, string message) => new(kind, message);

    private static JsonElement Constant(ReadOnlySpan<byte> json)
    {
        var reader = new Utf8JsonReader(json);
        return JsonElement.ParseValue(ref reader);
    }

    private static bool Truth(in PortableValue value) => value.Kind == PortableValueKind.Boolean
        ? value.Truth
        : throw Fault(PortableFaultKind.Type, "A condition must be a Boolean.");

    /// <summary>Decodes a JSON value of an input. A number is read by its exact value, and a string by its format.</summary>
    private static PortableValue Decode(JsonElement element, PortableStringFormat format)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.Undefined:
            case JsonValueKind.Null:
                return default;
            case JsonValueKind.True:
                return PortableValue.Boolean(true);
            case JsonValueKind.False:
                return PortableValue.Boolean(false);
            case JsonValueKind.Number:
                return PortableText.TryReadNumber(JsonMarshal.GetRawUtf8Value(element), out var number)
                    ? number
                    : throw Fault(PortableFaultKind.Form, "A number is finer or larger than an exact decimal of the contract.");
            case JsonValueKind.String:
                var text = PortableValue.Text(element);
                return format == PortableStringFormat.None ? text : Formatted(in text, format);
            default:
                return PortableValue.Json(element);
        }
    }

    /// <summary>Reads a string in the format that its schema gives.</summary>
    private static PortableValue Formatted(in PortableValue text, PortableStringFormat format)
    {
        var kind = format switch
        {
            PortableStringFormat.Decimal => PortableValueKind.Decimal,
            PortableStringFormat.Integer => PortableValueKind.Integer,
            PortableStringFormat.Duration => PortableValueKind.Duration,
            _ => PortableValueKind.Instant,
        };
        var value = text;
        return TryCoerce(ref value, kind)
            ? value
            : throw Fault(PortableFaultKind.Form, $"A string is not in the form of its format '{format}'.");
    }

    /// <summary>Gives the characters of a string as UTF-8 without a copy, when the JSON string has no escape.</summary>
    private static bool TryRaw(in PortableValue text, out ReadOnlySpan<byte> utf8)
    {
        utf8 = default;
        if (text.Characters is not null)
        {
            return false;
        }

        var raw = JsonMarshal.GetRawUtf8Value(text.Element);
        utf8 = raw[1..^1];
        return !utf8.Contains((byte)'\\');
    }

    private static string Characters(in PortableValue text) => text.Characters ?? text.Element.GetString()!;

    /// <summary>Reads a string as a value of another kind. The string keeps its kind when it is not in the form.</summary>
    private static bool TryCoerce(ref PortableValue value, PortableValueKind kind)
    {
        if (!TryRaw(in value, out var utf8))
        {
            string characters = Characters(in value);
            if (characters.Length > PortableText.MaximumIntegerDigits + 1)
            {
                return false;
            }

            utf8 = Encoding.UTF8.GetBytes(characters);
        }

        PortableValue read;
        switch (kind)
        {
            case PortableValueKind.Integer when PortableText.TryReadInteger(utf8, out read):
            case PortableValueKind.Decimal when PortableText.TryReadDecimal(utf8, out read):
                value = read;
                return true;
            case PortableValueKind.Duration when PortableText.TryReadDuration(utf8, out long span):
                value = PortableValue.Duration(span);
                return true;
            case PortableValueKind.Instant when PortableText.TryReadInstant(utf8, out long instant):
                value = PortableValue.Instant(instant);
                return true;
            default:
                return false;
        }
    }

    /// <summary>Reads a string operand of an arithmetic or ordering operator in the one form that fits it.</summary>
    private static void Guess(ref PortableValue value)
    {
        if (value.Kind == PortableValueKind.Text)
        {
            _ = TryCoerce(ref value, PortableValueKind.Duration) || TryCoerce(ref value, PortableValueKind.Instant)
                || TryCoerce(ref value, PortableValueKind.Integer) || TryCoerce(ref value, PortableValueKind.Decimal);
        }
    }

    private static int CompareNumbers(in PortableValue left, in PortableValue right)
    {
        if (left.Kind == PortableValueKind.Integer && right.Kind == PortableValueKind.Integer)
        {
            return left.IsBig || right.IsBig ? left.Big.CompareTo(right.Big) : left.Small.CompareTo(right.Small);
        }

        var first = left;
        var second = right;
        if (!PortableText.Promote(ref first))
        {
            return left.Big.Sign;
        }

        return PortableText.Promote(ref second) ? first.Number.CompareTo(second.Number) : -right.Big.Sign;
    }

    private static bool TextEquals(in PortableValue left, in PortableValue right)
    {
        if (left.Characters is { } leftText)
        {
            return right.Characters is { } rightText ? string.Equals(leftText, rightText, StringComparison.Ordinal) : right.Element.ValueEquals(leftText);
        }

        if (right.Characters is { } characters)
        {
            return left.Element.ValueEquals(characters);
        }

        return TryRaw(in right, out var utf8) ? left.Element.ValueEquals(utf8) : left.Element.ValueEquals(right.Element.GetString());
    }

    /// <summary>
    /// Compares two decoded values for equality. An integer and a decimal compare by value. A string compares with
    /// a number, a duration or an instant when it is in the form of that kind.
    /// </summary>
    private static bool AreEqual(in PortableValue left, in PortableValue right)
    {
        if (left.Kind == PortableValueKind.Null || right.Kind == PortableValueKind.Null)
        {
            return left.Kind == right.Kind;
        }

        if (left.Kind is PortableValueKind.Json or PortableValueKind.Composite || right.Kind is PortableValueKind.Json or PortableValueKind.Composite)
        {
            throw Fault(PortableFaultKind.Type, "Equality is not defined for an object or an array.");
        }

        if (left.IsNumber && right.IsNumber)
        {
            return CompareNumbers(in left, in right) == 0;
        }

        if (left.Kind == right.Kind)
        {
            return left.Kind switch
            {
                PortableValueKind.Boolean => left.Truth == right.Truth,
                PortableValueKind.Text => TextEquals(in left, in right),
                _ => left.Milliseconds == right.Milliseconds,
            };
        }

        var first = left;
        var second = right;
        if (first.Kind == PortableValueKind.Text && second.Kind != PortableValueKind.Boolean)
        {
            return TryCoerce(ref first, second.Kind) && AreEqual(in first, in second);
        }

        if (second.Kind == PortableValueKind.Text && first.Kind != PortableValueKind.Boolean)
        {
            return TryCoerce(ref second, first.Kind) && AreEqual(in first, in second);
        }

        throw Fault(PortableFaultKind.Type, $"A value of kind {left.Kind} does not compare with a value of kind {right.Kind}.");
    }

    /// <summary>Orders two numbers, two durations or two instants.</summary>
    private static int Compare(in PortableValue left, in PortableValue right)
    {
        var first = left;
        var second = right;
        Guess(ref first);
        Guess(ref second);
        if (first.IsNumber && second.IsNumber)
        {
            return CompareNumbers(in first, in second);
        }

        return first.Kind == second.Kind && first.Kind is PortableValueKind.Duration or PortableValueKind.Instant
            ? first.Milliseconds.CompareTo(second.Milliseconds)
            : throw Fault(PortableFaultKind.Type, $"A value of kind {left.Kind} has no order with a value of kind {right.Kind}.");
    }

    /// <summary>
    /// Adds or subtracts two integers, two decimals, two durations, or an instant and a duration. The difference of two
    /// instants is a duration. An integer result is exact at any size. A decimal result fails only on overflow.
    /// </summary>
    private static PortableValue Sum(in PortableValue left, in PortableValue right, bool subtract)
    {
        var first = left;
        var second = right;
        Guess(ref first);
        Guess(ref second);
        if (first.Kind == PortableValueKind.Integer && second.Kind == PortableValueKind.Integer)
        {
            if (!first.IsBig && !second.IsBig)
            {
                Int128 a = first.Small;
                Int128 b = second.Small;
                Int128 result = unchecked(subtract ? a - b : a + b);
                bool overflow = subtract ? ((a ^ b) & (a ^ result)) < 0 : ((a ^ result) & (b ^ result)) < 0;
                if (!overflow)
                {
                    return PortableValue.Integer(result);
                }
            }

            return PortableValue.Integer(subtract ? first.Big - second.Big : first.Big + second.Big);
        }

        if (first.IsNumber && second.IsNumber)
        {
            if (!PortableText.Promote(ref first) || !PortableText.Promote(ref second))
            {
                throw Fault(PortableFaultKind.Overflow, "An integer of more than 18 digits does not combine with a decimal.");
            }

            decimal result = subtract ? first.Number - second.Number : first.Number + second.Number;
            return PortableText.InRange(result)
                ? PortableValue.Decimal(result)
                : throw Fault(PortableFaultKind.Overflow, "The integer part of a decimal result has more than 18 digits.");
        }

        long x = first.Milliseconds;
        long y = second.Milliseconds;
        switch (first.Kind, second.Kind, subtract)
        {
            case (PortableValueKind.Duration, PortableValueKind.Duration, _):
                return PortableValue.Duration(subtract ? x - y : x + y);
            case (PortableValueKind.Instant, PortableValueKind.Duration, _):
                return PortableValue.Instant(subtract ? x - y : x + y);
            case (PortableValueKind.Duration, PortableValueKind.Instant, false):
                return PortableValue.Instant(x + y);
            case (PortableValueKind.Instant, PortableValueKind.Instant, true):
                return PortableValue.Duration(x - y);
            default:
                throw Fault(
                    PortableFaultKind.Type,
                    $"A value of kind {left.Kind} and a value of kind {right.Kind} do not {(subtract ? "subtract" : "add")}.");
        }
    }

    private static string IntegerText(in PortableValue value)
    {
        if (value.Kind != PortableValueKind.Integer)
        {
            throw Fault(PortableFaultKind.Type, "Only an integer converts to its base-10 string.");
        }

        return value.IsBig ? PortableText.BigDigits(in value) : value.Small.ToString(CultureInfo.InvariantCulture);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ExecuteJumpIfFalse(in PortableValue value, int target, ref int at)
    {
        if (!Truth(in value))
        {
            at = target - 1;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ExecuteJumpIfFalseKeep(in PortableValue value, int target, ref int at, ref int top)
    {
        if (Truth(in value))
        {
            top--;
        }
        else
        {
            at = target - 1;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ExecuteJumpIfTrueKeep(in PortableValue value, int target, ref int at, ref int top)
    {
        if (Truth(in value))
        {
            at = target - 1;
        }
        else
        {
            top--;
        }
    }

    private static int SharedPrefix(byte[][] left, byte[][] right)
    {
        int length = Math.Min(left.Length, right.Length);
        int shared = 0;
        while (shared < length && (ReferenceEquals(left[shared], right[shared]) || left[shared].AsSpan().SequenceEqual(right[shared])))
        {
            shared++;
        }

        return shared;
    }

    /// <summary>Runs a program and leaves its value, if it has one, at the bottom of the value stack.</summary>
    /// <returns>The number of values that the program left: one, or zero for a program that changes the state in place.</returns>
    private int Run(PortableProgram program)
    {
        if (this.stack.Length < program.Stack)
        {
            this.stack = new PortableValue[program.Stack];
        }

        this.deepest = Math.Max(this.deepest, program.Stack);
        this.budget?.ChargeNodes(program.Ops.Length);
        var values = this.stack;
        var ops = program.Ops;
        int top = 0;
        for (int at = 0; at < ops.Length; at++)
        {
            var op = ops[at];
            switch (op.Code)
            {
                case PortableOpCode.Literal:
                    values[top++] = program.Literals[op.A];
                    break;
                case PortableOpCode.Field:
                    values[top++] = this.Read(program.Fields[op.A]);
                    break;
                case PortableOpCode.Member:
                    var read = program.Fields[op.A];
                    values[top - 1] = this.Walk(values[top - 1], read.Segments, 0, read.Segments.Length, read.Required, read.Format);
                    break;
                case PortableOpCode.Not:
                    values[top - 1] = PortableValue.Boolean(!Truth(in values[top - 1]));
                    break;
                case PortableOpCode.Length:
                    values[top - 1] = PortableValue.Integer((Int128)this.Element(in values[top - 1], -1, out _));
                    break;
                case PortableOpCode.IntegerToString:
                    values[top - 1] = PortableValue.Text(this.Joined(IntegerText(in values[top - 1])));
                    break;
                case PortableOpCode.Equal:
                    top--;
                    values[top - 1] = PortableValue.Boolean(AreEqual(in values[top - 1], in values[top]));
                    break;
                case PortableOpCode.NotEqual:
                    top--;
                    values[top - 1] = PortableValue.Boolean(!AreEqual(in values[top - 1], in values[top]));
                    break;
                case PortableOpCode.LessThan:
                    top--;
                    values[top - 1] = PortableValue.Boolean(Compare(in values[top - 1], in values[top]) < 0);
                    break;
                case PortableOpCode.LessThanOrEqual:
                    top--;
                    values[top - 1] = PortableValue.Boolean(Compare(in values[top - 1], in values[top]) <= 0);
                    break;
                case PortableOpCode.GreaterThan:
                    top--;
                    values[top - 1] = PortableValue.Boolean(Compare(in values[top - 1], in values[top]) > 0);
                    break;
                case PortableOpCode.GreaterThanOrEqual:
                    top--;
                    values[top - 1] = PortableValue.Boolean(Compare(in values[top - 1], in values[top]) >= 0);
                    break;
                case PortableOpCode.Add:
                    top--;
                    values[top - 1] = Sum(in values[top - 1], in values[top], subtract: false);
                    break;
                case PortableOpCode.Subtract:
                    top--;
                    values[top - 1] = Sum(in values[top - 1], in values[top], subtract: true);
                    break;
                case PortableOpCode.Index:
                    top--;
                    values[top - 1] = this.ElementAt(in values[top - 1], in values[top], (PortableStringFormat)op.A);
                    break;
                case PortableOpCode.Jump:
                    at = op.A - 1;
                    break;
                case PortableOpCode.JumpIfFalse:
                    ExecuteJumpIfFalse(in values[--top], op.A, ref at);
                    break;
                case PortableOpCode.JumpIfFalseKeep:
                    ExecuteJumpIfFalseKeep(in values[top - 1], op.A, ref at, ref top);
                    break;
                case PortableOpCode.JumpIfTrueKeep:
                    ExecuteJumpIfTrueKeep(in values[top - 1], op.A, ref at, ref top);
                    break;
                case PortableOpCode.RequireBoolean:
                    _ = Truth(in values[top - 1]);
                    break;
                case PortableOpCode.MakeObject:
                    top -= op.B;
                    values[top] = this.MakeObject(program.Members[op.A], values.AsSpan(top, op.B));
                    top++;
                    break;
                case PortableOpCode.MakeArray:
                    top -= op.B;
                    values[top] = this.MakeArray(program.Members[op.A].Shapes[0], values.AsSpan(top, op.B));
                    top++;
                    break;
                case PortableOpCode.Join:
                    top -= op.B;
                    values[top] = this.Join(values.AsSpan(top, op.B));
                    top++;
                    break;
                case PortableOpCode.MakeUpdate:
                    top -= op.B + 1;
                    values[top] = this.MakeUpdate(in values[top], program.Assignments[op.A], values.AsSpan(top + 1, op.B));
                    top++;
                    break;
                default:
                    top -= op.B;
                    this.Assign(program.Assignments[op.A], values.AsSpan(top, op.B));
                    break;
            }
        }

        return top;
    }

    /// <summary>Reads a field. A field of the state reads through the members that changed in this transition.</summary>
    private PortableValue Read(PortableField field)
    {
        if (field.Input != 0)
        {
            var secondValue = this.joinArmCount >= 0
                ? PortableValue.JoinArms(this.joinArmCount)
                : PortableValue.Json(this.second);
            return this.Walk(secondValue, field.Segments, 0, field.Segments.Length, field.Required, field.Format);
        }

        return this.ReadState(field.Segments, field.Segments.Length, field.Required, field.Format);
    }

    private PortableValue ReadState(byte[][] path, int length, bool[]? required, PortableStringFormat format)
    {
        for (int index = 0; index < this.count; index++)
        {
            ref var entry = ref this.entries[index];
            int shared = Math.Min(SharedPrefix(entry.Path, path), length);
            if (shared == entry.Path.Length)
            {
                return this.Walk(entry.Value, path, shared, length, required, format);
            }

            if (shared == length)
            {
                return this.Merged(path, length);
            }
        }

        return this.Walk(this.root, path, 0, length, required, format);
    }

    /// <summary>Makes the value at a path of the state with the changed members under that path set.</summary>
    private PortableValue Merged(byte[][] path, int length)
    {
        var source = this.Walk(this.root, path, 0, length, null, PortableStringFormat.None);
        for (int index = 0; index < length; index++)
        {
            this.trail[index] = path[index];
        }

        int start = this.used;
        this.WriteMerged(this.Source(in source), this.entries.AsSpan(0, this.count), 0, length);
        return PortableValue.Composite(start, this.used - start);
    }

    /// <summary>
    /// Follows member names from a value. A member that is absent, or a member of null, reads as null unless
    /// the schema requires it.
    /// </summary>
    private PortableValue Walk(PortableValue value, byte[][] path, int from, int to, bool[]? required, PortableStringFormat format)
    {
        if (value.Kind == PortableValueKind.Json)
        {
            return WalkJson(value.Element, path, from, to, required, format);
        }

        if (value.Kind == PortableValueKind.JoinArms)
        {
            return from == to
                ? value
                : throw Fault(PortableFaultKind.Type, "A field path reads a member of a value that is not an object.");
        }

        if (value.Kind == PortableValueKind.JoinArm)
        {
            return this.WalkJoinArm(value, path, from, to, required, format);
        }

        for (int index = from; index < to; index++)
        {
            if (value.Kind != PortableValueKind.Composite)
            {
                return Absent(value.Kind == PortableValueKind.Null, required, index);
            }

            var parent = value;
            if (!this.TryMember(in parent, path[index], out value))
            {
                return Absent(true, required, index);
            }
        }

        return value.Kind == PortableValueKind.Text && format != PortableStringFormat.None ? Formatted(in value, format) : value;
    }

    private static PortableValue WalkJson(JsonElement element, byte[][] path, int from, int to, bool[]? required, PortableStringFormat format)
    {
        for (int index = from; index < to; index++)
        {
            if (element.ValueKind != JsonValueKind.Object || !element.TryGetProperty(path[index], out element))
            {
                return Absent(element.ValueKind is JsonValueKind.Object or JsonValueKind.Null or JsonValueKind.Undefined, required, index);
            }
        }

        return Decode(element, format);
    }

    private PortableValue WalkJoinArm(PortableValue value, byte[][] path, int from, int to, bool[]? required, PortableStringFormat format)
    {
        if (from == to)
        {
            return value;
        }

        ref readonly var arm = ref this.joinArms![value.ArmIndex];
        ReadOnlySpan<byte> segment = path[from];
        if (segment.SequenceEqual("state"u8))
        {
            return WalkJson(arm.State, path, from + 1, to, required, format);
        }

        if (segment.SequenceEqual("arm"u8))
        {
            var text = PortableValue.Text(arm.Arm);
            return from + 1 == to
                ? (format != PortableStringFormat.None ? Formatted(in text, format) : text)
                : throw Fault(PortableFaultKind.Type, "A field path reads a member of a value that is not an object.");
        }

        if (segment.SequenceEqual("outcome"u8))
        {
            var text = PortableValue.Text(PortableInputs.ArmOutcome(arm.Outcome));
            return from + 1 == to
                ? (format != PortableStringFormat.None ? Formatted(in text, format) : text)
                : throw Fault(PortableFaultKind.Type, "A field path reads a member of a value that is not an object.");
        }

        return Absent(true, required, from);
    }

    private static PortableValue Absent(bool readable, bool[]? required, int index)
    {
        if (!readable)
        {
            throw Fault(PortableFaultKind.Type, "A field path reads a member of a value that is not an object.");
        }

        return required is not null && required[index]
            ? throw Fault(PortableFaultKind.Missing, "A required member is absent.")
            : default;
    }

    /// <summary>Finds a member of an object that the expression made.</summary>
    private bool TryMember(in PortableValue made, ReadOnlySpan<byte> name, out PortableValue member)
    {
        member = default;
        var reader = new Utf8JsonReader(this.buffer.AsSpan(made.Offset, made.Length));
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            throw Fault(PortableFaultKind.Type, "A field path reads a member of a value that is not an object.");
        }

        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            this.MemberReads++;
            bool match = reader.ValueTextEquals(name);
            reader.Read();
            if (match)
            {
                member = this.DecodeMade(ref reader, made.Offset);
                return true;
            }

            reader.Skip();
        }

        return false;
    }

    /// <summary>Decodes the value at the reader, which reads a part of the work buffer that starts at <paramref name="origin"/>.</summary>
    private PortableValue DecodeMade(ref Utf8JsonReader reader, int origin, PortableStringFormat format = PortableStringFormat.None)
    {
        switch (reader.TokenType)
        {
            case JsonTokenType.Null:
                return default;
            case JsonTokenType.True:
                return PortableValue.Boolean(true);
            case JsonTokenType.False:
                return PortableValue.Boolean(false);
            case JsonTokenType.Number:
                return PortableText.TryReadNumber(reader.ValueSpan, out var number)
                    ? number
                    : throw Fault(PortableFaultKind.Form, "A number is finer or larger than an exact decimal of the contract.");
            case JsonTokenType.String:
                var text = PortableValue.Text(reader.GetString()!);
                return format == PortableStringFormat.None ? text : Formatted(in text, format);
            default:
                int start = (int)reader.TokenStartIndex;
                reader.Skip();
                return PortableValue.Composite(origin + start, (int)reader.BytesConsumed - start);
        }
    }

    /// <summary>
    /// Reads an array. With a position that is not negative it gives the element there.
    /// It always gives the number of elements unless <paramref name="stopAtPosition"/> is true,
    /// in which case it returns <c>position + 1</c> as soon as the requested element is decoded.
    /// </summary>
    private long Element(
        in PortableValue array,
        long position,
        out PortableValue element,
        PortableStringFormat format = PortableStringFormat.None,
        bool stopAtPosition = false)
    {
        element = default;
        if (array.Kind == PortableValueKind.JoinArms)
        {
            if (position >= 0 && position < this.joinArmCount)
            {
                element = PortableValue.JoinArm((int)position);
            }

            return this.joinArmCount;
        }

        if (array.Kind == PortableValueKind.Json && array.Element.ValueKind == JsonValueKind.Array)
        {
            int length = array.Element.GetArrayLength();
            if (position >= 0 && position < length)
            {
                element = Decode(array.Element[(int)position], format);
            }

            return length;
        }

        if (array.Kind != PortableValueKind.Composite)
        {
            throw Fault(PortableFaultKind.Type, "The operand must be an array.");
        }

        var reader = new Utf8JsonReader(this.buffer.AsSpan(array.Offset, array.Length));
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartArray)
        {
            throw Fault(PortableFaultKind.Type, "The operand must be an array.");
        }

        long count = 0;
        while (reader.Read() && reader.TokenType != JsonTokenType.EndArray)
        {
            if (count != position)
            {
                reader.Skip();
                count++;
                continue;
            }

            element = this.DecodeMade(ref reader, array.Offset, format);
            count++;
            if (stopAtPosition)
            {
                return count;
            }
        }

        return count;
    }

    private PortableValue ElementAt(in PortableValue array, in PortableValue position, PortableStringFormat format)
    {
        if (position.Kind != PortableValueKind.Integer)
        {
            throw Fault(PortableFaultKind.Type, "An array position must be an integer.");
        }

        long at = position.IsBig || position.Small < 0 || position.Small > int.MaxValue ? long.MaxValue : (long)position.Small;
        return at < this.Element(in array, at, out var element, format, stopAtPosition: true)
            ? element
            : throw Fault(PortableFaultKind.Missing, "The array has no element at the position.");
    }

    private PortableValue Join(ReadOnlySpan<PortableValue> parts)
    {
        foreach (ref readonly var part in parts)
        {
            if (part.Kind != PortableValueKind.Text)
            {
                throw Fault(PortableFaultKind.Type, "Only strings join into a string.");
            }
        }

        if (parts.Length == 1)
        {
            return parts[0];
        }

        var builder = this.text ??= new StringBuilder();
        builder.Clear();
        foreach (ref readonly var part in parts)
        {
            builder.Append(Characters(in part));
        }

        return PortableValue.Text(this.Joined(builder.ToString()));
    }

    private PortableValue MakeObject(PortableMembers members, ReadOnlySpan<PortableValue> values)
    {
        int start = this.used;
        this.Append((byte)'{');
        for (int index = 0; index < values.Length; index++)
        {
            if (index != 0)
            {
                this.Append((byte)',');
            }

            this.Append(members.Names[index]);
            this.Write(in values[index], members.Shapes[index]);
        }

        this.Append((byte)'}');
        return PortableValue.Composite(start, this.used - start);
    }

    private PortableValue MakeArray(PortableShape? items, ReadOnlySpan<PortableValue> values)
    {
        int start = this.used;
        this.Append((byte)'[');
        for (int index = 0; index < values.Length; index++)
        {
            if (index != 0)
            {
                this.Append((byte)',');
            }

            this.Write(in values[index], items);
        }

        this.Append((byte)']');
        return PortableValue.Composite(start, this.used - start);
    }

    /// <summary>Copies a value and sets members of the copy, in order. A later member wins over an earlier one.</summary>
    private PortableValue MakeUpdate(in PortableValue target, PortableAssignments assignments, ReadOnlySpan<PortableValue> values)
    {
        var current = target;
        if (target.Kind == PortableValueKind.JoinArm)
        {
            int start = this.used;
            this.WriteJoinArm(in this.joinArms![target.ArmIndex]);
            current = PortableValue.Composite(start, this.used - start);
        }

        if (!this.IsObject(in current))
        {
            throw Fault(PortableFaultKind.Type, "An update sets a member of an object.");
        }

        for (int index = 0; index < values.Length; index++)
        {
            this.Check(in values[index], assignments.Shapes[index]);
        }

        int held = 0;
        using var clearLocal = new LocalClearScope(this.local, ref held);
        for (int index = 0; index < values.Length; index++)
        {
            var path = assignments.Paths[index];
            if (path.Length > 1 && !this.HasParentIn(in current, this.local.AsSpan(0, held), path))
            {
                throw Fault(PortableFaultKind.Missing, "An update sets a member of an object that is absent.");
            }

            if (held == MaximumEntries)
            {
                current = this.Updated(in current, this.local.AsSpan(0, held), 0);
                Array.Clear(this.local, 0, held);
                held = 0;
            }

            this.Set(this.local, ref held, path, in values[index], assignments.Shapes[index]);
        }

        return this.Updated(in current, this.local.AsSpan(0, held), 0);
    }

    private PortableValue Updated(in PortableValue target, ReadOnlySpan<Entry> list, int floor)
    {
        int start = this.used;
        this.WriteMerged(this.Source(in target), list, floor, floor);
        return PortableValue.Composite(start, this.used - start);
    }

    /// <summary>
    /// Sets members of the state. Every value was evaluated against the state from before this update.
    /// Each parent is checked after earlier assignments in the batch, and a failed update rolls back the overlay.
    /// </summary>
    private void Assign(PortableAssignments assignments, ReadOnlySpan<PortableValue> values)
    {
        if (!this.IsObject(in this.root))
        {
            throw Fault(PortableFaultKind.Type, "An update sets a member of an object.");
        }

        for (int index = 0; index < values.Length; index++)
        {
            this.Check(in values[index], assignments.Shapes[index]);
        }

        var savedRoot = this.root;
        bool savedReplaced = this.replaced;
        int savedCount = this.count;
        Array.Copy(this.entries, 0, this.saved, 0, savedCount);
        using var clearSaved = new LocalClearScope(this.saved, ref savedCount);
        try
        {
            this.ApplyAssignmentsCore(assignments, values);
        }
        catch
        {
            Array.Clear(this.entries, 0, this.count);
            Array.Copy(this.saved, 0, this.entries, 0, savedCount);
            this.root = savedRoot;
            this.replaced = savedReplaced;
            this.count = savedCount;
            throw;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ApplyAssignmentsCore(PortableAssignments assignments, ReadOnlySpan<PortableValue> values)
    {
        for (int index = 0; index < values.Length; index++)
        {
            var path = assignments.Paths[index];
            if (path.Length > 1 && !this.HasParent(path))
            {
                throw Fault(PortableFaultKind.Missing, "An update sets a member of an object that is absent.");
            }

            if (this.count == MaximumEntries)
            {
                this.root = this.Updated(in this.root, this.entries.AsSpan(0, this.count), 0);
                Array.Clear(this.entries, 0, this.count);
                this.count = 0;
                this.replaced = true;
            }

            this.Set(this.entries, ref this.count, path, in values[index], assignments.Shapes[index]);
        }
    }

    /// <summary>Tells whether the object that holds an assigned member exists in the state.</summary>
    private bool HasParent(byte[][] path) =>
        this.HasParentIn(in this.root, this.entries.AsSpan(0, this.count), path);

    private bool HasParentIn(in PortableValue rootValue, ReadOnlySpan<Entry> entriesSpan, byte[][] path)
    {
        int parent = path.Length - 1;
        for (int index = 0; index < entriesSpan.Length; index++)
        {
            ref readonly var entry = ref entriesSpan[index];
            int shared = SharedPrefix(entry.Path, path);
            if (shared >= parent && entry.Path.Length > parent)
            {
                return true;
            }

            if (shared == entry.Path.Length)
            {
                return this.IsObject(this.Walk(entry.Value, path, shared, parent, null, PortableStringFormat.None));
            }
        }

        return this.IsObject(this.Walk(rootValue, path, 0, parent, null, PortableStringFormat.None));
    }

    private bool IsObject(in PortableValue value) => value.Kind switch
    {
        PortableValueKind.Json => value.Element.ValueKind == JsonValueKind.Object,
        PortableValueKind.Composite => this.buffer[value.Offset] == (byte)'{',
        _ => false,
    };

    /// <summary>
    /// Adds one member to a list of changed members and keeps the paths apart: the same path replaces its value,
    /// a path under a listed member changes the value of that member, and a path above listed members replaces them.
    /// </summary>
    private void Set(Entry[] list, ref int held, byte[][] path, in PortableValue value, PortableShape? shape)
    {
        for (int index = 0; index < held; index++)
        {
            ref var entry = ref list[index];
            int shared = SharedPrefix(entry.Path, path);
            if (shared == entry.Path.Length && shared == path.Length)
            {
                entry = new Entry(path, value, shape);
                return;
            }

            if (shared == entry.Path.Length)
            {
                var inner = new Entry(path, value, shape);
                entry = new Entry(entry.Path, this.Updated(in entry.Value, MemoryMarshal.CreateReadOnlySpan(ref inner, 1), shared), null);
                return;
            }

            if (shared != path.Length)
            {
                continue;
            }

            list[index--] = list[--held];
            list[held] = default;
        }

        list[held++] = new Entry(path, value, shape);
    }

    private ReadOnlySpan<byte> Source(in PortableValue value) => value.Kind switch
    {
        PortableValueKind.Json => JsonMarshal.GetRawUtf8Value(value.Element),
        PortableValueKind.Composite => this.buffer.AsSpan(value.Offset, value.Length),
        _ => throw Fault(PortableFaultKind.Type, "An update sets a member of an object."),
    };

    /// <summary>
    /// Writes an object with the listed members set. It copies the bytes of each member that no entry names,
    /// writes each named member in the form of its schema, and adds a named member that the object does not have.
    /// </summary>
    /// <param name="source">The JSON text of the object.</param>
    /// <param name="list">The changed members. No path in the list is the start of another.</param>
    /// <param name="floor">The number of leading path segments that every entry shares with this object.</param>
    /// <param name="depth">The number of path segments that lead to this object.</param>
    private void WriteMerged(ReadOnlySpan<byte> source, ReadOnlySpan<Entry> list, int floor, int depth)
    {
        var reader = new Utf8JsonReader(source);
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            throw Fault(PortableFaultKind.Type, "An update sets a member of an object.");
        }

        ulong done = 0;
        bool first = true;
        this.Append((byte)'{');
        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            int nameStart = (int)reader.TokenStartIndex;
            this.ClassifyPropertyEntries(ref reader, list, floor, depth, ref done, out int exact, out byte[]? under, out bool repeated);

            reader.Read();
            int valueStart = (int)reader.TokenStartIndex;
            reader.Skip();
            int valueEnd = (int)reader.BytesConsumed;
            if (repeated && exact < 0 && under is null)
            {
                continue;
            }

            if (!first)
            {
                this.Append((byte)',');
            }

            first = false;
            this.Append(source[nameStart..valueStart]);
            if (exact >= 0)
            {
                this.Write(in list[exact].Value, list[exact].Shape);
            }
            else if (under is not null)
            {
                this.trail[depth] = under;
                this.WriteMerged(source[valueStart..valueEnd], list, floor, depth + 1);
            }
            else
            {
                this.Append(source[valueStart..valueEnd]);
            }
        }

        for (int index = 0; index < list.Length; index++)
        {
            ref readonly var entry = ref list[index];
            if ((done & (1UL << index)) != 0 || !this.Belongs(in entry, floor, depth))
            {
                continue;
            }

            if (entry.Path.Length != depth + 1)
            {
                throw Fault(PortableFaultKind.Missing, "An update sets a member of an object that is absent.");
            }

            if (!first)
            {
                this.Append((byte)',');
            }

            first = false;
            byte[] rawName = entry.Path[depth];
            if (IsPlainAsciiJsonKey(rawName))
            {
                Span<byte> dest = this.Reserve(rawName.Length + 2);
                dest[0] = (byte)'"';
                rawName.CopyTo(dest[1..]);
                dest[rawName.Length + 1] = (byte)'"';
                this.used += rawName.Length + 2;
            }
            else
            {
                string name = Encoding.UTF8.GetString(rawName);
                this.used += PortableText.Quote(name, this.Reserve((name.Length * 6) + 2));
            }

            this.Limit(0);
            this.Append((byte)':');
            this.Write(in entry.Value, entry.Shape);
        }

        this.Append((byte)'}');
    }

    private static bool IsPlainAsciiJsonKey(ReadOnlySpan<byte> bytes)
    {
        for (int i = 0; i < bytes.Length; i++)
        {
            byte b = bytes[i];
            if (b < 0x20 || b >= 0x7F || b == (byte)'"' || b == (byte)'\\')
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Tells whether an entry sets a member of the object that the writer is in, or of an object under it.</summary>
    private bool Belongs(in Entry entry, int floor, int depth)
    {
        if (entry.Path.Length <= depth)
        {
            return false;
        }

        for (int index = floor; index < depth; index++)
        {
            if (!ReferenceEquals(entry.Path[index], this.trail[index]) && !entry.Path[index].AsSpan().SequenceEqual(this.trail[index]))
            {
                return false;
            }
        }

        return true;
    }

    private void Check(in PortableValue value, PortableShape? shape) => this.Put(in value, shape, write: false);

    private void Write(in PortableValue value, PortableShape? shape) => this.Put(in value, shape, write: true);

    /// <summary>
    /// Writes a value as JSON in the form that the schema gives its place: an integer as a JSON number or an integer
    /// string, a decimal as a decimal string or a JSON number. Without a schema, a value has its own form.
    /// A value that does not fit the place is a failure. With <paramref name="write"/> false it only checks.
    /// </summary>
    private void Put(in PortableValue value, PortableShape? shape, bool write)
    {
        var type = shape?.Type ?? PortableShapeType.Any;
        var format = shape?.Format ?? PortableStringFormat.None;
        bool quoted = type == PortableShapeType.String;
        Span<byte> digits = stackalloc byte[48];
        int length;
        switch (value.Kind)
        {
            case PortableValueKind.Null:
                if (write)
                {
                    this.Append("null"u8);
                }

                return;
            case PortableValueKind.Boolean:
                Require(type is PortableShapeType.Any or PortableShapeType.Boolean, in value, type);
                if (write)
                {
                    this.Append(value.Truth ? "true"u8 : "false"u8);
                }

                return;
            case PortableValueKind.Integer:
                bool safe = !value.IsBig && value.Small >= -PortableText.MaximumSafeInteger && value.Small <= PortableText.MaximumSafeInteger;
                bool outOfBounds = (shape?.Minimum is { } least && (value.IsBig ? value.Big < least : value.Small < least))
                    || (shape?.Maximum is { } most && (value.IsBig ? value.Big > most : value.Small > most));
                Require(
                    type is PortableShapeType.Any or PortableShapeType.Integer or PortableShapeType.Number
                    || (quoted && format is PortableStringFormat.Integer or PortableStringFormat.Decimal),
                    in value,
                    type);
                var whole = value;
                if ((type == PortableShapeType.Integer && (!safe || outOfBounds))
                    || (quoted && format == PortableStringFormat.Integer && outOfBounds)
                    || (format == PortableStringFormat.Decimal && !PortableText.Promote(ref whole)))
                {
                    throw Fault(PortableFaultKind.Overflow, "An integer is outside the range of the form that its schema gives it.");
                }

                if (!write)
                {
                    return;
                }

                quoted |= type == PortableShapeType.Any && !safe;
                length = PortableText.WriteInteger(in value, digits);
                if (length < 0)
                {
                    this.AppendScalar(Encoding.ASCII.GetBytes(PortableText.BigDigits(in value)), quoted);
                    return;
                }

                break;
            case PortableValueKind.Decimal:
                decimal number = value.Number;
                bool integral = decimal.Truncate(number) == number;
                Require(
                    type is PortableShapeType.Any or PortableShapeType.Number
                    || (quoted && format == PortableStringFormat.Decimal)
                    || (integral && (type == PortableShapeType.Integer || (quoted && format == PortableStringFormat.Integer))),
                    in value,
                    type);
                bool decOutOfBounds = (shape?.Minimum is { } decLeast && number < decLeast)
                    || (shape?.Maximum is { } decMost && number > decMost);
                if ((type == PortableShapeType.Integer && (number < -PortableText.MaximumSafeInteger || number > PortableText.MaximumSafeInteger || decOutOfBounds))
                    || (quoted && format == PortableStringFormat.Integer && decOutOfBounds))
                {
                    throw Fault(PortableFaultKind.Overflow, "An integer is outside the range of the form that its schema gives it.");
                }

                quoted |= type == PortableShapeType.Any;
                length = PortableText.WriteDecimal(number, digits);
                break;
            case PortableValueKind.Text:
                Require(type is PortableShapeType.Any or PortableShapeType.String, in value, type);
                if (format == PortableStringFormat.Identifier)
                {
                    RequireIdentifier(Characters(in value));
                }

                if (!write)
                {
                    return;
                }

                if (value.Characters is { } characters)
                {
                    this.used += PortableText.Quote(characters, this.Reserve((characters.Length * 6) + 2));
                    this.Limit(0);
                }
                else
                {
                    this.Append(JsonMarshal.GetRawUtf8Value(value.Element));
                }

                return;
            case PortableValueKind.Duration:
                Require(type == PortableShapeType.Any || (quoted && format is PortableStringFormat.None or PortableStringFormat.Duration), in value, type);
                quoted = true;
                length = PortableText.WriteDuration(value.Milliseconds, digits);
                break;
            case PortableValueKind.Instant:
                Require(type == PortableShapeType.Any || (quoted && format is PortableStringFormat.None or PortableStringFormat.Instant), in value, type);
                quoted = true;
                length = PortableText.WriteInstant(value.Milliseconds, digits);
                break;
            case PortableValueKind.Json:
                if (format == PortableStringFormat.Identifier)
                {
                    Require(value.Element.ValueKind == JsonValueKind.String, in value, type);
                    RequireIdentifier(value.Element.GetString() ?? string.Empty);
                }

                if (write)
                {
                    this.Append(JsonMarshal.GetRawUtf8Value(value.Element));
                }

                return;
            case PortableValueKind.JoinArm:
                if (write)
                {
                    this.WriteJoinArm(in this.joinArms![value.ArmIndex]);
                }

                return;
            case PortableValueKind.JoinArms:
                if (write)
                {
                    this.WriteJoinArms();
                }

                return;
            default:
                if (write)
                {
                    this.Limit(value.Length);
                    this.buffer.AsSpan(value.Offset, value.Length).CopyTo(this.Reserve(value.Length));
                    this.used += value.Length;
                }

                return;
        }

        if (write)
        {
            this.AppendScalar(digits[..length], quoted);
        }
    }

    private void WriteJoinArms()
    {
        this.Append((byte)'[');
        for (int index = 0; index < this.joinArmCount; index++)
        {
            if (index > 0)
            {
                this.Append((byte)',');
            }

            this.WriteJoinArm(in this.joinArms![index]);
        }

        this.Append((byte)']');
    }

    private void WriteJoinArm(in Execution.Continuation.JoinArmOutcome arm)
    {
        this.Append("{\"arm\":"u8);
        this.Write(PortableValue.Text(arm.Arm), null);
        this.Append(",\"outcome\":"u8);
        this.Write(PortableValue.Text(PortableInputs.ArmOutcome(arm.Outcome)), null);
        this.Append(",\"state\":"u8);
        this.Append(JsonMarshal.GetRawUtf8Value(arm.State));
        this.Append((byte)'}');
    }

    private static void RequireIdentifier(string value)
    {
        if (!Bifrost.Services.PortableIdentity.IsValidIdentifier(value))
        {
            throw Fault(PortableFaultKind.Type, "An identifier must start with an ASCII letter or digit and permit only ASCII letters, digits, periods, underscores, colons, and hyphens.");
        }
    }

    private static void Require(bool fits, in PortableValue value, PortableShapeType type)
    {
        if (!fits)
        {
            throw Fault(PortableFaultKind.Type, $"A value of kind {value.Kind} does not fit a place of the schema type {type}.");
        }
    }

    private void AppendScalar(ReadOnlySpan<byte> scalar, bool quoted)
    {
        if (quoted)
        {
            this.Append((byte)'"');
        }

        this.Append(scalar);
        if (quoted)
        {
            this.Append((byte)'"');
        }
    }

    /// <summary>Gives the characters of a string as UTF-8.</summary>
    private bool TryBytes(in PortableValue text, out ReadOnlySpan<byte> utf8)
    {
        if (!TryRaw(in text, out utf8))
        {
            utf8 = Encoding.UTF8.GetBytes(Characters(in text));
        }

        return true;
    }

    /// <summary>Gives a value to the host as JSON. Only a value that the expression made is written and parsed.</summary>
    private JsonElement ToElement(in PortableValue value, PortableShape? shape)
    {
        switch (value.Kind)
        {
            case PortableValueKind.Null when shape is null || shape.Type == PortableShapeType.Any || shape.Nullable:
                return NullElement;
            case PortableValueKind.Boolean when shape is null || shape.Type is PortableShapeType.Any or PortableShapeType.Boolean:
                return value.Truth ? TrueElement : FalseElement;
            case PortableValueKind.Json when shape?.Format != PortableStringFormat.Identifier:
            case PortableValueKind.Text when value.Characters is null
                && (shape is null || (shape.Type is PortableShapeType.Any or PortableShapeType.String && shape.Format != PortableStringFormat.Identifier)):
                return value.Element;
            case PortableValueKind.Text when value.Characters is null && shape?.Format == PortableStringFormat.Identifier:
                RequireIdentifier(Characters(in value));
                return value.Element;
            default:
                int start = this.used;
                this.Write(in value, shape);
                return this.Parse(start);
        }
    }

    private JsonElement Parse(int start)
    {
        var reader = new Utf8JsonReader(this.buffer.AsSpan(start, this.used - start));
        this.counters!.Wrote();
        return JsonElement.ParseValue(ref reader);
    }

    /// <summary>Makes room at the end of the work buffer. A larger buffer is a new array, so a span of the old one stays valid.</summary>
    /// <summary>Charges the characters of a string that the evaluator made, and stops when the transition has no bytes left for them.</summary>
    private string Joined(string text)
    {
        this.joined += text.Length;
        this.Limit(0);
        return text;
    }

    /// <summary>
    /// Stops when a write of <paramref name="size"/> more bytes would pass the bytes that are left in the transition. A quoted
    /// string is checked after it is written, because its room is reserved for the longest escapes and it is often shorter.
    /// </summary>
    private void Limit(int size)
    {
        if (this.used + this.joined + size > this.cap)
        {
            throw Fault(PortableFaultKind.Limit, $"The transition wrote more than {PortableLimits.MaximumBytes} bytes.");
        }
    }

    private Span<byte> Reserve(int size)
    {
        if (this.used + size > this.buffer.Length)
        {
            var larger = new byte[Math.Max(this.buffer.Length * 2, this.used + size)];
            this.buffer.AsSpan(0, this.used).CopyTo(larger);
            this.buffer = larger;
        }

        return this.buffer.AsSpan(this.used, size);
    }

    private void Append(byte value)
    {
        this.Limit(1);
        this.Reserve(1)[0] = value;
        this.used++;
    }

    private void Append(ReadOnlySpan<byte> value)
    {
        this.Limit(value.Length);
        value.CopyTo(this.Reserve(value.Length));
        this.used += value.Length;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ClassifyPropertyEntries(
        ref Utf8JsonReader reader,
        ReadOnlySpan<Entry> list,
        int floor,
        int depth,
        ref ulong done,
        out int exact,
        out byte[]? under,
        out bool repeated)
    {
        exact = -1;
        under = null;
        repeated = false;
        for (int index = 0; index < list.Length; index++)
        {
            ref readonly var entry = ref list[index];
            if (!this.Belongs(in entry, floor, depth) || !reader.ValueTextEquals(entry.Path[depth]))
            {
                continue;
            }

            if ((done & (1UL << index)) != 0)
            {
                repeated = true;
                continue;
            }

            done |= 1UL << index;
            if (entry.Path.Length == depth + 1)
            {
                exact = index;
            }
            else
            {
                under = entry.Path[depth];
            }
        }
    }

    [Bifrost.Conventions.MustScopeResource]
    [Bifrost.Conventions.ResourcePrimitive]
    private readonly ref struct LocalClearScope(Entry[] local, ref int held) : IDisposable
    {
        private readonly Entry[] local = local;
        private readonly ref int held = ref held;

        public void Dispose() => Array.Clear(this.local, 0, this.held);
    }

    /// <summary>One changed member: its path, its new value and the schema of its place.</summary>
    private readonly struct Entry(byte[][] path, PortableValue value, PortableShape? shape)
    {
        public readonly byte[][] Path = path;
        public readonly PortableValue Value = value;
        public readonly PortableShape? Shape = shape;
    }
}
