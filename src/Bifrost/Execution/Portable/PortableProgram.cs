// -----------------------------------------------------------------------
// <copyright file="PortableProgram.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution.Portable;

/// <summary>The JSON type of a node of a pinned schema.</summary>
internal enum PortableShapeType : byte
{
    /// <summary>The schema is not known, so a value keeps its own form.</summary>
    Any,

    /// <summary>An object.</summary>
    Object,

    /// <summary>An array.</summary>
    Array,

    /// <summary>A string.</summary>
    String,

    /// <summary>An integer that is a JSON number.</summary>
    Integer,

    /// <summary>A JSON number.</summary>
    Number,

    /// <summary>A Boolean.</summary>
    Boolean,
}

/// <summary>What a string of a pinned schema holds.</summary>
internal enum PortableStringFormat : byte
{
    /// <summary>A plain string.</summary>
    None,

    /// <summary>An exact decimal.</summary>
    Decimal,

    /// <summary>An integer.</summary>
    Integer,

    /// <summary>A duration.</summary>
    Duration,

    /// <summary>An instant.</summary>
    Instant,

    /// <summary>A portable identifier, such as an operation key.</summary>
    Identifier,
}

/// <summary>
/// One node of a pinned schema, as far as the evaluator needs it. It says in which form a number, a decimal,
/// a duration or an instant is stored, so the evaluator reads a field exactly and writes it back in that form.
/// </summary>
internal sealed class PortableShape
{
    /// <summary>A null literal whose concrete member formats are unconstrained until merged with another branch.</summary>
    internal static readonly PortableShape NullValue = new() { Type = PortableShapeType.Any, Nullable = true };

    /// <summary>A plain string.</summary>
    internal static readonly PortableShape PlainText = new() { Type = PortableShapeType.String };

    /// <summary>A portable identifier string.</summary>
    internal static readonly PortableShape IdentifierText = new() { Type = PortableShapeType.String, Format = PortableStringFormat.Identifier };

    /// <summary>A Boolean.</summary>
    internal static readonly PortableShape Truth = new() { Type = PortableShapeType.Boolean };

    /// <summary>A duration string.</summary>
    internal static readonly PortableShape DurationText = new() { Type = PortableShapeType.String, Format = PortableStringFormat.Duration };

    /// <summary>An instant string.</summary>
    internal static readonly PortableShape InstantText = new() { Type = PortableShapeType.String, Format = PortableStringFormat.Instant };

    /// <summary>Gets the JSON type.</summary>
    public PortableShapeType Type { get; init; }

    /// <summary>Gets what a string holds.</summary>
    public PortableStringFormat Format { get; init; }

    /// <summary>Gets the members of an object, by name.</summary>
    public Dictionary<string, PortableShape>? Properties { get; init; }

    /// <summary>Gets the names of the members that an object must have.</summary>
    public HashSet<string>? Required { get; init; }

    /// <summary>Gets the schema of each array element.</summary>
    public PortableShape? Items { get; init; }

    /// <summary>Gets a value indicating whether the value can be null.</summary>
    public bool Nullable { get; init; }

    /// <summary>Gets a value indicating whether an object refuses members that it does not declare.</summary>
    public bool Closed { get; init; }

    /// <summary>Gets the values of a string that is an enum, or null.</summary>
    public HashSet<string>? Values { get; init; }

    /// <summary>Gets the least number of characters of a string, or of elements of an array, or null.</summary>
    public int? MinimumLength { get; init; }

    /// <summary>Gets the largest number of characters of a string, or of elements of an array, or null.</summary>
    public int? MaximumLength { get; init; }

    /// <summary>Gets the least value of an integer, or null.</summary>
    public long? Minimum { get; init; }

    /// <summary>Gets the largest value of an integer, or null.</summary>
    public long? Maximum { get; init; }

    /// <summary>Gets the precomputed property names of a closed object shape with at most 64 members.</summary>
    public string[]? MemberNames { get; init; }

    /// <summary>Gets the precomputed UTF-8 property names aligned with <see cref="MemberNames"/>.</summary>
    public byte[][]? MemberUtf8Names { get; init; }

    /// <summary>Gets the precomputed member shapes aligned with <see cref="MemberNames"/>.</summary>
    public PortableShape[]? MemberShapes { get; init; }

    /// <summary>Gets the bitmask of required members aligned with <see cref="MemberNames"/>.</summary>
    public ulong RequiredMask { get; init; }

    /// <summary>Gets a value indicating whether closed-object bitmask validation is precomputed for this shape.</summary>
    public bool SupportsClosedBitmask { get; init; }

    /// <summary>Reads a shape of the closed schema profile.</summary>
    /// <param name="shape">The shape as JSON.</param>
    /// <returns>The shape.</returns>
    public static PortableShape Read(JsonElement shape)
    {
        string? type = shape.ValueKind == JsonValueKind.Object && shape.TryGetProperty("type", out var name) ? name.GetString() : null;
        if (type is null)
        {
            return new PortableShape();
        }

        bool nullable = shape.TryGetProperty("nullable", out var flag) && flag.ValueKind == JsonValueKind.True;
        return type switch
        {
            "object" => ReadObjectShape(shape, nullable),
            "array" => new PortableShape
            {
                Type = PortableShapeType.Array,
                Items = shape.TryGetProperty("items", out var items) ? Read(items) : null,
                Nullable = nullable,
                MinimumLength = Number(shape, "minItems"),
                MaximumLength = Number(shape, "maxItems"),
            },
            "string" => ReadStringShape(shape, nullable),
            "integer" => new PortableShape
            {
                Type = PortableShapeType.Integer,
                Nullable = nullable,
                Minimum = shape.TryGetProperty("minimum", out var minimum) ? minimum.GetInt64() : null,
                Maximum = shape.TryGetProperty("maximum", out var maximum) ? maximum.GetInt64() : null,
            },
            "number" => new PortableShape { Type = PortableShapeType.Number, Nullable = nullable },
            "boolean" => nullable ? new PortableShape { Type = PortableShapeType.Boolean, Nullable = true } : Truth,
            _ => new PortableShape(),
        };
    }

    private static PortableShape ReadObjectShape(JsonElement shape, bool nullable)
    {
        var properties = new Dictionary<string, PortableShape>(StringComparer.Ordinal);
        if (shape.TryGetProperty("properties", out var members) && members.ValueKind == JsonValueKind.Object)
        {
            foreach (var member in members.EnumerateObject())
            {
                properties[member.Name] = Read(member.Value);
            }
        }

        var required = new HashSet<string>(StringComparer.Ordinal);
        if (shape.TryGetProperty("required", out var names) && names.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in names.EnumerateArray())
            {
                required.Add(item.GetString()!);
            }
        }

        bool isClosed = shape.TryGetProperty("closed", out var closed) && closed.ValueKind == JsonValueKind.True;
        return BuildObjectShape(properties, required, nullable, isClosed);
    }

    private static PortableShape BuildObjectShape(
        Dictionary<string, PortableShape> properties,
        HashSet<string> required,
        bool nullable,
        bool isClosed)
    {
        if (!isClosed || properties.Count > 64)
        {
            return new PortableShape
            {
                Type = PortableShapeType.Object,
                Properties = properties,
                Required = required,
                Nullable = nullable,
                Closed = isClosed,
            };
        }

        var memberNames = new string[properties.Count];
        var memberUtf8Names = new byte[properties.Count][];
        var memberShapes = new PortableShape[properties.Count];
        ulong requiredMask = 0;
        bool hasNulName = false;
        int index = 0;
        foreach (var pair in properties)
        {
            memberNames[index] = pair.Key;
            memberUtf8Names[index] = Encoding.UTF8.GetBytes(pair.Key);
            memberShapes[index] = pair.Value;
            if (required.Contains(pair.Key))
            {
                requiredMask |= 1UL << index;
            }

            hasNulName |= pair.Key.Contains('\0', StringComparison.Ordinal);
            index++;
        }

        bool supportsBitmask = !hasNulName && System.Numerics.BitOperations.PopCount(requiredMask) == required.Count;
        return new PortableShape
        {
            Type = PortableShapeType.Object,
            Properties = properties,
            Required = required,
            Nullable = nullable,
            Closed = isClosed,
            MemberNames = supportsBitmask ? memberNames : null,
            MemberUtf8Names = supportsBitmask ? memberUtf8Names : null,
            MemberShapes = supportsBitmask ? memberShapes : null,
            RequiredMask = supportsBitmask ? requiredMask : 0,
            SupportsClosedBitmask = supportsBitmask,
        };
    }

    private static PortableShape ReadStringShape(JsonElement shape, bool nullable)
    {
        string? format = shape.TryGetProperty("format", out var meaning) ? meaning.GetString() : null;
        HashSet<string>? values = null;
        if (shape.TryGetProperty("values", out var list) && list.ValueKind == JsonValueKind.Array)
        {
            values = new HashSet<string>(StringComparer.Ordinal);
            foreach (var value in list.EnumerateArray())
            {
                values.Add(value.GetString()!);
            }
        }

        return new PortableShape
        {
            Type = PortableShapeType.String,
            Format = format switch
            {
                "decimal" => PortableStringFormat.Decimal,
                "integer" => PortableStringFormat.Integer,
                "duration" => PortableStringFormat.Duration,
                "instant" => PortableStringFormat.Instant,
                _ => PortableStringFormat.None,
            },
            Nullable = nullable,
            Values = values,
            MinimumLength = Number(shape, "minLength"),
            MaximumLength = Number(shape, "maxLength"),
        };
    }

    private static int? Number(JsonElement shape, string name) =>
        shape.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.Number ? value.GetInt32() : null;

    /// <summary>Makes the shape of an object from its known members. A member that is not listed has no known shape.</summary>
    /// <param name="members">The members and their shapes. A null shape is a member whose schema is not known.</param>
    /// <returns>The shape.</returns>
    public static PortableShape Object(params (string Name, PortableShape? Shape)[] members)
    {
        var properties = new Dictionary<string, PortableShape>(StringComparer.Ordinal);
        foreach (var (name, shape) in members)
        {
            if (shape is not null)
            {
                properties[name] = shape;
            }
        }

        return new PortableShape { Type = PortableShapeType.Object, Properties = properties };
    }

    /// <summary>Makes the shape of an array.</summary>
    /// <param name="items">The shape of each element, or null when it is not known.</param>
    /// <returns>The shape.</returns>
    public static PortableShape Array(PortableShape? items) => new() { Type = PortableShapeType.Array, Items = items };

    /// <summary>Gives the shape of a member.</summary>
    /// <param name="name">The member name.</param>
    /// <returns>The shape, or null when the schema does not declare the member.</returns>
    public PortableShape? Member(string name) =>
        this.Properties is { } properties && properties.TryGetValue(name, out var member) ? member : null;
}

/// <summary>The operations of a compiled expression.</summary>
internal enum PortableOpCode : byte
{
    /// <summary>Pushes a constant.</summary>
    Literal,

    /// <summary>Pushes the value at a path of a named input.</summary>
    Field,

    /// <summary>Replaces the top value with the value at a member path of it.</summary>
    Member,

    /// <summary>Negates a Boolean.</summary>
    Not,

    /// <summary>Gives the number of elements of an array.</summary>
    Length,

    /// <summary>Gives the base-10 string of an integer.</summary>
    IntegerToString,

    /// <summary>Compares two values for equality.</summary>
    Equal,

    /// <summary>Compares two values for inequality.</summary>
    NotEqual,

    /// <summary>Tests that the left value is less than the right value.</summary>
    LessThan,

    /// <summary>Tests that the left value is at most the right value.</summary>
    LessThanOrEqual,

    /// <summary>Tests that the left value is greater than the right value.</summary>
    GreaterThan,

    /// <summary>Tests that the left value is at least the right value.</summary>
    GreaterThanOrEqual,

    /// <summary>Adds two values.</summary>
    Add,

    /// <summary>Subtracts the right value from the left value.</summary>
    Subtract,

    /// <summary>Reads the element of an array at a position.</summary>
    Index,

    /// <summary>Continues at another operation.</summary>
    Jump,

    /// <summary>Takes a Boolean and continues at another operation when it is false.</summary>
    JumpIfFalse,

    /// <summary>Continues at another operation when the top is false. Removes the top when it is true.</summary>
    JumpIfFalseKeep,

    /// <summary>Continues at another operation when the top is true. Removes the top when it is false.</summary>
    JumpIfTrueKeep,

    /// <summary>Fails when the top is not a Boolean.</summary>
    RequireBoolean,

    /// <summary>Makes an object from the values of its members.</summary>
    MakeObject,

    /// <summary>Makes an array from its elements.</summary>
    MakeArray,

    /// <summary>Joins strings.</summary>
    Join,

    /// <summary>Copies a value and sets members of the copy.</summary>
    MakeUpdate,

    /// <summary>Sets members of the state in place.</summary>
    AssignState,
}

/// <summary>One operation of a compiled expression.</summary>
/// <param name="code">The operation.</param>
/// <param name="a">The first operand: a table index or a target.</param>
/// <param name="b">The second operand: a count.</param>
internal readonly struct PortableOp(PortableOpCode code, int a = 0, int b = 0)
{
    /// <summary>Gets the operation.</summary>
    public PortableOpCode Code { get; } = code;

    /// <summary>Gets the first operand.</summary>
    public int A { get; } = a;

    /// <summary>Gets the second operand.</summary>
    public int B { get; } = b;
}

/// <summary>A field of a named input: the input, the path in UTF-8 segments, and how the leaf is stored.</summary>
/// <param name="input">The position of the input in the arguments, or -1 for a member read of the value on the stack.</param>
/// <param name="segments">The member names of the path as UTF-8.</param>
/// <param name="required">For each segment, true when the schema requires the member.</param>
/// <param name="format">What a string at the path holds.</param>
internal sealed class PortableField(int input, byte[][] segments, bool[] required, PortableStringFormat format)
{
    /// <summary>Gets the position of the input in the arguments.</summary>
    public int Input { get; } = input;

    /// <summary>Gets the member names of the path as UTF-8.</summary>
    public byte[][] Segments { get; } = segments;

    /// <summary>Gets, for each segment, a value that tells whether the schema requires the member.</summary>
    public bool[] Required { get; } = required;

    /// <summary>Gets what a string at the path holds.</summary>
    public PortableStringFormat Format { get; } = format;
}

/// <summary>The members that one <c>update</c> sets: each path and the schema at the path.</summary>
/// <param name="paths">The path of each member as UTF-8 segments.</param>
/// <param name="shapes">The schema of each member, or null when it is not known.</param>
internal sealed class PortableAssignments(byte[][][] paths, PortableShape?[] shapes)
{
    /// <summary>Gets the path of each member.</summary>
    public byte[][][] Paths { get; } = paths;

    /// <summary>Gets the schema of each member.</summary>
    public PortableShape?[] Shapes { get; } = shapes;
}

/// <summary>The members of one constructed object, or the element schema of one constructed array.</summary>
/// <param name="names">The JSON text of each member name with its colon.</param>
/// <param name="shapes">The schema of each member or element, or null when it is not known.</param>
internal sealed class PortableMembers(byte[][] names, PortableShape?[] shapes)
{
    /// <summary>Gets the JSON text of each member name with its colon.</summary>
    public byte[][] Names { get; } = names;

    /// <summary>Gets the schema of each member. An array has one entry, the schema of its elements.</summary>
    public PortableShape?[] Shapes { get; } = shapes;
}

/// <summary>A document that cannot become a plan. The type checker of the compiler reports the same fault with its stable id.</summary>
/// <param name="message">The description.</param>
internal sealed class PortablePlanException(string message) : InvalidOperationException(message);

/// <summary>
/// One expression as a flat program: a postfix array of operations with integer operands. Field paths are already
/// split into UTF-8 segments and constants are already decoded, so evaluation hashes no string and looks up no name.
/// </summary>
internal sealed class PortableProgram
{
    /// <summary>The deepest nesting of an expression that the contract allows.</summary>
    internal const int MaximumDepth = PortableLimits.MaximumDepth;

    private PortableProgram(
        string id,
        PortableOp[] ops,
        PortableValue[] literals,
        PortableField[] fields,
        PortableAssignments[] assignments,
        PortableMembers[] members,
        PortableShape? result,
        int stack,
        bool inPlace)
    {
        this.Id = id;
        this.Ops = ops;
        this.Literals = literals;
        this.Fields = fields;
        this.Assignments = assignments;
        this.Members = members;
        this.Result = result;
        this.Stack = stack;
        this.InPlace = inPlace;
    }

    /// <summary>Gets the identifier of the function position.</summary>
    public string Id { get; }

    /// <summary>Gets the operations in evaluation order.</summary>
    public PortableOp[] Ops { get; }

    /// <summary>Gets the decoded constants.</summary>
    public PortableValue[] Literals { get; }

    /// <summary>Gets the fields that the program reads.</summary>
    public PortableField[] Fields { get; }

    /// <summary>Gets the member lists of the <c>update</c> expressions.</summary>
    public PortableAssignments[] Assignments { get; }

    /// <summary>Gets the member lists of the constructed objects and arrays.</summary>
    public PortableMembers[] Members { get; }

    /// <summary>Gets the schema of the result, or null when it is not known.</summary>
    public PortableShape? Result { get; }

    /// <summary>
    /// Gets the number of bytes that the program holds, counted from its tables. The count is an estimate that the
    /// cache of compiled programs charges against its limits. It is not a measurement of the heap.
    /// </summary>
    public long EstimatedBytes
    {
        get
        {
            long bytes = 128L + this.Id.Length * 2L
                + (this.Ops.Length * (long)Unsafe.SizeOf<PortableOp>())
                + (this.Literals.Length * (long)Unsafe.SizeOf<PortableValue>());
            foreach (ref readonly var literal in this.Literals.AsSpan())
            {
                if (literal.Characters is { } characters)
                {
                    bytes += 24L + (characters.Length * 2L);
                }
            }

            foreach (var read in this.Fields)
            {
                bytes += 64 + read.Segments.Sum(static segment => 24L + segment.Length);
            }

            foreach (var assignment in this.Assignments)
            {
                bytes += MeasureAssignment(assignment);
            }

            foreach (var member in this.Members)
            {
                bytes += 64 + member.Names.Sum(static name => 24L + name.Length);
            }

            return bytes;
        }
    }

    private static long MeasureAssignment(PortableAssignments assignment)
    {
        long total = 64;
        foreach (var path in assignment.Paths)
        {
            total += 24L;
            foreach (var segment in path)
            {
                total += 24L + segment.Length;
            }
        }

        return total;
    }

    /// <summary>Gets the most values that the program holds at one time.</summary>
    public int Stack { get; }

    /// <summary>
    /// Gets a value that tells whether the program changes the state in place. Such a program leaves no value:
    /// it sets members of the first input, which is the state.
    /// </summary>
    public bool InPlace { get; }

    /// <summary>Compiles one expression.</summary>
    /// <param name="id">The identifier of the function position.</param>
    /// <param name="expression">The expression as JSON.</param>
    /// <param name="inputs">The names of the inputs of the position, in argument order.</param>
    /// <param name="shapes">The schema of each input, or null when it is not known.</param>
    /// <param name="result">The schema of the result, or null when it is not known.</param>
    /// <param name="state">
    /// True for a position that gives the next state from the state, such as a step. The program then changes
    /// the state in place when the expression is the state, an update of the state, or a choice between such forms.
    /// </param>
    /// <returns>The program.</returns>
    /// <exception cref="PortablePlanException">The expression is not in the contract, or it names an input that the position does not have.</exception>
    public static PortableProgram Compile(
        string id, JsonElement expression, ReadOnlySpan<string> inputs, ReadOnlySpan<PortableShape?> shapes, PortableShape? result, bool state = false)
    {
        var builder = new Builder(id, inputs.ToArray(), shapes.ToArray());
        bool inPlace = state && builder.IsStateForm(expression);
        if (inPlace)
        {
            builder.EmitState(expression, result, 1);
        }
        else
        {
            builder.Emit(expression, result, 1);
        }

        return new PortableProgram(
            id,
            [.. builder.Ops],
            [.. builder.Literals],
            [.. builder.Fields],
            [.. builder.Assignments],
            [.. builder.Members],
            result,
            builder.Deepest,
            inPlace);
    }

    private static byte[][] Segments(string id, JsonElement path)
    {
        if (path.GetArrayLength() > MaximumDepth)
        {
            throw new PortablePlanException($"The expression of '{id}' cannot be planned: a path has more than {MaximumDepth} member names.");
        }

        var segments = new byte[path.GetArrayLength()][];
        int index = 0;
        foreach (var segment in path.EnumerateArray())
        {
            segments[index++] = Encoding.UTF8.GetBytes(segment.GetString()!);
        }

        return segments;
    }

    /// <summary>Compiles one expression tree into the tables of a program and tracks how many values it holds.</summary>
    private sealed class Builder(string id, string[] inputs, PortableShape?[] shapes)
    {
        private int depth;

        public List<PortableOp> Ops { get; } = [];

        public List<PortableValue> Literals { get; } = [];

        public List<PortableField> Fields { get; } = [];

        public List<PortableAssignments> Assignments { get; } = [];

        public List<PortableMembers> Members { get; } = [];

        public int Deepest { get; private set; }

        /// <summary>Tells whether an expression can change the state in place.</summary>
        public bool IsStateForm(JsonElement expression) => this.Kind(expression) switch
        {
            "field" => this.IsWholeState(expression),
            "update" => this.IsWholeState(expression.GetProperty("target")),
            "if" => this.IsStateForm(expression.GetProperty("then")) && this.IsStateForm(expression.GetProperty("else")),
            _ => false,
        };

        /// <summary>
        /// Emits an expression that changes the state in place. An update first evaluates every value against the
        /// state from before the update, and then sets the members in order.
        /// </summary>
        public void EmitState(JsonElement expression, PortableShape? result, int level)
        {
            if (level > MaximumDepth)
            {
                throw this.Refuse($"an expression is nested deeper than {MaximumDepth}");
            }

            switch (this.Kind(expression))
            {
                case "field":
                    return;
                case "update":
                    this.Add(new PortableOp(PortableOpCode.AssignState, this.EmitAssignments(expression, result, level), expression.GetProperty("set").GetArrayLength()));
                    this.depth -= expression.GetProperty("set").GetArrayLength();
                    return;
                default:
                    this.Emit(expression.GetProperty("condition"), PortableShape.Truth, level + 1);
                    int toElse = this.Add(new PortableOp(PortableOpCode.JumpIfFalse));
                    this.depth--;
                    this.EmitState(expression.GetProperty("then"), result, level + 1);
                    int toEnd = this.Add(new PortableOp(PortableOpCode.Jump));
                    this.Ops[toElse] = new PortableOp(PortableOpCode.JumpIfFalse, this.Ops.Count);
                    this.EmitState(expression.GetProperty("else"), result, level + 1);
                    this.Ops[toEnd] = new PortableOp(PortableOpCode.Jump, this.Ops.Count);
                    return;
            }
        }

        /// <summary>Emits an expression that leaves one value.</summary>
        public void Emit(JsonElement expression, PortableShape? want, int level)
        {
            if (level > MaximumDepth)
            {
                throw this.Refuse($"an expression is nested deeper than {MaximumDepth}");
            }

            switch (this.Kind(expression))
            {
                case "literal":
                    this.Literals.Add(this.Literal(expression.GetProperty("value")));
                    this.Push(new PortableOp(PortableOpCode.Literal, this.Literals.Count - 1));
                    break;
                case "field":
                    this.Fields.Add(this.Field(expression));
                    this.Push(new PortableOp(PortableOpCode.Field, this.Fields.Count - 1));
                    break;
                case "member":
                    var operand = expression.GetProperty("operand");
                    if (this.Kind(operand) is "field" or "member")
                    {
                        throw this.Refuse("a member read of a field or member read has a shorter form with one longer path");
                    }

                    if (expression.GetProperty("path").GetArrayLength() == 0)
                    {
                        throw this.Refuse("a member read names at least one member");
                    }

                    this.Emit(operand, null, level + 1);
                    this.Fields.Add(Read(-1, this.ShapeOf(operand), expression.GetProperty("path")));
                    this.Add(new PortableOp(PortableOpCode.Member, this.Fields.Count - 1));
                    break;
                case "unary":
                    this.Emit(expression.GetProperty("operand"), null, level + 1);
                    this.Add(new PortableOp(expression.GetProperty("op").GetString() switch
                    {
                        "not" => PortableOpCode.Not,
                        "length" => PortableOpCode.Length,
                        "integer-to-string" => PortableOpCode.IntegerToString,
                        var other => throw this.Refuse($"the unary operator '{other}' is not in the contract"),
                    }));
                    break;
                case "binary":
                    var leftExpr = expression.GetProperty("left");
                    this.Emit(leftExpr, null, level + 1);
                    this.Emit(expression.GetProperty("right"), null, level + 1);
                    string? binaryKind = expression.GetProperty("op").GetString();
                    var indexFormat = binaryKind == "index" && this.ShapeOf(leftExpr)?.Items is { Type: PortableShapeType.String } itemFormatShape
                        ? (int)itemFormatShape.Format
                        : 0;
                    this.Add(new PortableOp(
                        binaryKind switch
                        {
                            "equal" => PortableOpCode.Equal,
                            "not-equal" => PortableOpCode.NotEqual,
                            "less-than" => PortableOpCode.LessThan,
                            "less-than-or-equal" => PortableOpCode.LessThanOrEqual,
                            "greater-than" => PortableOpCode.GreaterThan,
                            "greater-than-or-equal" => PortableOpCode.GreaterThanOrEqual,
                            "add" => PortableOpCode.Add,
                            "subtract" => PortableOpCode.Subtract,
                            "index" => PortableOpCode.Index,
                            var other => throw this.Refuse($"the binary operator '{other}' is not in the contract"),
                        },
                        indexFormat));
                    this.depth--;
                    break;
                case "all":
                    this.EmitShortCircuit(expression, PortableOpCode.JumpIfFalseKeep, level);
                    break;
                case "any":
                    this.EmitShortCircuit(expression, PortableOpCode.JumpIfTrueKeep, level);
                    break;
                case "if":
                    this.Emit(expression.GetProperty("condition"), PortableShape.Truth, level + 1);
                    int toElse = this.Add(new PortableOp(PortableOpCode.JumpIfFalse));
                    this.depth--;
                    this.Emit(expression.GetProperty("then"), want, level + 1);
                    int toEnd = this.Add(new PortableOp(PortableOpCode.Jump));
                    this.depth--;
                    this.Ops[toElse] = new PortableOp(PortableOpCode.JumpIfFalse, this.Ops.Count);
                    this.Emit(expression.GetProperty("else"), want, level + 1);
                    this.Ops[toEnd] = new PortableOp(PortableOpCode.Jump, this.Ops.Count);
                    break;
                case "object":
                    this.EmitObject(expression.GetProperty("members"), want, level);
                    break;
                case "array":
                    var items = expression.GetProperty("items");
                    var itemShape = want?.Items ?? this.ShapeOf(expression)?.Items;
                    foreach (var item in items.EnumerateArray())
                    {
                        this.Emit(item, itemShape, level + 1);
                    }

                    this.Members.Add(new PortableMembers([], [itemShape]));
                    this.depth -= items.GetArrayLength();
                    this.Push(new PortableOp(PortableOpCode.MakeArray, this.Members.Count - 1, items.GetArrayLength()));
                    break;
                case "text":
                    var parts = expression.GetProperty("parts");
                    foreach (var part in parts.EnumerateArray())
                    {
                        this.Emit(part, PortableShape.PlainText, level + 1);
                    }

                    this.depth -= parts.GetArrayLength();
                    this.Push(new PortableOp(PortableOpCode.Join, 0, parts.GetArrayLength()));
                    break;
                case "update":
                    this.Emit(expression.GetProperty("target"), want, level + 1);
                    int table = this.EmitAssignments(expression, want, level);
                    int count = expression.GetProperty("set").GetArrayLength();
                    this.depth -= count + 1;
                    this.Push(new PortableOp(PortableOpCode.MakeUpdate, table, count));
                    break;
                case var other:
                    throw this.Refuse($"the expression kind '{other}' is not in the contract");
            }
        }

        private string? Kind(JsonElement expression) =>
            expression.ValueKind == JsonValueKind.Object && expression.TryGetProperty("kind", out var kind) && kind.ValueKind == JsonValueKind.String
                ? kind.GetString()
                : throw this.Refuse("an expression is an object with a kind");

        private bool IsWholeState(JsonElement expression) =>
            this.Kind(expression) == "field"
            && expression.GetProperty("path").GetArrayLength() == 0
            && inputs.Length > 0
            && expression.GetProperty("input").GetString() == inputs[0];

        private PortablePlanException Refuse(string reason) => new($"The expression of '{id}' cannot be planned: {reason}.");

        private int Add(PortableOp op)
        {
            this.Ops.Add(op);
            return this.Ops.Count - 1;
        }

        private void Push(PortableOp op)
        {
            this.Ops.Add(op);
            this.depth++;
            this.Deepest = Math.Max(this.Deepest, this.depth);
        }

        /// <summary>Emits the values of the members that an update sets, and gives the index of their table.</summary>
        private int EmitAssignments(JsonElement update, PortableShape? target, int level)
        {
            var set = update.GetProperty("set");
            var paths = new byte[set.GetArrayLength()][][];
            var memberShapes = new PortableShape?[paths.Length];
            int index = 0;
            foreach (var assignment in set.EnumerateArray())
            {
                var path = assignment.GetProperty("path");
                if (path.GetArrayLength() == 0)
                {
                    throw this.Refuse("an update sets a member, so its path is not empty");
                }

                var shape = target;
                foreach (var segment in path.EnumerateArray())
                {
                    shape = shape?.Member(segment.GetString()!);
                }

                paths[index] = Segments(id, path);
                memberShapes[index++] = shape;
                this.Emit(assignment.GetProperty("value"), shape, level + 1);
            }

            this.Assignments.Add(new PortableAssignments(paths, memberShapes));
            return this.Assignments.Count - 1;
        }

        private void EmitShortCircuit(JsonElement expression, PortableOpCode jump, int level)
        {
            var operands = expression.GetProperty("operands");
            int count = operands.GetArrayLength();
            if (count == 0)
            {
                throw this.Refuse("a list of operands is not empty");
            }

            var jumps = new List<int>(count);
            int index = 0;
            foreach (var operand in operands.EnumerateArray())
            {
                this.Emit(operand, PortableShape.Truth, level + 1);
                if (++index >= count)
                {
                    continue;
                }

                jumps.Add(this.Add(new PortableOp(jump)));
                this.depth--;
            }

            this.Add(new PortableOp(PortableOpCode.RequireBoolean));
            foreach (int at in jumps)
            {
                this.Ops[at] = new PortableOp(jump, this.Ops.Count);
            }
        }

        private void EmitObject(JsonElement members, PortableShape? want, int level)
        {
            var names = new List<byte[]>();
            var memberShapes = new List<PortableShape?>();
            foreach (var member in members.EnumerateObject())
            {
                var shape = want?.Member(member.Name);
                names.Add(PortableText.QuoteName(member.Name, colon: true));
                memberShapes.Add(shape);
                this.Emit(member.Value, shape, level + 1);
            }

            this.Members.Add(new PortableMembers([.. names], [.. memberShapes]));
            this.depth -= names.Count;
            this.Push(new PortableOp(PortableOpCode.MakeObject, this.Members.Count - 1, names.Count));
        }

        private PortableField Field(JsonElement expression)
        {
            string name = expression.GetProperty("input").GetString()!;
            int input = Array.IndexOf(inputs, name);
            if (input < 0)
            {
                throw this.Refuse($"the position has no input '{name}'");
            }

            return this.Read(input, shapes[input], expression.GetProperty("path"));
        }

        /// <summary>Makes the read of a path from a value of a known schema: which members the schema requires, and how the leaf is stored.</summary>
        private PortableField Read(int input, PortableShape? shape, JsonElement path)
        {
            var required = new bool[path.GetArrayLength()];
            int index = 0;
            foreach (var segment in path.EnumerateArray())
            {
                string member = segment.GetString()!;
                required[index++] = shape?.Required?.Contains(member) == true;
                shape = shape?.Member(member);
            }

            return new PortableField(input, Segments(id, path), required, shape?.Type == PortableShapeType.String ? shape.Format : PortableStringFormat.None);
        }

        /// <summary>
        /// Gives the schema of the value of an expression, as far as the plan knows it, or null. A member read uses it
        /// to know which members are required and how a string at its path is stored. A constructed object has the
        /// members that it sets, and a choice has a schema only when both branches have the same one.
        /// </summary>
        private PortableShape? ShapeOf(JsonElement expression)
        {
            switch (this.Kind(expression))
            {
                case "literal":
                    return expression.GetProperty("value").GetProperty("type").GetString() switch
                    {
                        "null" => PortableShape.NullValue,
                        "boolean" => PortableShape.Truth,
                        "integer" => new PortableShape { Type = PortableShapeType.Integer },
                        "integer-string" => new PortableShape { Type = PortableShapeType.String, Format = PortableStringFormat.Integer },
                        "decimal" => new PortableShape { Type = PortableShapeType.String, Format = PortableStringFormat.Decimal },
                        "string" => PortableShape.PlainText,
                        "duration" => PortableShape.DurationText,
                        "instant" => PortableShape.InstantText,
                        _ => null,
                    };
                case "field":
                    string name = expression.GetProperty("input").GetString()!;
                    int input = Array.IndexOf(inputs, name);
                    return input < 0 ? null : Walk(shapes[input], expression.GetProperty("path"));
                case "member":
                    return Walk(this.ShapeOf(expression.GetProperty("operand")), expression.GetProperty("path"));
                case "unary":
                    return expression.GetProperty("op").GetString() switch
                    {
                        "not" => PortableShape.Truth,
                        "length" => new PortableShape { Type = PortableShapeType.Integer },
                        _ => PortableShape.PlainText,
                    };
                case "binary":
                    return expression.GetProperty("op").GetString() switch
                    {
                        "index" => this.ShapeOf(expression.GetProperty("left"))?.Items,
                        "add" or "subtract" => this.Sum(expression),
                        _ => PortableShape.Truth,
                    };
                case "all" or "any":
                    return PortableShape.Truth;
                case "if":
                    return MergeShapes(this.ShapeOf(expression.GetProperty("then")), this.ShapeOf(expression.GetProperty("else")));
                case "object":
                    var members = new List<(string Name, PortableShape? Shape)>();
                    foreach (var member in expression.GetProperty("members").EnumerateObject())
                    {
                        members.Add((member.Name, this.ShapeOf(member.Value)));
                    }

                    return PortableShape.Object([.. members]);
                case "array":
                    PortableShape? arrayItem = null;
                    bool firstItem = true;
                    foreach (var element in expression.GetProperty("items").EnumerateArray())
                    {
                        var nextItem = this.ShapeOf(element);
                        arrayItem = firstItem ? nextItem : MergeShapes(arrayItem, nextItem);
                        firstItem = false;
                    }

                    return PortableShape.Array(arrayItem);
                case "text":
                    return PortableShape.PlainText;
                case "update":
                    return this.ShapeOf(expression.GetProperty("target"));
                default:
                    return null;
            }
        }

        private static PortableShape? MergeShapes(PortableShape? left, PortableShape? right)
        {
            if (ReferenceEquals(left, right))
            {
                return left;
            }

            if (left is null || right is null)
            {
                return null;
            }

            if (ReferenceEquals(left, PortableShape.NullValue))
            {
                return WithNullable(right);
            }

            if (ReferenceEquals(right, PortableShape.NullValue))
            {
                return WithNullable(left);
            }

            if (left.Type != right.Type || left.Format != right.Format)
            {
                return null;
            }

            return left.Type switch
            {
                PortableShapeType.Array => new PortableShape
                {
                    Type = PortableShapeType.Array,
                    Nullable = left.Nullable || right.Nullable,
                    Items = MergeShapes(left.Items, right.Items),
                },
                PortableShapeType.Object => MergeObjectShapes(left, right),
                _ => left.Nullable == right.Nullable
                    ? left
                    : new PortableShape
                    {
                        Type = left.Type,
                        Format = left.Format,
                        Nullable = true,
                    },
            };
        }

        private static PortableShape MergeObjectShapes(PortableShape left, PortableShape right)
        {
            var properties = MergeCommonProperties(left.Properties, right.Properties);
            HashSet<string>? required = null;
            if (left.Required is not null && right.Required is not null)
            {
                required = new HashSet<string>(left.Required, StringComparer.Ordinal);
                required.IntersectWith(right.Required);
            }

            return new PortableShape
            {
                Type = PortableShapeType.Object,
                Properties = properties,
                Required = required,
                Nullable = left.Nullable || right.Nullable,
                Closed = left.Closed && right.Closed,
            };
        }

        private static Dictionary<string, PortableShape> MergeCommonProperties(
            Dictionary<string, PortableShape>? leftProperties,
            Dictionary<string, PortableShape>? rightProperties)
        {
            var properties = new Dictionary<string, PortableShape>(StringComparer.Ordinal);
            if (leftProperties is null || rightProperties is null)
            {
                return properties;
            }

            foreach (var (name, leftMember) in leftProperties)
            {
                if (rightProperties.TryGetValue(name, out var rightMember) && MergeShapes(leftMember, rightMember) is { } merged)
                {
                    properties[name] = merged;
                }
            }

            return properties;
        }

        private static PortableShape WithNullable(PortableShape shape) =>
            shape.Nullable
                ? shape
                : new PortableShape
                {
                    Type = shape.Type,
                    Format = shape.Format,
                    Properties = shape.Properties,
                    Required = shape.Required,
                    Items = shape.Items,
                    Nullable = true,
                    Closed = shape.Closed,
                    Values = shape.Values,
                    MinimumLength = shape.MinimumLength,
                    MaximumLength = shape.MaximumLength,
                    Minimum = shape.Minimum,
                    Maximum = shape.Maximum,
                };

        /// <summary>Gives the schema of a sum or difference without inheriting range or nullability facets from its operands.</summary>
        private PortableShape? Sum(JsonElement expression)
        {
            bool subtract = expression.GetProperty("op").GetString() == "subtract";
            var left = this.ShapeOf(expression.GetProperty("left"));
            var right = this.ShapeOf(expression.GetProperty("right"));
            if (!subtract && (left?.Format == PortableStringFormat.Instant || right?.Format == PortableStringFormat.Instant))
            {
                return PortableShape.InstantText;
            }

            if (left is null || right is null)
            {
                return null;
            }

            if (left.Format == PortableStringFormat.Duration && right.Format == PortableStringFormat.Duration)
            {
                return PortableShape.DurationText;
            }

            if (left.Format == PortableStringFormat.Instant && right.Format == PortableStringFormat.Duration)
            {
                return PortableShape.InstantText;
            }

            if (subtract && left.Format == PortableStringFormat.Instant && right.Format == PortableStringFormat.Instant)
            {
                return PortableShape.DurationText;
            }

            bool leftDecimal = left.Type == PortableShapeType.Number || left.Format == PortableStringFormat.Decimal;
            bool rightDecimal = right.Type == PortableShapeType.Number || right.Format == PortableStringFormat.Decimal;
            bool leftInteger = left.Type == PortableShapeType.Integer || left.Format == PortableStringFormat.Integer;
            bool rightInteger = right.Type == PortableShapeType.Integer || right.Format == PortableStringFormat.Integer;
            if ((!leftInteger && !leftDecimal) || (!rightInteger && !rightDecimal))
            {
                return null;
            }

            if (leftDecimal || rightDecimal)
            {
                return left.Format == PortableStringFormat.Decimal || right.Format == PortableStringFormat.Decimal
                    ? new PortableShape { Type = PortableShapeType.String, Format = PortableStringFormat.Decimal }
                    : new PortableShape { Type = PortableShapeType.Number };
            }

            return left.Format == PortableStringFormat.Integer || right.Format == PortableStringFormat.Integer
                ? new PortableShape { Type = PortableShapeType.String, Format = PortableStringFormat.Integer }
                : new PortableShape { Type = PortableShapeType.Integer };
        }

        private static PortableShape? Walk(PortableShape? shape, JsonElement path)
        {
            foreach (var segment in path.EnumerateArray())
            {
                shape = shape?.Member(segment.GetString()!);
            }

            return shape;
        }

        private PortableValue Literal(JsonElement value)
        {
            string? type = value.GetProperty("type").GetString();
            if (type == "null")
            {
                return default;
            }

            var content = value.GetProperty("value");
            if (type == "boolean")
            {
                return PortableValue.Boolean(content.GetBoolean());
            }

            if (type == "integer")
            {
                return PortableValue.Integer((Int128)content.GetInt64());
            }

            string text = content.GetString()!;
            byte[] utf8 = Encoding.UTF8.GetBytes(text);
            PortableValue parsed = default;
            bool valid = type switch
            {
                "string" => true,
                "integer-string" => PortableText.TryReadInteger(utf8, out parsed),
                "decimal" => PortableText.TryReadDecimal(utf8, out parsed),
                "duration" => PortableText.TryReadDuration(utf8, out long span) && Assign(PortableValue.Duration(span), out parsed),
                "instant" => PortableText.TryReadInstant(utf8, out long instant) && Assign(PortableValue.Instant(instant), out parsed),
                _ => throw this.Refuse($"the literal type '{type}' is not in the contract"),
            };
            if (!valid)
            {
                throw this.Refuse($"the literal '{text}' is not in the form of '{type}'");
            }

            return type == "string" ? PortableValue.Text(text) : parsed;
        }

        private static bool Assign(PortableValue value, out PortableValue target)
        {
            target = value;
            return true;
        }
    }
}
