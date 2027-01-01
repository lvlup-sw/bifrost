// =============================================================================
// <copyright file="PortableTypeChecker.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel.Compilation;
#else
namespace Bifrost.Services.Compilation;
#endif

/// <summary>
/// The static type checker of format 4 (DR-3). It gives each function position the types of its named inputs and the
/// type of its result, and it refuses an expression whose type does not fit.
/// </summary>
/// <remarks>
/// <para>
/// The checker reads a document that the closed contract already accepted. It reports the first fault in document
/// order: pools, then schedules, then workflows, then jobs. A fault has a stable id and the JSON pointer of its position:
/// <c>BF105</c> for a type that does not fit, <c>BF104</c> for a schema id that the program does not pin or for a source
/// that is not available, and <c>BF131</c> for an expression that is nested deeper than
/// <see cref="PortableLimits.MaximumDepth"/> or that has a longer path.
/// </para>
/// <para>
/// These are the static rules that the evaluator relies on. Equality takes two values of one scalar type. A null
/// literal compares with any value that can be null, an object and an array included, as the evaluator does. The two branches of a choice have one kind. For two objects the choice has
/// the members of both, and a member is always present only when both branches have it. Order takes two integers, decimals, durations or instants. Addition takes two
/// integers, two decimals, two durations, or an instant and a duration. Subtraction also takes two instants. Text joins
/// only strings. A member read is declared by the schema of its input, and the read is nullable when a member on the
/// path is optional. An update sets only declared members.
/// </para>
/// <para>
/// A run migration reads the state of its source program, and a schema adapter reads and writes pinned schemas of
/// other programs. The caller gives a source of those documents. Without a source, the checker cannot type these two
/// positions and leaves them to the host that migrates or adapts, which must check them before it evaluates them.
/// </para>
/// </remarks>
internal static class PortableTypeChecker
{
    private const string TypeFault = "BF105";
    private const string KindFault = "BF108";
    private const string MissingFault = "BF104";
    private const string LimitFault = "BF131";

    private static readonly PType StringType = Scalar(Kind.String);
    private static readonly PType IntegerType = Scalar(Kind.Integer);
    private static readonly PType BooleanType = Scalar(Kind.Boolean);
    private static readonly PType InstantType = Scalar(Kind.Instant);
    private static readonly PType DurationType = Scalar(Kind.Duration);
    private static readonly PType DatabaseClockType = Closed(Members(("now", InstantType)), "now");
    private static readonly PType AnyType = Scalar(Kind.Any);

    private static readonly PType FailureType = Closed(Members(("code", StringType), ("detail", StringType)), "code");
    private static readonly PType CancellationType = Closed(Members(("reason", StringType)));
    private static readonly PType SupersessionType = Closed(Members(("generation", IntegerType)), "generation");
    private static readonly PType CompensationType = Closed(
        Members(("invocationId", StringType), ("effectId", StringType), ("rollbackId", StringType), ("sequence", IntegerType), ("node", StringType)),
        "invocationId",
        "effectId",
        "rollbackId",
        "sequence");

    private static readonly PType OccurrenceType = Closed(
        Members(("schedule", StringType), ("generation", IntegerType), ("occursAt", InstantType)), "schedule", "generation", "occursAt");

    private static readonly PType ReceiptType = Closed(
        Members(
            ("emissionId", StringType),
            ("runId", StringType),
            ("tenant", StringType),
            ("scope", StringType),
            ("generation", IntegerType),
            ("workflow", Closed(Members(("name", StringType), ("version", IntegerType)), "name", "version")),
            ("graphDigest", StringType),
            ("activationId", StringType),
            ("end", StringType),
            ("revision", IntegerType),
            ("approval", Closed(
                Members(
                    ("cursorId", StringType),
                    ("node", StringType),
                    ("grant", StringType),
                    ("decisionId", StringType),
                    ("outcome", StringType),
                    ("actor", StringType),
                    ("decidedAt", InstantType)),
                "cursorId",
                "node",
                "grant",
                "decisionId",
                "outcome",
                "decidedAt")),
            ("invocationId", StringType),
            ("workId", StringType),
            ("outcomeRevision", IntegerType),
            ("childCallId", StringType)),
        "emissionId",
        "runId",
        "tenant",
        "scope",
        "generation",
        "workflow",
        "graphDigest",
        "activationId",
        "end",
        "revision");

    /// <summary>The kinds of a static type.</summary>
    private enum Kind
    {
        Null,
        Boolean,
        Integer,
        Decimal,
        String,
        Duration,
        Instant,
        Number,
        Object,
        Array,
        Any,
    }

    /// <summary>Checks the function positions of a service document.</summary>
    /// <param name="root">The root of a document that the closed contract accepted.</param>
    /// <param name="programs">
    /// Gives the canonical text of a program by its digest, for the source of a run migration. Null when the caller has
    /// no store of programs.
    /// </param>
    /// <returns>The first fault, or null when every position has the type that its contract requires.</returns>
    internal static CompilerDiagnostic? CheckProgram(JsonElement root, Func<string, string?>? programs)
    {
        var context = new ProgramContext(root, programs);
        return context.Check();
    }

    /// <summary>Checks the expression of a schema adapter document.</summary>
    /// <param name="root">The root of an adapter document that the closed contract accepted.</param>
    /// <param name="shapes">Gives the shape of a pinned schema by its digest. Null when the caller has no store of schemas.</param>
    /// <returns>The first fault, or null when the expression gives the target schema from the source schema.</returns>
    internal static CompilerDiagnostic? CheckAdapter(JsonElement root, Func<string, string?>? shapes)
    {
        if (shapes is null)
        {
            return null;
        }

        var source = Resolve(shapes, root.GetProperty("source").GetProperty("digest").GetString()!);
        var target = Resolve(shapes, root.GetProperty("target").GetProperty("digest").GetString()!);
        if (source is null || target is null)
        {
            return Fault(MissingFault, "/source", "The source or target schema of the adapter is not available.");
        }

        return Expect(root.GetProperty("expression"), "/expression", Inputs(("payload", source)), target);
    }

    private static PType? Resolve(Func<string, string?> shapes, string digest)
    {
        var text = shapes(digest);
        if (text is null)
        {
            return null;
        }

        using var shape = JsonDocument.Parse(text);
        return FromShape(shape.RootElement);
    }

    private static string Index(int value) => value.ToString(CultureInfo.InvariantCulture);

    private static CompilerDiagnostic Fault(string code, string pointer, string message) =>
        new(code, pointer, message) { Source = new(null, null, null, pointer) };

    private static PType Scalar(Kind kind, bool nullable = false) => new(kind, nullable, null, null, true, null);

    private static Dictionary<string, PType> Members(params (string Name, PType Type)[] members)
    {
        var map = new Dictionary<string, PType>(StringComparer.Ordinal);
        foreach (var (name, type) in members)
        {
            map[name] = type;
        }

        return map;
    }

    private static PType Closed(Dictionary<string, PType> members, params string[] required) =>
        new(Kind.Object, false, members, new HashSet<string>(required, StringComparer.Ordinal), true, null);

    private static PType ArrayOf(PType items) => new(Kind.Array, false, null, null, true, items);

    private static Dictionary<string, PType> Inputs(params (string Name, PType Type)[] inputs) => Members(inputs);

    /// <summary>Reads a pinned schema of the closed profile as a static type.</summary>
    private static PType FromShape(JsonElement shape)
    {
        var nullable = shape.TryGetProperty("nullable", out var flag) && flag.ValueKind == JsonValueKind.True;
        switch (shape.GetProperty("type").GetString())
        {
            case "object":
                return ReadObjectShape(shape, nullable);
            case "array":
                return new PType(Kind.Array, nullable, null, null, true, FromShape(shape.GetProperty("items")));
            case "string":
                var format = shape.TryGetProperty("format", out var meaning) ? meaning.GetString() : null;
                return Scalar(
                    format switch
                    {
                        "decimal" => Kind.Decimal,
                        "integer" => Kind.Integer,
                        "duration" => Kind.Duration,
                        "instant" => Kind.Instant,
                        _ => Kind.String,
                    },
                    nullable);
            case "integer":
                return Scalar(Kind.Integer, nullable);
            case "number":
                return Scalar(Kind.Number, nullable);
            default:
                return Scalar(Kind.Boolean, nullable);
        }
    }

    private static PType ReadObjectShape(JsonElement shape, bool nullable)
    {
        var members = new Dictionary<string, PType>(StringComparer.Ordinal);
        foreach (var member in shape.GetProperty("properties").EnumerateObject())
        {
            members[member.Name] = FromShape(member.Value);
        }

        var required = new HashSet<string>(StringComparer.Ordinal);
        if (shape.TryGetProperty("required", out var names))
        {
            foreach (var name in names.EnumerateArray())
            {
                required.Add(name.GetString()!);
            }
        }

        return new PType(Kind.Object, nullable, members, required, shape.GetProperty("closed").GetBoolean(), null);
    }

    private static string Name(Kind kind) => kind.ToString().ToLowerInvariant();

    private static bool IsComparable(Kind kind) => kind is Kind.Boolean or Kind.Integer or Kind.Decimal or Kind.String
        or Kind.Duration or Kind.Instant or Kind.Number;

    /// <summary>
    /// Gives the type that an operator sees. A JSON number is a decimal in number form: the pinned schema says only
    /// whether the token is a number or a decimal string, the evaluator reads both as one exact decimal, and it writes a
    /// decimal result into a number member as a number. So an operator takes a number where it takes a decimal.
    /// </summary>
    private static PType AsDecimal(PType type) =>
        type.Kind == Kind.Number ? Scalar(Kind.Decimal, type.Nullable) : type;

    private static bool IsOrdered(Kind kind) => kind is Kind.Integer or Kind.Decimal or Kind.Duration or Kind.Instant;

    private static bool Assignable(PType actual, PType expected)
    {
        if (expected.Kind == Kind.Any || actual.Kind == Kind.Any)
        {
            return true;
        }

        if (actual.Kind == Kind.Null)
        {
            return expected.Nullable;
        }

        if (actual.Nullable && !expected.Nullable)
        {
            return false;
        }

        if (actual.Kind is Kind.Integer or Kind.Decimal && expected.Kind == Kind.Number)
        {
            return true;
        }

        if (actual.Kind != expected.Kind)
        {
            return false;
        }

        if (actual.Kind == Kind.Array)
        {
            return Assignable(actual.Items!, expected.Items!);
        }

        if (actual.Kind != Kind.Object)
        {
            return true;
        }

        if (expected.Closed && !actual.Closed)
        {
            return false;
        }

        foreach (var member in actual.Members!)
        {
            if (expected.Members!.TryGetValue(member.Key, out var target))
            {
                if (!Assignable(member.Value, target))
                {
                    return false;
                }
            }
            else if (expected.Closed)
            {
                return false;
            }
        }

        foreach (var name in expected.Required!)
        {
            if (!actual.Required!.Contains(name))
            {
                return false;
            }
        }

        return true;
    }

    private static PType Unify(PType left, PType right)
    {
        if (left.Kind == Kind.Any)
        {
            return right;
        }

        if (right.Kind == Kind.Any)
        {
            return left;
        }

        if (left.Kind == Kind.Null)
        {
            return right.Kind == Kind.Null ? right : right.WithNullable(true);
        }

        if (right.Kind == Kind.Null)
        {
            return left.WithNullable(true);
        }

        if (left.Kind != right.Kind)
        {
            throw new TypeFaultException("the two branches have different types");
        }

        if (left.Kind == Kind.Array)
        {
            return new PType(Kind.Array, left.Nullable || right.Nullable, null, null, true, Unify(left.Items!, right.Items!));
        }

        if (left.Kind == Kind.Object)
        {
            var members = new Dictionary<string, PType>(left.Members!, StringComparer.Ordinal);
            foreach (var member in right.Members!)
            {
                members[member.Key] = members.TryGetValue(member.Key, out var known) ? Unify(known, member.Value) : member.Value;
            }

            var required = new HashSet<string>(left.Required!, StringComparer.Ordinal);
            required.IntersectWith(right.Required!);
            return new PType(Kind.Object, left.Nullable || right.Nullable, members, required, left.Closed && right.Closed, null);
        }

        return left.WithNullable(left.Nullable || right.Nullable);
    }

    private static PType Require(PType type, Kind kind, string what)
    {
        if (type.Kind != kind || type.Nullable)
        {
            throw new TypeFaultException($"{what} needs a {Name(kind)}, not a {(type.Nullable ? "nullable " : string.Empty)}{Name(type.Kind)}");
        }

        return type;
    }

    private static PType Literal(JsonElement value) => value.GetProperty("type").GetString() switch
    {
        "null" => Scalar(Kind.Null),
        "boolean" => BooleanType,
        "integer" or "integer-string" => IntegerType,
        "decimal" => Scalar(Kind.Decimal),
        "string" => StringType,
        "duration" => DurationType,
        _ => InstantType,
    };

    private static PType Field(PType input, JsonElement path)
    {
        if (path.GetArrayLength() > PortableLimits.MaximumDepth)
        {
            throw new LimitException($"a path has more than {PortableLimits.MaximumDepth} member names");
        }

        var type = input;
        var nullable = false;
        foreach (var item in path.EnumerateArray())
        {
            var segment = item.GetString()!;
            if (type.Kind == Kind.Any)
            {
                return type;
            }

            if (type.Kind != Kind.Object || !type.Members!.TryGetValue(segment, out var member))
            {
                throw new TypeFaultException($"the value has no member '{segment}'");
            }

            nullable |= type.Nullable || !type.Required!.Contains(segment);
            type = member;
        }

        return nullable && type.Kind != Kind.Any ? type.WithNullable(true) : type;
    }

    /// <summary>
    /// Gives the inputs of a part that runs only when a condition has a known value. A test of a field read against the
    /// null literal tells that the read is not null, so in that part the read, and each object on its path, is not null.
    /// <c>not</c> turns the value round, <c>all</c> that is true and <c>any</c> that is false tell each of their
    /// operands. The evaluator runs a branch of <c>if</c> and the later operands of <c>all</c> and <c>any</c> only when
    /// the condition has that value, so the C# null checks that the generator lowers type here as they do in C#.
    /// </summary>
    /// <param name="inputs">The inputs of the position.</param>
    /// <param name="condition">The condition.</param>
    /// <param name="value">The value that the condition has in the part.</param>
    /// <returns>The inputs, with each read that the condition proves not null made not null.</returns>
    private static Dictionary<string, PType> Narrow(Dictionary<string, PType> inputs, JsonElement condition, bool value)
    {
        switch (condition.GetProperty("kind").GetString())
        {
            case "unary" when condition.GetProperty("op").GetString() == "not":
                return Narrow(inputs, condition.GetProperty("operand"), !value);
            case "all" when value:
            case "any" when !value:
                var narrowed = inputs;
                foreach (var operand in condition.GetProperty("operands").EnumerateArray())
                {
                    narrowed = Narrow(narrowed, operand, value);
                }

                return narrowed;
            case "binary":
                var op = condition.GetProperty("op").GetString();
                if (!(op == "not-equal" ? value : op == "equal" && !value))
                {
                    return inputs;
                }

                var left = condition.GetProperty("left");
                var right = condition.GetProperty("right");
                var read = TryFindNullComparedOperand(left, right);
                if (read.ValueKind != JsonValueKind.Object || read.GetProperty("kind").GetString() != "field"
                    || !inputs.TryGetValue(read.GetProperty("input").GetString()!, out var input))
                {
                    return inputs;
                }

                var path = read.GetProperty("path");
                if (path.GetArrayLength() > PortableLimits.MaximumDepth)
                {
                    return inputs;
                }

                return new Dictionary<string, PType>(inputs, StringComparer.Ordinal)
                {
                    [read.GetProperty("input").GetString()!] = NotNull(input, path, 0),
                };
            default:
                return inputs;
        }
    }

    private static JsonElement TryFindNullComparedOperand(JsonElement left, JsonElement right)
    {
        if (IsNull(right))
        {
            return left;
        }

        return IsNull(left) ? right : default;
    }

    private static bool IsNull(JsonElement expression) =>
        expression.GetProperty("kind").GetString() == "literal" && expression.GetProperty("value").GetProperty("type").GetString() == "null";

    /// <summary>Gives a type in which the read of a path is present and not null, with each object on the path.</summary>
    private static PType NotNull(PType type, JsonElement path, int index)
    {
        if (type.Kind == Kind.Any)
        {
            return type;
        }

        if (index == path.GetArrayLength())
        {
            return type.WithNullable(false);
        }

        var segment = path[index].GetString()!;
        if (type.Kind != Kind.Object || !type.Members!.TryGetValue(segment, out var member))
        {
            return type;
        }

        return type.WithNullable(false).WithMember(segment, NotNull(member, path, index + 1), required: true);
    }

    private static PType Unary(string op, PType operand)
    {
        switch (op)
        {
            case "not":
                return Require(operand, Kind.Boolean, "not");
            case "length":
                Require(operand, Kind.Array, "length");
                return IntegerType;
            default:
                Require(operand, Kind.Integer, "integer-to-string");
                return StringType;
        }
    }

    private static PType Binary(string op, PType left, PType right)
    {
        if (left.Kind == Kind.Any || right.Kind == Kind.Any)
        {
            return op switch
            {
                "index" => left.Kind == Kind.Array ? left.Items! : AnyType,
                "add" or "subtract" => AnyType,
                _ => BooleanType,
            };
        }

        left = AsDecimal(left);
        right = AsDecimal(right);
        switch (op)
        {
            case "equal" or "not-equal":
                if (left.Kind == Kind.Null || right.Kind == Kind.Null)
                {
                    var other = left.Kind == Kind.Null ? right : left;
                    if (other.Kind == Kind.Null || !other.Nullable)
                    {
                        throw new TypeFaultException("a test against null needs a value that can be null");
                    }

                    return BooleanType;
                }

                if (!IsComparable(left.Kind) || left.Kind != right.Kind)
                {
                    throw new TypeFaultException("equality needs two values of one scalar type");
                }

                return BooleanType;
            case "less-than" or "less-than-or-equal" or "greater-than" or "greater-than-or-equal":
                if (left.Nullable || right.Nullable || left.Kind != right.Kind || !IsOrdered(left.Kind))
                {
                    throw new TypeFaultException("an order needs two integers, decimals, durations or instants");
                }

                return BooleanType;
            case "index":
                Require(left, Kind.Array, "index");
                Require(right, Kind.Integer, "index");
                return left.Items!;
            default:
                if (left.Nullable || right.Nullable)
                {
                    throw new TypeFaultException("arithmetic needs values that are not null");
                }

                return (op, left.Kind, right.Kind) switch
                {
                    (_, Kind.Integer, Kind.Integer) => IntegerType,
                    (_, Kind.Decimal, Kind.Decimal) => Scalar(Kind.Decimal),
                    (_, Kind.Duration, Kind.Duration) => DurationType,
                    (_, Kind.Instant, Kind.Duration) => InstantType,
                    ("subtract", Kind.Instant, Kind.Instant) => DurationType,
                    _ => throw new TypeFaultException($"{op} does not take a {Name(left.Kind)} and a {Name(right.Kind)}"),
                };
        }
    }

    /// <summary>Gives the static type of an expression for the inputs of its position.</summary>
    /// <param name="expression">The expression.</param>
    /// <param name="inputs">The named inputs of the position with their types.</param>
    /// <param name="level">The nesting level of the expression, from 1.</param>
    private static PType Type(JsonElement expression, Dictionary<string, PType> inputs, int level)
    {
        if (level > PortableLimits.MaximumDepth)
        {
            throw new LimitException($"an expression is nested deeper than {PortableLimits.MaximumDepth}");
        }

        switch (expression.GetProperty("kind").GetString())
        {
            case "literal":
                return Literal(expression.GetProperty("value"));
            case "field":
                var input = expression.GetProperty("input").GetString()!;
                if (!inputs.TryGetValue(input, out var bound))
                {
                    throw new TypeFaultException($"the position has no input '{input}'");
                }

                return Field(bound, expression.GetProperty("path"));
            case "member":
                return Member(expression, inputs, level);
            case "unary":
                return Unary(expression.GetProperty("op").GetString()!, Type(expression.GetProperty("operand"), inputs, level + 1));
            case "binary":
                return Binary(
                    expression.GetProperty("op").GetString()!,
                    Type(expression.GetProperty("left"), inputs, level + 1),
                    Type(expression.GetProperty("right"), inputs, level + 1));
            case "all" or "any":
                var conjunction = expression.GetProperty("kind").GetString()!;
                var scope = inputs;
                foreach (var item in expression.GetProperty("operands").EnumerateArray())
                {
                    RequireTruth(Type(item, scope, level + 1), conjunction);
                    scope = Narrow(scope, item, conjunction == "all");
                }

                return BooleanType;
            case "if":
                var condition = expression.GetProperty("condition");
                RequireTruth(Type(condition, inputs, level + 1), "if");
                return Unify(
                    Type(expression.GetProperty("then"), Narrow(inputs, condition, true), level + 1),
                    Type(expression.GetProperty("else"), Narrow(inputs, condition, false), level + 1));
            case "object":
                var members = new Dictionary<string, PType>(StringComparer.Ordinal);
                foreach (var member in expression.GetProperty("members").EnumerateObject())
                {
                    members[member.Name] = Type(member.Value, inputs, level + 1);
                }

                return new PType(Kind.Object, false, members, new HashSet<string>(members.Keys, StringComparer.Ordinal), true, null);
            case "array":
                var items = AnyType;
                foreach (var item in expression.GetProperty("items").EnumerateArray())
                {
                    items = Unify(items, Type(item, inputs, level + 1));
                }

                return ArrayOf(items);
            case "text":
                return CheckTextExpression(expression, inputs, level);
            default:
                return Update(expression, inputs, level);
        }
    }

    private static PType CheckTextExpression(JsonElement expression, Dictionary<string, PType> inputs, int level)
    {
        foreach (var part in expression.GetProperty("parts").EnumerateArray())
        {
            var type = Type(part, inputs, level + 1);
            if (type.Kind != Kind.Any)
            {
                Require(type, Kind.String, "text");
            }
        }

        return StringType;
    }

    /// <summary>
    /// Types a <c>member</c> read. The path names at least one member. The operand is an object whose type declares
    /// each member of the path, and the read follows the rules of a <c>field</c> path, so an operand of unknown type
    /// gives an unknown type. The operand is never a <c>field</c> or a <c>member</c> read, because each read has one
    /// form: that read is one <c>field</c> or one <c>member</c> with the longer path.
    /// </summary>
    private static PType Member(JsonElement expression, Dictionary<string, PType> inputs, int level)
    {
        var operand = expression.GetProperty("operand");
        if (operand.GetProperty("kind").GetString() is "field" or "member")
        {
            throw new TypeFaultException("a member read of a field or member read has a shorter form with one longer path");
        }

        var path = expression.GetProperty("path");
        if (path.GetArrayLength() == 0)
        {
            throw new TypeFaultException("a member read names at least one member");
        }

        var type = Type(operand, inputs, level + 1);
        if (type.Kind is not (Kind.Object or Kind.Any))
        {
            throw new TypeFaultException($"a member read needs an object, not a {Name(type.Kind)}");
        }

        return Field(type, path);
    }

    private static void RequireTruth(PType type, string what)
    {
        if (type.Kind != Kind.Any)
        {
            Require(type, Kind.Boolean, what);
        }
    }

    private static PType Update(JsonElement expression, Dictionary<string, PType> inputs, int level)
    {
        var target = Type(expression.GetProperty("target"), inputs, level + 1);
        if (target.Kind == Kind.Any)
        {
            foreach (var assignment in expression.GetProperty("set").EnumerateArray())
            {
                _ = Field(AnyType, assignment.GetProperty("path"));
                _ = Type(assignment.GetProperty("value"), inputs, level + 1);
            }

            return target;
        }

        Require(target, Kind.Object, "update");
        var present = new HashSet<string>(target.Required!, StringComparer.Ordinal);
        foreach (var assignment in expression.GetProperty("set").EnumerateArray())
        {
            var path = assignment.GetProperty("path");
            if (path.GetArrayLength() > PortableLimits.MaximumDepth)
            {
                throw new LimitException($"a path has more than {PortableLimits.MaximumDepth} member names");
            }

            var member = target;
            foreach (var item in path.EnumerateArray())
            {
                var segment = item.GetString()!;
                if (member.Kind == Kind.Any)
                {
                    break;
                }

                if (member.Kind != Kind.Object || !member.Members!.TryGetValue(segment, out var next))
                {
                    throw new TypeFaultException($"update sets '{segment}', which the value does not declare");
                }

                member = next;
            }

            if (!Assignable(Type(assignment.GetProperty("value"), inputs, level + 1), member))
            {
                throw new TypeFaultException("update sets a member to a value of another type");
            }

            if (path.GetArrayLength() == 1)
            {
                present.Add(path[0].GetString()!);
            }
        }

        return new PType(Kind.Object, target.Nullable, target.Members, present, target.Closed, null);
    }

    /// <summary>Checks one position: the type of its expression must fit its result.</summary>
    /// <returns>The fault, or null.</returns>
    private static CompilerDiagnostic? Expect(JsonElement expression, string pointer, Dictionary<string, PType> inputs, PType result)
    {
        try
        {
            return Assignable(Type(expression, inputs, 1), result)
                ? null
                : Fault(TypeFault, pointer, "The expression does not give the type that its position requires.");
        }
        catch (TypeFaultException error)
        {
            return Fault(TypeFault, pointer, $"The expression does not type: {error.Message}.");
        }
        catch (LimitException error)
        {
            return Fault(LimitFault, pointer, $"The expression is over a limit: {error.Message}.");
        }
    }

    /// <summary>
    /// One static type. An object has its members, the members that are always present, and whether it refuses other
    /// members. An array has the type of its items.
    /// </summary>
    private sealed class PType(Kind kind, bool nullable, Dictionary<string, PType>? members, HashSet<string>? required, bool closed, PType? items)
    {
        public Kind Kind { get; } = kind;

        public bool Nullable { get; } = nullable;

        public Dictionary<string, PType>? Members { get; } = members;

        public HashSet<string>? Required { get; } = required;

        public bool Closed { get; } = closed;

        public PType? Items { get; } = items;

        public PType WithNullable(bool value) => value == this.Nullable ? this : new PType(this.Kind, value, this.Members, this.Required, this.Closed, this.Items);

        public PType WithMember(string name, PType type, bool required)
        {
            var members = new Dictionary<string, PType>(this.Members!, StringComparer.Ordinal) { [name] = type };
            var names = new HashSet<string>(this.Required!, StringComparer.Ordinal);
            if (required)
            {
                names.Add(name);
            }
            else
            {
                names.Remove(name);
                members.Remove(name);
            }

            return new PType(this.Kind, this.Nullable, members, names, this.Closed, this.Items);
        }
    }

    /// <summary>A type fault inside an expression. The checker reports it at the position of the expression.</summary>
    private sealed class TypeFaultException(string message) : Exception(message);

    /// <summary>A nesting or a path over the limits of the contract.</summary>
    private sealed class LimitException(string message) : Exception(message);

    /// <summary>The pinned schemas, jobs and workflows of one program, and the walk over its positions.</summary>
    private sealed class ProgramContext
    {
        private readonly JsonElement root;
        private readonly Func<string, string?>? programs;
        private readonly Dictionary<string, PType> schemas = new(StringComparer.Ordinal);
        private readonly Dictionary<string, JsonElement> jobs = new(StringComparer.Ordinal);
        private readonly Dictionary<string, JsonElement> workflows = new(StringComparer.Ordinal);

        internal ProgramContext(JsonElement root, Func<string, string?>? programs)
        {
            this.root = root;
            this.programs = programs;
            foreach (var schema in root.GetProperty("schemas").EnumerateArray())
            {
                var id = schema.GetProperty("id").GetString()!;
                if (!this.schemas.ContainsKey(id))
                {
                    this.schemas[id] = FromShape(schema.GetProperty("shape"));
                }
            }

            foreach (var job in root.GetProperty("jobs").EnumerateArray())
            {
                var key = Key(job.GetProperty("key"));
                if (!this.jobs.ContainsKey(key))
                {
                    this.jobs[key] = job;
                }
            }

            foreach (var workflow in root.GetProperty("workflows").EnumerateArray())
            {
                var key = Key(workflow.GetProperty("key"));
                if (!this.workflows.ContainsKey(key))
                {
                    this.workflows[key] = workflow;
                }
            }
        }

        internal CompilerDiagnostic? Check()
        {
            var pools = this.root.GetProperty("pools");
            for (var p = 0; p < pools.GetArrayLength(); p++)
            {
                if (this.CheckPool(pools[p], "/pools/" + Index(p)) is { } fault)
                {
                    return fault;
                }
            }

            var schedules = this.root.GetProperty("schedules");
            for (var s = 0; s < schedules.GetArrayLength(); s++)
            {
                if (this.CheckSchedule(schedules[s], "/schedules/" + Index(s)) is { } fault)
                {
                    return fault;
                }
            }

            var workflows = this.root.GetProperty("workflows");
            for (var w = 0; w < workflows.GetArrayLength(); w++)
            {
                if (this.CheckWorkflow(workflows[w], "/workflows/" + Index(w)) is { } fault)
                {
                    return fault;
                }
            }

            var jobs = this.root.GetProperty("jobs");
            for (var j = 0; j < jobs.GetArrayLength(); j++)
            {
                var pointer = "/jobs/" + Index(j);
                if (this.Schema(jobs[j], "inputSchema", pointer, out var fault) is null)
                {
                    return fault;
                }

                if (this.Schema(jobs[j], "resultSchema", pointer, out fault) is null)
                {
                    return fault;
                }
            }

            return null;
        }

        private static string Key(JsonElement key) =>
            key.GetProperty("name").GetString() + ":" + key.GetProperty("version").GetInt32().ToString(CultureInfo.InvariantCulture);

        private static IEnumerable<JsonElement> InputPaths(JsonElement expression, string input) =>
            expression.ValueKind switch
            {
                JsonValueKind.Object => EnumerateObjectInputPaths(expression, input),
                JsonValueKind.Array => EnumerateArrayInputPaths(expression, input),
                _ => [],
            };

        private static IEnumerable<JsonElement> EnumerateObjectInputPaths(JsonElement expression, string input)
        {
            if (expression.TryGetProperty("kind", out var kind) && kind.ValueKind == JsonValueKind.String && kind.GetString() == "field"
                && expression.GetProperty("input").GetString() == input)
            {
                yield return expression.GetProperty("path");
                yield break;
            }

            foreach (var member in expression.EnumerateObject())
            {
                foreach (var found in InputPaths(member.Value, input))
                {
                    yield return found;
                }
            }
        }

        private static IEnumerable<JsonElement> EnumerateArrayInputPaths(JsonElement expression, string input)
        {
            foreach (var item in expression.EnumerateArray())
            {
                foreach (var found in InputPaths(item, input))
                {
                    yield return found;
                }
            }
        }

        private static bool SameType(PType left, PType right) =>
            Assignable(left, right) && Assignable(right, left) && left.Nullable == right.Nullable;

        /// <summary>Gives the type of a pinned schema, or the fault of a schema id that the program does not pin.</summary>
        private PType? Schema(JsonElement owner, string member, string pointer, out CompilerDiagnostic? fault)
        {
            fault = null;
            var id = owner.GetProperty(member).GetString()!;
            if (this.schemas.TryGetValue(id, out var type))
            {
                return type;
            }

            fault = Fault(MissingFault, pointer + "/" + member, $"The schema '{GraphValidator.DisplayId(id)}' is not pinned in the program.");
            return null;
        }

        private CompilerDiagnostic? Optional(JsonElement owner, string name, string pointer, Dictionary<string, PType> inputs, PType result) =>
            owner.TryGetProperty(name, out var expression) ? Expect(expression, pointer + "/" + name, inputs, result) : null;

        private CompilerDiagnostic? CheckPool(JsonElement pool, string at)
        {
            if (!pool.TryGetProperty("routing", out var routing))
            {
                return null;
            }

            var input = this.Schema(routing, "inputSchema", at + "/routing", out var missing);
            if (input is null)
            {
                return missing;
            }

            var inputs = Inputs(("input", input));
            var key = pool.GetProperty("key").GetString();
            foreach (var selector in new[] { "tenant", "fairnessKey" })
            {
                if (!routing.TryGetProperty(selector, out var expression))
                {
                    continue;
                }

                var pointer = at + "/routing/" + selector;
                if (Expect(expression, pointer, inputs, StringType) is { } fault)
                {
                    return fault;
                }

                if (this.CheckPoolSelectorJobs(key, expression, pointer, input) is { } jobFault)
                {
                    return jobFault;
                }
            }

            return null;
        }

        private CompilerDiagnostic? CheckPoolSelectorJobs(string? poolKey, JsonElement expression, string pointer, PType routingInput)
        {
            foreach (var job in this.jobs.Values)
            {
                if (job.GetProperty("pool").GetString() != poolKey || !this.schemas.TryGetValue(job.GetProperty("inputSchema").GetString()!, out var request))
                {
                    continue;
                }

                foreach (var path in InputPaths(expression, "input"))
                {
                    if (CheckJobSelectorPath(request, routingInput, path, pointer) is { } fault)
                    {
                        return fault;
                    }
                }
            }

            return null;
        }

        private static CompilerDiagnostic? CheckJobSelectorPath(PType request, PType routingInput, JsonElement path, string pointer)
        {
            try
            {
                if (!SameType(Field(request, path), Field(routingInput, path)))
                {
                    return Fault(TypeFault, pointer, "A job of the pool has a request whose member differs from the routing input.");
                }

                return null;
            }
            catch (Exception error) when (error is TypeFaultException or LimitException)
            {
                return Fault(TypeFault, pointer, "A job of the pool has a request without a member that the selector reads.");
            }
        }

        private CompilerDiagnostic? CheckSchedule(JsonElement schedule, string at)
        {
            if (!schedule.TryGetProperty("input", out var expression))
            {
                return null;
            }

            var target = Key(schedule.GetProperty("job"));
            PType? result;
            CompilerDiagnostic? missing = null;
            if (schedule.GetProperty("target").GetString() == "Workflow")
            {
                result = this.workflows.TryGetValue(target, out var workflow) ? this.Schema(workflow, "stateSchema", at, out missing) : AnyType;
            }
            else
            {
                result = this.jobs.TryGetValue(target, out var job) ? this.Schema(job, "inputSchema", at, out missing) : AnyType;
            }

            return result is null ? missing : Expect(expression, at + "/input", Inputs(("occurrence", OccurrenceType)), result);
        }

        private CompilerDiagnostic? CheckWorkflow(JsonElement workflow, string at)
        {
            var state = this.Schema(workflow, "stateSchema", at, out var missing);
            if (state is null)
            {
                return missing;
            }

            var onlyState = Inputs(("state", state));
            var steps = workflow.GetProperty("steps");
            for (var i = 0; i < steps.GetArrayLength(); i++)
            {
                if (this.CheckWorkflowStep(steps[i], at + "/steps/" + Index(i), state, onlyState) is { } fault)
                {
                    return fault;
                }
            }

            return this.CheckMigrations(workflow, at, state);
        }

        private CompilerDiagnostic? CheckWorkflowStep(JsonElement step, string here, PType state, Dictionary<string, PType> onlyState)
        {
            var kind = step.GetProperty("kind").GetString();
            PType? result = null;
            PType? payload = null;
            CompilerDiagnostic? fault = null;
            switch (kind)
            {
                case "Step":
                    fault = Expect(step.GetProperty("expression"), here + "/expression", onlyState, state);
                    break;
                case "Sleep":
                    fault = this.Optional(step, "duration", here, onlyState, DurationType)
                        ?? this.Optional(step, "until", here, Inputs(("state", state), ("now", DatabaseClockType)), InstantType);
                    break;
                case "Dispatch":
                    fault = this.CheckDispatch(step.GetProperty("dispatch"), here + "/dispatch", onlyState, out result);
                    break;
                case "Join":
                    fault = this.Optional(step, "merge", here, Inputs(("state", state), ("arms", ArrayOf(Arm(state)))), state);
                    break;
                case "Subworkflow":
                    fault = this.CheckChildCall(step.GetProperty("subworkflow"), here + "/subworkflow", state);
                    break;
                case "Signal":
                    payload = this.Schema(step.GetProperty("signal"), "payloadSchema", here + "/signal", out fault);
                    break;
                case "End" when step.TryGetProperty("emit", out var emit):
                    var message = this.Schema(emit, "messageSchema", here + "/emit", out fault);
                    if (message is not null)
                    {
                        fault = Expect(emit.GetProperty("projection"), here + "/emit/projection", Inputs(("state", state), ("receipt", ReceiptType)), message);
                    }

                    break;
            }

            fault ??= this.CheckRoutes(step, here, state, result, payload);
            fault ??= this.CheckCompensation(step, here, state);
            return fault;
        }

        private static PType Arm(PType state) =>
            Closed(Members(("arm", StringType), ("outcome", StringType), ("state", state)), "arm", "outcome", "state");

        private CompilerDiagnostic? CheckDispatch(JsonElement dispatch, string at, Dictionary<string, PType> inputs, out PType? result)
        {
            result = null;
            PType request = AnyType;
            if (this.jobs.TryGetValue(Key(dispatch.GetProperty("job")), out var job))
            {
                var input = this.Schema(job, "inputSchema", at, out var missing);
                result = this.Schema(job, "resultSchema", at, out var lost);
                if (input is null || result is null)
                {
                    return missing ?? lost;
                }

                request = input;
            }

            return this.Optional(dispatch, "request", at, inputs, request)
                ?? this.Optional(dispatch, "operation", at, inputs, StringType)
                ?? this.Optional(dispatch, "deadline", at, inputs, InstantType);
        }

        private CompilerDiagnostic? CheckChildCall(JsonElement call, string at, PType state)
        {
            PType child = AnyType;
            if (this.workflows.TryGetValue(Key(call.GetProperty("workflow")), out var workflow))
            {
                var childState = this.Schema(workflow, "stateSchema", at, out var missing);
                if (childState is null)
                {
                    return missing;
                }

                child = childState;
            }

            var completion = Closed(
                Members(("key", StringType), ("callId", StringType), ("outcome", StringType), ("state", child)), "callId", "outcome", "state");
            CompilerDiagnostic? fault;
            if (call.GetProperty("kind").GetString() == "Single")
            {
                completion = completion.WithMember("key", StringType, required: false);
                fault = this.Optional(call, "input", at, Inputs(("state", state)), child);
            }
            else
            {
                completion = completion.WithMember("key", StringType, required: true);
                var start = Closed(Members(("key", StringType), ("input", child)), "key", "input");
                var selection = Closed(
                    Members(("starts", ArrayOf(start)), ("eligible", ArrayOf(StringType)), ("complete", BooleanType)), "starts", "eligible", "complete");
                fault = this.Optional(call, "select", at, Inputs(("state", state)), selection);
            }

            return fault ?? this.Optional(call, "completion", at, Inputs(("state", state), ("child", completion)), state);
        }

        private CompilerDiagnostic? CheckRoutes(JsonElement step, string at, PType state, PType? result, PType? payload)
        {
            if (!step.TryGetProperty("routes", out var routes))
            {
                return null;
            }

            for (var r = 0; r < routes.GetArrayLength(); r++)
            {
                var route = routes[r];
                var kind = route.GetProperty("kind").GetString();
                var pointer = at + "/routes/" + Index(r) + "/expression";
                if (!route.TryGetProperty("expression", out var expression))
                {
                    continue;
                }

                if (kind is "Next" or "Otherwise" or "Exit" or "Approved" or "Rejected")
                {
                    return Fault(KindFault, pointer, "This route kind evaluates no expression.");
                }

                var inputs = Inputs(("state", state));
                PType expected = state;
                switch (kind)
                {
                    case "Case" or "Iterate":
                        expected = BooleanType;
                        break;
                    case "Success" when result is not null:
                        inputs["result"] = result;
                        break;
                    case "Signaled" when payload is not null:
                        inputs["payload"] = payload;
                        break;
                    case "Failure":
                        inputs["failure"] = FailureType;
                        break;
                    case "Cancelled":
                        inputs["cancellation"] = CancellationType;
                        break;
                    case "Superseded":
                        inputs["supersession"] = SupersessionType;
                        break;
                    case "ReviewRequired":
                        inputs["review"] = FailureType;
                        break;
                }

                if (Expect(expression, pointer, inputs, expected) is { } fault)
                {
                    return fault;
                }
            }

            return null;
        }

        private CompilerDiagnostic? CheckCompensation(JsonElement step, string at, PType state)
        {
            if (!step.TryGetProperty("compensation", out var compensation))
            {
                return null;
            }

            at += "/compensation";
            var inputs = Inputs(("state", state), ("compensation", CompensationType));
            if (this.Optional(compensation, "expression", at, inputs, state) is { } fault)
            {
                return fault;
            }

            if (!compensation.TryGetProperty("dispatch", out var dispatch))
            {
                return null;
            }

            at += "/dispatch";
            PType request = AnyType;
            PType result = AnyType;
            if (this.jobs.TryGetValue(Key(dispatch.GetProperty("job")), out var job))
            {
                var input = this.Schema(job, "inputSchema", at, out var missing);
                var output = this.Schema(job, "resultSchema", at, out var lost);
                if (input is null || output is null)
                {
                    return missing ?? lost;
                }

                request = input;
                result = output;
            }

            return this.Optional(dispatch, "request", at, inputs, request)
                ?? this.Optional(dispatch, "operation", at, inputs, StringType)
                ?? this.Optional(dispatch, "deadline", at, inputs, InstantType)
                ?? this.Optional(dispatch, "onSuccess", at, Inputs(("state", state), ("result", result)), state);
        }

        private CompilerDiagnostic? CheckMigrations(JsonElement workflow, string at, PType state)
        {
            if (this.programs is null || !workflow.TryGetProperty("migrations", out var migrations))
            {
                return null;
            }

            for (var m = 0; m < migrations.GetArrayLength(); m++)
            {
                var migration = migrations[m];
                var pointer = at + "/migrations/" + Index(m) + "/state";
                var source = migration.GetProperty("source");
                var sourceState = this.SourceState(source.GetProperty("graphDigest").GetString()!, Key(source.GetProperty("workflow")));
                if (sourceState is null)
                {
                    return Fault(MissingFault, pointer, "The source program or workflow of the run migration is not available.");
                }

                if (Expect(migration.GetProperty("state"), pointer, Inputs(("state", sourceState)), state) is { } fault)
                {
                    return fault;
                }
            }

            return null;
        }

        /// <summary>Gives the state type of a workflow of another program, or null when the program or the workflow is not available.</summary>
        private PType? SourceState(string digest, string workflow)
        {
            var text = this.programs!(digest);
            if (text is null)
            {
                return null;
            }

            using var program = JsonDocument.Parse(text);
            string? schema = null;
            foreach (var candidate in program.RootElement.GetProperty("workflows").EnumerateArray())
            {
                if (Key(candidate.GetProperty("key")) != workflow)
                {
                    continue;
                }

                schema = candidate.GetProperty("stateSchema").GetString();
                break;
            }

            foreach (var pinned in program.RootElement.GetProperty("schemas").EnumerateArray())
            {
                if (schema is not null && pinned.GetProperty("id").GetString() == schema)
                {
                    return FromShape(pinned.GetProperty("shape"));
                }
            }

            return null;
        }
    }
}
