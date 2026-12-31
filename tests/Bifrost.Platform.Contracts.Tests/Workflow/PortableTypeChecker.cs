// =============================================================================
// <copyright file="PortableTypeChecker.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json.Nodes;

namespace Bifrost.Contracts.Tests.Workflow;

/// <summary>
/// A small reference type checker for format 4 documents (DR-3). It types each
/// function position against the inputs and the result that the contract
/// declares for it, and reports each fault as a <c>BF</c> id and the JSON
/// pointer of the slot. The fixtures state the verdict of the host type
/// checker of PR 2, and this class proves that the verdicts are true for the
/// declared shapes, so the fixtures do not depend on the host to be right.
/// </summary>
/// <remarks>
/// The shapes of the system inputs are read from the emitted JSON Schema of
/// the expression family (<c>PortableInputShapesV1</c> and the closed models
/// that it names), not written again here. The application inputs take the
/// pinned schema that their slot names.
/// </remarks>
internal sealed class PortableTypeChecker
{
    /// <summary>The id of a type fault at a function position.</summary>
    public const string TypeFault = "BF105";

    /// <summary>The id of an expression on a route kind that evaluates none, or a guard that is missing.</summary>
    public const string KindFault = "BF108";

    /// <summary>The id of a reference to a declaration that does not exist.</summary>
    public const string MissingFault = "BF104";

    private static readonly HashSet<string> GuardKinds = new(StringComparer.Ordinal) { "Case", "Iterate" };

    private static readonly HashSet<string> SilentKinds = new(StringComparer.Ordinal) { "Next", "Otherwise", "Exit", "Approved", "Rejected" };

    private static readonly Dictionary<string, string> OutcomeInputs = new(StringComparer.Ordinal)
    {
        ["Failure"] = "failure",
        ["Cancelled"] = "cancellation",
        ["Superseded"] = "supersession",
        ["ReviewRequired"] = "review",
    };

    private static readonly HashSet<string> Comparable = new(StringComparer.Ordinal)
    {
        "boolean", "integer", "decimal", "string", "duration", "instant", "number",
    };

    private static readonly HashSet<string> Ordered = new(StringComparer.Ordinal) { "integer", "decimal", "duration", "instant" };

    private readonly JsonObject definitions;

    private readonly IReadOnlyList<(string Digest, JsonNode Document)> programs;

    private readonly Dictionary<string, JsonNode> shapesByDigest = new(StringComparer.Ordinal);

    private readonly Dictionary<string, string[]> slots = new(StringComparer.Ordinal);

    /// <summary>Creates a checker over the expression family schema and the programs that a run migration or an adapter may name.</summary>
    public PortableTypeChecker(JsonNode expressionFamily, IEnumerable<(string Digest, JsonNode Document)> programs)
    {
        this.definitions = expressionFamily["$defs"]!.AsObject();
        this.programs = [.. programs];
        foreach (var (_, document) in this.programs)
        {
            foreach (var schema in document["schemas"]?.AsArray() ?? [])
            {
                this.shapesByDigest[(string)schema!["digest"]!] = schema["shape"]!;
            }
        }
    }

    /// <summary>The kinds of a type.</summary>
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

    /// <summary>
    /// The named inputs of each expression slot of the last checked document,
    /// by the JSON pointer of the slot. A slot that evaluates no expression is
    /// not listed.
    /// </summary>
    public IReadOnlyDictionary<string, string[]> Slots => this.slots;

    /// <summary>Checks a document with the root that the fixture names, and gives each fault as an id and a pointer.</summary>
    public List<(string Id, string Path)> Check(JsonNode document, string root)
    {
        this.slots.Clear();
        var faults = new List<(string Id, string Path)>();
        if (root == "ServiceSchemaAdapterV4")
        {
            this.CheckAdapter(document, faults);
        }
        else
        {
            this.CheckProgram(document, faults);
        }

        return faults;
    }

    /// <summary>The JSON names of the kinds, as <c>ServiceSchemaShapeV4</c> and the literal values spell them.</summary>
    private static string Name(Kind kind) => kind.ToString().ToLowerInvariant();

    private static PType Scalar(Kind kind, bool nullable = false) => new(kind, nullable);

    private static PType FromShape(JsonNode shape)
    {
        var nullable = (bool?)shape["nullable"] ?? false;
        switch ((string)shape["type"]!)
        {
            case "object":
                var members = shape["properties"]!.AsObject().ToDictionary(p => p.Key, p => FromShape(p.Value!), StringComparer.Ordinal);
                var required = (shape["required"]?.AsArray() ?? []).Select(r => (string)r!).ToHashSet(StringComparer.Ordinal);
                return new PType(Kind.Object, nullable, members, required, (bool)shape["closed"]!);
            case "array":
                return new PType(Kind.Array, nullable, Items: FromShape(shape["items"]!));
            case "string":
                return Scalar((string?)shape["format"] switch
                {
                    "decimal" => Kind.Decimal,
                    "integer" => Kind.Integer,
                    "duration" => Kind.Duration,
                    "instant" => Kind.Instant,
                    _ => Kind.String,
                }, nullable);
            case "integer":
                return Scalar(Kind.Integer, nullable);
            case "number":
                return Scalar(Kind.Number, nullable);
            default:
                return Scalar(Kind.Boolean, nullable);
        }
    }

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

        if (actual.Kind == Kind.Integer && expected.Kind == Kind.Number)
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

        foreach (var (name, member) in actual.Members!)
        {
            if (expected.Members!.TryGetValue(name, out var target))
            {
                if (!Assignable(member, target))
                {
                    return false;
                }
            }
            else if (expected.Closed)
            {
                return false;
            }
        }

        return expected.Required!.All(actual.Required!.Contains);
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
            return right.Kind == Kind.Null ? right : right with { Nullable = true };
        }

        if (right.Kind == Kind.Null)
        {
            return left with { Nullable = true };
        }

        if (left.Kind != right.Kind)
        {
            throw new TypeFaultException("the two branches have different types");
        }

        if (left.Kind == Kind.Array)
        {
            return left with { Nullable = left.Nullable || right.Nullable, Items = Unify(left.Items!, right.Items!) };
        }

        if (left.Kind == Kind.Object)
        {
            var members = new Dictionary<string, PType>(left.Members!, StringComparer.Ordinal);
            foreach (var (name, member) in right.Members!)
            {
                members[name] = members.TryGetValue(name, out var known) ? Unify(known, member) : member;
            }

            var required = new HashSet<string>(left.Required!, StringComparer.Ordinal);
            required.IntersectWith(right.Required!);
            return new PType(Kind.Object, left.Nullable || right.Nullable, members, required, left.Closed && right.Closed);
        }

        return left with { Nullable = left.Nullable || right.Nullable };
    }

    private static PType Require(PType type, Kind kind, string what)
    {
        if (type.Kind != kind || type.Nullable)
        {
            throw new TypeFaultException($"{what} needs a {Name(kind)}, not a {(type.Nullable ? "nullable " : string.Empty)}{Name(type.Kind)}");
        }

        return type;
    }

    private static PType Literal(JsonNode value) => (string)value["type"]! switch
    {
        "null" => Scalar(Kind.Null),
        "boolean" => Scalar(Kind.Boolean),
        "integer" or "integer-string" => Scalar(Kind.Integer),
        "decimal" => Scalar(Kind.Decimal),
        "string" => Scalar(Kind.String),
        "duration" => Scalar(Kind.Duration),
        _ => Scalar(Kind.Instant),
    };

    private static PType Field(PType input, JsonArray path)
    {
        var type = input;
        var nullable = false;
        foreach (var segment in path.Select(s => (string)s!))
        {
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

        return nullable && type.Kind != Kind.Any ? type with { Nullable = true } : type;
    }

    private static PType Unary(string op, PType operand)
    {
        switch (op)
        {
            case "not":
                return Require(operand, Kind.Boolean, "not");
            case "length":
                Require(operand, Kind.Array, "length");
                return Scalar(Kind.Integer);
            default:
                Require(operand, Kind.Integer, "integer-to-string");
                return Scalar(Kind.String);
        }
    }

    private static PType Binary(string op, PType left, PType right)
    {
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

                    return Scalar(Kind.Boolean);
                }

                if (!Comparable.Contains(Name(left.Kind)) || left.Kind != right.Kind)
                {
                    throw new TypeFaultException("equality needs two values of one scalar type");
                }

                return Scalar(Kind.Boolean);
            case "less-than" or "less-than-or-equal" or "greater-than" or "greater-than-or-equal":
                if (left.Nullable || right.Nullable || left.Kind != right.Kind || !Ordered.Contains(Name(left.Kind)))
                {
                    throw new TypeFaultException("an order needs two integers, decimals, durations or instants");
                }

                return Scalar(Kind.Boolean);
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
                    (_, Kind.Integer, Kind.Integer) => Scalar(Kind.Integer),
                    (_, Kind.Decimal, Kind.Decimal) => Scalar(Kind.Decimal),
                    (_, Kind.Duration, Kind.Duration) => Scalar(Kind.Duration),
                    (_, Kind.Instant, Kind.Duration) => Scalar(Kind.Instant),
                    ("subtract", Kind.Instant, Kind.Instant) => Scalar(Kind.Duration),
                    _ => throw new TypeFaultException($"{op} does not take a {Name(left.Kind)} and a {Name(right.Kind)}"),
                };
        }
    }

    private static string Key(JsonNode? key) => $"{(string)key!["name"]!}:{((int)key["version"]!).ToString(CultureInfo.InvariantCulture)}";

    private static IEnumerable<JsonArray> InputPaths(JsonNode? expression, string input)
    {
        switch (expression)
        {
            case JsonObject obj when (string?)obj["kind"] == "field" && (string?)obj["input"] == input:
                yield return obj["path"]!.AsArray();
                break;
            case JsonObject obj:
                foreach (var found in obj.SelectMany(p => InputPaths(p.Value, input)))
                {
                    yield return found;
                }

                break;
            case JsonArray array:
                foreach (var found in array.SelectMany(item => InputPaths(item, input)))
                {
                    yield return found;
                }

                break;
        }
    }

    private PType Model(string name, IReadOnlyDictionary<string, PType>? generic = null)
    {
        var definition = this.definitions[name]!;
        var members = new Dictionary<string, PType>(StringComparer.Ordinal);
        foreach (var (member, schema) in definition["properties"]!.AsObject())
        {
            members[member] = generic is not null && generic.TryGetValue(member, out var bound)
                ? bound
                : this.FromJsonSchema(schema!);
        }

        var required = (definition["required"]?.AsArray() ?? []).Select(r => (string)r!).ToHashSet(StringComparer.Ordinal);
        return new PType(Kind.Object, false, members, required, (bool?)definition["additionalProperties"] == false);
    }

    private PType FromJsonSchema(JsonNode schema)
    {
        if ((string?)schema["$ref"] is { } reference)
        {
            var name = reference[(reference.LastIndexOf('/') + 1)..];
            return name switch
            {
                "PortableInstantV1" => Scalar(Kind.Instant),
                "PortableDurationV1" => Scalar(Kind.Duration),
                "PortableDecimalV1" => Scalar(Kind.Decimal),
                "PortableIntegerStringV1" => Scalar(Kind.Integer),
                _ when this.definitions[name]!["properties"] is not null => this.Model(name),
                _ => Scalar(Kind.String),
            };
        }

        return (string?)schema["type"] switch
        {
            "string" => Scalar(Kind.String),
            "integer" => Scalar(Kind.Integer),
            "boolean" => Scalar(Kind.Boolean),
            "array" => new PType(Kind.Array, false, Items: this.FromJsonSchema(schema["items"]!)),
            _ => Scalar(Kind.Any),
        };
    }

    /// <summary>The type of a named input, from <c>PortableInputShapesV1</c>, with the application data that the slot binds.</summary>
    private PType Input(string name, PType? state = null, PType? childState = null)
    {
        var shape = this.definitions["PortableInputShapesV1"]!["properties"]![name]!;
        return name switch
        {
            "arms" => new PType(Kind.Array, false, Items: this.Model("PortableJoinedArmV1", new Dictionary<string, PType> { ["state"] = state! })),
            "child" => this.Model("PortableChildCompletionV1", new Dictionary<string, PType> { ["state"] = childState! }),
            _ => this.FromJsonSchema(shape),
        };
    }

    private PType Type(JsonNode expression, IReadOnlyDictionary<string, PType> inputs)
    {
        switch ((string)expression["kind"]!)
        {
            case "literal":
                return Literal(expression["value"]!);
            case "field":
                var input = (string)expression["input"]!;
                if (!inputs.TryGetValue(input, out var bound))
                {
                    throw new TypeFaultException($"the position has no input '{input}'");
                }

                return Field(bound, expression["path"]!.AsArray());
            case "member":
                return this.Member(expression, inputs);
            case "unary":
                return Unary((string)expression["op"]!, this.Type(expression["operand"]!, inputs));
            case "binary":
                return Binary((string)expression["op"]!, this.Type(expression["left"]!, inputs), this.Type(expression["right"]!, inputs));
            case "all" or "any":
                foreach (var item in expression["operands"]!.AsArray())
                {
                    Require(this.Type(item!, inputs), Kind.Boolean, (string)expression["kind"]!);
                }

                return Scalar(Kind.Boolean);
            case "if":
                Require(this.Type(expression["condition"]!, inputs), Kind.Boolean, "if");
                return Unify(this.Type(expression["then"]!, inputs), this.Type(expression["else"]!, inputs));
            case "object":
                var members = expression["members"]!.AsObject().ToDictionary(p => p.Key, p => this.Type(p.Value!, inputs), StringComparer.Ordinal);
                return new PType(Kind.Object, false, members, members.Keys.ToHashSet(StringComparer.Ordinal), true);
            case "array":
                var items = expression["items"]!.AsArray().Select(item => this.Type(item!, inputs)).Aggregate(Scalar(Kind.Any), Unify);
                return new PType(Kind.Array, false, Items: items);
            case "text":
                foreach (var part in expression["parts"]!.AsArray())
                {
                    Require(this.Type(part!, inputs), Kind.String, "text");
                }

                return Scalar(Kind.String);
            default:
                return this.Update(expression, inputs);
        }
    }

    /// <summary>
    /// Types a <c>member</c> read. The operand is an object whose type
    /// declares each member of the path, and the read follows the rules of a
    /// <c>field</c> path. The operand is never a <c>field</c> or a
    /// <c>member</c> read, because each read has one form: that read is one
    /// <c>field</c> or one <c>member</c> with the longer path.
    /// </summary>
    private PType Member(JsonNode expression, IReadOnlyDictionary<string, PType> inputs)
    {
        var operand = expression["operand"]!;
        if ((string)operand["kind"]! is "field" or "member")
        {
            throw new TypeFaultException("a member read of a field or member read has a shorter form with one longer path");
        }

        var path = expression["path"]!.AsArray();
        if (path.Count == 0)
        {
            throw new TypeFaultException("a member read names at least one member");
        }

        var type = this.Type(operand, inputs);
        if (type.Kind is not (Kind.Object or Kind.Any))
        {
            throw new TypeFaultException($"a member read needs an object, not a {Name(type.Kind)}");
        }

        return Field(type, path);
    }

    private PType Update(JsonNode expression, IReadOnlyDictionary<string, PType> inputs)
    {
        var target = Require(this.Type(expression["target"]!, inputs), Kind.Object, "update");
        var present = new HashSet<string>(target.Required!, StringComparer.Ordinal);
        foreach (var assignment in expression["set"]!.AsArray())
        {
            var path = assignment!["path"]!.AsArray();
            var member = target;
            foreach (var segment in path.Select(s => (string)s!))
            {
                if (member.Kind != Kind.Object || !member.Members!.TryGetValue(segment, out var next))
                {
                    throw new TypeFaultException($"update sets '{segment}', which the value does not declare");
                }

                member = next;
            }

            if (!Assignable(this.Type(assignment["value"]!, inputs), member))
            {
                throw new TypeFaultException("update sets a member to a value of another type");
            }

            if (path.Count == 1)
            {
                present.Add((string)path[0]!);
            }
        }

        return target with { Required = present };
    }

    private void Expect(JsonNode? expression, string pointer, IReadOnlyDictionary<string, PType> inputs, PType result, List<(string Id, string Path)> faults)
    {
        this.slots[pointer] = [.. inputs.Keys];
        if (expression is null)
        {
            return;
        }

        try
        {
            if (!Assignable(this.Type(expression, inputs), result))
            {
                faults.Add((TypeFault, pointer));
            }
        }
        catch (TypeFaultException)
        {
            faults.Add((TypeFault, pointer));
        }
    }

    private void CheckAdapter(JsonNode adapter, List<(string Id, string Path)> faults)
    {
        if (!this.shapesByDigest.TryGetValue((string)adapter["source"]!["digest"]!, out var source)
            || !this.shapesByDigest.TryGetValue((string)adapter["target"]!["digest"]!, out var target))
        {
            faults.Add((MissingFault, "/source"));
            return;
        }

        this.Expect(adapter["expression"], "/expression", new Dictionary<string, PType> { ["payload"] = FromShape(source) }, FromShape(target), faults);
    }

    private void CheckProgram(JsonNode document, List<(string Id, string Path)> faults)
    {
        var schemas = document["schemas"]!.AsArray().ToDictionary(s => (string)s!["id"]!, s => FromShape(s!["shape"]!), StringComparer.Ordinal);
        var jobs = document["jobs"]!.AsArray().ToDictionary(j => Key(j!["key"]), j => j!, StringComparer.Ordinal);
        var workflows = document["workflows"]!.AsArray().ToDictionary(w => Key(w!["key"]), w => w!, StringComparer.Ordinal);
        PType Schema(string? id) => id is not null && schemas.TryGetValue(id, out var type) ? type : throw new TypeFaultException($"the schema '{id}' is not pinned");

        try
        {
            this.CheckPools(document, jobs, Schema, faults);
            this.CheckSchedules(document, jobs, workflows, Schema, faults);
            var workflowArray = document["workflows"]!.AsArray();
            for (var w = 0; w < workflowArray.Count; w++)
            {
                this.CheckWorkflow(workflowArray[w]!, $"/workflows/{w.ToString(CultureInfo.InvariantCulture)}", jobs, workflows, Schema, faults);
            }
        }
        catch (TypeFaultException)
        {
            faults.Add((MissingFault, string.Empty));
        }
    }

    private void CheckPools(JsonNode document, Dictionary<string, JsonNode> jobs, Func<string?, PType> schema, List<(string Id, string Path)> faults)
    {
        var pools = document["pools"]!.AsArray();
        for (var p = 0; p < pools.Count; p++)
        {
            ProcessPools(jobs, schema, faults, pools, p);
        }

        void ProcessPools(
            Dictionary<string, JsonNode> jobs,
            Func<string?, PType> schema,
            List<(string Id, string Path)> faults,
            JsonArray pools,
            int p)
        {
            var routing = pools[p]!["routing"];
            if (routing is null)
            {
                return;
            }

            var input = schema((string?)routing["inputSchema"]);
            var inputs = new Dictionary<string, PType> { ["input"] = input };
            foreach (var selector in new[] { "tenant", "fairnessKey" })
            {
                var pointer = $"/pools/{p.ToString(CultureInfo.InvariantCulture)}/routing/{selector}";
                var before = faults.Count;
                this.Expect(routing[selector], pointer, inputs, Scalar(Kind.String), faults);
                if (faults.Count != before)
                {
                    continue;
                }

                foreach (var job in jobs.Values.Where(j => (string?)j["pool"] == (string?)pools[p]!["key"]))
                {
                    ProcessJob(schema, faults, routing, input, selector, pointer, job);
                }
            }

            static void ProcessJob(
                Func<string?, PType> schema,
                List<(string Id, string Path)> faults,
                JsonNode routing,
                PType input,
                string selector,
                string pointer,
                JsonNode job)
            {
                var request = schema((string?)job["inputSchema"]);
                foreach (var path in InputPaths(routing[selector], "input"))
                {
                    try
                    {
                        if (Field(request, path) == Field(input, path))
                        {
                            continue;
                        }

                        faults.Add((TypeFault, pointer));
                    }
                    catch (TypeFaultException)
                    {
                        faults.Add((TypeFault, pointer));
                    }
                }
            }
        }
    }

    private void CheckSchedules(
        JsonNode document,
        Dictionary<string, JsonNode> jobs,
        Dictionary<string, JsonNode> workflows,
        Func<string?, PType> schema,
        List<(string Id, string Path)> faults)
    {
        var schedules = document["schedules"]!.AsArray();
        for (var s = 0; s < schedules.Count; s++)
        {
            var target = Key(schedules[s]!["job"]);
            var result = (string)schedules[s]!["target"]! == "Workflow"
                ? schema((string?)workflows[target]["stateSchema"])
                : schema((string?)jobs[target]["inputSchema"]);
            var inputs = new Dictionary<string, PType> { ["occurrence"] = this.Input("occurrence") };
            this.Expect(schedules[s]!["input"], $"/schedules/{s.ToString(CultureInfo.InvariantCulture)}/input", inputs, result, faults);
        }
    }

    private void CheckWorkflow(
        JsonNode workflow,
        string at,
        Dictionary<string, JsonNode> jobs,
        Dictionary<string, JsonNode> workflows,
        Func<string?, PType> schema,
        List<(string Id, string Path)> faults)
    {
        var state = schema((string?)workflow["stateSchema"]);
        var onlyState = new Dictionary<string, PType> { ["state"] = state };
        var steps = workflow["steps"]!.AsArray();
        for (var i = 0; i < steps.Count; i++)
        {
            var step = steps[i]!;
            var here = $"{at}/steps/{i.ToString(CultureInfo.InvariantCulture)}";
            var kind = (string)step["kind"]!;
            PType? result = null;
            switch (kind)
            {
                case "Step":
                    this.Expect(step["expression"], here + "/expression", onlyState, state, faults);
                    break;
                case "Sleep":
                    this.CheckSleepStep(step, here, onlyState, state, faults);
                    break;
                case "Dispatch":
                    var job = jobs[Key(step["dispatch"]!["job"])];
                    this.Expect(step["dispatch"]!["request"], here + "/dispatch/request", onlyState, schema((string?)job["inputSchema"]), faults);
                    this.Expect(step["dispatch"]!["operation"], here + "/dispatch/operation", onlyState, Scalar(Kind.String), faults);
                    this.Expect(step["dispatch"]!["deadline"], here + "/dispatch/deadline", onlyState, Scalar(Kind.Instant), faults);
                    result = schema((string?)job["resultSchema"]);
                    break;
                case "Join":
                    var arms = new Dictionary<string, PType> { ["state"] = state, ["arms"] = this.Input("arms", state) };
                    this.Expect(step["merge"], here + "/merge", arms, state, faults);
                    break;
                case "Subworkflow":
                    this.CheckChildCall(step["subworkflow"]!, here + "/subworkflow", state, schema((string?)workflows[Key(step["subworkflow"]!["workflow"])]["stateSchema"]), faults);
                    break;
                case "End" when step["emit"] is { } emit:
                    var receipt = new Dictionary<string, PType> { ["state"] = state, ["receipt"] = this.Input("receipt") };
                    this.Expect(emit["projection"], here + "/emit/projection", receipt, schema((string?)emit["messageSchema"]), faults);
                    break;
            }

            this.CheckRoutes(step, here, state, result, kind == "Signal" ? schema((string?)step["signal"]!["payloadSchema"]) : null, faults);
            this.CheckCompensation(step["compensation"], here + "/compensation", state, jobs, schema, faults);
        }

        var migrations = workflow["migrations"]?.AsArray() ?? [];
        for (var m = 0; m < migrations.Count; m++)
        {
            var source = migrations[m]!["source"]!;
            var program = this.programs.FirstOrDefault(p => p.Digest == (string)source["graphDigest"]!).Document;
            var sourceWorkflow = program?["workflows"]?.AsArray().FirstOrDefault(w => Key(w!["key"]) == Key(source["workflow"]));
            var pointer = $"{at}/migrations/{m.ToString(CultureInfo.InvariantCulture)}/state";
            if (sourceWorkflow is null)
            {
                faults.Add((MissingFault, pointer));
                continue;
            }

            var sourceShape = program!["schemas"]!.AsArray().First(s => (string)s!["id"]! == (string)sourceWorkflow["stateSchema"]!)!["shape"]!;
            this.Expect(migrations[m]!["state"], pointer, new Dictionary<string, PType> { ["state"] = FromShape(sourceShape) }, state, faults);
        }
    }

    private void CheckSleepStep(
        JsonNode step,
        string at,
        Dictionary<string, PType> onlyState,
        PType state,
        List<(string Id, string Path)> faults)
    {
        this.Expect(step["duration"], at + "/duration", onlyState, Scalar(Kind.Duration), faults);
        if (step["until"] is not { } until)
        {
            return;
        }

        var withClock = new Dictionary<string, PType> { ["state"] = state, ["now"] = this.Input("now") };
        this.Expect(until, at + "/until", withClock, Scalar(Kind.Instant), faults);
    }

    private void CheckChildCall(JsonNode call, string at, PType state, PType childState, List<(string Id, string Path)> faults)
    {
        var completion = this.Input("child", childState: childState);
        if ((string)call["kind"]! == "Single")
        {
            completion = completion with
            {
                Members = completion.Members!.Where(m => m.Key != "key").ToDictionary(m => m.Key, m => m.Value, StringComparer.Ordinal),
            };
            this.Expect(call["input"], at + "/input", new Dictionary<string, PType> { ["state"] = state }, childState, faults);
        }
        else
        {
            completion = completion with { Required = new HashSet<string>(completion.Required!.Append("key"), StringComparer.Ordinal) };
            var start = this.Model("PortableChildStartV1", new Dictionary<string, PType> { ["input"] = childState });
            var selection = this.Model("PortableChildSelectionV1");
            selection = selection with
            {
                Members = new Dictionary<string, PType>(selection.Members!, StringComparer.Ordinal) { ["starts"] = new PType(Kind.Array, false, Items: start) },
            };
            this.Expect(call["select"], at + "/select", new Dictionary<string, PType> { ["state"] = state }, selection, faults);
        }

        this.Expect(call["completion"], at + "/completion", new Dictionary<string, PType> { ["state"] = state, ["child"] = completion }, state, faults);
    }

    private void CheckRoutes(JsonNode step, string at, PType state, PType? result, PType? payload, List<(string Id, string Path)> faults)
    {
        var routes = step["routes"]?.AsArray() ?? [];
        for (var r = 0; r < routes.Count; r++)
        {
            ProcessRoutes(at, state, result, payload, faults, routes, r);
        }

        void ProcessRoutes(
            string at,
            PType state,
            PType? result,
            PType? payload,
            List<(string Id, string Path)> faults,
            JsonArray routes,
            int r)
        {
            var route = routes[r]!;
            var kind = (string)route["kind"]!;
            var pointer = $"{at}/routes/{r.ToString(CultureInfo.InvariantCulture)}/expression";
            var expression = route["expression"];
            if (SilentKinds.Contains(kind))
            {
                if (expression is not null)
                {
                    faults.Add((KindFault, pointer));
                }

                return;
            }

            if (GuardKinds.Contains(kind))
            {
                if (expression is null)
                {
                    faults.Add((KindFault, pointer));
                }

                this.Expect(expression, pointer, new Dictionary<string, PType> { ["state"] = state }, Scalar(Kind.Boolean), faults);
                return;
            }

            var inputs = new Dictionary<string, PType> { ["state"] = state };
            if (kind == "Success" && result is not null)
            {
                inputs["result"] = result;
            }
            else if (kind == "Signaled" && payload is not null)
            {
                inputs["payload"] = payload;
            }
            else if (OutcomeInputs.TryGetValue(kind, out var name))
            {
                inputs[name] = this.Input(name);
            }

            this.Expect(expression, pointer, inputs, state, faults);
        }
    }

    private void CheckCompensation(
        JsonNode? compensation,
        string at,
        PType state,
        Dictionary<string, JsonNode> jobs,
        Func<string?, PType> schema,
        List<(string Id, string Path)> faults)
    {
        if (compensation is null)
        {
            return;
        }

        var inputs = new Dictionary<string, PType> { ["state"] = state, ["compensation"] = this.Input("compensation") };
        this.Expect(compensation["expression"], at + "/expression", inputs, state, faults);
        if (compensation["dispatch"] is not { } dispatch)
        {
            return;
        }

        var job = jobs[Key(dispatch["job"])];
        this.Expect(dispatch["request"], at + "/dispatch/request", inputs, schema((string?)job["inputSchema"]), faults);
        this.Expect(dispatch["operation"], at + "/dispatch/operation", inputs, Scalar(Kind.String), faults);
        this.Expect(dispatch["deadline"], at + "/dispatch/deadline", inputs, Scalar(Kind.Instant), faults);
        var outcome = new Dictionary<string, PType> { ["state"] = state, ["result"] = schema((string?)job["resultSchema"]) };
        this.Expect(dispatch["onSuccess"], at + "/dispatch/onSuccess", outcome, state, faults);
    }

    /// <summary>
    /// One static type. An object has its members, the members that are
    /// always present, and whether it refuses other members. An array has
    /// its item type.
    /// </summary>
    private sealed record PType(
        Kind Kind,
        bool Nullable,
        IReadOnlyDictionary<string, PType>? Members = null,
        IReadOnlySet<string>? Required = null,
        bool Closed = true,
        PType? Items = null);

    /// <summary>A type fault inside an expression. The checker reports it at the slot of the expression.</summary>
    private sealed class TypeFaultException(string message) : Exception(message);
}
