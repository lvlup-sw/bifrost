// =============================================================================
// <copyright file="SuiteProgram.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;

using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace BifrostServerBench;

/// <summary>
/// Writes the portable format 4 program of one suite workload. Each step is a dispatch that gets the state of the run and
/// returns the next state. All other work of a run is a node of the program, so the server decides on it.
/// </summary>
internal sealed class SuiteProgram
{
    public const string Schema = "bench.suite.state";
    public const string SignalSchema = "bench.suite.signal";
    public const string Signal = "go";
    public const string Grant = "bench.approve";
    public const string End = "end";
    private const long MaxSafeInteger = 9_007_199_254_740_991;

    private SuiteProgram(CompiledService service, string workflow, string schemaDigest)
    {
        Service = service;
        Workflow = workflow;
        SchemaDigest = schemaDigest;
    }

    public CompiledService Service { get; }

    /// <summary>The key of the workflow that the driver starts.</summary>
    public string Workflow { get; }

    public string SchemaDigest { get; }

    /// <summary>The retry policies of all dispatches, as the server reads them from the compiled program.</summary>
    public ImmutableArray<RetryPolicy?> RetryPolicies { get; private init; }

    /// <summary>Compiles the program. The first workflow is the one that the driver starts.</summary>
    public static SuiteProgram Compile(IReadOnlyList<string> fields, IReadOnlyList<string> jobs, int capacity, int perTenant, params (string Key, string Entry, JsonObject[] Steps)[] workflows)
    {
        string state = Shape(["index", "value", .. fields]);
        string signal = Shape(["value"]);
        var program = new JsonObject
        {
            ["formatVersion"] = 4,
            ["serviceKey"] = "bench-suite",
            ["schemas"] = new JsonArray(SchemaOf(Schema, state), SchemaOf(SignalSchema, signal)),
            ["pools"] = new JsonArray(new JsonObject
            {
                ["key"] = "default",
                ["ordering"] = "FirstInFirstOut",
                ["capacity"] = capacity,
                ["perTenantConcurrency"] = perTenant,
                ["minimumCapacity"] = 1,
                ["maximumCapacity"] = capacity,
            }),
            ["jobs"] = Array(jobs.Select(job => new JsonObject
            {
                ["key"] = Key(job),
                ["pool"] = "default",
                ["inputSchema"] = Schema,
                ["resultSchema"] = Schema,
                ["recovery"] = "Idempotent",
                ["receiptRetention"] = "PT86400S",
                ["handler"] = "bench." + job,
            })),
            ["workflows"] = Array(workflows.Select(workflow => new JsonObject
            {
                ["key"] = Key(workflow.Key),
                ["stateSchema"] = Schema,
                ["entry"] = workflow.Entry,
                ["steps"] = Array([.. workflow.Steps, new JsonObject { ["kind"] = "End", ["key"] = End }]),
            })),
            ["schedules"] = new JsonArray(),
            ["requiredCapabilities"] = new JsonArray(),
            ["roleContracts"] = new JsonArray(),
            ["imports"] = new JsonArray(),
        };
        var compilation = ServiceCompiler.CompileJson(program.ToJsonString());
        CompiledService service = compilation.Service
            ?? throw new InvalidOperationException("The program did not compile: " + string.Join("; ", compilation.Diagnostics.Select(d => $"{d.Code} {d.Path} {d.Message}")));
        return new SuiteProgram(service, workflows[0].Key, Digest(state))
        {
            RetryPolicies = [.. service.Graph.Workflows.SelectMany(workflow => workflow.Nodes).Where(node => node.Kind == NodeKind.Dispatch).Select(node => node.Retry)],
        };
    }

    /// <summary>A dispatch of the job <paramref name="step"/>. A failure ends the run as failed.</summary>
    public static JsonObject Step(string step, string next, int attempts, int delayMs) => new()
    {
        ["kind"] = "Dispatch",
        ["key"] = step,
        ["dispatch"] = Dispatch(step),
        ["retry"] = new JsonObject { ["maxAttempts"] = attempts, ["delay"] = Duration(delayMs) },
        ["routes"] = new JsonArray(
            Route("Success", next, Field("result")),
            Route("Failure", null, Field("state")),
            Route("Cancelled", null, Field("state")),
            Route("Superseded", null, Field("state")),
            Route("ReviewRequired", null, Field("state"))),
    };

    /// <summary>Adds the job <paramref name="undo"/> as the compensation of a dispatch.</summary>
    public static JsonObject Compensated(JsonObject step, string undo)
    {
        JsonObject dispatch = Dispatch(undo);
        dispatch["onSuccess"] = Field("result");
        step["compensation"] = new JsonObject { ["key"] = undo, ["dispatch"] = dispatch };
        return step;
    }

    public static JsonObject Fork(string key, IEnumerable<string> arms) => new()
    {
        ["kind"] = "Fork",
        ["key"] = key,
        ["routes"] = Array(arms.Select(arm => Route("Next", arm, null))),
    };

    /// <summary>A join that adds the values of its arms.</summary>
    public static JsonObject Join(string key, IReadOnlyList<string> arms, string next) => new()
    {
        ["kind"] = "Join",
        ["key"] = key,
        ["joinSources"] = Array(arms.Select(arm => JsonValue.Create(arm))),
        ["merge"] = Update("value", Enumerable.Range(0, arms.Count).Select(ArmValue).Aggregate((sum, value) => Binary("add", sum, value))),
        ["routes"] = new JsonArray(Route("Next", next, null)),
    };

    public static JsonObject Branch(string key, JsonNode condition, string then, string otherwise) => new()
    {
        ["kind"] = "Branch",
        ["key"] = key,
        ["routes"] = new JsonArray(Route("Case", then, condition), Route("Otherwise", otherwise, null)),
    };

    public static JsonObject Loop(string key, int iterations, string body, string next) => new()
    {
        ["kind"] = "Loop",
        ["key"] = key,
        ["maxIterations"] = iterations,
        ["routes"] = new JsonArray(Route("Iterate", body, Literal("boolean", true)), Route("Exit", next, null)),
    };

    /// <summary>A child run that gets the state of its parent and returns the next one.</summary>
    public static JsonObject Child(string key, string workflow, string next) => new()
    {
        ["kind"] = "Subworkflow",
        ["key"] = key,
        ["subworkflow"] = new JsonObject { ["kind"] = "Single", ["workflow"] = Key(workflow), ["input"] = Field("state"), ["completion"] = Field("child", "state") },
        ["routes"] = new JsonArray(Route("Next", next, null)),
    };

    public static JsonObject Sleep(string key, string durationField, string next) => new()
    {
        ["kind"] = "Sleep",
        ["key"] = key,
        ["duration"] = Field("state", durationField),
        ["routes"] = new JsonArray(Route("Next", next, null)),
    };

    /// <summary>A signal wait that puts the value of the signal into <paramref name="field"/>.</summary>
    public static JsonObject WaitForSignal(string key, int timeoutS, string field, string next) => new()
    {
        ["kind"] = "Signal",
        ["key"] = key,
        ["timeout"] = Duration(timeoutS * 1000),
        ["signal"] = new JsonObject { ["signalName"] = Signal, ["payloadSchema"] = SignalSchema },
        ["routes"] = new JsonArray(Route("TimedOut", null, Field("state")), Route("Signaled", next, Update(field, Field("payload", "value")))),
    };

    public static JsonObject Approval(string key, int timeoutS, string next) => new()
    {
        ["kind"] = "Approval",
        ["key"] = key,
        ["timeout"] = Duration(timeoutS * 1000),
        ["approvalGrant"] = Grant,
        ["routes"] = new JsonArray(Route("Approved", next, null), Route("Rejected", null, null)),
    };

    public static JsonObject Field(string input, params string[] path) => new() { ["kind"] = "field", ["input"] = input, ["path"] = Array(path.Select(part => JsonValue.Create(part))) };

    /// <summary>The text form of a duration, for the program and for a duration field of the state.</summary>
    public static string Duration(long milliseconds) => string.Create(CultureInfo.InvariantCulture, $"PT{milliseconds / 1000m:0.###}S");

    private static JsonObject Dispatch(string job) => new()
    {
        ["job"] = Key(job),
        ["request"] = Field("state"),
        ["operation"] = new JsonObject
        {
            ["kind"] = "text",
            ["parts"] = new JsonArray(Literal("string", job + "-"), Text("index"), Literal("string", "-"), Text("value")),
        },
        ["deadline"] = Literal("instant", "9000-01-01T00:00:00.000Z"),
    };

    private static JsonObject Text(string field) => new() { ["kind"] = "unary", ["op"] = "integer-to-string", ["operand"] = Field("state", field) };

    private static JsonObject ArmValue(int arm) => new()
    {
        ["kind"] = "member",
        ["operand"] = Binary("index", Field("arms"), Literal("integer", arm)),
        ["path"] = new JsonArray("state", "value"),
    };

    private static JsonObject Binary(string op, JsonNode left, JsonNode right) => new() { ["kind"] = "binary", ["op"] = op, ["left"] = left, ["right"] = right };

    private static JsonObject Literal(string type, JsonNode value) =>
        new() { ["kind"] = "literal", ["value"] = new JsonObject { ["type"] = type, ["value"] = value } };

    private static JsonObject Update(string field, JsonNode value) => new()
    {
        ["kind"] = "update",
        ["target"] = Field("state"),
        ["set"] = new JsonArray(new JsonObject { ["path"] = new JsonArray(field), ["value"] = value }),
    };

    /// <summary>A route. A route without a target ends the run in the state that its kind implies.</summary>
    private static JsonObject Route(string kind, string? target, JsonNode? expression)
    {
        var route = new JsonObject { ["kind"] = kind, ["label"] = target is null ? kind : $"{kind}-{target}" };
        if (target is not null)
        {
            route["target"] = target;
        }

        if (expression is not null)
        {
            route["expression"] = expression;
        }

        return route;
    }

    private static JsonObject Key(string name) => new() { ["name"] = name, ["version"] = 1 };

    private static JsonObject SchemaOf(string id, string shape) => new() { ["id"] = id, ["digest"] = Digest(shape), ["shape"] = JsonNode.Parse(shape) };

    /// <summary>A closed object with the given required fields. The keys are in ordinal order, because the digest covers the text.</summary>
    private static string Shape(IEnumerable<string> fields)
    {
        string[] names = [.. fields.Order(StringComparer.Ordinal)];
        return new JsonObject
        {
            ["closed"] = true,
            ["properties"] = new JsonObject(names.Select(name => KeyValuePair.Create<string, JsonNode?>(name, FieldShape(name)))),
            ["required"] = Array(names.Select(name => JsonValue.Create(name))),
            ["type"] = "object",
        }.ToJsonString();
    }

    private static JsonObject FieldShape(string name) => name switch
    {
        "escalated" => new JsonObject { ["type"] = "boolean" },
        "nap" => new JsonObject { ["format"] = "duration", ["type"] = "string" },
        "payload" => new JsonObject { ["type"] = "string" },
        _ => new JsonObject { ["maximum"] = MaxSafeInteger, ["minimum"] = -MaxSafeInteger, ["type"] = "integer" },
    };

    private static JsonArray Array(IEnumerable<JsonNode?> items) => new([.. items]);

    private static string Digest(string text) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)));
}
