using System.Reflection;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Bifrost.Tests.Traces;

/// <summary>Thrown when a mutated trace visits a dispatch or approval step beyond its recorded script.</summary>
public sealed class TraceScriptExhaustedException(string node)
    : InvalidOperationException($"Mutated trace visited unscripted step '{node}'.");

/// <summary>
/// One golden trace. It holds a small workflow program, the scripted behaviour of the world around it
/// (job results, approval decisions, first-child gates), and what each host did with it.
/// The program is data, so the same file drives every host and the independent state model.
/// </summary>
public sealed record TraceDocument
{
    /// <summary>The file stem and test name of the trace.</summary>
    public string Name { get; init; } = string.Empty;

    /// <summary>What the trace is for, in one sentence.</summary>
    public string Description { get; init; } = string.Empty;

    /// <summary>The seed that generated the script, or null for a trace that is written by hand.</summary>
    public long? Seed { get; init; }

    /// <summary>The hosts that replay the trace: <c>local</c> for the local runner, <c>planner</c> for the durable planner.</summary>
    public string[] Hosts { get; init; } = ["local"];

    /// <summary>The workflow that starts the run.</summary>
    public string Workflow { get; init; } = "main";

    /// <summary>All workflows. A child comes before the parent that calls it.</summary>
    public TraceWorkflow[] Workflows { get; init; } = [];

    /// <summary>The first state of the run.</summary>
    public long Initial { get; init; }

    /// <summary>Per dispatch node: the result of each call in order. <c>ok</c>, <c>fail</c>, <c>cancel</c>, <c>supersede</c> or <c>review</c>.</summary>
    public Dictionary<string, string[]> Script { get; init; } = [];

    /// <summary>The approval decisions in the order that approval nodes ask: <c>approved</c>, <c>rejected</c> or <c>timeout</c>.</summary>
    public string[] Approvals { get; init; } = [];

    /// <summary>Per signal node: <c>deliver:N</c> sends the payload N before the run, <c>timeout</c> lets the wait time out.</summary>
    public Dictionary<string, string> Signals { get; init; } = [];

    /// <summary>For first-child traces: a child job with this request waits until the fold binding ran this many times.</summary>
    public Dictionary<string, int> Gates { get; init; } = [];

    /// <summary>The recorded behaviour of each host, captured from the code as it was before the extraction.</summary>
    public Dictionary<string, TraceObservation> Golden { get; init; } = [];

    /// <summary>Per host: the reason the recorded behaviour differs from the independent model. Empty when they agree.</summary>
    public Dictionary<string, string> Deviations { get; init; } = [];

    /// <summary>True when the order of binding calls is not defined, as in a fork where arms run at the same time.</summary>
    public bool Unordered { get; init; }
}

/// <summary>A named workflow of a trace.</summary>
public sealed record TraceWorkflow
{
    /// <summary>The workflow name.</summary>
    public string Name { get; init; } = string.Empty;

    /// <summary>The entry node.</summary>
    public string Entry { get; init; } = string.Empty;

    /// <summary>The nodes in declaration order.</summary>
    public TraceNode[] Nodes { get; init; } = [];
}

/// <summary>An edge with an optional state expression and an optional target node. A null target ends the workflow.</summary>
public sealed record TraceEdge
{
    /// <summary>The reducer over <c>s</c> and <c>r</c>, or null when the edge keeps the state.</summary>
    public JsonElement? Expr { get; init; }

    /// <summary>The target node.</summary>
    public string? Next { get; init; }
}

/// <summary>A guarded branch case.</summary>
public sealed record TraceCase
{
    /// <summary>The boolean expression over <c>s</c>.</summary>
    public JsonElement Guard { get; init; }

    /// <summary>The target node.</summary>
    public string? Next { get; init; }
}

/// <summary>Compensation of a dispatch visit by a job.</summary>
public sealed record TraceCompensation
{
    /// <summary>The request over <c>s</c> and <c>q</c>, the rollback sequence of the visit.</summary>
    public JsonElement Request { get; init; }

    /// <summary>The reducer over <c>s</c> and <c>r</c>, the compensating job result.</summary>
    public JsonElement Apply { get; init; }
}

/// <summary>A child that a first-child wait starts.</summary>
public sealed record TraceStart(string Key, long Input);

/// <summary>One row of a first-child selector: the starts and eligible keys for a given state.</summary>
public sealed record TraceSelectionRow
{
    /// <summary>The state value that selects the row. A null value is the default row.</summary>
    public long? When { get; init; }

    /// <summary>The keys and inputs that start now.</summary>
    public TraceStart[] Starts { get; init; } = [];

    /// <summary>The keys that may win this wait.</summary>
    public string[] Eligible { get; init; } = [];

    /// <summary>True when the parent completes without a wait.</summary>
    public bool Complete { get; init; }
}

/// <summary>A node of a trace workflow. Which members apply depends on <see cref="Kind"/>.</summary>
public sealed record TraceNode
{
    /// <summary>The node key.</summary>
    public string Key { get; init; } = string.Empty;

    /// <summary><c>step</c>, <c>dispatch</c>, <c>branch</c>, <c>loop</c>, <c>fork</c>, <c>join</c>, <c>approval</c>, <c>subworkflow</c>, <c>firstchild</c>, <c>sleep</c>, <c>signal</c> or <c>end</c>.</summary>
    public string Kind { get; init; } = string.Empty;

    /// <summary>The state expression of a step, or the request of a dispatch.</summary>
    public JsonElement? Expr { get; init; }

    /// <summary>The successor of a step, a join, a subworkflow or a first-child wait. For a fork it is the key of its join, which only the model reads.</summary>
    public string? Next { get; init; }

    /// <summary>A dispatch deadline: <c>far</c> or <c>expired</c>.</summary>
    public string Deadline { get; init; } = "far";

    /// <summary>The fixed operation key of a dispatch, or null for the generated one.</summary>
    public string? Operation { get; init; }

    /// <summary>The attempts of a dispatch, or null for the default.</summary>
    public int? Retry { get; init; }

    /// <summary>The number that the job of a dispatch adds to its request.</summary>
    public long Add { get; init; }

    /// <summary>The success edge of a dispatch.</summary>
    public TraceEdge? Success { get; init; }

    /// <summary>The failure edge of a dispatch.</summary>
    public TraceEdge? Failure { get; init; }

    /// <summary>The cancelled edge of a dispatch.</summary>
    public TraceEdge? Cancelled { get; init; }

    /// <summary>The superseded edge of a dispatch.</summary>
    public TraceEdge? Superseded { get; init; }

    /// <summary>The review-required edge of a dispatch.</summary>
    public TraceEdge? Review { get; init; }

    /// <summary>The compensation of a dispatch.</summary>
    public TraceCompensation? Compensation { get; init; }

    /// <summary>The cases of a branch.</summary>
    public TraceCase[] Cases { get; init; } = [];

    /// <summary>The fallback of a branch.</summary>
    public string? Otherwise { get; init; }

    /// <summary>The guard of a loop over <c>s</c>.</summary>
    public JsonElement? Guard { get; init; }

    /// <summary>The iteration limit of a loop.</summary>
    public int Max { get; init; }

    /// <summary>The body target of a loop.</summary>
    public string? Body { get; init; }

    /// <summary>The exit target of a loop.</summary>
    public string? Exit { get; init; }

    /// <summary>The arm targets of a fork.</summary>
    public string[] Arms { get; init; } = [];

    /// <summary>The arm nodes that a join waits for.</summary>
    public string[] Sources { get; init; } = [];

    /// <summary>The join merge: <c>sum</c> of the arm states, or <c>seed-plus-sum</c>.</summary>
    public string Merge { get; init; } = "sum";

    /// <summary>The target of an approval that is approved.</summary>
    public string? Approved { get; init; }

    /// <summary>The target of an approval that is rejected or timed out.</summary>
    public string? Rejected { get; init; }

    /// <summary>The child workflow of a subworkflow or a first-child wait.</summary>
    public string? Child { get; init; }

    /// <summary>The child input expression over <c>s</c>.</summary>
    public JsonElement? Input { get; init; }

    /// <summary>The completion expression over <c>s</c> and <c>r</c>, the child state.</summary>
    public JsonElement? Completion { get; init; }

    /// <summary>The outstanding limit of a first-child wait.</summary>
    public int Limit { get; init; }

    /// <summary>The signal name of a signal node.</summary>
    public string? SignalName { get; init; }

    /// <summary>The wait limit of a signal node in seconds, or 0 for no limit.</summary>
    public int TimeoutSeconds { get; init; }

    /// <summary>The edge of a signal node that a delivery takes. The reducer sees the payload as <c>r</c>.</summary>
    public TraceEdge? OnSignal { get; init; }

    /// <summary>The edge of a signal node that a timeout takes.</summary>
    public TraceEdge? OnTimeout { get; init; }

    /// <summary>The selector table of a first-child wait.</summary>
    public TraceSelectionRow[] Selection { get; init; } = [];
}

/// <summary>What a host did with a trace.</summary>
public sealed record TraceObservation
{
    /// <summary>The terminal outcome: the name of the edge kind, or the status of the planner.</summary>
    public string Terminal { get; init; } = string.Empty;

    /// <summary>The final state.</summary>
    public long State { get; init; }

    /// <summary>The binding ids in the order that the host called them. Sorted when the trace is unordered.</summary>
    public string[] Calls { get; init; } = [];

    /// <summary>The operation key of each job attempt as the job saw it, in call order per node, joined as <c>node=key</c>.</summary>
    public string[] Operations { get; init; } = [];

    /// <summary>True when the host rolled the run back.</summary>
    public bool RolledBack { get; init; }
}

/// <summary>Reads and writes trace files.</summary>
public static class TraceFiles
{
    /// <summary>The options that every trace file uses. Stable output keeps a capture diffable.</summary>
    public static readonly JsonSerializerOptions Options = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        DictionaryKeyPolicy = null,
        WriteIndented = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    /// <summary>The name of the embedded resource that holds the corpus.</summary>
    public const string CorpusResource = "trace-corpus";

    /// <summary>The name of the corpus file, in <c>tests/Bifrost.Services.Tests/Traces/</c>.</summary>
    public const string CorpusFile = "golden-traces.json";

    /// <summary>Loads every trace of the embedded corpus of an assembly, ordered by name.</summary>
    public static IReadOnlyList<TraceDocument> LoadAll(Assembly assembly)
    {
        using var stream = assembly.GetManifestResourceStream(CorpusResource)
            ?? throw new InvalidOperationException($"The assembly '{assembly.GetName().Name}' embeds no trace corpus.");
        return Order(JsonSerializer.Deserialize<List<TraceDocument>>(stream, Options)!);
    }

    /// <summary>Reads a corpus file: a JSON array with one entry for each trace. An absent file is an empty corpus.</summary>
    public static IReadOnlyList<TraceDocument> ReadCorpus(string path) =>
        File.Exists(path) ? Order(JsonSerializer.Deserialize<List<TraceDocument>>(File.ReadAllText(path), Options)!) : [];

    /// <summary>Serializes a corpus in the stable form of the corpus file, ordered by name.</summary>
    public static string WriteCorpus(IEnumerable<TraceDocument> documents) => JsonSerializer.Serialize(Order(documents), Options) + "\n";

    private static IReadOnlyList<TraceDocument> Order(IEnumerable<TraceDocument> documents)
    {
        var ordered = documents.OrderBy(d => d.Name, StringComparer.Ordinal).ToList();
        for (int i = 1; i < ordered.Count; i++)
        {
            if (StringComparer.Ordinal.Equals(ordered[i - 1].Name, ordered[i].Name))
            {
                throw new InvalidOperationException($"The trace corpus holds '{ordered[i].Name}' twice.");
            }
        }

        return ordered;
    }

    /// <summary>Serializes one trace in the stable form of an entry of the corpus.</summary>
    public static string Write(TraceDocument document) => JsonSerializer.Serialize(document, Options) + "\n";
}
