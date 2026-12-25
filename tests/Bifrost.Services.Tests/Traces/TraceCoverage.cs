namespace Bifrost.Tests.Traces;

/// <summary>
/// Derives what a trace exercises from its own data, so a coverage claim cannot drift from the program.
/// </summary>
public static class TraceCoverage
{
    /// <summary>Everything that task 2.1 requires the corpus to cover.</summary>
    public static readonly string[] Required =
    [
        "node:step", "node:dispatch", "node:branch", "node:loop", "node:fork", "node:join", "node:approval",
        "node:subworkflow", "node:firstchild", "node:sleep", "node:signal", "node:end",
        "edge:case", "edge:otherwise", "edge:iterate", "edge:exit",
        "edge:success", "edge:failure", "edge:cancelled", "edge:superseded", "edge:review",
        "edge:approved", "edge:rejected",
        "timeout:approval", "timeout:deadline", "timeout:signal", "edge:signaled", "fold:expired-dispatch", "fold:expired-chain-limit",
        "retry:key-suffix", "retry:key-digest", "firstchild:selection", "compensation:reverse",
    ];

    /// <summary>The coverage tags of one trace, derived from the visits and outcomes actually executed during its run.</summary>
    public static IReadOnlySet<string> Of(TraceDocument document) => TraceStateModel.Coverage(document);
}
