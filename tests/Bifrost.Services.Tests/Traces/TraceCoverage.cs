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

    /// <summary>The coverage tags of one trace, taken from its program, its script and its recorded result.</summary>
    public static IReadOnlySet<string> Of(TraceDocument document)
    {
        var tags = new HashSet<string>(StringComparer.Ordinal);
        var nodes = document.Workflows.SelectMany(w => w.Nodes).ToArray();
        foreach (var node in nodes)
        {
            tags.Add("node:" + node.Kind);
            if (node.Kind == "branch")
            {
                tags.Add("edge:case");
                tags.Add("edge:otherwise");
            }

            if (node.Kind == "loop")
            {
                tags.Add("edge:iterate");
                tags.Add("edge:exit");
            }

            if (node.Deadline == "expired")
            {
                tags.Add("timeout:deadline");
                tags.Add("fold:expired-dispatch");
            }

            if (node.Operation is { } key && node.Retry > 1 && document.Script.GetValueOrDefault(node.Key, []).Contains("fail"))
            {
                tags.Add(key.Length + ":attempt-2".Length > 128 ? "retry:key-digest" : "retry:key-suffix");
            }

            if (node.Kind == "firstchild" && node.Selection.Length > 1)
            {
                tags.Add("firstchild:selection");
            }
        }

        foreach (var outcome in document.Script.Values.SelectMany(values => values))
        {
            tags.Add(outcome switch
            {
                "ok" => "edge:success",
                "fail" => "edge:failure",
                "cancel" => "edge:cancelled",
                "supersede" => "edge:superseded",
                _ => "edge:review",
            });
        }

        foreach (string decision in document.Approvals)
        {
            tags.Add(decision == "approved" ? "edge:approved" : "edge:rejected");
            if (decision == "timeout")
            {
                tags.Add("timeout:approval");
            }
        }

        foreach (string signal in document.Signals.Values)
        {
            tags.Add(signal == "timeout" ? "timeout:signal" : "edge:signaled");
        }

        int expiredChain = nodes.Count(n => n.Deadline == "expired");
        if (expiredChain > 64)
        {
            tags.Add("fold:expired-chain-limit");
        }

        if (document.Golden.Values.Any(o => o.RolledBack) && nodes.Count(n => n.Compensation is not null) > 1)
        {
            tags.Add("compensation:reverse");
        }

        return tags;
    }
}
