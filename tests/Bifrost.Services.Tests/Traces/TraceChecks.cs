using Bifrost.Tests.Traces;

namespace Bifrost.Services.Tests.Traces;

/// <summary>Shared comparisons for trace replays.</summary>
public static class TraceChecks
{
    /// <summary>Compares a replay with the recorded observation, member by member, so a failure names the member.</summary>
    public static async Task AssertEqualAsync(TraceObservation expected, TraceObservation actual, string trace)
    {
        await Assert.That(actual.Terminal).IsEqualTo(expected.Terminal).Because(trace);
        await Assert.That(actual.State).IsEqualTo(expected.State).Because(trace);
        await Assert.That(actual.RolledBack).IsEqualTo(expected.RolledBack).Because(trace);
        await Assert.That(PerNodeOrder(actual.Operations)).IsEqualTo(PerNodeOrder(expected.Operations)).Because(trace);
        await Assert.That(string.Join(",", actual.Calls)).IsEqualTo(string.Join(",", expected.Calls)).Because(trace);
    }

    private static string PerNodeOrder(string[] operations) =>
        string.Join(";", operations
            .GroupBy(operation => operation.Split('=')[0])
            .OrderBy(group => group.Key, StringComparer.Ordinal)
            .Select(group => group.Key + ":" + string.Join(",", group)));

    /// <summary>The node visits that a list of binding ids implies, as <c>workflow.node</c> labels. A repeat in a row counts once.</summary>
    public static string[] VisitsOfCalls(IEnumerable<string> bindingIds, bool unordered) =>
        Collapse(bindingIds.Select(id =>
        {
            string[] parts = id.Split('.');
            return parts.Length == 4 && parts[0] == "t" ? parts[1] + "." + parts[2] : id;
        }), unordered);

    /// <summary>Collapses a list of visit labels the same way, for the model.</summary>
    public static string[] VisitsOfLabels(IEnumerable<string> labels, bool unordered) => Collapse(labels, unordered);

    private static string[] Collapse(IEnumerable<string> labels, bool unordered)
    {
        var list = new List<string>();
        foreach (string label in labels)
        {
            if (list.Count == 0 || list[^1] != label)
            {
                list.Add(label);
            }
        }

        return unordered ? [.. list.Distinct().Order(StringComparer.Ordinal)] : [.. list];
    }
}
