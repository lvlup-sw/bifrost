namespace PostgresDispatchBench;

/// <summary>The columns of <c>noisy-neighbor</c>. Quiet run <c>i</c> belongs to tenant <c>i % tenants</c>.</summary>
internal static class SuiteTenants
{
    /// <summary>Sets the load columns from the quiet runs, then the <c>quiet_</c> latency, <c>noisy_per_s</c> and <c>jain</c>.</summary>
    /// <param name="row">The row of the cell.</param>
    /// <param name="quiet">The open load of the quiet tenants. Its window is the window of the cell.</param>
    /// <param name="tenants">The number of quiet tenants.</param>
    /// <param name="cap">The execution slots of one tenant. The load is real only if the noisy backlog never falls below it.</param>
    /// <param name="quietRuns">All started quiet runs.</param>
    /// <param name="noisyRuns">All started noisy runs.</param>
    public static SuiteRow Set(SuiteRow row, SuiteLoad quiet, int tenants, int cap, IReadOnlyCollection<RunTimes> quietRuns, IReadOnlyCollection<RunTimes> noisyRuns)
    {
        LoadResult load = quiet.Measure(quietRuns);
        (long startNs, long endNs) = quiet.Window;
        double[] served = new double[tenants];
        foreach (RunTimes run in quietRuns.Where(run => quiet.DueNs(run.Run) >= startNs && quiet.DueNs(run.Run) < endNs && run.TerminalNs < endNs))
        {
            served[run.Run % tenants]++;
        }

        int backlog = LeastBacklog(noisyRuns, startNs, endNs);
        return row.Set(load with { WorkVerified = load.WorkVerified && backlog >= cap, Basis = $"{load.Basis}, and the noisy backlog was at least {backlog}" })
            .SetLatency("quiet_", load.LatencyMs!)
            .Set("noisy_per_s", noisyRuns.Count(run => run.TerminalNs >= startNs && run.TerminalNs < endNs) / load.WindowS)
            .Set("jain", Jain(served));
    }

    /// <summary><c>(sum x)^2 / (n * sum x^2)</c>, or null when every value is zero.</summary>
    internal static double? Jain(double[] values) =>
        values.Sum(value => value * value) is > 0 and double squares ? Math.Pow(values.Sum(), 2) / (values.Length * squares) : null;

    /// <summary>The least number of started and unfinished runs at any time in the window, from the store timestamps.</summary>
    internal static int LeastBacklog(IReadOnlyCollection<RunTimes> runs, long startNs, long endNs)
    {
        int open = runs.Count(run => run.StartNs <= startNs && run.TerminalNs > startNs);
        int least = open;
        foreach ((long _, int change) in runs.Select(run => (AtNs: run.StartNs, Change: 1)).Concat(runs.Select(run => (AtNs: run.TerminalNs, Change: -1)))
            .Where(item => item.AtNs > startNs && item.AtNs < endNs).OrderBy(item => item.AtNs).ThenByDescending(item => item.Change))
        {
            open += change;
            least = Math.Min(least, open);
        }

        return least;
    }
}
