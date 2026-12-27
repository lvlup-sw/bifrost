namespace PostgresDispatchBench;

/// <summary>
/// The application of <c>tx-admit-emit</c> and <c>tx-admit-emit-paced</c>: the two tables of CONTRACT.md section 8, and the times of a
/// run that is finished only with its outbox row.
/// </summary>
internal static class SuiteOutbox
{
    public const string Tables = """
        CREATE TABLE bench_order (order_id integer PRIMARY KEY, amount integer, written_at timestamptz);
        CREATE TABLE bench_outbox (order_id integer PRIMARY KEY, amount integer, written_at timestamptz);
        """;

    public const string InsertOrder = "INSERT INTO bench_order (order_id, amount, written_at) VALUES ($1, $2, clock_timestamp())";

    /// <summary>A second row for the same order fails.</summary>
    public const string InsertOutbox = "INSERT INTO bench_outbox (order_id, amount, written_at) VALUES ($1, $2, clock_timestamp())";

    /// <summary>The amount of order <paramref name="order"/>.</summary>
    public static int Amount(int order) => 100 * order;

    /// <summary>
    /// Sets the load columns and <c>delivery_lag</c>. A run ends at the later of its terminal timestamp and <c>written_at</c> of its outbox
    /// row. The lag of a measured run is <c>written_at</c> minus the terminal timestamp. It stays blank if a step writes the row, because the
    /// row then exists before the run ends.
    /// </summary>
    /// <param name="row">The row of the cell.</param>
    /// <param name="load">The load of the cell.</param>
    /// <param name="runs">The store timestamps of all started runs, with the terminal timestamp of the engine.</param>
    /// <param name="writtenNs"><c>written_at</c> of the outbox row of each started run, in Unix nanoseconds.</param>
    /// <param name="inStep">Whether a step of the run writes the row.</param>
    public static SuiteRow Set(SuiteRow row, SuiteLoad load, IReadOnlyCollection<RunTimes> runs, IReadOnlyDictionary<int, long> writtenNs, bool inStep = false)
    {
        SuiteCensus.Same("runs with an outbox row", runs.Select(run => run.Run), writtenNs.Keys);
        var ended = runs.Select(run => (EngineNs: run.TerminalNs, Times: run with { TerminalNs = Math.Max(run.TerminalNs, writtenNs[run.Run]) })).ToList();
        row.Set(load.Measure([.. ended.Select(run => run.Times)]));
        return inStep ? row : row.SetLatency("delivery_lag_", ended.Where(run => load.IsMeasured(run.Times)).Select(run => (writtenNs[run.Times.Run] - run.EngineNs) / 1e6));
    }
}
