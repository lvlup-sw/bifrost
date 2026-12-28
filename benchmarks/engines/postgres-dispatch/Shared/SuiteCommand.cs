using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace PostgresDispatchBench;

/// <summary>One entry of <c>cells.json</c>. The base members read its <c>params</c>.</summary>
internal sealed class SuiteCell : SuiteSettings
{
    public SuiteCell(JsonElement cell)
        : this(new SuiteSettings("cells.json", cell)) => Json = cell;

    private SuiteCell(SuiteSettings cell)
        : base($"The params of cell {Name(cell)}", cell.Get("params"))
    {
        Arm = cell.Text("arm");
        Entry = cell.Text("entry");
        Code = cell.Text("code");
        Load = cell.Text("load");
        Depth = cell.Int("depth");
        Variant = cell.Text("variant");
    }

    /// <summary>The whole entry, for a worker process that builds the same cell.</summary>
    public JsonElement Json { get; }

    public string Arm { get; }

    public string Entry { get; }

    public string Code { get; }

    public string Load { get; }

    public int Depth { get; }

    public string Variant { get; }

    /// <summary>
    /// Fails if the driver did not read a param of the workload, because it then ran another cell than the profile asks for. The
    /// params of the contract are in each cell. Only the gate reads <c>min_window_s</c>, and only the relaxed arms have a use for the <c>relaxed_</c> params.
    /// </summary>
    public void CheckParamsUsed(BenchProfile profile) => SuiteCensus.Same($"params of {this} that the driver does not use", [], Unread
        .Where(name => !profile.Has($"contract.{name}") && name != "min_window_s"
            && (!name.StartsWith("relaxed_", StringComparison.Ordinal) || Arm.Contains("relaxed", StringComparison.Ordinal))));

    public override string ToString() => string.Join('/', new[] { Arm, Entry, $"{Depth}", Variant }.Where(part => part.Length > 0));

    private static string Name(SuiteSettings cell) => string.Join('/', cell.Text("arm"), cell.Text("entry"), cell.Int("depth"));
}

/// <summary>What a driver needs for one cell or one probe. Each cell gets a new <see cref="Load"/> and a new <see cref="Log"/>.</summary>
internal sealed record SuiteContext(BenchProfile Profile, SuiteSettings Store, SuiteCell Cell)
{
    /// <summary>The load of the cell. Its warm-up has the <c>warmup_runs</c> of the cell, which a workload can set.</summary>
    public SuiteLoad Load { get; } = new(Profile) { WarmUpRuns = Cell.Int("warmup_runs") };

    public HandlerLog Log { get; } = new();

    /// <summary>Starts the row of this cell. <paramref name="engine"/> is the engine name in <c>matrix.json</c>.</summary>
    public SuiteRow Row(string engine, string store) => new SuiteRow(Profile.Int("session.min_p99_samples"))
        .Set("arm", Cell.Arm).Set("entry", Cell.Entry).Set("engine", engine).Set("store", store)
        .Set("depth", Cell.Depth).Set("variant", Cell.Variant).Set("profile_sha256", Profile.Sha256);
}

/// <summary>The result of the durability probe of one arm, with the observation that proves it.</summary>
internal sealed partial record SuiteVerdict(bool StepBarrierVerified, string Evidence)
{
    /// <summary>Fails for an empty text and for one with the name of a value in braces, because a <c>$</c> is then missing in the driver.</summary>
    public void CheckEvidence()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(Evidence);
        if (Placeholder().Match(Evidence) is { Success: true } literal)
        {
            throw new InvalidOperationException($"The evidence has the placeholder {literal.Value} in place of its value: {Evidence}");
        }
    }

    [GeneratedRegex(@"\{[A-Za-z_(][^{}]*\}")]
    internal static partial Regex Placeholder();
}

/// <summary>The two operations of an arm. <paramref name="Run"/> returns the row only after its census passed, and throws in all other cases.</summary>
internal sealed record SuiteArm(Func<SuiteContext, Task<SuiteVerdict>> Probe, Func<SuiteContext, Task<SuiteRow>> Run);

/// <summary>The limits that the driver gives to its engine. Read them from the engine options, not from the profile.</summary>
internal sealed record SuiteEffective(int MaxExecutingHandlers, int RetryMaxAttempts, int RetryDelayMs);

/// <summary>The driver interface of CONTRACT.md section 2.</summary>
internal static class SuiteCommand
{
    /// <summary>The time to remove databases and containers after the cell timeout. The harness kills the driver 30 s after it.</summary>
    private static readonly TimeSpan CleanUp = TimeSpan.FromSeconds(20);

    /// <summary>Whether the command line names a suite command. All other command lines belong to the baseline modes.</summary>
    public static bool Matches(string[] args) => args is ["suite-probe" or "suite-run", ..];

    /// <summary>Runs the command and returns the exit code: 0 only when every cell has its row, or every probed arm has a true verdict.</summary>
    /// <param name="args">The full command line of the driver.</param>
    /// <param name="arms">The arms of this driver by arm name. A cell with another arm fails the command before the first cell runs.</param>
    /// <param name="effective">Reports the applied limits for <c>suite-probe</c>.</param>
    public static Task<int> RunAsync(string[] args, IReadOnlyDictionary<string, SuiteArm> arms, Func<BenchProfile, SuiteEffective> effective) =>
        RunWithAsyncLimitsAsync(args, arms, profile => Task.FromResult(effective(profile)));

    /// <summary>Runs the command for a driver that must release a resource after it reads the limits. The exit code is the same.</summary>
    /// <param name="args">The full command line of the driver.</param>
    /// <param name="arms">The arms of this driver by arm name.</param>
    /// <param name="effective">Reports the applied limits for <c>suite-probe</c>.</param>
    public static async Task<int> RunWithAsyncLimitsAsync(string[] args, IReadOnlyDictionary<string, SuiteArm> arms, Func<BenchProfile, Task<SuiteEffective>> effective)
    {
        try
        {
            SuiteRuntime.CheckGcMode("The driver", SuiteRuntime.GcMode, Environment.ProcessorCount);
            Dictionary<string, string> options = Options(args);
            File.Delete(options["--out"]);
            BenchProfile profile = BenchProfile.FromEnvironment();
            var store = new SuiteSettings(options["--store"], Parse(options["--store"]));
            SuiteCell[] cells = [.. Parse(options["--cells"]).EnumerateArray().Select(cell => new SuiteCell(cell))];
            string[] unknown = [.. cells.Select(cell => cell.Arm).Where(arm => !arms.ContainsKey(arm)).Distinct()];
            if (cells.Length == 0 || unknown.Length > 0)
            {
                throw new ArgumentException(cells.Length == 0 ? "There are no cells." : $"Unknown arms: {string.Join(", ", unknown)}.");
            }

            if (args[0] == "suite-run")
            {
                return await RunSuiteCellsAsync(options["--out"], profile, store, cells, arms);
            }

            SuitePayload.VerifyVectors();
            var verdicts = new JsonObject();
            bool passed = true;
            foreach (SuiteCell cell in cells.DistinctBy(cell => cell.Arm))
            {
                await Console.Error.WriteLineAsync($"suite-probe {cell.Arm}");
                SuiteVerdict verdict = await InTimeAsync(new SuiteContext(profile, store, cell), arms[cell.Arm].Probe);
                verdict.CheckEvidence();
                verdicts[cell.Arm] = new JsonObject { ["step_barrier_verified"] = verdict.StepBarrierVerified, ["evidence"] = verdict.Evidence };
                passed &= verdict.StepBarrierVerified;
            }

            await File.WriteAllTextAsync(options["--out"], Verdicts(profile, await effective(profile), verdicts).ToJsonString() + "\n");
            return passed ? 0 : 1;
        }
        catch (Exception fault)
        {
            await Console.Error.WriteLineAsync($"{args[0]} failed: {fault}");
            return 1;
        }
    }

    private static async Task<int> RunSuiteCellsAsync(
        string outputPath,
        BenchProfile profile,
        SuiteSettings store,
        SuiteCell[] cells,
        IReadOnlyDictionary<string, SuiteArm> arms)
    {
        await using var rows = new StreamWriter(outputPath) { AutoFlush = true, NewLine = "\n" };
        await rows.WriteLineAsync(string.Join(',', SuiteRow.Columns));
        foreach (SuiteCell cell in cells)
        {
            await Console.Error.WriteLineAsync($"suite-run {cell}");
            SuiteRow row = await InTimeAsync(new SuiteContext(profile, store, cell), arms[cell.Arm].Run);
            cell.CheckParamsUsed(profile);
            await rows.WriteLineAsync(row.ToCsv());
        }

        return 0;
    }

    /// <summary>
    /// Runs one cell or probe until <c>session.cell_timeout_s</c>. The fault then names the missing runs. A cell that ends later is
    /// also a fault, and one that does not end is left behind, because the driver then exits.
    /// </summary>
    private static async Task<T> InTimeAsync<T>(SuiteContext context, Func<SuiteContext, Task<T>> body)
    {
        Task<T> work = Task.Run(() => body(context));
        if (await Task.WhenAny(work, Task.Delay(context.Load.Left)) == work)
        {
            return await work;
        }

        TimeoutException late = await context.Load.TimeoutAsync($"{context.Cell} did not end before session.cell_timeout_s");
        await Task.WhenAny(work, Task.Delay(CleanUp));
        throw work.IsFaulted ? new TimeoutException(late.Message, work.Exception.InnerException) : late;
    }

    private static JsonObject Verdicts(BenchProfile profile, SuiteEffective effective, JsonObject arms)
    {
        var load = new SuiteLoad(profile);
        return new JsonObject
        {
            ["profile_sha256"] = profile.Sha256,
            ["effective"] = new JsonObject
            {
                ["producers"] = load.Producers,
                ["max_executing_handlers"] = effective.MaxExecutingHandlers,
                ["client_poll_ms"] = load.ClientPollMs,
                ["retry"] = new JsonObject { ["max_attempts"] = effective.RetryMaxAttempts, ["delay_ms"] = effective.RetryDelayMs },
            },
            ["arms"] = arms,
        };
    }

    private static Dictionary<string, string> Options(string[] args)
    {
        string[] names = ["--store", "--cells", "--out"];
        Dictionary<string, string> options = [];
        for (int i = 1; i + 1 < args.Length; i += 2)
        {
            options.Add(args[i], args[i + 1]);
        }

        return args.Length == 1 + (2 * names.Length) && names.All(options.ContainsKey)
            ? options
            : throw new ArgumentException($"Usage: {args[0]} {string.Join(' ', names.Select(name => $"{name} <file>"))}");
    }

    private static JsonElement Parse(string path)
    {
        using JsonDocument document = JsonDocument.Parse(File.ReadAllBytes(path));
        return document.RootElement.Clone();
    }
}
