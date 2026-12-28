// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Xml.Linq;

namespace Bifrost.QueueMutationProof;

internal sealed class HistoricalControls(string root, string output)
{
    private readonly JsonNode plan = LoadPlan();

    // A fault, generated suite or reversed patch can only affect this disposable checkout.
    internal static async Task<int> ExecuteAsync(string action, string original, string destination, string[] options)
    {
        var source = Path.GetFullPath(original);
        var result = Directory.CreateDirectory(Path.GetFullPath(destination)).FullName;
        DirectoryInfo? scratch = null;
        try
        {
            if (action == "suites") return await new HistoricalControls(source, result).SuitesAsync(options);
            if (action is not ("lifecycle" or "worker" or "campaign")) throw new InvalidDataException("Expected suites, lifecycle, worker or campaign.");
            if (action != "lifecycle" && options.Length == 0) throw new InvalidDataException("Supply a testgen executable.");
            scratch = Directory.CreateTempSubdirectory("bifrost-history-control-");
            var repo = Path.Combine(scratch.FullName, "source");
            await Program.CommandAsync(source, "git", ["clone", "--quiet", "--no-hardlinks", "--", source, repo]);
            await Program.CommandAsync(repo, "git", ["remote", "set-url", "--push", "origin", "/dev/null"]);
            var runner = new HistoricalControls(repo, result);
            if (action == "lifecycle") await runner.LifecycleAsync();
            else if (action == "worker") await runner.WorkerAsync(options[0]);
            else await runner.CampaignAsync(options[0], options.Skip(1).ToHashSet(StringComparer.Ordinal));
            return 0;
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException or InvalidDataException or InvalidOperationException or JsonException or System.Xml.XmlException or ArgumentException or KeyNotFoundException)
        {
            await Console.Error.WriteLineAsync(e.Message);
            return 1;
        }
        finally
        {
            scratch?.Delete(true);
        }
    }

    private static JsonNode LoadPlan()
    {
        using var stream = typeof(HistoricalControls).Assembly.GetManifestResourceStream("historical-controls.json")!;
        return JsonNode.Parse(stream)!;
    }

    private static void Require(bool value, string message)
    {
        if (!value) throw new InvalidDataException(message);
    }

    private static JsonObject[] Replays(string log) =>
        Regex.Matches(log, @"TESTGEN_REPLAY (\{[^\n]+\})").Select(m => JsonNode.Parse(m.Groups[1].Value)!.AsObject()).ToArray();

    private static void JsonFile(string path, object value) => File.WriteAllText(path, JsonSerializer.Serialize(value, new JsonSerializerOptions { WriteIndented = true }) + "\n");

    private async Task<int> SuitesAsync(string[] options)
    {
        string dotnet = "dotnet", config = "Release";
        bool skipBuild = false;
        for (int i = 0; i < options.Length; i++)
        {
            switch (options[i])
            {
                case "--skip-build": skipBuild = true; break;
                case "--configuration" when i + 1 < options.Length: config = options[++i]; break;
                case "--dotnet" when i + 1 < options.Length: dotnet = options[++i]; break;
                default: throw new InvalidDataException("Expected --dotnet PATH, --configuration NAME or --skip-build.");
            }
        }

        var all = Stopwatch.StartNew();
        var sha = (await Program.CommandAsync(root, "git", ["rev-parse", "HEAD"])).Text.Trim();
        bool dirty = (await Program.CommandAsync(root, "git", ["status", "--porcelain"])).Text.Trim().Length != 0;
        Environment.SetEnvironmentVariable("BIFROST_REPLAY_OUTPUT", Path.Combine(output, "replays"));
        Environment.SetEnvironmentVariable("BIFROST_REGISTRY_ARTIFACTS", Path.Combine(output, "registry"));
        var results = new List<object>();
        bool failed = false;
        foreach (var (project, classes) in plan["suites"]!.AsObject())
        {
            if (!skipBuild)
            {
                var build = await Program.CommandAsync(root, dotnet, ["build", $"src/{project}/{project}.csproj", "-c", config], false, 600);
                File.WriteAllText(Path.Combine(output, $"{project}-build.log"), build.Text);
                if (HandleWrite(results, project, build, ref failed))
                {
                    continue;
                }
            }

            foreach (var c in classes!.AsArray())
            {
                var name = (string)c!;
                string[] command = [$"src/{project}/bin/{config}/net10.0/{project}.dll", "--treenode-filter", $"/*/*/{name}/*", "--minimum-expected-tests", "1", "--report-trx", "--report-trx-filename", name + ".trx", "--results-directory", output, "--no-ansi"];
                string trx = Path.Combine(output, name + ".trx");
                File.Delete(trx);
                var timer = Stopwatch.StartNew();
                var run = await Program.CommandAsync(root, dotnet, command, false, 600);
                File.WriteAllText(Path.Combine(output, name + ".log"), run.Text);
                var counters = ProcessFile(trx);
                results.Add(new { project, @class = name, command = new[] { dotnet }.Concat(command), exit = run.Code, counters = counters ?? [], seconds = Math.Round(timer.Elapsed.TotalSeconds, 3) });
                var valid = run.Code == 0 && counters is not null && int.TryParse(counters.GetValueOrDefault("executed"), out int count) && count > 0;
                Console.WriteLine($"{name}: exit={run.Code}");
                if (valid)
                {
                    continue;
                }

                Console.Write(run.Text);
                failed = true;
            }
        }

        JsonFile(Path.Combine(output, "summary.json"), new { sourceSha = sha, dirty, configuration = config, seedMultiplier = Environment.GetEnvironmentVariable("BIFROST_INVARIANT_SEED_MULTIPLIER") ?? "1", results, elapsedSeconds = Math.Round(all.Elapsed.TotalSeconds, 3) });
        return failed ? 1 : 0;

        static Dictionary<string, string>? ProcessFile(string trx)
        {
            var counters = File.Exists(trx) ? XDocument.Load(trx).Descendants().FirstOrDefault(e => e.Name.LocalName == "Counters")?.Attributes().ToDictionary(a => a.Name.LocalName, a => a.Value) : null;

            return counters;
        }

        static bool HandleWrite(List<object> results, string project, (int Code, string Text) build, ref bool failed)
        {
            if (build.Code == 0)
            {
                return false;
            }

            Console.Write(build.Text);
            results.Add(new { project, stage = "build", exit = build.Code });
            failed = true;
            return true;
        }
    }

    private async Task LifecycleAsync()
    {
        foreach (var node in plan["lifecycle"]!.AsArray())
        {
            string[] row = node!.AsArray().Select(v => (string)v!).ToArray();
            string path = Path.Combine(root, row[1]), text = File.ReadAllText(path);
            Require(text.Contains(row[2], StringComparison.Ordinal), $"Fault site absent: {row[0]}");
            string[] command = ["run", "--project", "src/Bifrost.Tests", "--", "--treenode-filter", $"/*/*/LifecycleInvariantTests/{row[4]}", "--minimum-expected-tests", "1"];
            try
            {
                File.WriteAllText(path, text.Replace(row[2], row[3], StringComparison.Ordinal));
                var fault = await Program.CommandAsync(root, "dotnet", command, false);
                File.WriteAllText(Path.Combine(output, "lifecycle-mutation-" + row[0] + ".log"), "COMMAND: dotnet " + string.Join(' ', command) + $"\nEXIT: {fault.Code}\n" + fault.Text);
                Require(fault.Code == 2 && Regex.IsMatch(fault.Text, @"failed:\s+[1-9]\d*"), $"No actual assertion failure for {row[0]}");
            }
            finally
            {
                File.WriteAllText(path, text);
            }
        }
    }

    private async Task<(int Code, string Text)> NativeAsync(string project, string tests, string log, bool minimum = true)
    {
        string[] args = ["run", "--project", project, "-c", "Release", "--", "--treenode-filter", $"/*/*/{tests}/*"];
        var result = await Program.CommandAsync(root, "dotnet", minimum ? [..args, "--minimum-expected-tests", "1"] : args, false, 300);
        File.WriteAllText(log, result.Text);
        return result;
    }

    private async Task ReplayAsync(string testgen, string request, string fixture, string? caseId, string result)
    {
        string[] args = ["replay", "--input", request, "--fixture", fixture];
        if (caseId is not null) args = [.. args, "--case", caseId];
        var patch = testgen.EndsWith(".js", StringComparison.Ordinal)
            ? await Program.CommandAsync(root, "node", [testgen, .. args])
            : await Program.CommandAsync(root, testgen, args);
        File.WriteAllText(result, patch.Text);
        await Program.CommandAsync(root, "git", ["apply", result]);
    }

    private async Task WorkerAsync(string testgen)
    {
        string source = Path.Combine(root, "src/Bifrost/Autoscaling/WorkerRegistry.cs");
        string path = Path.Combine(root, "src/Bifrost.Tests/Systematic/Testgen/WorkerRegistryGeneratedTests.cs");
        string initial = File.ReadAllText(source), suite = File.ReadAllText(path);
        const string before = "public int IdleWorkerCount => _workers.Values.Count(w => w.IsIdle && !w.StopRequested);";
        const string after = "public int IdleWorkerCount => _workers.Values.Count(w => w.IsIdle);";
        Require(initial.Contains(before, StringComparison.Ordinal), "Worker fault site absent.");
        Task<(int Code, string Text)> Test(string log) => NativeAsync("src/Bifrost.Tests", "WorkerRegistryGeneratedTests", Path.Combine(output, log), false);
        try
        {
            File.WriteAllText(source, initial.Replace(before, after, StringComparison.Ordinal));
            var bad = await Test("worker-control.log");
            var rec = Replays(bad.Text).First(v => (string?)v["caseId"] == "Case_1");
            Require(bad.Code != 0 && (string?)rec["signature"] == "stateful/stop/state-mismatch" &&
                JsonNode.DeepEquals(rec["histories"], JsonNode.Parse("""[[{"operation":"create","args":"a"},{"operation":"stop","args":"a"}]]""")), "Worker control changed its reduced history.");
            var fixture = Path.Combine(output, "worker-replay.json");
            JsonFile(fixture, rec);
            File.Delete(path);
            await ReplayAsync(testgen, "src/Bifrost.Tests/Systematic/Testgen/worker-registry.json", fixture, null, Path.Combine(output, "worker-generated.patch"));
            var replay = await Test("worker-replay.log");
            var repeated = Replays(replay.Text).First();
            Require(replay.Code != 0 && JsonNode.DeepEquals(repeated["signature"], rec["signature"]) && JsonNode.DeepEquals(repeated["histories"], rec["histories"]), "The concrete worker replay did not reproduce.");
            Console.WriteLine(rec.ToJsonString());
        }
        finally
        {
            File.WriteAllText(source, initial);
            File.WriteAllText(path, suite);
        }

        Require((await Test("worker-restored.log")).Code == 0, "Restored worker failed.");
    }

    private async Task CampaignAsync(string testgen, HashSet<string> selection)
    {
        var summary = new JsonObject();
        foreach (var (name, item) in plan["controls"]!.AsObject())
        {
            if (selection.Count > 0 && !selection.Contains(name)) continue;
            var config = item!.AsObject();
            string Value(string key) => (string)config[key]!;
            var folder = Directory.CreateDirectory(Path.Combine(output, name)).FullName;
            string fault = Path.Combine(root, "docs/testing/evidence/testgen-campaign/faults", Value("fault"));
            string replayFile = Path.Combine(root, Value("replay_path"));
            Require(!File.Exists(replayFile), $"Replay target already exists: {replayFile}");
            Task<(int Code, string Text)> Test(string key, string log) => NativeAsync(Value("project"), Value(key), Path.Combine(folder, log));
            var record = new JsonObject();
            try
            {
                await ProcessProgramAsync(testgen, config, folder, fault, replayFile, record);
            }
            finally
            {
                File.Delete(replayFile);
            }

            summary[name] = record;
            Console.WriteLine(name + " " + record.ToJsonString());
        }

        JsonFile(Path.Combine(output, "controls-summary.json"), summary);

        async ValueTask ProcessProgramAsync(
            string testgen,
            JsonObject config,
            string folder,
            string fault,
            string replayFile,
            JsonObject record)
        {
            await Program.CommandAsync(root, "git", ["apply", fault]);
            try
            {
                var bad = await Test("cls", "fault.log");
                var found = Replays(bad.Text);
                if ((bool?)config["expect_fail"] == false)
                {
                    Require(bad.Code == 0 && found.Length == 0, "Survivor control failed.");
                    record["outcome"] = "survivor";
                    record["suiteExit"] = bad.Code;
                }
                else
                {
                    Require(bad.Code != 0 && found.Length > 0, "Fault produced no replayable failure.");
                    var rec = found[0];
                    var signature = (string)rec["signature"]!;
                    Require(signature.Contains("oracle", StringComparison.Ordinal) || signature.Contains("state-mismatch", StringComparison.Ordinal), "Expected a model mismatch.");
                    string request = Path.Combine(folder, "replay-request.json"), fixture = Path.Combine(folder, "replay.json");
                    var req = JsonNode.Parse(File.ReadAllBytes(Path.Combine(root, Value("request"))))!;
                    req["target"]!["path"] = Value("replay_path");
                    req["target"]!["className"] = Value("replay_cls");
                    JsonFile(request, req);
                    JsonFile(fixture, rec);
                    await ReplayAsync(testgen, request, fixture, (string)rec["caseId"]!, Path.Combine(folder, "generated.patch"));
                    var replay = await Test("replay_cls", "replay-fault.log");
                    Require(replay.Code != 0 && (string?)Replays(replay.Text).First()["signature"] == signature, "Different replay fault.");
                    record["outcome"] = "killed+replayed";
                    record["signature"] = signature;
                    record["caseId"] = rec["caseId"]?.DeepClone();
                    record["cases"] = (rec["cases"] ?? rec["histories"])?.DeepClone();
                    record["reduction"] = rec["reduction"]?.DeepClone();
                }
            }
            finally
            {
                await Program.CommandAsync(root, "git", ["apply", "-R", fault]);
            }

            if (File.Exists(replayFile))
            {
                record["restoredReplayExit"] = (await Test("replay_cls", "restored-replay.log")).Code;
                Require((int?)record["restoredReplayExit"] == 0, "Restored replay failed.");
            }

            record["restoredExit"] = (await Test("cls", "restored.log")).Code;
            Require((int?)record["restoredExit"] == 0, "Restored suite failed.");
        }
    }
}
