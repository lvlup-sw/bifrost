// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Diagnostics;
using System.Formats.Tar;
using System.Text.Json;
using System.Xml.Linq;

namespace Bifrost.QueueMutationProof;

internal static class Program
{
    private const string TestProject = "tests/Bifrost.Concurrency.Tests";
    private const string Enqueue = "ConcurrentPriorityQueue.Enqueue.cs";
    private const string Clear = "ConcurrentPriorityQueue.Collection.cs";
    private const string Push = "if (stripe.TryLockedPush(element, priority))\n                {\n                    return true;";
    private sealed record Mutation(string Id, string File, string Before, string After, string Test);
    private static readonly Mutation[] Cases =
    [
        new("Q1", Clear, "t.LockedClear();", "continue;", "Q1GeneratedSuccessfulEffectsConserveIncludingClear"),
        new("Q2", "ConcurrentPriorityQueue.Batch.cs", "int avail = cap - current;", "int avail = cap - current + 1;", "Q2GeneratedCapacityBoundariesRejectWithoutChangeAndRefill"),
        new("Q3", "ConcurrentPriorityQueue.Inspect.cs", "if (found && CompareEffective(top, minimum) >= 0)", "if (found && CompareEffective(top, minimum) <= 0)", "Q3LawfulComparerMinimaAtQuiescence"),
        new("Q4", Enqueue, "Interlocked.Decrement(ref _boundedCounter![SubQueue<TElement, TPriority>.BoundedCounterSlot]);", "Interlocked.Add(ref _boundedCounter![SubQueue<TElement, TPriority>.BoundedCounterSlot], 0);", "Q4ReachableFaultPositionsPreserveSnapshotAndRecover"),
        new("Q5", Enqueue, Push, Push.Replace("return true;", "stripe.TryLockedPush(element, priority);\n                    return true;", StringComparison.Ordinal), "Q5ControlledActorSchedulesHaveNoInventedEffects"),
        new("M", Clear, "t.LockedClear();", "continue;", "MetamorphicQuiescentRelations"),
    ];

    private static async Task<int> Main(string[] args)
    {
        if (args is ["historical", var action, var originalTree, var output, .. var options])
        {
            return await HistoricalControls.ExecuteAsync(action, originalTree, output, options);
        }

        if (args.Length > 1)
        {
            await Console.Error.WriteLineAsync("Usage: Bifrost.QueueMutationProof [RESULTS_DIRECTORY]");
            return 2;
        }

        var scratch = Directory.CreateTempSubdirectory("bifrost-queue-mutants-");
        try
        {
            var root = (await CommandAsync(".", "git", ["rev-parse", "--show-toplevel"])).Text.Trim();
            var sha = (await CommandAsync(root, "git", ["rev-parse", "--verify", "HEAD"])).Text.Trim();
            var archive = Path.Combine(scratch.FullName, "source.tar");
            await CommandAsync(root, "git", ["archive", "--format=tar", "--output=" + archive, sha]);
            var source = scratch.CreateSubdirectory("source").FullName;
            TarFile.ExtractToDirectory(archive, source, overwriteFiles: false);
            var reports = Path.GetFullPath(args.Length == 1 ? args[0] : "artifacts/invariants/mutations");
            var run = Directory.CreateDirectory(Path.Combine(reports, sha + "-" + Guid.NewGuid().ToString("N"))).FullName;
            Console.WriteLine($"Source {sha}; mutation reports {run}");

            Task<(int Code, string Text)> BuildAsync() => CommandAsync(source, "dotnet", ["build", TestProject, "-m:1", "-c", "Release", "-p:MinVerSkip=true"]);
            async Task VerifyAsync(Mutation mutation, bool changed)
            {
                var label = mutation.Id + (changed ? "-changed" : "-baseline");
                var test = await CommandAsync(source, "dotnet", [TestProject + "/bin/Release/net10.0/Bifrost.Concurrency.Tests.dll",
                    "--treenode-filter", "/*/*/GeneratedQueueInvariantTests/" + mutation.Test,
                    "--minimum-expected-tests", "1", "--report-trx", "--report-trx-filename", label + ".trx", "--results-directory", run, "--no-ansi"], check: false);
                File.WriteAllText(Path.Combine(run, label + ".log"), test.Text);
                var result = XDocument.Load(Path.Combine(run, label + ".trx")).Descendants().Single(x => x.Name.LocalName == "UnitTestResult");
                if ((string?)result.Attribute("outcome") != (changed ? "Failed" : "Passed")
                    || ((string?)result.Attribute("testName"))?.Contains(mutation.Test, StringComparison.Ordinal) != true
                    || (test.Code != 0) != changed)
                {
                    throw new InvalidDataException($"Unexpected test outcome for {label}");
                }
            }

            await BuildAsync();
            foreach (var mutation in Cases)
            {
                await VerifyAsync(mutation, changed: false);
            }

            foreach (var mutation in Cases)
            {
                var file = Path.Combine(source, "contracts/Concurrency", mutation.File);
                var original = File.ReadAllText(file);
                var first = original.IndexOf(mutation.Before, StringComparison.Ordinal);
                if (first < 0 || first != original.LastIndexOf(mutation.Before, StringComparison.Ordinal))
                {
                    throw new InvalidDataException($"Expected a unique source site for {mutation.Id}");
                }

                File.WriteAllText(file, original.Replace(mutation.Before, mutation.After, StringComparison.Ordinal));
                await BuildAsync();
                await VerifyAsync(mutation, changed: true);
                File.WriteAllText(file, original);
                Console.WriteLine($"{mutation.Id}: {mutation.Test} passed on the original source and failed on the injected change.");
            }

            File.WriteAllText(Path.Combine(run, "summary.json"), JsonSerializer.Serialize(new { source = sha, mutations = Cases }) + "\n");
            return 0;
        }
        catch (Exception ex) when (ex is IOException or InvalidDataException or InvalidOperationException or System.Xml.XmlException or UnauthorizedAccessException)
        {
            await Console.Error.WriteLineAsync(ex.Message);
            return 1;
        }
        finally
        {
            scratch.Delete(recursive: true);
        }
    }

    internal static async Task<(int Code, string Text)> CommandAsync(string directory, string executable, string[] arguments, bool check = true, int timeoutSeconds = 120)
    {
        var start = new ProcessStartInfo(executable) { WorkingDirectory = directory, RedirectStandardOutput = true, RedirectStandardError = true };
        foreach (var arg in arguments)
        {
            start.ArgumentList.Add(arg);
        }

        using var process = Process.Start(start) ?? throw new IOException("Failed to start " + executable);
        var output = process.StandardOutput.ReadToEndAsync();
        var error = process.StandardError.ReadToEndAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(timeoutSeconds));
        try
        {
            await process.WaitForExitAsync(timeout.Token);
        }
        catch (OperationCanceledException)
        {
            process.Kill(entireProcessTree: true);
            throw new IOException(executable + " timed out.");
        }

        var text = await output + await error;
        if (check && process.ExitCode != 0)
        {
            throw new InvalidDataException(executable + " failed: " + text);
        }

        return (process.ExitCode, text);
    }
}
