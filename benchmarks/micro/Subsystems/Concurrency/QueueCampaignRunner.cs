// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Diagnostics;

namespace Bifrost.Benchmarks.Subsystems.Concurrency;

internal static class QueueCampaignRunner
{
    private sealed record Round(string Mode, int Blocks, string[] Variants);
    private sealed record Campaign(string Output, string FilePrefix, string VariantPrefix, Round[] Rounds);

    private static string[] Paired(params string[] variants) => [.. variants, .. variants.Reverse()];

    private static Campaign Select(string name, string[] modes)
    {
        if (name != "residual" && modes.Length != 0)
        {
            throw new InvalidDataException("Only the residual campaign accepts optional modes.");
        }

        return name switch
        {
            "latency" => new("confirm", "", "",
            [
                new("batch-sparse", 3, Paired("original", "preprofile", "current", "final")),
                new("buffered-single", 2, Paired("preprofile", "current", "final")),
                new("perf", 2, Paired("preprofile", "current", "final")), new("batch", 1, Paired("current", "final")),
            ]),
            "profile" => new("confirm", "", "validation-", Rounds(["batch-sparse", "buffered-single", "perf", "batch"],
                [3, 1, 1, 1], Paired("original", "earlier", "current", "poploop-guard"))),
            "profile-final" => new("final-confirm", "", "validation-",
            [
                new("batch-sparse", 3, Paired("original", "current", "final")),
                new("buffered-single", 1, Paired("earlier", "current", "final")),
                new("perf", 1, Paired("earlier", "current", "final")), new("batch", 1, Paired("current", "final")),
            ]),
            "residual-exploratory" => new("", "final-", "", Rounds(["batch-sparse", "buffered-single", "perf", "batch"],
                [3, 2, 1, 1], Paired("original", "earlier", "prior", "final"))),
            "targeted" => new("", "final-", "", Rounds(["perf", "batch", "batch-sparse", "dense"],
                [1, 1, 3, 3], Paired("original", "prior", "final"))),
            "residual" => new("", "retained-", "", (modes.Length == 0 ? ["perf", "batch"] : modes).Select(mode =>
            {
                if (mode.Length == 0 || !mode.All(c => char.IsAsciiLetterOrDigit(c) || c == '-'))
                {
                    throw new InvalidDataException($"Invalid validation mode {mode}.");
                }

                return new Round(mode, mode switch { "batch-sparse" => 3, "buffered-single" => 2, _ => 1 },
                    Paired("original", "earlier", "current"));
            }).ToArray()),
            _ => throw new InvalidDataException($"Unknown queue campaign {name}."),
        };
    }

    private static Round[] Rounds(string[] modes, int[] blocks, string[] variants) =>
        modes.Select((mode, i) => new Round(mode, blocks[i], variants)).ToArray();

    // Merge both streams before copying so the process transcript preserves write order.
    internal static async Task RunAsync(string name, string directory, string[] modes, TextWriter report)
    {
        var root = Path.GetFullPath(directory);
        if (!Directory.Exists(root))
        {
            throw new DirectoryNotFoundException(root);
        }

        var campaign = Select(name, modes);
        var output = Directory.CreateDirectory(Path.Combine(root, campaign.Output)).FullName;
        foreach (var round in campaign.Rounds)
        {
            for (var block = 0; block < round.Blocks; block++)
            {
                await RunBlockAsync(root, output, campaign, round, block, report);
            }
        }
    }

    private static async Task RunBlockAsync(string root, string output, Campaign campaign, Round round, int block, TextWriter report)
    {
        for (var slot = 0; slot < round.Variants.Length; slot++)
        {
            await RunSlotAsync(root, output, campaign, round, block, slot, report);
        }
    }

    private static async Task RunSlotAsync(string root, string output, Campaign campaign, Round round, int block, int slot, TextWriter report)
    {
        var variant = round.Variants[slot];
        var file = $"{campaign.FilePrefix}{round.Mode}-{block}-{slot}-{variant}.txt";
        var dll = Path.Combine(root, campaign.VariantPrefix + variant, "Validation.dll");
        var start = new ProcessStartInfo("bash") { UseShellExecute = false, RedirectStandardOutput = true };
        foreach (var argument in new[] { "-c", "exec dotnet \"$@\" 2>&1", "queue-campaign", dll })
        {
            start.ArgumentList.Add(argument);
        }

        if (round.Mode != "perf")
        {
            start.ArgumentList.Add(round.Mode);
        }

        if (round.Mode.StartsWith("batch", StringComparison.Ordinal))
        {
            start.Environment["DOTNET_TieredCompilation"] = "0";
        }
        else
        {
            start.Environment.Remove("DOTNET_TieredCompilation");
        }

        using var transcript = File.Create(Path.Combine(output, file));
        using var process = Process.Start(start) ?? throw new IOException("Cannot start validation process.");
        await process.StandardOutput.BaseStream.CopyToAsync(transcript);
        await process.WaitForExitAsync();
        if (process.ExitCode != 0)
        {
            throw new InvalidDataException($"Validation exited {process.ExitCode}. See {Path.Combine(output, file)}.");
        }

        report.WriteLine(campaign.Output.Length == 0 ? file : $"{round.Mode} {block} {slot} {variant}");
    }
}
