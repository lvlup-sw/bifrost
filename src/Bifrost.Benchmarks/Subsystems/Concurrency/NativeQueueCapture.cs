// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Apache License, Version 2.0.

using System.Diagnostics;
using System.Globalization;

namespace Strategos.Benchmarks.Subsystems.Concurrency;

internal static class NativeQueueCapture
{
    internal static async Task CollectAsync(string directory, string mode, string[] choices, TextWriter progress)
    {
        var root = Path.GetFullPath(directory);
        bool latency = mode == "latency";
        if ((!latency && mode != "profile") || (latency && choices.Length > 1) || (!latency && choices.Length == 0))
        {
            throw new InvalidDataException("Use latency [TOOLS] or profile VERSION:SCENARIO ...");
        }

        var tools = latency && choices.Length == 1 ? Path.GetFullPath(choices[0]) : root;
        string[] cases = latency ? ["current:batch-value", "final:batch-value", "current:batch-reference", "final:batch-reference"] : choices;
        foreach (var item in cases)
        {
            var parts = item.Split(':');
            if (parts.Length != 2 || parts.Any(p => p.Length == 0 || !p.All(c => char.IsAsciiLetterOrDigit(c) || c == '-')))
            {
                throw new InvalidDataException($"Invalid version:scenario pair {item}.");
            }

            var version = parts[0];
            var scenario = parts[1];
            var key = version + "-" + scenario;
            var batch = scenario.StartsWith("batch", StringComparison.Ordinal);
            var profilePath = Path.Combine(root, latency ? "profile-" + version : version, "Profile.dll");
            var start = Command(["dotnet", profilePath, scenario, batch ? "16" : "5"]);
            if (batch)
            {
                start.Environment["DOTNET_TieredCompilation"] = "0";
            }

            using var log = File.Create(Path.Combine(root, $"profile-process-{key}.txt"));
            using var profile = Process.Start(start) ?? throw new IOException("Could not start profile process.");
            var copy = profile.StandardOutput.BaseStream.CopyToAsync(log);
            try
            {
                var pid = profile.Id.ToString(CultureInfo.InvariantCulture);
                await Task.Delay(TimeSpan.FromSeconds(batch ? 1 : scenario.EndsWith("sparse", StringComparison.Ordinal) ? 10 : 26)).ConfigureAwait(false);
                profile.Refresh();
                if (profile.HasExited)
                {
                    throw new InvalidDataException($"Profile {key} ended before capture.");
                }

                await ExecuteAsync(Command(["sample", pid, "8", "1", "-file", Path.Combine(root, $"native-{key}.txt")]), Stream.Null).ConfigureAwait(false);
                var trace = Path.Combine(root, $"native-map-{key}.nettrace");
                using (var traceLog = File.Create(Path.Combine(root, $"native-map-{key}.txt")))
                {
                    profile.Refresh();
                    if (profile.HasExited)
                    {
                        throw new InvalidDataException($"Profile {key} ended before method-map capture.");
                    }

                    await ExecuteAsync(Command([Path.Combine(tools, "tools", "dotnet-trace"), "collect", "--profile", "dotnet-common",
                        "--process-id", pid, "--duration", "00:00:02", "--output", trace]), traceLog).ConfigureAwait(false);
                }

                await profile.WaitForExitAsync().ConfigureAwait(false);
                await copy.ConfigureAwait(false);
                if (profile.ExitCode != 0)
                {
                    throw new InvalidDataException($"Profile {key} exited {profile.ExitCode}.");
                }

                using var map = File.Create(Path.Combine(root, $"native-map-{key}.json"));
                var reader = Command(["dotnet", Path.Combine(tools, "reader/bin/Release/net10.0/Reader.dll"), trace], mergeError: false);
                await ExecuteAsync(reader, map).ConfigureAwait(false);
                progress.WriteLine(latency ? key : key + " exit 0");
            }
            finally
            {
                if (!profile.HasExited)
                {
                    profile.Kill(entireProcessTree: true);
                }

                await profile.WaitForExitAsync().ConfigureAwait(false);
                await copy.ConfigureAwait(false);
            }
        }
    }

    private static ProcessStartInfo Command(string[] args, bool mergeError = true)
    {
        var command = new ProcessStartInfo("bash") { UseShellExecute = false, RedirectStandardOutput = true };
        foreach (var arg in new[] { "-c", mergeError ? "exec \"$@\" 2>&1" : "exec \"$@\"", "queue-profile" }.Concat(args))
        {
            command.ArgumentList.Add(arg);
        }

        return command;
    }

    private static async Task ExecuteAsync(ProcessStartInfo start, Stream output)
    {
        using var process = Process.Start(start) ?? throw new IOException("Cannot start profile tool.");
        await process.StandardOutput.BaseStream.CopyToAsync(output).ConfigureAwait(false);
        await process.WaitForExitAsync().ConfigureAwait(false);
        if (process.ExitCode != 0)
        {
            throw new InvalidDataException($"{start.ArgumentList[3]} exited {process.ExitCode}.");
        }
    }
}
