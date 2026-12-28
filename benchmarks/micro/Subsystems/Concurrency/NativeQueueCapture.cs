// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Diagnostics;
using System.Globalization;

using Bifrost.Conventions;

namespace Bifrost.Benchmarks.Subsystems.Concurrency;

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
            await CollectCaseAsync(root, tools, latency, item, progress);
        }
    }

    private static async Task CollectCaseAsync(string root, string tools, bool latency, string item, TextWriter progress)
    {
        var (version, scenario) = ParseCase(item);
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
        await using var guard = new ProfileProcessScope(profile, copy);

        var pid = profile.Id.ToString(CultureInfo.InvariantCulture);
        await Task.Delay(WarmupDelay(batch, scenario));
        profile.Refresh();
        if (profile.HasExited)
        {
            throw new InvalidDataException($"Profile {key} ended before capture.");
        }

        await ExecuteAsync(Command(["sample", pid, "8", "1", "-file", Path.Combine(root, $"native-{key}.txt")]), Stream.Null);
        var trace = Path.Combine(root, $"native-map-{key}.nettrace");
        await CaptureMethodMapAsync(profile, key, pid, tools, root, trace);

        await profile.WaitForExitAsync();
        await copy;
        if (profile.ExitCode != 0)
        {
            throw new InvalidDataException($"Profile {key} exited {profile.ExitCode}.");
        }

        using var map = File.Create(Path.Combine(root, $"native-map-{key}.json"));
        var reader = Command(["dotnet", Path.Combine(tools, "reader/bin/Release/net10.0/Reader.dll"), trace], mergeError: false);
        await ExecuteAsync(reader, map);
        progress.WriteLine(latency ? key : key + " exit 0");
    }

    private static async Task CaptureMethodMapAsync(Process profile, string key, string pid, string tools, string root, string trace)
    {
        using var traceLog = File.Create(Path.Combine(root, $"native-map-{key}.txt"));
        profile.Refresh();
        if (profile.HasExited)
        {
            throw new InvalidDataException($"Profile {key} ended before method-map capture.");
        }

        await ExecuteAsync(
            Command([Path.Combine(tools, "tools", "dotnet-trace"), "collect", "--profile", "dotnet-common", "--process-id", pid, "--duration", "00:00:02", "--output", trace]),
            traceLog);
    }

    private static (string Version, string Scenario) ParseCase(string item)
    {
        var parts = item.Split(':');
        if (parts.Length != 2 || !IsValidToken(parts[0]) || !IsValidToken(parts[1]))
        {
            throw new InvalidDataException($"Invalid version:scenario pair {item}.");
        }

        return (parts[0], parts[1]);
    }

    private static bool IsValidToken(string part)
    {
        if (part.Length == 0)
        {
            return false;
        }

        foreach (char c in part)
        {
            if (!char.IsAsciiLetterOrDigit(c) && c != '-')
            {
                return false;
            }
        }

        return true;
    }

    private static TimeSpan WarmupDelay(bool batch, string scenario)
    {
        if (batch)
        {
            return TimeSpan.FromSeconds(1);
        }

        int seconds = scenario.EndsWith("sparse", StringComparison.Ordinal) ? 10 : 26;
        return TimeSpan.FromSeconds(seconds);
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
        await process.StandardOutput.BaseStream.CopyToAsync(output);
        await process.WaitForExitAsync();
        if (process.ExitCode != 0)
        {
            throw new InvalidDataException($"{start.ArgumentList[3]} exited {process.ExitCode}.");
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct ProfileProcessScope(Process profile, Task copy) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            if (!profile.HasExited)
            {
                profile.Kill(entireProcessTree: true);
            }

            await profile.WaitForExitAsync();
            Task[] copyTasks = [copy];
            await Task.WhenAll(copyTasks);
        }
    }
}
