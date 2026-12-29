// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace Bifrost.Benchmarks.Subsystems.Concurrency;

internal static class QueueDiagnosticBuild
{
    internal static async Task BuildAsync(string repository, string directory, bool unbuffered, TextWriter progress)
    {
        var repo = Path.GetFullPath(repository);
        var root = Path.GetFullPath(directory);
        var before = Path.Combine(root, "before");
        if (!Directory.Exists(before))
        {
            throw new DirectoryNotFoundException(before);
        }

        if (unbuffered)
        {
            await BuildUnbufferedVariantsAsync(repo, root, before, progress);
            return;
        }

        foreach (var name in new[] { "current", "final" })
        {
            var source = name == "current" ? before : Path.Combine(repo, "src", "Bifrost", "Concurrency");
            await BuildProjectAsync(repo, "tools/queue-profile/Profile.csproj", source, Path.Combine(root, "profile-" + name));
            await BuildProjectAsync(repo, Path.Combine(root, "stripe-harness", "Stripe.csproj"), source, Path.Combine(root, "stripe-" + name));
            var start = Dotnet(repo, Path.Combine(root, name, "Validation.dll"), "batch-sparse");
            start.Environment["DOTNET_TieredCompilation"] = "0";
            start.Environment["DOTNET_JitDisasm"] = "*get_Current* *TryDequeue* *EnqueueCore* *TryLockedPop* *PopHeldRoot*";
            start.Environment["DOTNET_JitStdOutFile"] = Path.Combine(root, $"jit-confirm-{name}.txt");
            await RunAsync(start, Stream.Null);
        }
    }

    private static async Task BuildUnbufferedVariantsAsync(string repo, string root, string before, TextWriter progress)
    {
        var table = Path.Combine(repo, "docs/benchmarks/data/api-unbuffered-performance-2026-10-28/experiments.json");
        using var variants = JsonDocument.Parse(File.ReadAllBytes(table));
        var input = Path.Combine(before, "SubQueue.cs");
        CheckHash(input, variants.RootElement.GetProperty("current"));
        foreach (var name in new[] { "current", "unbuffered-inline", "unbuffered-noinline", "direct", "cold" })
        {
            await BuildUnbufferedVariantAsync(repo, root, before, variants.RootElement, name, progress);
        }
    }

    private static async Task BuildUnbufferedVariantAsync(
        string repo,
        string root,
        string before,
        JsonElement variantsRoot,
        string name,
        TextWriter progress)
    {
        var output = Directory.CreateDirectory(Path.Combine(root, name + "-sources")).FullName;
        foreach (var file in Directory.EnumerateFiles(before, "*.cs"))
        {
            File.Copy(file, Path.Combine(output, Path.GetFileName(file)), overwrite: true);
        }

        var metadata = variantsRoot.GetProperty(name);
        var patch = metadata.GetProperty("patch").GetString() ?? throw new InvalidDataException($"Missing patch for {name}.");
        var target = Path.Combine(output, "SubQueue.cs");
        if (patch.Length > 0)
        {
            await ApplyPatchAsync(output, patch, target);
        }

        CheckHash(target, metadata);
        await BuildProjectAsync(repo, "tools/queue-validation/Validation.csproj", output, Path.Combine(root, name));
        progress.WriteLine("built " + name);
    }

    private static async Task ApplyPatchAsync(string output, string patch, string target)
    {
        var patchFile = Path.Combine(output, "variant.patch");
        File.WriteAllText(patchFile, patch, new UTF8Encoding(false));
        var patchStart = new ProcessStartInfo("patch") { UseShellExecute = false, WorkingDirectory = output };
        foreach (var arg in new[] { "--batch", "--fuzz=0", "--silent", "-i", patchFile, target })
        {
            patchStart.ArgumentList.Add(arg);
        }

        await RunAsync(patchStart, Stream.Null);
    }

    private static void CheckHash(string file, JsonElement metadata)
    {
        var expected = metadata.GetProperty("sha256").GetString();
        var hash = Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(file)));
        if (hash != expected)
        {
            throw new InvalidDataException($"Historical source hash differs for {file}.");
        }
    }

    private static async Task BuildProjectAsync(string repository, string project, string source, string output)
    {
        var outputDir = Path.GetDirectoryName(output)
            ?? throw new InvalidOperationException($"Build output path '{output}' has no parent directory.");
        using var log = File.Create(Path.Combine(outputDir, "build-" + Path.GetFileName(output) + ".txt"));
        var start = Dotnet(repository, "build", project, "-c", "Release", "-p:QueueSources=" + source, "-o", output);
        await RunAsync(start, log);
    }

    private static ProcessStartInfo Dotnet(string directory, params string[] args)
    {
        var start = new ProcessStartInfo("bash") { UseShellExecute = false, WorkingDirectory = directory };
        foreach (var arg in new[] { "-c", "exec dotnet \"$@\" 2>&1", "queue-diagnostics" }.Concat(args))
        {
            start.ArgumentList.Add(arg);
        }

        return start;
    }

    private static async Task RunAsync(ProcessStartInfo start, Stream log)
    {
        start.RedirectStandardOutput = true;
        using var process = Process.Start(start) ?? throw new IOException($"Cannot start {start.FileName}.");
        await process.StandardOutput.BaseStream.CopyToAsync(log);
        await process.WaitForExitAsync();
        if (process.ExitCode != 0)
        {
            throw new InvalidDataException($"{start.FileName} exited {process.ExitCode}.");
        }
    }
}
