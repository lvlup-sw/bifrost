// =============================================================================
// <copyright file="CodegenToolchain.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Contracts.Tests;

/// <summary>
/// Builds <c>Bifrost.Contracts.Codegen</c> at most once per test process and
/// executes the compiled assembly directly without per-test MSBuild evaluation.
/// </summary>
internal static class CodegenToolchain
{
    private static readonly SemaphoreSlim BuildGate = new(1, 1);
    private static string? compiledAssemblyPath;

    private static string CurrentTfm =>
#if NET11_0_OR_GREATER
        "net11.0";
#else
        "net10.0";
#endif

    /// <summary>
    /// Runs the contracts C# emitter with the supplied positional directory arguments.
    /// </summary>
    public static async Task<CliResult> RunAsync(params string[] arguments)
    {
        var assemblyPath = await EnsureBuiltAsync();
        var quotedArgs = string.Join(
            ' ',
            arguments.Select(arg => $"\"{arg}\""));
        return await Cli.RunAsync("dotnet", $"\"{assemblyPath}\" {quotedArgs}");
    }

    private static async Task<string> EnsureBuiltAsync()
    {
        if (compiledAssemblyPath is not null)
        {
            return compiledAssemblyPath;
        }

        await BuildGate.WaitAsync();
        try
        {
            if (compiledAssemblyPath is not null)
            {
                return compiledAssemblyPath;
            }

            var codegenDir = Path.Combine(RepoLayout.RepoRoot, "src", "Bifrost.Contracts.Codegen");
            var releaseCandidate = Path.Combine(
                codegenDir,
                "bin",
                "Release",
                CurrentTfm,
                "Bifrost.Contracts.Codegen.dll");
            if (File.Exists(releaseCandidate))
            {
                compiledAssemblyPath = releaseCandidate;
                return compiledAssemblyPath;
            }

            var projectPath = Path.Combine(codegenDir, "Bifrost.Contracts.Codegen.csproj");
            var build = await Cli.RunAsync(
                "dotnet",
                $"build \"{projectPath}\" --configuration Release --framework {CurrentTfm} --nologo -v:q");
            if (build.ExitCode != 0 || !File.Exists(releaseCandidate))
            {
                throw new InvalidOperationException(
                    "dotnet build failed for Bifrost.Contracts.Codegen:\n" + build.Output);
            }

            compiledAssemblyPath = releaseCandidate;
            return compiledAssemblyPath;
        }
        finally
        {
            BuildGate.Release();
        }
    }
}
