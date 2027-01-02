// =============================================================================
// <copyright file="Cli.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using Bifrost.Tests.Shared;

namespace Bifrost.Analyzers.Tests.Fixtures;

/// <summary>Result of running an external process.</summary>
/// <param name="ExitCode">The process exit code.</param>
/// <param name="Output">Merged stdout + stderr.</param>
internal sealed record CliResult(int ExitCode, string Output);

/// <summary>
/// Thin wrapper routing external CLI executions strictly through
/// <see cref="AsyncResourceStack.RunProcessAsync"/> so profiler environment variables
/// are stripped and every subprocess carries a mandatory timeout (U-24, BFI013).
/// </summary>
internal static class Cli
{
    private static readonly TimeSpan DefaultTimeout = TimeSpan.FromMinutes(2);

    /// <summary>Runs a command in the given working directory (defaults to the repo root).</summary>
    /// <param name="fileName">Executable name.</param>
    /// <param name="arguments">Command-line arguments string.</param>
    /// <param name="workingDirectory">Working directory; defaults to the repository root.</param>
    /// <returns>The process exit code and merged stdout/stderr output.</returns>
    public static async Task<CliResult> RunAsync(
        string fileName,
        string arguments,
        string? workingDirectory = null)
    {
        var psi = new ProcessStartInfo
        {
            FileName = fileName,
            Arguments = arguments,
            WorkingDirectory = workingDirectory ?? RepoRoot.Path,
        };

        var (exitCode, stdout, stderr) = await AsyncResourceStack.RunProcessAsync(psi, DefaultTimeout);
        var merged = string.IsNullOrEmpty(stderr)
            ? stdout
            : string.Concat(stdout, Environment.NewLine, stderr);
        return new CliResult(exitCode, merged);
    }
}
