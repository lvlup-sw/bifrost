// =============================================================================
// <copyright file="TspToolchain.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Contracts.Tests;

/// <summary>
/// Drives the TypeSpec Node toolchain (npm restore + <c>tsp compile</c>) for the
/// contracts project from tests. Restore is performed once per test process.
/// </summary>
internal static class TspToolchain
{
    private static readonly SemaphoreSlim RestoreGate = new(1, 1);
    private static readonly SemaphoreSlim CompileGate = new(1, 1);
    private static bool restored;
    private static CliResult? cachedCompileResult;

    /// <summary>
    /// Ensures <c>node_modules</c> is restored, then runs <c>tsp compile</c> once per
    /// test process in the contracts project directory, emitting into <c>schemas/</c>
    /// and <c>Generated/</c> per <c>tspconfig.yaml</c>. The compile writes one
    /// document for each type, so the family bundler runs next and gives the
    /// committed form again: one document for each <c>@family</c> namespace.
    /// </summary>
    public static async Task<CliResult> CompileAsync()
    {
        if (cachedCompileResult is not null)
        {
            return cachedCompileResult;
        }

        await EnsureRestoredAsync();
        await CompileGate.WaitAsync();
        try
        {
            if (cachedCompileResult is not null)
            {
                return cachedCompileResult;
            }

            var result = await Cli.RunAsync(
                "npx", "tsp compile .", RepoLayout.ContractsProjectDir);
            if (result.ExitCode == 0)
            {
                var bundle = await Cli.RunAsync(
                    "node", "scripts/bundle-families.mjs", RepoLayout.ContractsProjectDir);
                result = bundle.ExitCode == 0
                    ? result
                    : new CliResult(bundle.ExitCode, result.Output + bundle.Output);
            }

            if (result.ExitCode == 0)
            {
                cachedCompileResult = result;
            }

            return result;
        }
        finally
        {
            CompileGate.Release();
        }
    }

    /// <summary>
    /// Ensures the contracts Node toolchain is restored. Public so the Zod
    /// projection tests, which drive <c>tsc</c> and the emitter rather than
    /// <c>tsp</c>, share the one restore per test process.
    /// </summary>
    public static async Task EnsureRestoredAsync()
    {
        if (restored)
        {
            return;
        }

        await RestoreGate.WaitAsync();
        try
        {
            if (restored)
            {
                return;
            }

            var nodeModules = Path.Combine(RepoLayout.ContractsProjectDir, "node_modules", "@typespec");
            if (!Directory.Exists(nodeModules))
            {
                var install = await Cli.RunAsync(
                    "npm", "install --no-audit --no-fund", RepoLayout.ContractsProjectDir);
                if (install.ExitCode != 0)
                {
                    throw new InvalidOperationException(
                        "npm install failed for the contracts toolchain:\n" + install.Output);
                }
            }

            restored = true;
        }
        finally
        {
            RestoreGate.Release();
        }
    }
}
