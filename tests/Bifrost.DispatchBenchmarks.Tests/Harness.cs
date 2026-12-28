// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

namespace Bifrost.DispatchBenchmarks.Tests;

/// <summary>
/// Files of the harness in this checkout. The checkout is the first directory above the test assembly that has
/// <c>bifrost.slnx</c>. A path of the compiler is of no use here, because a CI build writes it as <c>/_/</c>.
/// </summary>
internal static class Harness
{
    private static readonly string Root = FindRoot();

    public static string PathOf(string name) =>
        Path.GetFullPath(Path.Combine(Root, "verification/benchmarks/postgres-dispatch", name));

    private static string FindRoot()
    {
        DirectoryInfo? directory = new(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
        {
            directory = directory.Parent;
        }

        return directory?.FullName ?? throw new DirectoryNotFoundException($"No directory above {AppContext.BaseDirectory} has bifrost.slnx.");
    }
}
