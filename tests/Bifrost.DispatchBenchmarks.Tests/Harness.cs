// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Runtime.CompilerServices;

namespace Bifrost.DispatchBenchmarks.Tests;

/// <summary>Files of the harness in this checkout.</summary>
internal static class Harness
{
    public static string PathOf(string name, [CallerFilePath] string here = "") =>
        Path.GetFullPath(Path.Combine(Path.GetDirectoryName(here)!, "../../verification/benchmarks/postgres-dispatch", name));
}
